-- Enable private RFC membership only for an explicitly enabled database lane.
ALTER TABLE rfc.generations DROP CONSTRAINT rfc_generation_public_only;
ALTER TABLE rfc.generations ADD CHECK (serving_mode IN ('public','private'));
ALTER TABLE rfc.generations DROP CONSTRAINT generations_last_publication_sequence_key;
ALTER TABLE rfc.generations ADD UNIQUE (serving_mode,last_publication_sequence);
GRANT INSERT (serving_mode) ON rfc.generations TO rfc_sync;

CREATE FUNCTION rfc.guard_generation_mode() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,rfc,pg_temp AS $$
BEGIN
    IF TG_OP='UPDATE' THEN
        IF NEW.serving_mode<>OLD.serving_mode THEN
            RAISE EXCEPTION 'generation mode is immutable' USING ERRCODE='23514';
        END IF;
    ELSIF NEW.serving_mode='private' THEN
        PERFORM rfc.require_coordinator();
        IF NOT EXISTS (SELECT FROM rfc.private_publication_lanes WHERE corpus='rfc' AND enabled) THEN
            RAISE EXCEPTION 'Private RFC lane is disabled' USING ERRCODE='55000';
        END IF;
    END IF;
    RETURN NEW;
END
$$;
CREATE TRIGGER generation_mode_guard BEFORE INSERT OR UPDATE OF serving_mode ON rfc.generations
    FOR EACH ROW EXECUTE FUNCTION rfc.guard_generation_mode();

CREATE TABLE rfc.private_rfc_approvals (
    generation_id bigint NOT NULL REFERENCES rfc.generations,
    rfc_id rfc.rfc_number NOT NULL,
    representation text NOT NULL CHECK (representation IN ('txt','xml','metadata')),
    digest rfc.digest NOT NULL,
    byte_length rfc.byte_offset NOT NULL CHECK (byte_length > 0),
    observation rfc.digest NOT NULL,
    classification rfc.digest,
    approval_digest rfc.digest NOT NULL,
    approval jsonb NOT NULL CHECK (jsonb_typeof(approval)='object' AND octet_length(approval::text) <= 4096),
    PRIMARY KEY (generation_id,rfc_id,representation),
    FOREIGN KEY (generation_id,rfc_id) REFERENCES rfc.generation_documents ON DELETE CASCADE
);
CREATE TRIGGER private_rfc_approval_building BEFORE INSERT ON rfc.private_rfc_approvals
    FOR EACH ROW EXECUTE FUNCTION rfc.check_generation_open();

CREATE VIEW rfc.private_rfc_members WITH (security_barrier=true) AS
SELECT g.id AS generation_id,m.rfc_id,m.metadata_identity,m.catalog_observation,m.txt_observation,
       m.rfcxml_observation,m.title,m.stream,m.publication_date,m.publication_month,m.current_status,
       document.txt_digest,document.byte_length,rights.identity AS classification,
       xml.raw_digest AS xml_digest,xml_blob.byte_length AS xml_length
FROM rfc.generations g
JOIN rfc.generation_documents m ON m.generation_id=g.id
JOIN rfc.document_versions document ON document.identity=m.document_version AND document.sealed
JOIN rfc.source_observations txt ON txt.identity=m.txt_observation
    AND txt.kind='txt' AND txt.raw_digest=document.txt_digest AND txt.https_verification='verified'
JOIN rfc.blobs b ON (b.digest,b.byte_length)=(document.txt_digest,document.byte_length) AND b.integrity_state='verified'
JOIN rfc.generation_source_evidence proof ON (proof.generation_id,proof.rfc_id)=(m.generation_id,m.rfc_id)
JOIN rfc.source_observations catalog ON catalog.identity=m.catalog_observation
    AND catalog.kind='catalog' AND catalog.https_verification='verified'
JOIN rfc.blobs cb ON cb.digest=catalog.raw_digest AND cb.integrity_state='verified'
LEFT JOIN rfc.source_rights rights ON (rights.generation_id,rights.rfc_id)=(m.generation_id,m.rfc_id)
LEFT JOIN rfc.source_observations xml ON xml.identity=m.rfcxml_observation AND xml.https_verification='verified'
LEFT JOIN rfc.blobs xml_blob ON xml_blob.digest=xml.raw_digest AND xml_blob.integrity_state='verified'
WHERE g.serving_mode='private'
  AND (proof.txt_observation,proof.txt_digest,proof.byte_length,proof.document_version)
      = (txt.identity,document.txt_digest,document.byte_length,document.identity)
  AND (m.rfcxml_observation IS NULL OR (
      proof.rfcxml_observation=xml.identity AND xml_blob.digest IS NOT NULL));

CREATE FUNCTION rfc.check_private_rfc_approval() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,rfc,pg_temp AS $$
BEGIN
    PERFORM rfc.require_coordinator();
    IF NOT EXISTS (
        SELECT FROM rfc.private_rfc_members m WHERE (m.generation_id,m.rfc_id)=(NEW.generation_id,NEW.rfc_id)
        AND CASE NEW.representation
            WHEN 'txt' THEN (NEW.digest,NEW.byte_length,NEW.observation,NEW.classification)
                IS NOT DISTINCT FROM (m.txt_digest,m.byte_length,m.txt_observation,m.classification)
            WHEN 'xml' THEN (NEW.digest,NEW.byte_length,NEW.observation)
                = (m.xml_digest,m.xml_length,m.rfcxml_observation) AND NEW.classification IS NULL
            WHEN 'metadata' THEN (NEW.digest,NEW.observation) = (m.metadata_identity,m.catalog_observation)
                AND NEW.classification IS NULL
            ELSE false END
    ) OR NEW.approval->>'basis' IS DISTINCT FROM 'private_mode_auto' THEN
        RAISE EXCEPTION 'Private RFC approval must bind an exact verified member' USING ERRCODE='23514';
    END IF;
    RETURN NEW;
END
$$;
CREATE TRIGGER private_rfc_approval_member BEFORE INSERT ON rfc.private_rfc_approvals
    FOR EACH ROW EXECUTE FUNCTION rfc.check_private_rfc_approval();
GRANT SELECT,INSERT ON rfc.private_rfc_approvals TO rfc_sync;
GRANT SELECT ON rfc.private_rfc_members TO rfc_sync;

CREATE OR REPLACE FUNCTION rfc.check_generation_audit() RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, rfc, pg_temp AS $$
DECLARE
    audit rfc.generation_audit%ROWTYPE;
    ingestion rfc.generation_ingestion%ROWTYPE;
BEGIN
    PERFORM rfc.require_coordinator();
    SELECT * INTO audit FROM rfc.generation_audit WHERE generation_id = NEW.id;
    SELECT * INTO ingestion FROM rfc.generation_ingestion WHERE generation_id = NEW.id;
    IF audit.generation_id IS NULL OR NEW.manifest_format IS DISTINCT FROM
        (CASE WHEN NEW.serving_mode='private' THEN 6 ELSE 5 END) THEN
        RAISE EXCEPTION 'generation requires HTTPS-first audit evidence' USING ERRCODE = '23514';
    END IF;
    IF audit.expires_us <= extract(epoch FROM clock_timestamp()) * 1000000 THEN
        RAISE EXCEPTION 'candidate audit cycle expired; reconcile again' USING ERRCODE = '55000';
    END IF;
    IF (CASE NEW.serving_mode
         WHEN 'private' THEN NOT EXISTS (
             SELECT FROM rfc.private_publication_lanes
             WHERE corpus='rfc' AND enabled AND publication_sequence=audit.expected_sequence)
         ELSE NOT EXISTS (
             SELECT FROM rfc.active_generation WHERE singleton AND publication_sequence=audit.expected_sequence)
       END) THEN
        RAISE EXCEPTION 'candidate publication sequence changed; reconcile again' USING ERRCODE = '40001';
    END IF;
    IF OLD.state = 'ready' AND ingestion.scope <> 'full' THEN
        RAISE EXCEPTION 'sample candidate is not eligible for promotion' USING ERRCODE = '55000';
    END IF;
    IF (SELECT array_agg(d.rfc_id::integer ORDER BY d.rfc_id) FROM rfc.generation_documents d
        WHERE d.generation_id = NEW.id) IS DISTINCT FROM audit.expected_rfc_ids
        OR (SELECT array_agg(e.rfc_id::integer ORDER BY e.rfc_id) FROM rfc.generation_source_evidence e
        WHERE e.generation_id = NEW.id) IS DISTINCT FROM audit.expected_rfc_ids THEN
        RAISE EXCEPTION 'candidate membership and audit must equal the sealed selection' USING ERRCODE = '23514';
    END IF;
    IF NOT EXISTS (
        SELECT FROM rfc.source_observations opening JOIN rfc.source_observations closing USING (raw_digest)
        JOIN rfc.blobs b ON b.digest = opening.raw_digest
        WHERE opening.identity = ingestion.catalog_before AND closing.identity = ingestion.catalog_after
          AND opening.source_url = 'https://www.rfc-editor.org/rfc-index.xml'
          AND closing.source_url = opening.source_url AND opening.observed_at <= closing.observed_at
          AND b.integrity_state = 'verified'
    ) OR (SELECT count(*) FROM rfc.relation_coverage c WHERE c.generation_id = NEW.id
        AND c.scope = 'catalog' AND c.family IN ('all_references','classified_references','updates','obsoletes')) <> 4 THEN
        RAISE EXCEPTION 'candidate catalog fence or coverage is incomplete' USING ERRCODE = '23514';
    END IF;
    IF EXISTS (
        SELECT FROM rfc.generation_documents d
        JOIN rfc.document_versions v ON v.identity = d.document_version
        JOIN rfc.source_observations h ON h.identity = d.txt_observation
        JOIN rfc.blobs b ON b.digest = v.txt_digest
        LEFT JOIN rfc.generation_source_evidence e ON (e.generation_id, e.rfc_id) = (d.generation_id, d.rfc_id)
        LEFT JOIN rfc.source_observations peer ON peer.identity = e.rsync_observation
        LEFT JOIN rfc.source_observations x ON x.identity = e.rfcxml_observation
        LEFT JOIN rfc.blobs xb ON xb.digest = x.raw_digest
        WHERE d.generation_id = NEW.id AND (
            (e.txt_observation, e.document_version, e.txt_digest, e.byte_length, e.rfcxml_observation)
               IS DISTINCT FROM (d.txt_observation, v.identity, v.txt_digest, b.byte_length, d.rfcxml_observation)
            OR h.kind <> 'txt' OR h.https_verification <> 'verified' OR h.raw_digest <> v.txt_digest
            OR h.source_url <> 'https://www.rfc-editor.org/rfc/rfc' || d.rfc_id || '.txt'
            OR b.integrity_state <> 'verified' OR NOT v.sealed OR v.section_state IS NULL
            OR (v.parser_version, v.index_version) <> (NEW.parser_version, NEW.index_version)
            OR d.catalog_observation <> ingestion.catalog_before
            OR e.started_us < audit.started_us OR e.observed_us >= audit.expires_us
            OR e.observed_us > extract(epoch FROM clock_timestamp()) * 1000000
            OR extract(epoch FROM h.fetched_at) * 1000000 > e.observed_us
            OR (e.method = 'dual_source_byte_match' AND (
                (peer.kind, peer.source_url, peer.raw_digest, peer.https_verification)
                    IS DISTINCT FROM ('txt', e.rsync_url, v.txt_digest, 'unverified')
                OR peer.fetched_at IS NULL
                OR extract(epoch FROM peer.observed_at) * 1000000 <> e.observed_us
                OR extract(epoch FROM h.observed_at) * 1000000 < audit.started_us
                OR h.fetched_at > peer.observed_at))
            OR (x.identity IS NOT NULL AND xb.integrity_state <> 'verified')
            OR (SELECT count(*) FROM rfc.relation_coverage c WHERE c.generation_id = d.generation_id
                AND c.rfc_id = d.rfc_id AND c.scope = 'document'
                AND c.family IN ('all_references','classified_references','updates','obsoletes')) <> 4
        )
    ) THEN
        RAISE EXCEPTION 'candidate contains ineligible source evidence or coverage' USING ERRCODE = '23514';
    END IF;
    IF NEW.serving_mode='private' AND EXISTS (
        SELECT FROM rfc.generation_documents m
        WHERE m.generation_id=NEW.id AND (
            SELECT count(*) FROM rfc.private_rfc_approvals a
            WHERE (a.generation_id,a.rfc_id)=(m.generation_id,m.rfc_id)
        ) <> CASE WHEN m.rfcxml_observation IS NULL THEN 2 ELSE 3 END
    ) THEN
        RAISE EXCEPTION 'Private RFC candidate lacks exact member approvals' USING ERRCODE='23514';
    END IF;
    RETURN NEW;
END
$$;

-- Public operations keep their historical function signatures and may only
-- change Public generations.
ALTER FUNCTION rfc.promote_generation(bigint,bigint,boolean) RENAME TO promote_public_rfc;
REVOKE EXECUTE ON FUNCTION rfc.promote_public_rfc(bigint,bigint,boolean) FROM rfc_sync;
CREATE FUNCTION rfc.promote_generation(target bigint, expected bigint, rollback boolean) RETURNS bigint
LANGUAGE plpgsql STRICT SECURITY DEFINER SET search_path=pg_catalog,rfc,pg_temp AS $$
BEGIN
    IF NOT EXISTS (SELECT FROM rfc.generations WHERE id=target AND serving_mode='public') THEN
        RAISE EXCEPTION 'generation is not eligible for Public publication' USING ERRCODE='55000';
    END IF;
    RETURN rfc.promote_public_rfc(target,expected,rollback);
END
$$;
GRANT EXECUTE ON FUNCTION rfc.promote_generation(bigint,bigint,boolean) TO rfc_sync;

ALTER FUNCTION rfc.retire_generation(bigint,integer,integer,boolean) RENAME TO retire_rfc_generation;
REVOKE EXECUTE ON FUNCTION rfc.retire_rfc_generation(bigint,integer,integer,boolean) FROM rfc_sync;
CREATE FUNCTION rfc.retire_generation(target bigint, keep_count integer, keep_hours integer, discard boolean)
RETURNS boolean LANGUAGE plpgsql STRICT SECURITY DEFINER SET search_path=pg_catalog,rfc,pg_temp AS $$
BEGIN
    IF NOT EXISTS (SELECT FROM rfc.generations WHERE id=target AND serving_mode='public') THEN
        RETURN false;
    END IF;
    RETURN rfc.retire_rfc_generation(target,keep_count,keep_hours,discard);
END
$$;
GRANT EXECUTE ON FUNCTION rfc.retire_generation(bigint,integer,integer,boolean) TO rfc_sync;

CREATE TABLE rfc.private_rfc_outbox (
    publication_sequence bigint PRIMARY KEY CHECK (publication_sequence > 0),
    generation_id bigint NOT NULL REFERENCES rfc.generations,
    manifest_digest rfc.digest NOT NULL,
    action text NOT NULL CHECK (action IN ('publish','rollback')),
    committed_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
GRANT SELECT ON rfc.private_rfc_outbox TO rfc_sync;

CREATE FUNCTION rfc.promote_private_rfc(target bigint, expected bigint, rollback boolean, checksum bytea)
RETURNS bigint LANGUAGE plpgsql STRICT SECURITY DEFINER SET search_path=pg_catalog,rfc,pg_temp AS $$
DECLARE incumbent rfc.private_publication_lanes%ROWTYPE;
DECLARE next_sequence bigint;
DECLARE verb text := CASE WHEN rollback THEN 'rollback' ELSE 'publish' END;
BEGIN
    PERFORM rfc.require_coordinator();
    PERFORM pg_catalog.pg_advisory_xact_lock_shared(-4::bigint);
    SELECT * INTO STRICT incumbent FROM rfc.private_publication_lanes WHERE corpus='rfc' AND enabled FOR UPDATE;
    next_sequence := expected+1;
    IF incumbent.publication_sequence<>expected THEN
        IF EXISTS (SELECT FROM rfc.private_rfc_outbox event
            WHERE event.publication_sequence=next_sequence AND event.generation_id=target
              AND event.manifest_digest=checksum AND event.action=verb) THEN
            RETURN next_sequence;
        END IF;
        RAISE EXCEPTION 'Private publication sequence conflict' USING ERRCODE='40001';
    END IF;
    IF NOT EXISTS (SELECT FROM rfc.generations g JOIN rfc.generation_ingestion i ON i.generation_id=g.id
        WHERE g.id=target AND g.serving_mode='private' AND g.manifest_format=6 AND g.manifest_digest=checksum
          AND g.state=CASE WHEN rollback THEN 'retained' ELSE 'ready' END AND i.scope='full') THEN
        RAISE EXCEPTION 'generation is not eligible for Private RFC publication' USING ERRCODE='55000';
    END IF;
    IF NOT rollback AND EXISTS (
        SELECT rfc_id FROM rfc.generation_documents WHERE generation_id=incumbent.generation_id
        EXCEPT SELECT rfc_id FROM rfc.generation_documents WHERE generation_id=target
    ) THEN
        RAISE EXCEPTION 'Private RFC candidate drops an RFC from the active generation' USING ERRCODE='23514';
    END IF;
    IF incumbent.generation_id IS NOT NULL THEN
        UPDATE rfc.generations SET state='retained',retired_at=clock_timestamp()
        WHERE id=incumbent.generation_id AND serving_mode='private' AND state='published';
        IF NOT FOUND THEN
            RAISE EXCEPTION 'Private RFC active generation is inconsistent' USING ERRCODE='23514';
        END IF;
    END IF;
    UPDATE rfc.generations SET state='published',published_at=clock_timestamp(),
        retired_at=NULL,last_publication_sequence=next_sequence WHERE id=target;
    UPDATE rfc.private_publication_lanes SET generation_id=target,publication_sequence=next_sequence
    WHERE corpus='rfc';
    INSERT INTO rfc.private_rfc_outbox(publication_sequence,generation_id,manifest_digest,action)
    VALUES (next_sequence,target,checksum,verb);
    RETURN next_sequence;
END
$$;
GRANT EXECUTE ON FUNCTION rfc.promote_private_rfc(bigint,bigint,boolean,bytea) TO rfc_sync;

CREATE OR REPLACE FUNCTION rfc.retire_rfc_generation(target bigint, keep_count integer, keep_hours integer, discard boolean)
RETURNS boolean LANGUAGE plpgsql STRICT SECURITY DEFINER SET search_path = pg_catalog, rfc, pg_temp AS $$
DECLARE lifecycle text;
DECLARE demoted timestamptz;
DECLARE sequence bigint;
DECLARE mode text;
BEGIN
    PERFORM rfc.require_coordinator();
    IF target < 0 OR keep_count < 3 OR keep_hours < 24 THEN
        RAISE EXCEPTION 'retention cannot be shorter than three generations or 24 hours';
    END IF;
    IF NOT rfc.holds_exclusive_lock(target) THEN
        RAISE EXCEPTION 'exclusive generation lock must be held' USING ERRCODE = '55000';
    END IF;
    SELECT state, retired_at, last_publication_sequence, serving_mode INTO lifecycle, demoted, sequence, mode
        FROM rfc.generations WHERE id = target FOR UPDATE;
    IF NOT FOUND OR EXISTS (SELECT FROM rfc.active_generation WHERE generation_id = target)
       OR EXISTS (SELECT FROM rfc.private_publication_lanes WHERE corpus='rfc' AND generation_id=target) THEN
        RETURN false;
    END IF;
    IF discard THEN
        IF lifecycle <> 'ready' THEN RETURN false; END IF;
    ELSIF lifecycle = 'retained' THEN
        IF demoted IS NULL OR sequence IS NULL OR demoted > clock_timestamp() - make_interval(hours => keep_hours)
            OR (SELECT count(*) FROM rfc.generations WHERE state = 'retained' AND serving_mode=mode AND last_publication_sequence > sequence) < keep_count THEN
            RETURN false;
        END IF;
    ELSIF lifecycle <> 'failed' THEN
        RETURN false;
    END IF;
    UPDATE rfc.generations SET state = 'deleting' WHERE id = target;
    DELETE FROM rfc.edge_evidence WHERE generation_id = target;
    DELETE FROM rfc.rfc_relations WHERE generation_id = target;
    DELETE FROM rfc.relation_coverage WHERE generation_id = target;
    DELETE FROM rfc.generation_ingestion WHERE generation_id = target;
    DELETE FROM rfc.generation_documents WHERE generation_id = target;
    RETURN true;
END
$$;


CREATE FUNCTION rfc.retire_private_rfc(target bigint, keep_count integer, keep_hours integer, discard boolean)
RETURNS boolean LANGUAGE plpgsql STRICT SECURITY DEFINER SET search_path=pg_catalog,rfc,pg_temp AS $$
BEGIN
    IF NOT EXISTS (SELECT FROM rfc.generations WHERE id=target AND serving_mode='private') THEN
        RETURN false;
    END IF;
    RETURN rfc.retire_rfc_generation(target,keep_count,keep_hours,discard);
END
$$;
GRANT EXECUTE ON FUNCTION rfc.retire_private_rfc(bigint,integer,integer,boolean) TO rfc_sync;

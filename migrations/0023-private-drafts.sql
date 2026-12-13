-- Public generations retain their existing manifests, sequence and journal.
ALTER TABLE rfc.draft_generations DROP CONSTRAINT draft_generation_public_only;
ALTER TABLE rfc.draft_generations ADD CHECK (serving_mode IN ('public','private'));
ALTER TABLE rfc.draft_generations DROP CONSTRAINT draft_generations_manifest_format_check;
ALTER TABLE rfc.draft_generations ADD CONSTRAINT draft_generations_manifest_format_check
    CHECK ((serving_mode='public' AND manifest_format IN (6,7,8,9))
        OR (serving_mode='private' AND manifest_format=10));
DROP INDEX rfc.draft_one_published;
CREATE UNIQUE INDEX draft_one_published ON rfc.draft_generations (serving_mode) WHERE state='published';

ALTER TABLE rfc.sync_jobs ADD COLUMN serving_mode text NOT NULL DEFAULT 'public'
    CHECK (serving_mode IN ('public','private'));
DROP INDEX rfc.one_unfinished_sync_job_per_state;
CREATE UNIQUE INDEX one_unfinished_sync_job_per_mode_state ON rfc.sync_jobs (serving_mode,state)
    WHERE state IN ('pending','running');

CREATE FUNCTION rfc.guard_draft_mode() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,rfc,pg_temp AS $$
BEGIN
    IF TG_OP='UPDATE' THEN
        IF NEW.serving_mode<>OLD.serving_mode THEN
            RAISE EXCEPTION 'Draft generation mode is immutable' USING ERRCODE='23514';
        END IF;
    ELSIF NEW.serving_mode='private' THEN
        PERFORM rfc.require_coordinator();
        IF NOT EXISTS (SELECT FROM rfc.private_publication_lanes
                       WHERE corpus='internet_draft' AND enabled) THEN
            RAISE EXCEPTION 'Private Draft lane is disabled' USING ERRCODE='55000';
        END IF;
    END IF;
    RETURN NEW;
END
$$;
CREATE TRIGGER draft_generation_mode_guard BEFORE INSERT OR UPDATE OF serving_mode
    ON rfc.draft_generations FOR EACH ROW EXECUTE FUNCTION rfc.guard_draft_mode();

CREATE FUNCTION rfc.draft_begin_private(expected bigint) RETURNS bigint
LANGUAGE plpgsql STRICT SECURITY DEFINER SET search_path=pg_catalog,rfc,pg_temp AS $$
DECLARE target bigint;
BEGIN
    PERFORM rfc.require_coordinator();
    IF NOT EXISTS (SELECT FROM rfc.private_publication_lanes
                   WHERE corpus='internet_draft' AND enabled AND publication_sequence=expected) THEN
        RAISE EXCEPTION 'Private Draft lane is disabled or its sequence changed' USING ERRCODE='55000';
    END IF;
    INSERT INTO rfc.draft_generations (id,expected_sequence,serving_mode)
    VALUES (nextval('rfc.generations_id_seq'),expected,'private') RETURNING id INTO target;
    IF EXISTS (SELECT FROM rfc.generations WHERE id=target) THEN
        RAISE EXCEPTION 'shared generation allocator has not been restored';
    END IF;
    INSERT INTO rfc.draft_jobs (generation_id,state) VALUES (target,'building');
    RETURN target;
END
$$;

CREATE TABLE rfc.private_draft_archive_control (LIKE rfc.draft_archive_control INCLUDING ALL);
INSERT INTO rfc.private_draft_archive_control DEFAULT VALUES;
CREATE TABLE rfc.private_draft_archive_reviews (LIKE rfc.draft_archive_reviews INCLUDING ALL);

CREATE FUNCTION rfc.lock_private_policy_read() RETURNS void
LANGUAGE sql VOLATILE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
    SELECT pg_catalog.pg_advisory_xact_lock_shared(-4::bigint)
$$;
REVOKE ALL ON FUNCTION rfc.lock_private_policy_read() FROM PUBLIC;
GRANT EXECUTE ON FUNCTION rfc.lock_private_policy_read() TO rfc_sync;

CREATE TABLE rfc.private_draft_approvals (
    generation_id bigint NOT NULL,
    name text COLLATE "C" NOT NULL,
    revision smallint NOT NULL,
    representation text NOT NULL CHECK (representation IN ('metadata','txt','xml')),
    approval jsonb NOT NULL CHECK (jsonb_typeof(approval)='object' AND octet_length(approval::text)<=4096),
    facts jsonb CHECK (jsonb_typeof(facts)='object' AND octet_length(facts::text)<=32768),
    indexes jsonb CHECK (jsonb_typeof(indexes)='object' AND octet_length(indexes::text)<=8388608),
    CHECK ((representation='metadata')=(facts IS NOT NULL)),
    CHECK (indexes IS NULL OR representation='txt'),
    PRIMARY KEY (generation_id,name,revision,representation),
    FOREIGN KEY (generation_id,name,revision) REFERENCES rfc.draft_generation_revisions ON DELETE CASCADE
);
CREATE TRIGGER private_draft_approval_building BEFORE INSERT ON rfc.private_draft_approvals
    FOR EACH ROW EXECUTE FUNCTION rfc.draft_generation_insert_guard();

-- This writer function is internal. Readers see denials only for their own
-- approved members and never receive access to the restriction ledger.
CREATE FUNCTION rfc.private_draft_denied(series text, rev smallint) RETURNS integer
LANGUAGE sql STABLE STRICT SECURITY DEFINER SET search_path=pg_catalog,rfc,pg_temp AS $$
    SELECT coalesce(bit_or(CASE WHEN reason IN ('archive_removed','legal_takedown')
        THEN 127 ELSE denied END),0)
    FROM rfc.effective_restriction_domains
    WHERE corpus='internet_draft' AND upstream_id=series || '-' || lpad(rev::text,2,'0')
      AND domain<>'license'
$$;

CREATE FUNCTION rfc.record_private_draft_approval(
    target bigint, series text, rev smallint, representation text, facts jsonb, indexes jsonb
) RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,rfc,pg_temp AS $$
DECLARE member_digest bytea;
DECLARE observed bytea;
DECLARE classified bytea;
DECLARE bytes bigint;
DECLARE denial integer;
BEGIN
    PERFORM rfc.require_coordinator();
    PERFORM pg_catalog.pg_advisory_xact_lock_shared(-4::bigint);
    IF NOT EXISTS (
        SELECT FROM rfc.draft_generations g
        JOIN rfc.draft_archive_runs run ON run.generation_id=g.id
        WHERE g.id=target AND g.state='building' AND g.serving_mode='private'
    ) THEN
        RAISE EXCEPTION 'Private Draft approval requires a building archive';
    END IF;
    denial := rfc.private_draft_denied(series,rev);
    IF representation='metadata' THEN
        SELECT o.identity INTO observed
        FROM rfc.draft_generation_revisions r
        JOIN rfc.draft_observations o ON o.identity=r.tracker_observation AND o.kind='tracker'
        WHERE (r.generation_id,r.name,r.revision)=(target,series,rev);
        bytes := octet_length(facts::text);
        member_digest := sha256(convert_to(facts::text,'UTF8'));
        IF (denial & 64)<>0 OR facts IS NULL THEN
            RAISE EXCEPTION 'Private Draft metadata is unavailable or restricted';
        END IF;
    ELSIF representation IN ('txt','xml') THEN
        SELECT a.digest,a.byte_length,m.source_proof,m.rights_receipt
        INTO member_digest,bytes,observed,classified
        FROM rfc.draft_generation_artifacts m
        JOIN rfc.draft_generation_revisions r USING (generation_id,name,revision)
        JOIN rfc.draft_artifact_versions a ON a.identity=m.artifact
        JOIN rfc.draft_source_proofs p ON (p.identity,p.artifact)=(m.source_proof,a.identity)
        JOIN rfc.blobs b ON (b.digest,b.byte_length)=(a.digest,a.byte_length)
        WHERE (m.generation_id,m.name,m.revision,m.format)=(target,series,rev,representation)
          AND r.archive_state='available' AND b.integrity_state='verified';
        IF (denial & 48)<>0 OR (indexes IS NOT NULL AND (denial & 8)<>0) THEN
            RAISE EXCEPTION 'Private Draft artifact or indexes are restricted';
        END IF;
    END IF;
    IF member_digest IS NULL OR observed IS NULL THEN
        RAISE EXCEPTION 'Private Draft approval must bind an exact verified archive member';
    END IF;
    INSERT INTO rfc.private_draft_approvals VALUES (target,series,rev,representation,
        jsonb_build_object('basis','private_mode_auto','generation',target,'corpus','internet_draft',
            'upstream_id',series || '-' || lpad(rev::text,2,'0'),'representation',representation,
            'digest',encode(member_digest,'hex'),'byte_length',bytes,'observation',encode(observed,'hex'),
            'classification',encode(classified,'hex')),facts,indexes);
END
$$;

ALTER FUNCTION rfc.draft_archive_batch_digest(bigint,text[],bytea) RENAME TO draft_archive_batch_digest_v9;
REVOKE EXECUTE ON FUNCTION rfc.draft_archive_batch_digest_v9(bigint,text[],bytea) FROM rfc_sync;
CREATE FUNCTION rfc.draft_archive_batch_digest(target bigint, items text[], selection bytea) RETURNS bytea
LANGUAGE sql STABLE SECURITY DEFINER SET search_path=pg_catalog,rfc,pg_temp SET bytea_output='hex' AS $$
    SELECT CASE WHEN g.serving_mode='public' THEN rfc.draft_archive_batch_digest_v9(target,items,selection)
        ELSE sha256(convert_to(jsonb_build_array(
            'private-draft-batch-v1',target,
            encode(rfc.draft_archive_batch_digest_v9(target,items,selection),'hex'),
            (SELECT jsonb_agg(to_jsonb(a) ORDER BY a.name,a.revision,a.representation)
             FROM rfc.private_draft_approvals a
             JOIN unnest(items) item ON (a.name,a.revision)=(left(item,-3),right(item,2)::smallint)
             WHERE a.generation_id=target))::text,'UTF8')) END
    FROM rfc.draft_generations g WHERE g.id=target
$$;

ALTER FUNCTION rfc.draft_archive_summary(bigint) RENAME TO draft_archive_summary_v9;
REVOKE EXECUTE ON FUNCTION rfc.draft_archive_summary_v9(bigint) FROM rfc_sync;
CREATE FUNCTION rfc.draft_archive_summary(target bigint) RETURNS jsonb
LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path=pg_catalog,rfc,pg_temp AS $$
DECLARE summary jsonb;
BEGIN
    IF EXISTS (SELECT FROM rfc.draft_generations WHERE id=target AND serving_mode='public') THEN
        RETURN rfc.draft_archive_summary_v9(target);
    END IF;
    WITH classified AS (
        SELECT w.item,w.outcome,review.review_ref
        FROM rfc.draft_archive_work w
        LEFT JOIN rfc.private_draft_archive_reviews review ON review.item=w.item
            AND encode(review.evidence,'hex')=w.outcome->>'review_evidence'
        WHERE w.generation_id=target
    )
    SELECT jsonb_build_object(
        'items',(SELECT count(*) FROM classified),
        'classes',(SELECT jsonb_object_agg(class,cnt) FROM (
            SELECT outcome->>'class' AS class,count(*) AS cnt FROM classified GROUP BY 1
        ) counts),
        'coverage_seal',(SELECT encode(sha256(convert_to(string_agg(encode(sha256(convert_to(
            jsonb_build_array(item,outcome,review_ref)::text,'UTF8')),'hex'),'' ORDER BY item COLLATE "C"),'UTF8')),'hex')
            FROM classified))
    INTO summary
    WHERE EXISTS (SELECT FROM rfc.private_draft_approvals WHERE generation_id=target AND representation='metadata')
      AND NOT EXISTS (SELECT FROM classified WHERE outcome IS NULL OR (outcome ? 'review_evidence' AND review_ref IS NULL));
    RETURN summary;
END
$$;

ALTER FUNCTION rfc.draft_manifest_payload(bigint) RENAME TO draft_manifest_payload_v9;
REVOKE EXECUTE ON FUNCTION rfc.draft_manifest_payload_v9(bigint) FROM rfc_sync;
CREATE FUNCTION rfc.draft_manifest_payload(target bigint) RETURNS jsonb
LANGUAGE sql STABLE SECURITY DEFINER SET search_path=pg_catalog,rfc,pg_temp AS $$
    SELECT CASE WHEN g.serving_mode='public' THEN rfc.draft_manifest_payload_v9(target)
        ELSE jsonb_set(rfc.draft_manifest_payload_v9(target),'{0}','10') || jsonb_build_array('private')
        END
    FROM rfc.draft_generations g WHERE g.id=target
$$;

ALTER FUNCTION rfc.draft_archive_seal(bigint,bytea,bytea) RENAME TO draft_archive_seal_v9;
REVOKE EXECUTE ON FUNCTION rfc.draft_archive_seal_v9(bigint,bytea,bytea) FROM rfc_sync;
CREATE FUNCTION rfc.draft_archive_seal(target bigint, manifest bytea, checksum bytea) RETURNS void
LANGUAGE plpgsql STRICT SECURITY DEFINER SET search_path=pg_catalog,rfc,pg_temp AS $$
BEGIN
    PERFORM rfc.require_coordinator();
    IF EXISTS (SELECT FROM rfc.draft_generations WHERE id=target AND serving_mode='public') THEN
        PERFORM rfc.draft_archive_seal_v9(target,manifest,checksum);
        RETURN;
    END IF;
    PERFORM pg_catalog.pg_advisory_xact_lock_shared(-4::bigint);
    IF NOT EXISTS (
        SELECT FROM rfc.draft_archive_runs a
        JOIN rfc.private_safety_state s ON a.rights_epoch=s.safety_epoch
        WHERE a.generation_id=target AND a.closing_us IS NOT NULL AND a.pending IS NULL
          AND a.summary=rfc.draft_archive_summary(target)
    ) OR EXISTS (
        SELECT FROM rfc.draft_archive_batches b JOIN rfc.draft_archive_runs a USING (generation_id)
        WHERE b.generation_id=target AND (b.started_us>a.verified_after
            OR b.receipt<>rfc.draft_archive_batch_digest(target,b.members,b.selection))
    ) OR EXISTS (
        SELECT FROM rfc.draft_generation_artifacts m WHERE m.generation_id=target
          AND NOT EXISTS (SELECT FROM rfc.private_draft_approvals a
              WHERE (a.generation_id,a.name,a.revision,a.representation)=(m.generation_id,m.name,m.revision,m.format))
    ) OR convert_from(manifest,'UTF8')::jsonb IS DISTINCT FROM rfc.draft_manifest_payload(target) THEN
        RAISE EXCEPTION 'Private Draft archive evidence is incomplete or its safety epoch changed';
    END IF;
    UPDATE rfc.draft_generations SET state='ready',manifest_format=10,
        manifest_bytes=manifest,manifest_digest=checksum
    WHERE id=target AND state='building' AND serving_mode='private';
    IF NOT FOUND THEN
        RAISE EXCEPTION 'Private Draft archive is not building';
    END IF;
    UPDATE rfc.draft_jobs SET state='ready' WHERE generation_id=target;
END
$$;

ALTER FUNCTION rfc.draft_promote(bigint,bigint,boolean,bytea,bytea) RENAME TO draft_promote_public;
REVOKE EXECUTE ON FUNCTION rfc.draft_promote_public(bigint,bigint,boolean,bytea,bytea) FROM rfc_sync;
CREATE FUNCTION rfc.draft_promote(target bigint, expected bigint, rollback boolean, checksum bytea, event bytea)
RETURNS bigint LANGUAGE plpgsql STRICT SECURITY DEFINER SET search_path=pg_catalog,rfc,pg_temp AS $$
BEGIN
    IF NOT EXISTS (SELECT FROM rfc.draft_generations WHERE id=target AND serving_mode='public') THEN
        RAISE EXCEPTION 'Draft generation is not eligible for Public publication';
    END IF;
    RETURN rfc.draft_promote_public(target,expected,rollback,checksum,event);
END
$$;

CREATE TABLE rfc.private_draft_outbox (
    publication_sequence bigint PRIMARY KEY CHECK (publication_sequence>0),
    generation_id bigint NOT NULL REFERENCES rfc.draft_generations,
    manifest_digest rfc.digest NOT NULL,
    action text NOT NULL CHECK (action IN ('publish','rollback')),
    committed_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

DO $$
DECLARE relation text;
BEGIN
    FOREACH relation IN ARRAY ARRAY['private_rfc_outbox','private_draft_outbox'] LOOP
        EXECUTE format('ALTER TABLE rfc.%I
            ADD COLUMN attempts integer NOT NULL DEFAULT 0 CHECK (attempts>=0),
            ADD COLUMN next_attempt_at timestamptz NOT NULL DEFAULT clock_timestamp(),
            ADD COLUMN delivered_at timestamptz,
            ADD COLUMN outcome text,
            ADD CHECK ((delivered_at IS NULL AND outcome IS NULL) OR
                (delivered_at IS NOT NULL AND outcome IS NOT NULL AND outcome IN (''observed'',''superseded'')
                    AND attempts>0))',relation);
        EXECUTE format('CREATE INDEX ON rfc.%I (next_attempt_at,publication_sequence)
            WHERE delivered_at IS NULL',relation);
        EXECUTE format('GRANT UPDATE (attempts,next_attempt_at,delivered_at,outcome) ON rfc.%I TO rfc_sync',relation);
    END LOOP;
END
$$;

CREATE FUNCTION rfc.draft_promote_private(target bigint, expected bigint, rollback boolean, checksum bytea)
RETURNS bigint LANGUAGE plpgsql STRICT SECURITY DEFINER SET search_path=pg_catalog,rfc,pg_temp AS $$
DECLARE incumbent rfc.private_publication_lanes%ROWTYPE;
DECLARE next_sequence bigint := expected+1;
DECLARE verb text := CASE WHEN rollback THEN 'rollback' ELSE 'publish' END;
BEGIN
    PERFORM rfc.require_coordinator();
    PERFORM pg_catalog.pg_advisory_xact_lock_shared(-4::bigint);
    SELECT * INTO STRICT incumbent FROM rfc.private_publication_lanes
    WHERE corpus='internet_draft' AND enabled FOR UPDATE;
    IF incumbent.publication_sequence<>expected THEN
        IF EXISTS (SELECT FROM rfc.private_draft_outbox WHERE publication_sequence=next_sequence
                   AND generation_id=target AND manifest_digest=checksum AND action=verb) THEN
            RETURN next_sequence;
        END IF;
        RAISE EXCEPTION 'Private Draft publication sequence conflict' USING ERRCODE='40001';
    END IF;
    IF NOT EXISTS (
        SELECT FROM rfc.draft_generations g JOIN rfc.draft_archive_runs a ON a.generation_id=g.id
        WHERE g.id=target AND g.serving_mode='private' AND g.manifest_format=10
          AND g.manifest_digest=checksum AND g.state=CASE WHEN rollback THEN 'retained' ELSE 'ready' END
          AND (rollback OR (g.expected_sequence=expected AND a.closing_us >
              extract(epoch FROM clock_timestamp()) * 1000000 - 86400000000
              AND a.rights_epoch=(SELECT safety_epoch FROM rfc.private_safety_state)))
    ) THEN
        RAISE EXCEPTION 'Draft generation is not eligible for Private publication';
    END IF;
    UPDATE rfc.draft_generations SET state='retained',retired_at=clock_timestamp()
    WHERE id=incumbent.generation_id AND serving_mode='private' AND state='published';
    IF incumbent.generation_id IS NOT NULL AND NOT FOUND THEN
        RAISE EXCEPTION 'Private Draft pointer is inconsistent';
    END IF;
    UPDATE rfc.draft_generations SET state='published',retired_at=NULL,last_publication_sequence=next_sequence
    WHERE id=target;
    UPDATE rfc.private_publication_lanes SET generation_id=target,publication_sequence=next_sequence
    WHERE corpus='internet_draft';
    UPDATE rfc.draft_jobs SET state='published',publication_sequence=next_sequence
    WHERE generation_id=target AND NOT rollback;
    INSERT INTO rfc.private_draft_outbox(publication_sequence,generation_id,manifest_digest,action)
    VALUES (next_sequence,target,checksum,verb);
    RETURN next_sequence;
END
$$;

-- Retain the existing Public trigger. Private promotion validates its
-- safety epoch and the read projection applies live denials on rollback.
DROP TRIGGER draft_policy_promotion ON rfc.draft_generations;
CREATE TRIGGER draft_policy_promotion BEFORE UPDATE OF state ON rfc.draft_generations
    FOR EACH ROW WHEN (NEW.serving_mode='public') EXECUTE FUNCTION rfc.draft_check_policy_promotion();

CREATE OR REPLACE FUNCTION rfc.draft_retire(target bigint, keep_count integer, keep_hours integer, discard boolean)
RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,rfc,pg_temp AS $$
DECLARE generation rfc.draft_generations%ROWTYPE;
BEGIN
    PERFORM rfc.require_coordinator();
    IF keep_count<3 OR keep_hours<24 OR NOT rfc.holds_exclusive_lock(target) THEN
        RAISE EXCEPTION 'Draft retirement requires a generation lock and valid retention';
    END IF;
    SELECT * INTO generation FROM rfc.draft_generations WHERE id=target FOR UPDATE;
    IF NOT FOUND OR generation.state='published'
       OR EXISTS (SELECT FROM rfc.private_publication_lanes WHERE corpus='internet_draft' AND generation_id=target)
       OR (discard AND generation.state<>'ready')
       OR (NOT discard AND generation.state NOT IN ('failed','retained'))
       OR (generation.state='retained' AND (
           generation.retired_at>clock_timestamp()-make_interval(hours=>keep_hours)
           OR (SELECT count(*) FROM rfc.draft_generations g
               WHERE g.state='retained' AND g.serving_mode=generation.serving_mode
                 AND g.last_publication_sequence>generation.last_publication_sequence)<keep_count))
    THEN
        RETURN false;
    END IF;
    UPDATE rfc.draft_generations SET state='deleting' WHERE id=target;
    DELETE FROM rfc.draft_relationships WHERE generation_id=target;
    DELETE FROM rfc.draft_coverage WHERE generation_id=target;
    DELETE FROM rfc.draft_generation_artifacts WHERE generation_id=target;
    DELETE FROM rfc.draft_generation_revisions WHERE generation_id=target;
    DELETE FROM rfc.draft_generation_series WHERE generation_id=target;
    UPDATE rfc.draft_jobs SET state='failed' WHERE generation_id=target AND publication_sequence IS NULL;
    UPDATE rfc.draft_generations SET state='deleted' WHERE id=target;
    RETURN true;
END
$$;

CREATE VIEW rfc_private_read.draft_generations WITH (security_barrier=true) AS
SELECT g.id,g.last_publication_sequence,
       CASE WHEN lane.generation_id=g.id THEN lane.publication_sequence END AS active_sequence,
       g.manifest_format
FROM rfc.draft_generations g CROSS JOIN rfc.private_publication_lanes lane
WHERE g.serving_mode='private' AND g.manifest_format=10 AND g.state IN ('published','retained')
  AND lane.corpus='internet_draft' AND lane.enabled;

CREATE FUNCTION rfc_private_read.draft_denied(target bigint, series text, rev smallint) RETURNS integer
LANGUAGE sql STABLE STRICT SECURITY DEFINER SET search_path=pg_catalog,rfc_private_read,pg_temp AS $$
    SELECT CASE WHEN EXISTS (
        SELECT FROM rfc.private_draft_approvals a JOIN rfc_private_read.draft_generations g ON g.id=a.generation_id
        WHERE (a.generation_id,a.name,a.revision)=(target,series,rev)
    ) THEN rfc.private_draft_denied(series,rev) ELSE 127 END
$$;

CREATE VIEW rfc_private_read.draft_revisions WITH (security_barrier=true) AS
SELECT a.generation_id,a.name,a.revision,
       a.facts || jsonb_build_object(
          'latest_known',a.facts->>'tracker_revision'=lpad(a.revision::text,2,'0')
             AND NOT EXISTS (SELECT FROM rfc.draft_generation_revisions later
                 WHERE later.generation_id=a.generation_id AND later.name=a.name AND later.revision>a.revision),
          'relationships',coalesce((
               SELECT jsonb_agg(edge ORDER BY ordinal)
               FROM jsonb_array_elements(a.facts->'relationships') WITH ORDINALITY AS links(edge,ordinal)
               WHERE NOT EXISTS (
                   SELECT FROM rfc.effective_restriction_domains hold
                   WHERE hold.domain<>'license'
                     AND (hold.reason IN ('archive_removed','legal_takedown')
                          OR (hold.corpus='internet_draft' AND (hold.denied & 64)<>0))
                     AND ((hold.corpus='internet_draft' AND left(hold.upstream_id,-3)=edge->>'target_series')
                          OR (hold.corpus='rfc' AND hold.upstream_id=edge->>'target_rfc'))
               )
           ),'[]'::jsonb),
          'relationship_coverage','partial'
       ) AS facts
FROM rfc.private_draft_approvals a JOIN rfc_private_read.draft_generations g ON g.id=a.generation_id
WHERE a.representation='metadata' AND (rfc_private_read.draft_denied(a.generation_id,a.name,a.revision) & 64)=0;

CREATE VIEW rfc_private_read.draft_artifacts WITH (security_barrier=true) AS
SELECT a.generation_id,a.name,a.revision,m.format,a.approval,b.digest,b.byte_length,m.source_proof,
       m.rights_receipt,receipt.notice_start,receipt.notice_end,denial.mask AS denied,
       CASE WHEN (denial.mask & 8)=0 THEN a.indexes END AS indexes
FROM rfc.private_draft_approvals a
JOIN rfc_private_read.draft_revisions r USING (generation_id,name,revision)
JOIN rfc.draft_generation_artifacts m USING (generation_id,name,revision)
JOIN rfc.draft_artifact_versions artifact ON artifact.identity=m.artifact
JOIN rfc.draft_rights_receipts receipt ON receipt.identity=m.rights_receipt
JOIN rfc.blobs b ON b.digest=artifact.digest AND b.integrity_state='verified'
CROSS JOIN LATERAL (SELECT rfc_private_read.draft_denied(a.generation_id,a.name,a.revision) AS mask) denial
WHERE a.representation=m.format AND m.format='txt' AND (denial.mask & 16)=0;

CREATE VIEW rfc_private_read.rfc_approvals WITH (security_barrier=true) AS
SELECT a.generation_id,a.rfc_id,a.representation,a.approval
FROM rfc.private_rfc_approvals a JOIN rfc_private_read.generations g ON g.id=a.generation_id;

-- Keep the indexed search interface. Its Private search capability comes
-- from the sealed operational approval, separately from the original rights.
CREATE OR REPLACE VIEW rfc_private_read.source_rights WITH (security_barrier=true) AS
SELECT a.generation_id,a.rfc_id,coalesce(rights.identity,a.approval_digest)::rfc.digest AS identity,
       jsonb_build_object('search',true,'private_approval',a.approval,'classified_rights',rights.evidence) AS evidence
FROM rfc.private_rfc_approvals a
JOIN rfc_private_read.generations g ON g.id=a.generation_id
JOIN rfc_private_read.generation_documents m ON (m.generation_id,m.rfc_id)=(a.generation_id,a.rfc_id)
LEFT JOIN rfc.source_rights rights ON (rights.generation_id,rights.rfc_id)=(a.generation_id,a.rfc_id)
WHERE a.representation='txt';

CREATE OR REPLACE VIEW rfc_private_read.generation_documents WITH (security_barrier=true) AS
SELECT m.* FROM rfc.generation_documents m JOIN rfc_private_read.generations g ON g.id=m.generation_id
WHERE EXISTS (SELECT FROM rfc.private_rfc_approvals a
              WHERE (a.generation_id,a.rfc_id,a.representation)=(m.generation_id,m.rfc_id,'metadata'))
  AND NOT EXISTS (SELECT FROM rfc.effective_restriction_domains hold
                  WHERE hold.corpus='rfc' AND hold.reason='legal_takedown'
                    AND hold.upstream_id=m.rfc_id::text);

CREATE OR REPLACE VIEW rfc_private_read.rfc_approvals WITH (security_barrier=true) AS
SELECT a.generation_id,a.rfc_id,a.representation,a.approval
FROM rfc.private_rfc_approvals a
JOIN rfc_private_read.generation_documents m USING (generation_id,rfc_id);

CREATE OR REPLACE VIEW rfc_private_read.rfc_relations WITH (security_barrier=true) AS
SELECT edge.* FROM rfc.rfc_relations edge
JOIN rfc_private_read.generation_documents member
     ON (member.generation_id,member.rfc_id)=(edge.generation_id,edge.source_rfc)
WHERE NOT EXISTS (SELECT FROM rfc.effective_restriction_domains hold
                  WHERE hold.corpus='rfc' AND hold.reason='legal_takedown'
                    AND hold.upstream_id=edge.target_rfc::text);

CREATE OR REPLACE VIEW rfc_private_read.edge_evidence WITH (security_barrier=true) AS
SELECT e.* FROM rfc.edge_evidence e
JOIN rfc_private_read.rfc_relations edge USING (generation_id,source_rfc,kind,target_rfc);

CREATE FUNCTION rfc_private_read.lock_draft(target bigint) RETURNS boolean
LANGUAGE plpgsql STRICT SECURITY DEFINER SET search_path=pg_catalog,rfc_private_read,pg_temp AS $$
BEGIN
    IF NOT EXISTS (SELECT FROM draft_generations WHERE id=target) THEN
        RETURN false;
    END IF;
    PERFORM pg_catalog.pg_advisory_xact_lock_shared(target);
    RETURN EXISTS (SELECT FROM draft_generations WHERE id=target);
END
$$;

CREATE FUNCTION rfc_private_read.observe_publication(kind text, seq bigint, generation bigint, checksum bytea, verb text)
RETURNS text LANGUAGE sql STABLE STRICT SECURITY DEFINER SET search_path=pg_catalog,rfc,pg_temp AS $$
    SELECT coalesce((
        SELECT CASE WHEN lane.publication_sequence>seq THEN 'superseded'
                    WHEN lane.publication_sequence=seq AND lane.generation_id=generation THEN 'observed'
                    ELSE 'conflict' END
        FROM rfc.private_publication_lanes lane
        WHERE lane.corpus=kind AND lane.enabled AND (
            (kind='rfc' AND EXISTS (SELECT FROM rfc.private_rfc_outbox event
                WHERE (event.publication_sequence,event.generation_id,event.manifest_digest,event.action)
                    =(seq,generation,checksum,verb)))
            OR (kind='internet_draft' AND EXISTS (SELECT FROM rfc.private_draft_outbox event
                WHERE (event.publication_sequence,event.generation_id,event.manifest_digest,event.action)
                    =(seq,generation,checksum,verb)))
        )
    ),'conflict')
$$;

GRANT SELECT ON rfc_private_read.draft_generations,rfc_private_read.draft_revisions,
    rfc_private_read.draft_artifacts,rfc_private_read.rfc_approvals TO rfc_serve_private;
GRANT EXECUTE ON FUNCTION rfc_private_read.draft_denied(bigint,text,smallint),rfc_private_read.lock_draft(bigint),
    rfc_private_read.observe_publication(text,bigint,bigint,bytea,text) TO rfc_serve_private;

GRANT EXECUTE ON FUNCTION rfc.draft_begin_private(bigint),rfc.private_draft_denied(text,smallint),
    rfc.record_private_draft_approval(bigint,text,smallint,text,jsonb,jsonb),
    rfc.draft_archive_batch_digest(bigint,text[],bytea),rfc.draft_archive_summary(bigint),
    rfc.draft_manifest_payload(bigint),rfc.draft_archive_seal(bigint,bytea,bytea),
    rfc.draft_promote(bigint,bigint,boolean,bytea,bytea),rfc.draft_promote_private(bigint,bigint,boolean,bytea)
    TO rfc_sync;
GRANT SELECT ON rfc.private_draft_approvals,rfc.private_draft_outbox TO rfc_sync;
GRANT SELECT,UPDATE ON rfc.private_draft_archive_control TO rfc_sync;
GRANT SELECT,INSERT ON rfc.private_draft_archive_reviews TO rfc_sync;

-- Archive work is private and can outlive one sample window or Sync process.
CREATE TABLE rfc.draft_archive_control (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    paused boolean NOT NULL DEFAULT false,
    budget jsonb NOT NULL DEFAULT '{}' CHECK (jsonb_typeof(budget) = 'object')
);
INSERT INTO rfc.draft_archive_control DEFAULT VALUES;

CREATE TABLE rfc.draft_archive_runs (
    generation_id bigint PRIMARY KEY REFERENCES rfc.draft_generations ON DELETE CASCADE,
    started_us bigint NOT NULL UNIQUE CHECK (started_us > 0),
    inspection_basis rfc.digest NOT NULL,
    inventory jsonb NOT NULL CHECK (jsonb_typeof(inventory) = 'object'),
    inventory_seal rfc.digest NOT NULL,
    pending jsonb,
    verified_after bigint NOT NULL DEFAULT 0,
    closing_us bigint,
    rights_epoch bigint,
    summary jsonb,
    CHECK ((closing_us IS NULL) = (rights_epoch IS NULL)),
    CHECK ((closing_us IS NULL) = (summary IS NULL))
);

CREATE TABLE rfc.draft_archive_work (
    generation_id bigint NOT NULL REFERENCES rfc.draft_archive_runs ON DELETE CASCADE,
    item text COLLATE "C" NOT NULL,
    files jsonb NOT NULL CHECK (jsonb_typeof(files) = 'object'),
    revision boolean NOT NULL,
    outcome jsonb,
    observation jsonb,
    PRIMARY KEY (generation_id,item)
);
CREATE INDEX draft_archive_work_pending ON rfc.draft_archive_work (generation_id,item) WHERE outcome IS NULL;

CREATE TABLE rfc.draft_archive_reviews (
    item text COLLATE "C" NOT NULL,
    evidence rfc.digest NOT NULL,
    review_ref text NOT NULL CHECK (octet_length(btrim(review_ref)) BETWEEN 1 AND 1024),
    PRIMARY KEY (item,evidence)
);

CREATE TABLE rfc.draft_archive_batches (
    generation_id bigint NOT NULL REFERENCES rfc.draft_archive_runs ON DELETE CASCADE,
    started_us bigint NOT NULL,
    members text[] NOT NULL CHECK (cardinality(members) BETWEEN 1 AND 8),
    receipt rfc.digest NOT NULL,
    PRIMARY KEY (generation_id,started_us)
);

ALTER TABLE rfc.draft_generations DROP CONSTRAINT draft_generations_manifest_format_check;
ALTER TABLE rfc.draft_generations ADD CHECK (manifest_format IN (6, 7, 8, 9));

ALTER FUNCTION rfc.draft_manifest_payload(bigint) RENAME TO draft_manifest_payload_v8;
CREATE FUNCTION rfc.draft_manifest_payload(target bigint) RETURNS jsonb
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog,rfc,pg_temp SET bytea_output = 'hex' AS $$
    SELECT CASE WHEN a.generation_id IS NULL THEN rfc.draft_manifest_payload_v8(g.id)
      ELSE jsonb_build_array(9, 'internet-draft', g.id, g.expected_sequence, a.started_us,
           encode(a.inventory_seal,'hex'), a.closing_us, a.rights_epoch, a.summary,
           (SELECT encode(sha256(convert_to(coalesce(string_agg(
                encode(b.receipt,'hex'), '' ORDER BY b.started_us),''),'UTF8')),'hex')
            FROM rfc.draft_archive_batches b WHERE b.generation_id=g.id)) END
    FROM rfc.draft_generations g
    LEFT JOIN rfc.draft_archive_runs a ON a.generation_id=g.id
    WHERE g.id=target
$$;
REVOKE EXECUTE ON FUNCTION rfc.draft_manifest_payload_v8(bigint) FROM rfc_sync;

CREATE OR REPLACE VIEW rfc.draft_public_generations WITH (security_barrier=true) AS
SELECT g.id,g.last_publication_sequence,a.publication_sequence AS active_sequence,
       g.manifest_format
FROM rfc.draft_generations g LEFT JOIN rfc.draft_active_generation a ON a.generation_id=g.id
WHERE g.manifest_format IN (8,9) AND g.state IN ('published','retained');

CREATE OR REPLACE FUNCTION rfc.draft_abandon_building() RETURNS bigint
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog,rfc,pg_temp AS $$
DECLARE count bigint;
BEGIN
    PERFORM rfc.require_coordinator();
    WITH failed AS (
        UPDATE rfc.draft_generations g SET state='failed' WHERE g.state='building'
          AND NOT EXISTS (SELECT FROM rfc.draft_archive_runs a WHERE a.generation_id=g.id)
        RETURNING id
    )
    UPDATE rfc.draft_jobs SET state='failed' WHERE generation_id IN (SELECT id FROM failed);
    GET DIAGNOSTICS count = ROW_COUNT;
    RETURN count;
END
$$;

GRANT SELECT, UPDATE ON rfc.draft_archive_control TO rfc_sync;
GRANT SELECT, INSERT, UPDATE ON rfc.draft_archive_runs,rfc.draft_archive_work TO rfc_sync;
GRANT SELECT, INSERT ON rfc.draft_archive_reviews,rfc.draft_archive_batches TO rfc_sync;
GRANT EXECUTE ON FUNCTION rfc.draft_manifest_payload(bigint) TO rfc_sync;

-- The ordered batch digest includes the generation rows and their immutable
-- provenance identities. It can be reproduced without loading an archive.
CREATE FUNCTION rfc.draft_archive_batch_digest(target bigint, items text[], selection bytea) RETURNS bytea
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog,rfc,pg_temp SET bytea_output = 'hex' AS $$
WITH keys AS (
    SELECT left(item,-3) AS name, right(item,2)::smallint AS revision
    FROM unnest(items) item
), revisions AS (
    SELECT r.* FROM keys k JOIN rfc.draft_generation_revisions r USING (name,revision)
    WHERE r.generation_id=target
), members AS (
    SELECT a.* FROM revisions r JOIN rfc.draft_generation_artifacts a USING (generation_id,name,revision)
)
SELECT sha256(convert_to(jsonb_build_array(encode(selection,'hex'),
    (SELECT jsonb_agg(to_jsonb(r) ORDER BY r.name,r.revision) FROM revisions r),
    (SELECT jsonb_agg(to_jsonb(m) ORDER BY m.name,m.revision,m.format) FROM members m),
    (SELECT jsonb_agg(to_jsonb(p) ORDER BY p.name,p.revision,p.format)
        FROM members m JOIN rfc.draft_policy_members p USING (generation_id,name,revision,format)),
    (SELECT jsonb_agg(to_jsonb(p) ORDER BY p.name,p.revision)
        FROM revisions r JOIN rfc.draft_metadata_members p USING (generation_id,name,revision)),
    (SELECT jsonb_agg(to_jsonb(c) ORDER BY c.name,c.revision,c.format,c.corrected_version)
        FROM revisions r JOIN rfc.draft_corrections c USING (generation_id,name,revision))
)::text,'UTF8'))
$$;

ALTER TABLE rfc.draft_archive_batches ADD COLUMN selection rfc.digest NOT NULL;

CREATE FUNCTION rfc.draft_archive_mutable() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog,rfc,pg_temp AS $$
BEGIN
    IF NOT EXISTS (SELECT FROM rfc.draft_generations WHERE id=NEW.generation_id AND state='building' FOR SHARE) THEN
        RAISE EXCEPTION 'sealed Draft archive is immutable';
    END IF;
    RETURN NEW;
END
$$;
CREATE TRIGGER draft_archive_run_mutable BEFORE INSERT OR UPDATE ON rfc.draft_archive_runs
    FOR EACH ROW EXECUTE FUNCTION rfc.draft_archive_mutable();
CREATE TRIGGER draft_archive_work_mutable BEFORE INSERT OR UPDATE ON rfc.draft_archive_work
    FOR EACH ROW EXECUTE FUNCTION rfc.draft_archive_mutable();
CREATE TRIGGER draft_archive_batch_mutable BEFORE INSERT ON rfc.draft_archive_batches
    FOR EACH ROW EXECUTE FUNCTION rfc.draft_archive_mutable();

CREATE FUNCTION rfc.draft_archive_seal(target bigint, manifest bytea, checksum bytea) RETURNS void
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog,rfc,pg_temp AS $$
BEGIN
    PERFORM rfc.require_coordinator();
    PERFORM rfc.draft_response_allowed((SELECT rights_epoch FROM rfc.draft_archive_runs WHERE generation_id=target));
    IF NOT EXISTS (
        SELECT FROM rfc.draft_archive_runs a JOIN rfc.policy_state s ON a.rights_epoch=s.rights_epoch
        WHERE a.generation_id=target AND a.closing_us IS NOT NULL AND a.pending IS NULL
    ) OR EXISTS (
       SELECT FROM rfc.draft_archive_batches b JOIN rfc.draft_archive_runs a USING (generation_id)
       WHERE b.generation_id=target AND b.started_us>a.verified_after
    ) OR checksum IS NULL OR manifest IS NULL
       OR convert_from(manifest,'UTF8')::jsonb IS DISTINCT FROM rfc.draft_manifest_payload(target)
       OR EXISTS (SELECT FROM rfc.draft_archive_work WHERE generation_id=target AND outcome IS NULL)
    THEN
        RAISE EXCEPTION 'Draft archive is incomplete or its rights epoch changed';
    END IF;
    UPDATE rfc.draft_generations SET state='ready',manifest_format=9,
        manifest_bytes=manifest,manifest_digest=checksum WHERE id=target AND state='building';
    IF NOT FOUND THEN
        RAISE EXCEPTION 'Draft archive is not building';
    END IF;
    UPDATE rfc.draft_jobs SET state='ready' WHERE generation_id=target;
END
$$;
GRANT EXECUTE ON FUNCTION rfc.draft_archive_batch_digest(bigint,text[],bytea),
    rfc.draft_archive_seal(bigint,bytea,bytea) TO rfc_sync;

CREATE OR REPLACE FUNCTION rfc.draft_promote(target bigint, expected bigint, rollback boolean, checksum bytea, event bytea)
RETURNS bigint LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, rfc, pg_temp AS $$
DECLARE incumbent rfc.draft_active_generation%ROWTYPE;
DECLARE next_sequence bigint;
BEGIN
    PERFORM rfc.require_coordinator();
    IF expected IS NULL OR expected < 0 OR rollback IS NULL OR checksum IS NULL OR event IS NULL THEN
        RAISE EXCEPTION 'invalid Draft promotion';
    END IF;
    next_sequence := expected + 1;
    SELECT * INTO STRICT incumbent FROM rfc.draft_active_generation FOR UPDATE;
    IF incumbent.publication_sequence <> expected THEN
        IF EXISTS (SELECT FROM rfc.draft_outbox WHERE publication_sequence = next_sequence
            AND event_identity = event AND generation_id = target
            AND action = CASE WHEN rollback THEN 'rollback' ELSE 'publish' END) THEN
            RETURN next_sequence;
        END IF;
        RAISE EXCEPTION 'Draft publication sequence conflict';
    END IF;
    PERFORM FROM rfc.draft_generations WHERE id = target AND manifest_digest = checksum
        AND state = CASE WHEN rollback THEN 'retained' ELSE 'ready' END
        AND (rollback OR expected_sequence = expected) FOR UPDATE;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'Draft generation is not eligible for publication';
    END IF;
    IF EXISTS (SELECT FROM rfc.draft_archive_runs WHERE generation_id=incumbent.generation_id)
       AND NOT EXISTS (SELECT FROM rfc.draft_archive_runs WHERE generation_id=target) THEN
        RAISE EXCEPTION 'a sample cannot replace a published Draft archive';
    END IF;
    IF NOT rollback AND EXISTS (
        SELECT FROM rfc.draft_archive_runs a WHERE a.generation_id=target
          AND (a.closing_us IS NULL OR a.closing_us <= extract(epoch FROM clock_timestamp()) * 1000000 - 86400000000)
    ) THEN
        RAISE EXCEPTION 'Draft archive closing inventory is stale';
    END IF;
    IF NOT rollback AND NOT EXISTS (
        SELECT FROM rfc.draft_archive_runs WHERE generation_id=target
    ) AND EXISTS (
        SELECT FROM rfc.draft_generation_artifacts m JOIN rfc.draft_source_proofs p ON p.identity = m.source_proof
        WHERE m.generation_id = target AND p.expires_us <= extract(epoch FROM clock_timestamp()) * 1000000
    ) THEN
        RAISE EXCEPTION 'Draft source proof expired';
    END IF;
    UPDATE rfc.draft_generations SET state = 'retained', retired_at = clock_timestamp()
        WHERE id = incumbent.generation_id;
    UPDATE rfc.draft_generations SET state = 'published', retired_at = NULL,
        last_publication_sequence = next_sequence WHERE id = target;
    UPDATE rfc.draft_active_generation SET generation_id = target, publication_sequence = next_sequence;
    IF NOT rollback THEN
        UPDATE rfc.draft_jobs SET state = 'published', publication_sequence = next_sequence WHERE generation_id = target;
    END IF;
    INSERT INTO rfc.draft_outbox VALUES (next_sequence, event, target,
        CASE WHEN rollback THEN 'rollback' ELSE 'publish' END);
    RETURN next_sequence;
END
$$;

CREATE OR REPLACE FUNCTION rfc.draft_check_policy_promotion() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, rfc, pg_temp AS $$
BEGIN
    IF NEW.state <> 'published' OR OLD.state NOT IN ('ready', 'retained') THEN
        RETURN NEW;
    END IF;
    PERFORM pg_catalog.pg_advisory_xact_lock_shared(-4::bigint);
    IF NEW.manifest_format=9 THEN
        IF OLD.state='ready' AND NOT EXISTS (
            SELECT FROM rfc.draft_archive_runs a JOIN rfc.policy_state s ON a.rights_epoch=s.rights_epoch
            WHERE a.generation_id=NEW.id
        ) THEN
            RAISE EXCEPTION 'Draft archive rights changed after sealing';
        ELSIF OLD.state='retained' AND (EXISTS (
            SELECT FROM rfc.draft_policy_restrictions d JOIN rfc.draft_policy_members m USING (name,revision)
            WHERE m.generation_id=NEW.id AND (d.denied & m.operations)<>0
        ) OR EXISTS (
            SELECT FROM rfc.draft_restrictions d JOIN rfc.draft_generation_artifacts m USING (name,revision)
            WHERE m.generation_id=NEW.id
        )) THEN
            RAISE EXCEPTION 'Draft archive rollback would restore a restricted artifact';
        END IF;
        RETURN NEW;
    END IF;
    IF EXISTS (
        SELECT FROM rfc.draft_generation_artifacts a
        LEFT JOIN rfc.draft_policy_members m USING (generation_id, name, revision, format)
        WHERE a.generation_id = NEW.id
          AND (rfc.draft_denied(a.name, a.revision) & coalesce(m.operations, 127)) <> 0
    ) THEN
        RAISE EXCEPTION 'Draft promotion would restore a restricted artifact';
    END IF;
    RETURN NEW;
END
$$;

CREATE FUNCTION rfc.draft_archive_batch_originals(target bigint, items text[]) RETURNS jsonb
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog,rfc,pg_temp AS $$
SELECT coalesce(jsonb_agg(jsonb_build_array(encode(a.digest,'hex'),a.byte_length,
    b.integrity_state='verified') ORDER BY a.digest),'[]')
FROM unnest(items) item
JOIN rfc.draft_generation_artifacts m
  ON m.generation_id=target AND m.name=left(item,-3) AND m.revision=right(item,2)::smallint
JOIN rfc.draft_artifact_versions a ON a.identity=m.artifact
JOIN rfc.blobs b ON b.digest=a.digest
$$;

CREATE FUNCTION rfc.draft_archive_summary(target bigint) RETURNS jsonb
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog,rfc,pg_temp AS $$
WITH classified AS (
    SELECT w.item,w.outcome,rr.review_ref
    FROM rfc.draft_archive_work w
    LEFT JOIN rfc.draft_archive_reviews rr ON rr.item=w.item
      AND encode(rr.evidence,'hex')=w.outcome->>'review_evidence'
    WHERE w.generation_id=target
)
SELECT jsonb_build_object(
    'items',(SELECT count(*) FROM classified),
    'classes',(SELECT jsonb_object_agg(class,cnt)
      FROM (SELECT outcome->>'class' AS class,count(*) AS cnt FROM classified GROUP BY outcome->>'class') counts),
    'coverage_seal',(SELECT encode(sha256(convert_to(string_agg(encode(sha256(convert_to(
      jsonb_build_array(item,outcome,review_ref)::text,'UTF8')),'hex'),'' ORDER BY item COLLATE "C"),'UTF8')),'hex')
      FROM classified))
WHERE EXISTS (SELECT FROM rfc.draft_metadata_members WHERE generation_id=target)
 AND NOT EXISTS (SELECT FROM classified WHERE outcome IS NULL
                 OR ((outcome ? 'review_evidence') AND review_ref IS NULL))
 AND NOT EXISTS (
    SELECT FROM rfc.draft_policy_members m WHERE m.generation_id=target
      AND (m.operations & rfc.draft_denied(m.name,m.revision))<>0
 )
 AND NOT EXISTS (
    SELECT FROM rfc.draft_metadata_members m WHERE m.generation_id=target
      AND (rfc.draft_denied(m.name,m.revision) & 64)<>0
 )
$$;

CREATE FUNCTION rfc.draft_archive_reset_item(target bigint, changed text, remains boolean) RETURNS void
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog,rfc,pg_temp AS $$
DECLARE affected text[]; checked_at bigint;
BEGIN
    PERFORM rfc.require_coordinator();
    IF NOT EXISTS (SELECT FROM rfc.draft_generations g JOIN rfc.draft_archive_runs a ON a.generation_id=g.id
                   WHERE g.id=target AND g.state='building' AND a.pending IS NULL) THEN
        RAISE EXCEPTION 'Draft archive is not available for reconciliation';
    END IF;
    DELETE FROM rfc.draft_archive_batches WHERE generation_id=target AND changed=ANY(members)
       RETURNING members,started_us INTO affected,checked_at;
    IF FOUND THEN
        UPDATE rfc.draft_archive_runs SET verified_after=least(verified_after,checked_at-1) WHERE generation_id=target;
        DELETE FROM rfc.draft_corrections WHERE generation_id=target
          AND (name || '-' || lpad(revision::text,2,'0'))=ANY(affected);
        DELETE FROM rfc.draft_policy_members WHERE generation_id=target
          AND (name || '-' || lpad(revision::text,2,'0'))=ANY(affected);
        DELETE FROM rfc.draft_generation_artifacts WHERE generation_id=target
          AND (name || '-' || lpad(revision::text,2,'0'))=ANY(affected);
        DELETE FROM rfc.draft_generation_revisions WHERE generation_id=target
          AND (name || '-' || lpad(revision::text,2,'0'))=ANY(affected);
        UPDATE rfc.draft_archive_work SET outcome=NULL WHERE generation_id=target AND item=ANY(affected);
    END IF;
    IF remains THEN
        UPDATE rfc.draft_archive_work SET outcome=NULL WHERE generation_id=target AND item=changed;
    ELSE
        -- Keep a removed listing entry available for metadata or gap review.
        UPDATE rfc.draft_archive_work SET
            outcome=CASE WHEN revision THEN NULL ELSE jsonb_build_object(
                'class','unmapped_absent','review_evidence',encode(sha256(convert_to(
                jsonb_build_array('draft-unmapped-absence-v1',item,files)::text,'UTF8')),'hex')
            ) END,
            files='{}', observation=NULL
        WHERE generation_id=target AND item=changed AND files<>'{}';
    END IF;
END
$$;

CREATE FUNCTION rfc.draft_archive_status() RETURNS jsonb
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog,rfc,pg_temp AS $$
SELECT jsonb_build_object('paused',c.paused,'budget',c.budget,'generation_id',a.generation_id,
    'state',a.state,'started_us',a.started_us,'closing_us',a.closing_us,'summary',a.summary,
    'batch',a.pending->'window'->'revisions','backlog',coalesce(work.backlog,0),
    'needs_review',coalesce(work.needs_review,0),'coverage',work.coverage,
    'review_queue',(SELECT coalesce(jsonb_agg(entry),'[]') FROM (
        SELECT w.item,w.outcome FROM rfc.draft_archive_work w
        WHERE w.generation_id=a.generation_id AND w.outcome ? 'review_evidence'
          AND NOT EXISTS (SELECT FROM rfc.draft_archive_reviews r WHERE r.item=w.item
                AND encode(r.evidence,'hex')=w.outcome->>'review_evidence')
        ORDER BY w.item LIMIT 20
    ) entry))
FROM rfc.draft_archive_control c
LEFT JOIN LATERAL (
    SELECT a.*,g.state FROM rfc.draft_archive_runs a JOIN rfc.draft_generations g ON g.id=a.generation_id
    ORDER BY a.started_us DESC LIMIT 1
) a ON true
LEFT JOIN LATERAL (
    SELECT sum(cnt) FILTER (WHERE class IS NULL) AS backlog,
           sum(review_count) AS needs_review,
           jsonb_object_agg(coalesce(class,'pending'),cnt) AS coverage
    FROM (
        SELECT w.outcome->>'class' AS class,count(*) AS cnt,
          count(*) FILTER (WHERE w.outcome ? 'review_evidence' AND rr.evidence IS NULL) AS review_count
        FROM rfc.draft_archive_work w
        LEFT JOIN rfc.draft_archive_reviews rr ON rr.item=w.item AND encode(rr.evidence,'hex')=w.outcome->>'review_evidence'
        WHERE w.generation_id=a.generation_id GROUP BY w.outcome->>'class'
    ) counts
) work ON true
$$;

GRANT EXECUTE ON FUNCTION rfc.draft_archive_batch_originals(bigint,text[]),
    rfc.draft_archive_summary(bigint),rfc.draft_archive_reset_item(bigint,text,boolean),
    rfc.draft_archive_status() TO rfc_sync;

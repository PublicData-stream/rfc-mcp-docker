-- Phase 12 data is additive. Format 6 continues to serialize exactly its
-- original tables and columns.
ALTER TABLE rfc.draft_generations DROP CONSTRAINT draft_generations_manifest_format_check,
    ADD CONSTRAINT draft_generations_manifest_format_check CHECK (manifest_format IN (6, 7));

CREATE FUNCTION rfc.draft_policy_ranges_valid(decision jsonb, bytes bigint) RETURNS boolean
LANGUAGE sql IMMUTABLE STRICT SET search_path = pg_catalog, rfc, pg_temp AS $$
    WITH grants AS (SELECT value FROM jsonb_array_elements(decision->'quotes')),
         spans AS (
            SELECT value FROM jsonb_array_elements(decision->'notices')
            UNION ALL
            SELECT notice FROM grants CROSS JOIN LATERAL jsonb_array_elements(value->'notices') notice
         ),
         ranges AS (
            SELECT value->>'start' AS first, value->>'end' AS last FROM grants
            UNION ALL
            SELECT value->>'start_byte', value->>'end_byte' FROM spans
         )
    SELECT jsonb_typeof(decision->'notices') = 'array' AND jsonb_typeof(decision->'quotes') = 'array'
        AND NOT EXISTS (SELECT FROM ranges WHERE
            (first::bigint >= 0 AND last::bigint > first::bigint AND last::bigint <= bytes) IS NOT TRUE)
$$;

CREATE TABLE rfc.draft_policy_approvals (
    identity rfc.digest PRIMARY KEY,
    name text COLLATE "C" NOT NULL CHECK (rfc.draft_name_valid(name)),
    revision smallint NOT NULL CHECK (revision BETWEEN 0 AND 99),
    CHECK (revision = 0 OR name COLLATE "C" ~ '^draft-[a-z0-9]+(-[a-z0-9]+)*$'),
    format text NOT NULL CHECK (format IN ('txt', 'xml')),
    digest rfc.digest NOT NULL,
    evidence rfc.digest NOT NULL,
    byte_length rfc.byte_offset NOT NULL CHECK (byte_length > 0),
    operations integer NOT NULL CHECK (operations BETWEEN 1 AND 127),
    decision jsonb NOT NULL CHECK (jsonb_typeof(decision) = 'object' AND octet_length(decision::text) <= 65536),
    CHECK ((decision->>'revision' = name || '-' || lpad(revision::text, 2, '0')
        AND decision->>'format' = format AND decision->>'digest' = encode(digest,'hex')
        AND decision->>'evidence' = encode(evidence,'hex')
        AND (decision->>'byte_length')::bigint = byte_length
        AND rfc.draft_policy_ranges_valid(decision, byte_length)) IS TRUE),
    UNIQUE (name, revision, format, digest, evidence),
    UNIQUE (identity, name, revision, format)
);

CREATE TABLE rfc.draft_policy_restrictions (
    epoch bigint PRIMARY KEY CHECK (epoch > 0),
    name text COLLATE "C" NOT NULL CHECK (rfc.draft_name_valid(name)),
    revision smallint NOT NULL CHECK (revision BETWEEN 0 AND 99),
    CHECK (revision = 0 OR name COLLATE "C" ~ '^draft-[a-z0-9]+(-[a-z0-9]+)*$'),
    denied integer NOT NULL CHECK (denied BETWEEN 1 AND 127),
    reason text NOT NULL CHECK (reason IN ('rights_revoked', 'legal_takedown', 'evidence_conflict')),
    review_ref text NOT NULL CHECK (octet_length(review_ref) BETWEEN 1 AND 1024)
);
CREATE INDEX draft_policy_denial_lookup ON rfc.draft_policy_restrictions (name, revision);

CREATE FUNCTION rfc.draft_denied(series text, rev smallint) RETURNS integer
LANGUAGE sql STABLE STRICT SET search_path = pg_catalog, rfc, pg_temp AS $$
    SELECT CASE WHEN EXISTS (SELECT FROM rfc.draft_restrictions AS removed
                        WHERE (removed.name, removed.revision) = (series, rev))
                THEN 127
                ELSE coalesce((SELECT bit_or(denied) FROM rfc.draft_policy_restrictions AS denied
                          WHERE (denied.name, denied.revision) = (series, rev)), 0) END
$$;

CREATE FUNCTION rfc.deny_draft_rights(series text, rev smallint, mask integer, code text, reference text, expected bigint)
RETURNS bigint LANGUAGE plpgsql STRICT SECURITY DEFINER SET search_path = pg_catalog, rfc, pg_temp AS $$
DECLARE current_epoch bigint;
BEGIN
    IF NOT rfc.holds_exclusive_lock(-4) THEN
        RAISE EXCEPTION 'rights fence must be held' USING ERRCODE = '55000';
    END IF;
    IF mask NOT BETWEEN 1 AND 127 OR code NOT IN ('rights_revoked', 'legal_takedown', 'evidence_conflict')
        OR octet_length(reference) NOT BETWEEN 1 AND 1024 THEN
        RAISE EXCEPTION 'invalid Draft restriction';
    END IF;
    SELECT rights_epoch INTO STRICT current_epoch FROM rfc.policy_state WHERE singleton FOR UPDATE;
    IF current_epoch <> expected THEN
        RAISE EXCEPTION 'rights epoch conflict (current %)', current_epoch USING ERRCODE = '40001';
    END IF;
    IF (rfc.draft_denied(series, rev) & mask) = mask THEN
        RETURN current_epoch;
    END IF;
    current_epoch := current_epoch + 1;
    INSERT INTO rfc.draft_policy_restrictions VALUES (current_epoch, series, rev, mask, code, reference);
    UPDATE rfc.policy_state SET rights_epoch = current_epoch WHERE singleton;
    RETURN current_epoch;
END
$$;

CREATE TABLE rfc.draft_policy_windows (
    generation_id bigint PRIMARY KEY REFERENCES rfc.draft_generations,
    started_us bigint NOT NULL UNIQUE CHECK (started_us > 0),
    selection_seal rfc.digest NOT NULL
);

CREATE TABLE rfc.draft_policy_members (
    generation_id bigint NOT NULL,
    name text COLLATE "C" NOT NULL,
    revision smallint NOT NULL,
    format text NOT NULL,
    approval rfc.digest NOT NULL,
    operations integer NOT NULL CHECK (operations BETWEEN 1 AND 127),
    indexes jsonb CHECK (jsonb_typeof(indexes) = 'object' AND octet_length(indexes::text) <= 8388608),
    PRIMARY KEY (generation_id, name, revision, format),
    FOREIGN KEY (generation_id) REFERENCES rfc.draft_policy_windows,
    FOREIGN KEY (generation_id, name, revision, format)
        REFERENCES rfc.draft_generation_artifacts ON DELETE CASCADE,
    FOREIGN KEY (approval, name, revision, format) REFERENCES rfc.draft_policy_approvals (identity, name, revision, format)
);
CREATE TRIGGER draft_policy_window_building BEFORE INSERT ON rfc.draft_policy_windows
    FOR EACH ROW EXECUTE FUNCTION rfc.draft_generation_insert_guard();

CREATE FUNCTION rfc.draft_policy_member_check() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, rfc, pg_temp AS $$
BEGIN
    PERFORM rfc.require_coordinator();
    IF NOT EXISTS (
        SELECT FROM rfc.draft_generations g
        JOIN rfc.draft_generation_artifacts m ON m.generation_id = g.id
        JOIN rfc.draft_artifact_versions a ON a.identity = m.artifact
        JOIN rfc.draft_policy_approvals p ON p.identity = NEW.approval
        WHERE g.state = 'building'
          AND (m.generation_id, m.name, m.revision, m.format) =
              (NEW.generation_id, NEW.name, NEW.revision, NEW.format)
          AND a.digest = p.digest AND a.byte_length = p.byte_length
          AND (NEW.operations & 16) <> 0
          AND (NEW.operations & p.operations) = NEW.operations
          AND (NEW.operations & rfc.draft_denied(NEW.name, NEW.revision)) = 0
          AND (NEW.indexes IS NULL OR (NEW.format = 'txt' AND (NEW.operations & 8) <> 0))
    ) THEN
        RAISE EXCEPTION 'Draft member lacks approved rights for its exact artifact or indexes';
    END IF;
    RETURN NEW;
END
$$;
CREATE TRIGGER draft_policy_member_building BEFORE INSERT ON rfc.draft_policy_members
    FOR EACH ROW EXECUTE FUNCTION rfc.draft_policy_member_check();

ALTER FUNCTION rfc.draft_manifest_payload(bigint) RENAME TO draft_manifest_payload_v6;
CREATE FUNCTION rfc.draft_manifest_payload(target bigint) RETURNS jsonb
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog, rfc, pg_temp SET bytea_output = 'hex' AS $$
    SELECT CASE WHEN w.generation_id IS NULL THEN rfc.draft_manifest_payload_v6(target)
    ELSE jsonb_set(rfc.draft_manifest_payload_v6(target), '{0}', '7') ||
        jsonb_build_array(to_jsonb(w), coalesce((
            SELECT jsonb_agg(jsonb_build_array(to_jsonb(m), to_jsonb(p)) ORDER BY m.name, m.revision, m.format)
            FROM rfc.draft_policy_members m JOIN rfc.draft_policy_approvals p ON p.identity = m.approval
            WHERE m.generation_id = target
        ), '[]')) END
    FROM (VALUES (target)) AS requested(id)
    LEFT JOIN rfc.draft_policy_windows w ON w.generation_id = requested.id
$$;
REVOKE EXECUTE ON FUNCTION rfc.draft_manifest_payload_v6(bigint) FROM rfc_sync;

CREATE FUNCTION rfc.draft_response_allowed(expected bigint) RETURNS boolean
LANGUAGE plpgsql VOLATILE STRICT SECURITY DEFINER SET search_path = pg_catalog, rfc, pg_temp AS $$
BEGIN
    PERFORM pg_catalog.pg_advisory_xact_lock_shared(-4::bigint);
    RETURN expected = (SELECT rights_epoch FROM rfc.policy_state WHERE singleton);
END
$$;

CREATE FUNCTION rfc.draft_check_policy_promotion() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, rfc, pg_temp AS $$
BEGIN
    IF NEW.state <> 'published' OR OLD.state NOT IN ('ready', 'retained') THEN
        RETURN NEW;
    END IF;
    PERFORM pg_catalog.pg_advisory_xact_lock_shared(-4::bigint);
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
CREATE TRIGGER draft_policy_promotion BEFORE UPDATE OF state ON rfc.draft_generations
    FOR EACH ROW EXECUTE FUNCTION rfc.draft_check_policy_promotion();

GRANT SELECT, INSERT ON rfc.draft_policy_approvals, rfc.draft_policy_windows, rfc.draft_policy_members TO rfc_sync;
GRANT SELECT ON rfc.draft_policy_restrictions TO rfc_sync;
GRANT EXECUTE ON FUNCTION rfc.draft_manifest_payload(bigint), rfc.draft_denied(text,smallint),
    rfc.deny_draft_rights(text,smallint,integer,text,text,bigint), rfc.draft_response_allowed(bigint),
    rfc.draft_policy_ranges_valid(jsonb,bigint) TO rfc_sync;

CREATE OR REPLACE FUNCTION rfc.draft_seal(target bigint, manifest bytea, checksum bytea) RETURNS void
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, rfc, pg_temp AS $$
BEGIN
    PERFORM rfc.require_coordinator();
    PERFORM FROM rfc.draft_generations WHERE id = target AND state = 'building' FOR UPDATE;
    IF NOT FOUND OR manifest IS NULL OR checksum IS NULL
       OR convert_from(manifest, 'UTF8')::jsonb IS DISTINCT FROM rfc.draft_manifest_payload(target)
       OR NOT EXISTS (SELECT FROM rfc.draft_generation_revisions WHERE generation_id = target)
       OR NOT EXISTS (SELECT FROM rfc.draft_coverage WHERE generation_id = target AND name IS NULL AND facet = 'inventory')
       OR EXISTS (
          SELECT FROM rfc.draft_generation_revisions r
          JOIN rfc.draft_observations tracker ON tracker.identity = r.tracker_observation
          LEFT JOIN rfc.draft_observations submission ON submission.identity = r.submission_observation
          LEFT JOIN rfc.draft_observations archive ON archive.identity = r.archive_observation
          WHERE r.generation_id = target AND (tracker.kind <> 'tracker'
              OR submission.kind <> 'tracker' OR archive.kind <> 'archive'
              OR (r.latest_known AND EXISTS (SELECT FROM rfc.draft_generation_revisions later
                  WHERE later.generation_id = target AND later.name = r.name AND later.revision > r.revision))))
       OR EXISTS (
          SELECT FROM rfc.draft_generation_series s JOIN rfc.draft_observations o ON o.identity = s.tracker_observation
          WHERE s.generation_id = target AND o.kind <> 'tracker')
       OR EXISTS (
          SELECT FROM rfc.draft_corrections c WHERE c.generation_id = target
            AND NOT EXISTS (SELECT FROM rfc.draft_generation_artifacts m
                WHERE m.generation_id = target AND m.artifact = c.corrected_version))
       OR EXISTS (
          SELECT FROM rfc.draft_generation_artifacts m
          JOIN rfc.draft_generation_revisions r USING (generation_id, name, revision)
          WHERE m.generation_id = target AND r.archive_state <> 'available')
       OR EXISTS (
          SELECT FROM rfc.draft_policy_windows w
          JOIN rfc.draft_generation_artifacts a USING (generation_id)
          LEFT JOIN rfc.draft_policy_members m USING (generation_id, name, revision, format)
          WHERE w.generation_id = target AND m.approval IS NULL)
    THEN
        RAISE EXCEPTION 'invalid Draft generation seal';
    END IF;
    UPDATE rfc.draft_generations SET state = 'ready', manifest_format = (convert_from(manifest, 'UTF8')::jsonb->>0)::integer,
        manifest_bytes = manifest, manifest_digest = checksum WHERE id = target;
    UPDATE rfc.draft_jobs SET state = 'ready' WHERE generation_id = target;
END
$$;

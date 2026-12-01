-- Draft storage has a separate lifecycle. The RFC generation sequence and CAS
-- remain the shared allocation and byte-ownership boundaries.
CREATE FUNCTION rfc.draft_name_valid(name text) RETURNS boolean
LANGUAGE sql IMMUTABLE STRICT SET search_path = pg_catalog, rfc, pg_temp AS $$
SELECT octet_length(name) BETWEEN 7 AND 248 AND (name COLLATE "C" ~ '^draft-[a-z0-9]+(-[a-z0-9]+)*$'
    OR name IN ('draft-balus-l2vpn-vpls-802.1ah', 'draft-bradner-1240.his', 'draft-conta-ipv6-nd_ext_ind'))
$$;

CREATE TABLE rfc.draft_series (
    name text COLLATE "C" PRIMARY KEY CHECK (rfc.draft_name_valid(name))
);

CREATE TABLE rfc.draft_revisions (
    name text COLLATE "C" NOT NULL REFERENCES rfc.draft_series,
    revision smallint NOT NULL CHECK (revision BETWEEN 0 AND 99)
        CHECK (revision = 0 OR name COLLATE "C" ~ '^draft-[a-z0-9]+(-[a-z0-9]+)*$'),
    PRIMARY KEY (name, revision)
);
-- Only this reviewed migration-owned map can override the archive filename.
CREATE TABLE rfc.draft_archive_aliases (
    name text COLLATE "C" NOT NULL,
    revision smallint NOT NULL,
    format text NOT NULL CHECK (format IN ('txt', 'xml')),
    filename text COLLATE "C" NOT NULL UNIQUE CHECK (octet_length(filename) BETWEEN 8 AND 255
        AND filename ~ '^draft-[A-Za-z0-9_.-]+\.(txt|xml)$'
        AND position('..' IN filename) = 0 AND right(filename, 4) = '.' || format),
    evidence_url text NOT NULL CHECK (evidence_url LIKE 'https://datatracker.ietf.org/%'),
    PRIMARY KEY (name, revision, format),
    FOREIGN KEY (name, revision) REFERENCES rfc.draft_revisions
);

-- Exact filenames corroborated by the official listing, Datatracker revision
-- events, and HTTPS metadata. See the Phase 10 archive review.
WITH mappings(name, filename) AS (VALUES
    ('draft-albanna-iana-ipv4-mcast-guidelines', 'draft-albanna-iana-IPv4-mcast-guidelines-00.txt'),
    ('draft-balus-l2vpn-vpls-802.1ah', 'draft-balus-l2vpn-vpls-802.1ah-00.txt'),
    ('draft-bradner-1240.his', 'draft-bradner-1240.his-00.txt'),
    ('draft-conta-ipv6-nd_ext_ind', 'draft-conta-ipv6-nd_ext_ind-00.txt')
), series AS (
    INSERT INTO rfc.draft_series SELECT name FROM mappings RETURNING name
), revisions AS (
    INSERT INTO rfc.draft_revisions SELECT name, 0 FROM series RETURNING name, revision
)
INSERT INTO rfc.draft_archive_aliases
SELECT m.name, r.revision, 'txt', m.filename, 'https://datatracker.ietf.org/doc/' || m.name || '/00/'
FROM mappings m JOIN revisions r USING (name);

CREATE TABLE rfc.draft_observations (
    identity rfc.digest PRIMARY KEY,
    kind text NOT NULL CHECK (kind IN ('https', 'rsync', 'tracker', 'archive', 'rights')),
    locator text NOT NULL CHECK (octet_length(locator) BETWEEN 1 AND 2048),
    observed_us bigint NOT NULL CHECK (observed_us > 0),
    digest rfc.digest,
    byte_length rfc.byte_offset,
    FOREIGN KEY (digest, byte_length) REFERENCES rfc.blobs (digest, byte_length) MATCH FULL,
    CHECK (kind NOT IN ('https', 'rsync') OR digest IS NOT NULL)
);
CREATE INDEX draft_observations_blob ON rfc.draft_observations (digest);

CREATE TABLE rfc.draft_artifact_versions (
    identity rfc.digest PRIMARY KEY,
    name text COLLATE "C" NOT NULL,
    revision smallint NOT NULL,
    format text NOT NULL CHECK (format IN ('txt', 'xml')),
    digest rfc.digest NOT NULL,
    byte_length rfc.byte_offset NOT NULL CHECK (byte_length > 0),
    FOREIGN KEY (name, revision) REFERENCES rfc.draft_revisions,
    FOREIGN KEY (digest, byte_length) REFERENCES rfc.blobs (digest, byte_length),
    UNIQUE (name, revision, format, digest),
    UNIQUE (identity, name, revision, format),
    UNIQUE (identity, byte_length)
);
CREATE INDEX draft_artifacts_blob ON rfc.draft_artifact_versions (digest);

CREATE TABLE rfc.draft_source_proofs (
    identity rfc.digest PRIMARY KEY,
    artifact rfc.digest NOT NULL REFERENCES rfc.draft_artifact_versions,
    https_observation rfc.digest NOT NULL REFERENCES rfc.draft_observations,
    rsync_observation rfc.digest NOT NULL REFERENCES rfc.draft_observations,
    expires_us bigint NOT NULL CHECK (expires_us > 0),
    UNIQUE (identity, artifact)
);

CREATE TABLE rfc.draft_rights_receipts (
    identity rfc.digest PRIMARY KEY,
    artifact rfc.digest NOT NULL,
    evidence rfc.digest NOT NULL REFERENCES rfc.draft_observations,
    decision text NOT NULL CHECK (decision IN ('unresolved', 'denied')),
    byte_length rfc.byte_offset NOT NULL,
    notice_start rfc.byte_offset,
    notice_end rfc.byte_offset,
    FOREIGN KEY (artifact, byte_length) REFERENCES rfc.draft_artifact_versions (identity, byte_length),
    CHECK ((notice_start IS NULL AND notice_end IS NULL)
        OR (notice_start IS NOT NULL AND notice_end IS NOT NULL
            AND notice_start < notice_end AND notice_end <= byte_length)),
    UNIQUE (identity, artifact)
);

CREATE TABLE rfc.draft_generations (
    id bigint PRIMARY KEY CHECK (id >= 0),
    state text NOT NULL DEFAULT 'building' CHECK (state IN ('building', 'ready', 'published', 'retained', 'failed', 'deleting', 'deleted')),
    expected_sequence bigint NOT NULL CHECK (expected_sequence >= 0),
    manifest_format integer CHECK (manifest_format = 6),
    manifest_bytes bytea,
    manifest_digest rfc.digest,
    last_publication_sequence bigint CHECK (last_publication_sequence > 0),
    retired_at timestamptz,
    CHECK ((manifest_format IS NULL AND manifest_bytes IS NULL AND manifest_digest IS NULL
            AND state IN ('building', 'failed', 'deleting', 'deleted'))
        OR (manifest_format IS NOT NULL AND manifest_bytes IS NOT NULL
            AND manifest_digest IS NOT NULL AND state <> 'building')),
    CHECK (state NOT IN ('published', 'retained') OR last_publication_sequence IS NOT NULL),
    CHECK (state <> 'retained' OR retired_at IS NOT NULL)
);

CREATE TABLE rfc.draft_corrections (
    generation_id bigint NOT NULL REFERENCES rfc.draft_generations,
    name text COLLATE "C" NOT NULL,
    revision smallint NOT NULL,
    format text NOT NULL CHECK (format IN ('txt', 'xml')),
    prior_version rfc.digest NOT NULL,
    prior_digest rfc.digest NOT NULL,
    corrected_version rfc.digest NOT NULL,
    corrected_digest rfc.digest NOT NULL CHECK (corrected_digest <> prior_digest),
    evidence rfc.digest NOT NULL REFERENCES rfc.draft_observations,
    CHECK (prior_version <> corrected_version),
    PRIMARY KEY (generation_id, name, revision, format),
    FOREIGN KEY (name, revision) REFERENCES rfc.draft_revisions
);

CREATE TABLE rfc.draft_active_generation (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    generation_id bigint REFERENCES rfc.draft_generations,
    publication_sequence bigint NOT NULL CHECK (publication_sequence >= 0),
    CHECK ((publication_sequence = 0) = (generation_id IS NULL))
);
INSERT INTO rfc.draft_active_generation (publication_sequence) VALUES (0);
CREATE UNIQUE INDEX draft_one_published ON rfc.draft_generations (state) WHERE state = 'published';

CREATE TABLE rfc.draft_generation_series (
    generation_id bigint NOT NULL REFERENCES rfc.draft_generations,
    name text COLLATE "C" NOT NULL REFERENCES rfc.draft_series,
    tracker_observation rfc.digest NOT NULL REFERENCES rfc.draft_observations,
    PRIMARY KEY (generation_id, name)
);

CREATE TABLE rfc.draft_generation_revisions (
    generation_id bigint NOT NULL,
    name text COLLATE "C" NOT NULL,
    revision smallint NOT NULL,
    submitted_us bigint,
    submission_observation rfc.digest REFERENCES rfc.draft_observations,
    tracker_observation rfc.digest NOT NULL REFERENCES rfc.draft_observations,
    latest_known boolean,
    active boolean,
    superseded boolean,
    replaced boolean,
    withdrawn boolean,
    published_as_rfc boolean,
    archive_state text NOT NULL CHECK (archive_state IN ('unknown', 'available', 'absent', 'removed')),
    archive_observation rfc.digest REFERENCES rfc.draft_observations,
    FOREIGN KEY (generation_id, name) REFERENCES rfc.draft_generation_series,
    FOREIGN KEY (name, revision) REFERENCES rfc.draft_revisions,
    CHECK ((submitted_us IS NULL) = (submission_observation IS NULL)),
    CHECK (archive_state = 'unknown' OR archive_observation IS NOT NULL),
    PRIMARY KEY (generation_id, name, revision)
);
CREATE UNIQUE INDEX draft_generation_latest ON rfc.draft_generation_revisions (generation_id, name)
    WHERE latest_known;

CREATE TABLE rfc.draft_generation_artifacts (
    generation_id bigint NOT NULL,
    name text COLLATE "C" NOT NULL,
    revision smallint NOT NULL,
    format text NOT NULL,
    artifact rfc.digest NOT NULL,
    source_proof rfc.digest NOT NULL,
    rights_receipt rfc.digest NOT NULL,
    FOREIGN KEY (generation_id, name, revision) REFERENCES rfc.draft_generation_revisions,
    FOREIGN KEY (artifact, name, revision, format)
        REFERENCES rfc.draft_artifact_versions (identity, name, revision, format),
    FOREIGN KEY (source_proof, artifact) REFERENCES rfc.draft_source_proofs (identity, artifact),
    FOREIGN KEY (rights_receipt, artifact) REFERENCES rfc.draft_rights_receipts (identity, artifact),
    PRIMARY KEY (generation_id, name, revision, format)
);
CREATE INDEX draft_generation_artifact ON rfc.draft_generation_artifacts (artifact);
CREATE INDEX draft_generation_proof ON rfc.draft_generation_artifacts (source_proof);
CREATE INDEX draft_generation_rights ON rfc.draft_generation_artifacts (rights_receipt);

CREATE TABLE rfc.draft_relationships (
    generation_id bigint NOT NULL,
    identity rfc.digest NOT NULL,
    source_name text COLLATE "C" NOT NULL,
    source_revision smallint,
    kind text NOT NULL CHECK (kind IN ('replaces', 'succeeds', 'published-as', 'normative', 'informative', 'unclassified')),
    target_kind text NOT NULL CHECK (target_kind IN ('series', 'revision', 'rfc', 'unparsed')),
    target_name text COLLATE "C",
    target_revision smallint CHECK (target_revision BETWEEN 0 AND 99),
    target_rfc rfc.rfc_number,
    target_label text CHECK (octet_length(target_label) BETWEEN 1 AND 255),
    resolved boolean NOT NULL,
    evidence rfc.digest NOT NULL REFERENCES rfc.draft_observations,
    resolved_name text COLLATE "C" GENERATED ALWAYS AS (CASE WHEN resolved THEN target_name END) STORED,
    resolved_revision smallint GENERATED ALWAYS AS (CASE WHEN resolved THEN target_revision END) STORED,
    resolved_rfc rfc.rfc_number GENERATED ALWAYS AS (CASE WHEN resolved THEN target_rfc END) STORED,
    FOREIGN KEY (generation_id, source_name) REFERENCES rfc.draft_generation_series,
    FOREIGN KEY (generation_id, source_name, source_revision) REFERENCES rfc.draft_generation_revisions,
    FOREIGN KEY (resolved_name) REFERENCES rfc.draft_series,
    FOREIGN KEY (resolved_name, resolved_revision) REFERENCES rfc.draft_revisions,
    FOREIGN KEY (resolved_rfc) REFERENCES rfc.rfc_identities,
    PRIMARY KEY (generation_id, identity),
    UNIQUE NULLS NOT DISTINCT (generation_id, source_name, source_revision, kind,
        target_kind, target_name, target_revision, target_rfc, target_label, evidence),
    CHECK (target_name IS NULL OR rfc.draft_name_valid(target_name)),
    CHECK (CASE target_kind
        WHEN 'series' THEN target_name IS NOT NULL AND target_revision IS NULL AND target_rfc IS NULL AND target_label IS NULL
        WHEN 'revision' THEN target_name IS NOT NULL AND target_revision IS NOT NULL AND target_rfc IS NULL AND target_label IS NULL
        WHEN 'rfc' THEN target_name IS NULL AND target_revision IS NULL AND target_rfc IS NOT NULL AND target_label IS NULL
        ELSE NOT resolved AND target_name IS NULL AND target_revision IS NULL AND target_rfc IS NULL AND target_label IS NOT NULL END),
    CHECK (CASE kind
        WHEN 'replaces' THEN source_revision IS NULL AND target_kind = 'series' AND target_name <> source_name
        WHEN 'succeeds' THEN source_revision IS NOT NULL AND target_kind = 'revision'
            AND target_name = source_name AND target_revision < source_revision
        WHEN 'published-as' THEN target_kind = 'rfc'
        ELSE true END)
);

CREATE TABLE rfc.draft_coverage (
    generation_id bigint NOT NULL REFERENCES rfc.draft_generations,
    name text COLLATE "C",
    revision smallint,
    facet text NOT NULL CHECK (facet IN ('inventory', 'metadata', 'relationships', 'txt', 'xml', 'rights')),
    coverage rfc.coverage_state NOT NULL,
    evidence rfc.digest REFERENCES rfc.draft_observations,
    CHECK (revision IS NULL OR name IS NOT NULL),
    CHECK (evidence IS NOT NULL OR coverage <> 'complete'),
    FOREIGN KEY (generation_id, name) REFERENCES rfc.draft_generation_series,
    FOREIGN KEY (generation_id, name, revision) REFERENCES rfc.draft_generation_revisions,
    UNIQUE NULLS NOT DISTINCT (generation_id, name, revision, facet)
);

CREATE TABLE rfc.draft_checkpoints (
    identity rfc.digest PRIMARY KEY,
    name text COLLATE "C" NOT NULL,
    revision smallint NOT NULL,
    format text NOT NULL CHECK (format IN ('txt', 'xml')),
    kind text NOT NULL CHECK (kind IN ('checkpoint', 'quarantine')),
    observation rfc.digest NOT NULL REFERENCES rfc.draft_observations,
    artifact rfc.digest,
    source_proof rfc.digest,
    expires_at timestamptz NOT NULL CHECK (isfinite(expires_at)),
    CHECK (source_proof IS NULL OR artifact IS NOT NULL),
    FOREIGN KEY (name, revision) REFERENCES rfc.draft_revisions,
    FOREIGN KEY (artifact, name, revision, format)
        REFERENCES rfc.draft_artifact_versions (identity, name, revision, format),
    FOREIGN KEY (source_proof, artifact) REFERENCES rfc.draft_source_proofs (identity, artifact)
);
CREATE INDEX draft_checkpoint_expiry ON rfc.draft_checkpoints (expires_at);

CREATE TABLE rfc.draft_jobs (
    generation_id bigint PRIMARY KEY REFERENCES rfc.draft_generations,
    state text NOT NULL CHECK (state IN ('building', 'ready', 'published', 'failed')),
    publication_sequence bigint CHECK (publication_sequence > 0),
    CHECK ((state = 'published') = (publication_sequence IS NOT NULL))
);

CREATE TABLE rfc.draft_outbox (
    publication_sequence bigint PRIMARY KEY CHECK (publication_sequence > 0),
    event_identity rfc.digest NOT NULL UNIQUE,
    generation_id bigint NOT NULL REFERENCES rfc.draft_generations,
    action text NOT NULL CHECK (action IN ('publish', 'rollback'))
);

CREATE FUNCTION rfc.draft_insert_guard() RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, rfc, pg_temp AS $$
BEGIN
    PERFORM rfc.require_coordinator();
    RETURN NEW;
END
$$;

CREATE FUNCTION rfc.draft_generation_insert_guard() RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, rfc, pg_temp AS $$
BEGIN
    PERFORM rfc.require_coordinator();
    PERFORM FROM rfc.draft_generations WHERE id = NEW.generation_id AND state = 'building'
        FOR UPDATE;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'Draft generation membership is sealed';
    END IF;
    RETURN NEW;
END
$$;

DO $$
DECLARE relation text;
BEGIN
    FOREACH relation IN ARRAY ARRAY['draft_series', 'draft_revisions', 'draft_observations',
        'draft_artifact_versions', 'draft_source_proofs', 'draft_rights_receipts',
        'draft_checkpoints']
    LOOP
        EXECUTE format('CREATE TRIGGER draft_coordinator BEFORE INSERT ON rfc.%I
            FOR EACH ROW EXECUTE FUNCTION rfc.draft_insert_guard()', relation);
    END LOOP;
    FOREACH relation IN ARRAY ARRAY['draft_generation_series', 'draft_generation_revisions',
        'draft_generation_artifacts', 'draft_relationships', 'draft_coverage', 'draft_corrections']
    LOOP
        EXECUTE format('CREATE TRIGGER draft_building BEFORE INSERT ON rfc.%I
            FOR EACH ROW EXECUTE FUNCTION rfc.draft_generation_insert_guard()', relation);
    END LOOP;
END
$$;

CREATE FUNCTION rfc.draft_check_proof() RETURNS trigger LANGUAGE plpgsql
SET search_path = pg_catalog, rfc, pg_temp AS $$
BEGIN
    IF NOT EXISTS (
        SELECT FROM rfc.draft_artifact_versions a
        LEFT JOIN rfc.draft_archive_aliases alias USING (name, revision, format)
        CROSS JOIN LATERAL (SELECT coalesce(alias.filename,
            a.name || '-' || lpad(a.revision::text, 2, '0') || '.' || a.format) AS filename) f
        JOIN rfc.draft_observations h ON h.identity = NEW.https_observation
          AND h.kind = 'https' AND h.digest = a.digest AND h.byte_length = a.byte_length
          AND h.locator = 'https://www.ietf.org/archive/id/' || f.filename
        JOIN rfc.draft_observations s ON s.identity = NEW.rsync_observation
          AND s.kind = 'rsync' AND s.digest = a.digest AND s.byte_length = a.byte_length
          AND s.locator = 'rsync://rsync.ietf.org/id-archive/' || f.filename
        WHERE a.identity = NEW.artifact AND NEW.expires_us > greatest(h.observed_us, s.observed_us)
    ) THEN
        RAISE EXCEPTION 'Draft source proof does not match both archive observations';
    END IF;
    RETURN NEW;
END
$$;
CREATE TRIGGER draft_proof_check BEFORE INSERT ON rfc.draft_source_proofs
    FOR EACH ROW EXECUTE FUNCTION rfc.draft_check_proof();

CREATE FUNCTION rfc.draft_check_receipt() RETURNS trigger LANGUAGE plpgsql
SET search_path = pg_catalog, rfc, pg_temp AS $$
BEGIN
    IF NOT EXISTS (SELECT FROM rfc.draft_observations WHERE identity = NEW.evidence AND kind = 'rights') THEN
        RAISE EXCEPTION 'Draft receipt requires rights evidence';
    END IF;
    RETURN NEW;
END
$$;
CREATE TRIGGER draft_rights_check BEFORE INSERT ON rfc.draft_rights_receipts
    FOR EACH ROW EXECUTE FUNCTION rfc.draft_check_receipt();

CREATE FUNCTION rfc.draft_check_correction() RETURNS trigger LANGUAGE plpgsql
SET search_path = pg_catalog, rfc, pg_temp AS $$
BEGIN
    IF NOT EXISTS (
        SELECT FROM rfc.draft_artifact_versions a JOIN rfc.draft_artifact_versions b USING (name, revision, format)
        JOIN rfc.draft_observations e ON e.identity = NEW.evidence AND e.kind = 'archive'
        WHERE a.name = NEW.name AND a.revision = NEW.revision AND a.format = NEW.format
          AND a.identity = NEW.prior_version AND a.digest = NEW.prior_digest
          AND b.identity = NEW.corrected_version AND b.digest = NEW.corrected_digest
    ) THEN
        RAISE EXCEPTION 'Draft correction must bind both versions of the same archive artifact';
    END IF;
    RETURN NEW;
END
$$;
CREATE TRIGGER draft_correction_check BEFORE INSERT ON rfc.draft_corrections
    FOR EACH ROW EXECUTE FUNCTION rfc.draft_check_correction();

-- This routine is also the single source of truth for the Rust encoder.
-- A seal binds the full normalized content and the transitive evidence.
CREATE FUNCTION rfc.draft_manifest_payload(target bigint) RETURNS jsonb
LANGUAGE sql STABLE SET search_path = pg_catalog, rfc, pg_temp SET bytea_output = 'hex' AS $$
WITH
series AS (SELECT * FROM rfc.draft_generation_series WHERE generation_id = target),
revisions AS (SELECT * FROM rfc.draft_generation_revisions WHERE generation_id = target),
membership AS (SELECT * FROM rfc.draft_generation_artifacts WHERE generation_id = target),
edges AS (SELECT * FROM rfc.draft_relationships WHERE generation_id = target),
coverage AS (SELECT * FROM rfc.draft_coverage WHERE generation_id = target),
artifacts AS (SELECT a.* FROM rfc.draft_artifact_versions a WHERE a.identity IN (SELECT artifact FROM membership)),
proofs AS (SELECT p.* FROM rfc.draft_source_proofs p WHERE p.identity IN (SELECT source_proof FROM membership)),
rights AS (SELECT r.* FROM rfc.draft_rights_receipts r WHERE r.identity IN (SELECT rights_receipt FROM membership)),
corrections AS (
    SELECT c.* FROM rfc.draft_corrections c
    WHERE c.generation_id = target
),
evidence(identity) AS (
    SELECT tracker_observation FROM series UNION SELECT tracker_observation FROM revisions
    UNION SELECT submission_observation FROM revisions UNION SELECT archive_observation FROM revisions
    UNION SELECT https_observation FROM proofs UNION SELECT rsync_observation FROM proofs
    UNION SELECT evidence FROM rights UNION SELECT evidence FROM edges
    UNION SELECT evidence FROM coverage UNION SELECT evidence FROM corrections
)
SELECT jsonb_build_array(6, 'internet-draft', g.id, g.expected_sequence,
    coalesce((SELECT jsonb_agg(to_jsonb(s) ORDER BY s.name) FROM series s), '[]'),
    coalesce((SELECT jsonb_agg(to_jsonb(r) ORDER BY r.name, r.revision) FROM revisions r), '[]'),
    coalesce((SELECT jsonb_agg(to_jsonb(m) ORDER BY m.name, m.revision, m.format) FROM membership m), '[]'),
    coalesce((SELECT jsonb_agg(to_jsonb(a) ORDER BY a.identity) FROM artifacts a), '[]'),
    coalesce((SELECT jsonb_agg(to_jsonb(p) ORDER BY p.identity) FROM proofs p), '[]'),
    coalesce((SELECT jsonb_agg(to_jsonb(r) ORDER BY r.identity) FROM rights r), '[]'),
    coalesce((SELECT jsonb_agg(to_jsonb(e) - 'resolved_name' - 'resolved_revision' - 'resolved_rfc' ORDER BY e.identity)
        FROM edges e), '[]'),
    coalesce((SELECT jsonb_agg(to_jsonb(c) ORDER BY c.name NULLS FIRST, c.revision NULLS FIRST, c.facet COLLATE "C")
        FROM coverage c), '[]'),
    coalesce((SELECT jsonb_agg(to_jsonb(c) ORDER BY c.name, c.revision, c.format, c.prior_version, c.corrected_version)
        FROM corrections c), '[]'),
    coalesce((SELECT jsonb_agg(to_jsonb(o) ORDER BY o.identity) FROM rfc.draft_observations o JOIN evidence USING (identity)), '[]'))
FROM rfc.draft_generations g WHERE g.id = target
$$;

CREATE FUNCTION rfc.draft_begin(expected bigint) RETURNS bigint
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, rfc, pg_temp AS $$
DECLARE allocated bigint;
BEGIN
    PERFORM rfc.require_coordinator();
    IF expected IS DISTINCT FROM (SELECT publication_sequence FROM rfc.draft_active_generation) THEN
        RAISE EXCEPTION 'Draft publication sequence conflict';
    END IF;
    INSERT INTO rfc.draft_generations (id, expected_sequence)
        VALUES (nextval('rfc.generations_id_seq'), expected) RETURNING id INTO allocated;
    IF EXISTS (SELECT FROM rfc.generations WHERE id = allocated) THEN
        RAISE EXCEPTION 'shared generation allocator has not been restored';
    END IF;
    INSERT INTO rfc.draft_jobs (generation_id, state) VALUES (allocated, 'building');
    RETURN allocated;
END
$$;

CREATE FUNCTION rfc.draft_seal(target bigint, manifest bytea, checksum bytea) RETURNS void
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
    THEN
        RAISE EXCEPTION 'invalid Draft generation seal';
    END IF;
    UPDATE rfc.draft_generations SET state = 'ready', manifest_format = 6,
        manifest_bytes = manifest, manifest_digest = checksum WHERE id = target;
    UPDATE rfc.draft_jobs SET state = 'ready' WHERE generation_id = target;
END
$$;

CREATE FUNCTION rfc.draft_promote(target bigint, expected bigint, rollback boolean, checksum bytea, event bytea)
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
    IF NOT rollback AND EXISTS (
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

-- Sync may use the shared reader lock through the Draft-specific guard only.
CREATE FUNCTION rfc.draft_read_lock(target bigint) RETURNS boolean
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, rfc, pg_temp AS $$
BEGIN
    IF NOT EXISTS (SELECT FROM rfc.draft_generations WHERE id = target AND state IN ('published', 'retained')) THEN
        RETURN false;
    END IF;
    PERFORM pg_advisory_xact_lock_shared(target);
    RETURN EXISTS (SELECT FROM rfc.draft_generations WHERE id = target AND state IN ('published', 'retained'));
END
$$;

CREATE FUNCTION rfc.draft_retire(target bigint, keep_count integer, keep_hours integer, discard boolean) RETURNS boolean
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, rfc, pg_temp AS $$
DECLARE row rfc.draft_generations%ROWTYPE;
BEGIN
    PERFORM rfc.require_coordinator();
    IF keep_count < 3 OR keep_hours < 24 OR NOT rfc.holds_exclusive_lock(target) THEN
        RAISE EXCEPTION 'Draft retirement requires a generation lock and valid retention';
    END IF;
    SELECT * INTO row FROM rfc.draft_generations WHERE id = target FOR UPDATE;
    IF NOT FOUND OR row.state = 'published'
       OR (discard AND row.state <> 'ready')
       OR (NOT discard AND row.state NOT IN ('failed', 'retained'))
       OR (row.state = 'retained' AND (
           row.retired_at > clock_timestamp() - make_interval(hours => keep_hours)
           OR (SELECT count(*) FROM rfc.draft_generations
               WHERE state = 'retained' AND last_publication_sequence > row.last_publication_sequence) < keep_count))
    THEN
        RETURN false;
    END IF;
    UPDATE rfc.draft_generations SET state = 'deleting' WHERE id = target;
    DELETE FROM rfc.draft_relationships WHERE generation_id = target;
    DELETE FROM rfc.draft_coverage WHERE generation_id = target;
    DELETE FROM rfc.draft_generation_artifacts WHERE generation_id = target;
    DELETE FROM rfc.draft_generation_revisions WHERE generation_id = target;
    DELETE FROM rfc.draft_generation_series WHERE generation_id = target;
    UPDATE rfc.draft_jobs SET state = 'failed' WHERE generation_id = target AND publication_sequence IS NULL;
    UPDATE rfc.draft_generations SET state = 'deleted' WHERE id = target;
    RETURN true;
END
$$;

CREATE FUNCTION rfc.draft_abandon_building() RETURNS bigint
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, rfc, pg_temp AS $$
DECLARE count bigint;
BEGIN
    PERFORM rfc.require_coordinator();
    WITH failed AS (
        UPDATE rfc.draft_generations SET state = 'failed' WHERE state = 'building' RETURNING id
    )
    UPDATE rfc.draft_jobs SET state = 'failed' WHERE generation_id IN (SELECT id FROM failed);
    GET DIAGNOSTICS count = ROW_COUNT;
    RETURN count;
END
$$;

CREATE FUNCTION rfc.draft_fail(target bigint) RETURNS void
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, rfc, pg_temp AS $$
BEGIN
    PERFORM rfc.require_coordinator();
    UPDATE rfc.draft_generations SET state = 'failed' WHERE id = target AND state = 'building';
    IF NOT FOUND THEN
        RAISE EXCEPTION 'Draft generation is not building';
    END IF;
    UPDATE rfc.draft_jobs SET state = 'failed' WHERE generation_id = target;
END
$$;

-- Used by both corpora while holding the coordinator and live-backup fence.
CREATE FUNCTION rfc.draft_prune_unused() RETURNS void LANGUAGE plpgsql
SET search_path = pg_catalog, rfc, pg_temp AS $$
BEGIN
    DELETE FROM rfc.draft_checkpoints WHERE expires_at <= clock_timestamp();
    DELETE FROM rfc.draft_source_proofs p
    WHERE NOT EXISTS (SELECT FROM rfc.draft_generation_artifacts m WHERE m.source_proof = p.identity)
      AND NOT EXISTS (SELECT FROM rfc.draft_checkpoints c WHERE c.source_proof = p.identity);
    DELETE FROM rfc.draft_rights_receipts r
    WHERE NOT EXISTS (SELECT FROM rfc.draft_generation_artifacts m WHERE m.rights_receipt = r.identity);
    DELETE FROM rfc.draft_artifact_versions a
    WHERE NOT EXISTS (SELECT FROM rfc.draft_generation_artifacts m WHERE m.artifact = a.identity)
      AND NOT EXISTS (SELECT FROM rfc.draft_checkpoints c WHERE c.artifact = a.identity);
    DELETE FROM rfc.draft_observations o WHERE NOT EXISTS (
        SELECT tracker_observation FROM rfc.draft_generation_series WHERE tracker_observation = o.identity
        UNION ALL SELECT tracker_observation FROM rfc.draft_generation_revisions WHERE tracker_observation = o.identity
            OR submission_observation = o.identity OR archive_observation = o.identity
        UNION ALL SELECT https_observation FROM rfc.draft_source_proofs
            WHERE https_observation = o.identity OR rsync_observation = o.identity
        UNION ALL SELECT evidence FROM rfc.draft_rights_receipts WHERE evidence = o.identity
        UNION ALL SELECT evidence FROM rfc.draft_relationships WHERE evidence = o.identity
        UNION ALL SELECT evidence FROM rfc.draft_coverage WHERE evidence = o.identity
        UNION ALL SELECT evidence FROM rfc.draft_corrections WHERE evidence = o.identity
        UNION ALL SELECT observation FROM rfc.draft_checkpoints WHERE observation = o.identity
    );
END
$$;

CREATE OR REPLACE FUNCTION rfc.mark_unreachable_blobs() RETURNS void
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, rfc, pg_temp AS $$
BEGIN
    PERFORM rfc.require_coordinator();
    PERFORM rfc.draft_prune_unused();
    DELETE FROM rfc.relation_evidence e WHERE NOT EXISTS (
        SELECT FROM rfc.edge_evidence p WHERE p.evidence = e.identity);
    DELETE FROM rfc.document_lexemes WHERE document_version IN (SELECT identity FROM rfc.unused_document_versions);
    DELETE FROM rfc.sections WHERE document_version IN (SELECT identity FROM rfc.unused_document_versions);
    DELETE FROM rfc.text_chunks WHERE document_version IN (SELECT identity FROM rfc.unused_document_versions);
    DELETE FROM rfc.notice_ranges WHERE document_version IN (SELECT identity FROM rfc.unused_document_versions);
    DELETE FROM rfc.document_versions WHERE identity IN (SELECT identity FROM rfc.unused_document_versions);
    DELETE FROM rfc.policy_receipts p WHERE NOT EXISTS (
        SELECT FROM rfc.document_versions d WHERE d.policy_receipt = p.identity);
    WITH roots AS MATERIALIZED (SELECT identity FROM rfc.reachable_source_observations),
    reachable AS (
        SELECT identity FROM roots
        UNION SELECT o.comparison_rsync FROM roots r JOIN rfc.source_observations o USING (identity)
            WHERE o.comparison_rsync IS NOT NULL
    )
    DELETE FROM rfc.source_observations o WHERE NOT EXISTS (
        SELECT FROM reachable r WHERE r.identity = o.identity);
    WITH removed AS (
        DELETE FROM rfc.blobs b
        WHERE b.integrity_state = 'verified'
          AND NOT EXISTS (SELECT FROM rfc.byte_index_state i WHERE i.txt_digest = b.digest)
          AND NOT EXISTS (SELECT FROM rfc.document_versions d WHERE d.txt_digest = b.digest)
          AND NOT EXISTS (SELECT FROM rfc.source_observations o WHERE o.raw_digest = b.digest)
          AND NOT EXISTS (SELECT FROM rfc.control_events c WHERE c.observation_digest = b.digest)
          AND NOT EXISTS (SELECT FROM rfc.draft_artifact_versions a WHERE a.digest = b.digest)
          AND NOT EXISTS (SELECT FROM rfc.draft_observations o WHERE o.digest = b.digest)
        RETURNING b.digest, b.byte_length
    ) INSERT INTO rfc.blob_deletion_queue (digest, byte_length) SELECT digest, byte_length FROM removed;
    UPDATE rfc.generations SET state = 'deleted' WHERE state = 'deleting';
END
$$;

GRANT SELECT ON rfc.draft_series, rfc.draft_revisions, rfc.draft_archive_aliases, rfc.draft_observations,
    rfc.draft_artifact_versions, rfc.draft_source_proofs, rfc.draft_rights_receipts, rfc.draft_corrections,
    rfc.draft_generations, rfc.draft_active_generation, rfc.draft_generation_series, rfc.draft_generation_revisions,
    rfc.draft_generation_artifacts, rfc.draft_relationships, rfc.draft_coverage, rfc.draft_checkpoints,
    rfc.draft_jobs, rfc.draft_outbox TO rfc_sync;
GRANT INSERT ON rfc.draft_series, rfc.draft_revisions, rfc.draft_observations,
    rfc.draft_artifact_versions, rfc.draft_source_proofs, rfc.draft_rights_receipts, rfc.draft_corrections,
    rfc.draft_generation_series, rfc.draft_generation_revisions, rfc.draft_generation_artifacts,
    rfc.draft_relationships, rfc.draft_coverage, rfc.draft_checkpoints TO rfc_sync;
GRANT EXECUTE ON FUNCTION rfc.draft_manifest_payload(bigint), rfc.draft_begin(bigint),
    rfc.draft_seal(bigint,bytea,bytea), rfc.draft_promote(bigint,bigint,boolean,bytea,bytea),
    rfc.draft_read_lock(bigint), rfc.draft_retire(bigint,integer,integer,boolean),
    rfc.draft_abandon_building(), rfc.draft_fail(bigint), rfc.draft_name_valid(text) TO rfc_sync;

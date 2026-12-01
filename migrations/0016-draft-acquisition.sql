-- Sync-owned source evidence. Live observations contain digests, never originals.
CREATE TABLE rfc.draft_acquisition_windows (
    started_us bigint PRIMARY KEY CHECK (started_us > 0),
    state jsonb NOT NULL CHECK (jsonb_typeof(state) = 'object' AND octet_length(state::text) <= 524288)
);

CREATE TABLE rfc.draft_acquisition_baselines (
    name text COLLATE "C" NOT NULL CHECK (rfc.draft_name_valid(name)),
    revision smallint NOT NULL CHECK (revision BETWEEN 0 AND 99),
    CHECK (revision = 0 OR name COLLATE "C" ~ '^draft-[a-z0-9]+(-[a-z0-9]+)*$'),
    format text NOT NULL CHECK (format IN ('txt', 'xml')),
    digest rfc.digest NOT NULL,
    PRIMARY KEY (name, revision, format)
);

CREATE TABLE rfc.draft_correction_approvals (
    name text COLLATE "C" NOT NULL CHECK (rfc.draft_name_valid(name)),
    revision smallint NOT NULL CHECK (revision BETWEEN 0 AND 99),
    CHECK (revision = 0 OR name COLLATE "C" ~ '^draft-[a-z0-9]+(-[a-z0-9]+)*$'),
    format text NOT NULL CHECK (format IN ('txt', 'xml')),
    old_digest rfc.digest NOT NULL,
    new_digest rfc.digest NOT NULL CHECK (old_digest <> new_digest),
    review_ref text NOT NULL CHECK (octet_length(review_ref) BETWEEN 1 AND 1024),
    PRIMARY KEY (name, revision, format, old_digest, new_digest)
);

CREATE TABLE rfc.draft_restrictions (
    epoch bigint PRIMARY KEY CHECK (epoch > 0),
    name text COLLATE "C" NOT NULL CHECK (rfc.draft_name_valid(name)),
    revision smallint NOT NULL CHECK (revision BETWEEN 0 AND 99),
    CHECK (revision = 0 OR name COLLATE "C" ~ '^draft-[a-z0-9]+(-[a-z0-9]+)*$'),
    reason text NOT NULL CHECK (reason = 'archive_removed'),
    review_ref text NOT NULL CHECK (octet_length(review_ref) BETWEEN 1 AND 1024),
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE (name, revision)
);

CREATE FUNCTION rfc.restrict_draft(name text, revision smallint, reference text, expected bigint)
RETURNS bigint LANGUAGE plpgsql STRICT SECURITY DEFINER SET search_path = pg_catalog, rfc, pg_temp AS $$
DECLARE current_epoch bigint;
BEGIN
    IF NOT rfc.holds_exclusive_lock(-4) THEN
        RAISE EXCEPTION 'rights fence must be held' USING ERRCODE = '55000';
    END IF;
    SELECT rights_epoch INTO STRICT current_epoch FROM rfc.policy_state WHERE singleton FOR UPDATE;
    IF current_epoch <> expected THEN
        RAISE EXCEPTION 'rights epoch conflict (current %)', current_epoch USING ERRCODE = '40001';
    END IF;
    IF EXISTS (SELECT FROM rfc.draft_restrictions r WHERE (r.name, r.revision) = ($1, $2)) THEN
        RETURN current_epoch;
    END IF;
    current_epoch := current_epoch + 1;
    INSERT INTO rfc.draft_restrictions (epoch, name, revision, reason, review_ref)
        VALUES (current_epoch, $1, $2, 'archive_removed', reference);
    UPDATE rfc.policy_state SET rights_epoch = current_epoch WHERE singleton;
    RETURN current_epoch;
END
$$;

GRANT SELECT, INSERT, UPDATE, DELETE ON rfc.draft_acquisition_windows TO rfc_sync;
GRANT SELECT, INSERT, UPDATE ON rfc.draft_acquisition_baselines TO rfc_sync;
GRANT SELECT, INSERT ON rfc.draft_correction_approvals TO rfc_sync;
GRANT SELECT ON rfc.draft_restrictions TO rfc_sync;
GRANT EXECUTE ON FUNCTION rfc.restrict_draft(text,smallint,text,bigint) TO rfc_sync;

-- This migration may run against a live schema 13 deployment. Only the
-- foreign key needs a lock on an existing corpus relation.
CREATE TABLE rfc.byte_index_control (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    read_enabled boolean NOT NULL DEFAULT false,
    write_until timestamptz NOT NULL DEFAULT '-infinity',
    max_bytes bigint NOT NULL DEFAULT 0 CHECK (max_bytes >= 0)
);
INSERT INTO rfc.byte_index_control DEFAULT VALUES;

CREATE TABLE rfc.byte_index_state (
    posting_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    txt_digest rfc.digest NOT NULL REFERENCES rfc.blobs(digest),
    format_version integer NOT NULL CHECK (format_version = 1),
    byte_length rfc.byte_offset NOT NULL,
    gram_count integer CHECK (gram_count BETWEEN 0 AND 131072),
    checksum rfc.digest,
    retry_after timestamptz,
    UNIQUE (txt_digest, format_version),
    UNIQUE (format_version, posting_id),
    CHECK ((gram_count IS NULL) = (checksum IS NULL)),
    CHECK (checksum IS NULL OR retry_after IS NULL)
);

CREATE TABLE rfc.byte_index_postings (
    posting_id bigint NOT NULL,
    format_version integer NOT NULL,
    gram integer NOT NULL CHECK (gram BETWEEN 0 AND 16777215),
    PRIMARY KEY (posting_id, gram),
    FOREIGN KEY (format_version, posting_id)
        REFERENCES rfc.byte_index_state(format_version, posting_id) ON DELETE CASCADE
);
CREATE INDEX byte_index_lookup ON rfc.byte_index_postings (format_version, gram, posting_id);

CREATE VIEW rfc.byte_index_eligible AS
SELECT g.id AS generation, m.rfc_id, d.txt_digest, d.byte_length, g.state = 'published' AS active
FROM rfc.generations g
JOIN rfc.generation_documents m ON m.generation_id = g.id
JOIN rfc.document_versions d ON d.identity = m.document_version
JOIN rfc.blobs b ON b.digest = d.txt_digest AND b.byte_length = d.byte_length
JOIN rfc.source_rights sr ON (sr.generation_id, sr.rfc_id) = (m.generation_id, m.rfc_id)
LEFT JOIN rfc.source_restrictions restrictions ON restrictions.rfc_id = m.rfc_id
WHERE g.state IN ('published', 'retained') AND d.sealed AND b.integrity_state = 'verified'
  AND sr.evidence->>'search' = 'true' AND (coalesce(restrictions.denied, 0) & 8) = 0;

CREATE FUNCTION rfc.byte_index_bytes() RETURNS bigint
LANGUAGE sql STABLE SET search_path = pg_catalog, rfc, pg_temp AS $$
    SELECT pg_total_relation_size('rfc.byte_index_state')
         + pg_total_relation_size('rfc.byte_index_postings')
$$;

-- The deployment administrator can check or retire a suspect seal. Source
-- bodies, manifest identity and rights remain separate from derived state.
CREATE FUNCTION rfc.byte_index_check(after_id bigint, batch integer)
RETURNS TABLE (id bigint, valid boolean)
LANGUAGE sql STABLE SET search_path = pg_catalog, rfc, pg_temp AS $$
    SELECT s.posting_id, p.gram_count = s.gram_count
        AND s.checksum = sha256(s.txt_digest || int4send(s.format_version)
            || int8send(s.byte_length) || int4send(s.gram_count) || p.packed)
    FROM (
        SELECT * FROM rfc.byte_index_state WHERE posting_id > after_id AND checksum IS NOT NULL
        ORDER BY posting_id LIMIT least(128, greatest(1, batch))
    ) s
    CROSS JOIN LATERAL (
        SELECT count(*) AS gram_count,
            coalesce(string_agg(int4send(gram), ''::bytea ORDER BY gram), ''::bytea) AS packed
        FROM rfc.byte_index_postings WHERE posting_id = s.posting_id
    ) p
    ORDER BY s.posting_id
$$;

CREATE FUNCTION rfc.byte_index_next()
RETURNS TABLE (generation bigint, digest bytea, length bigint)
LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog, rfc, pg_temp AS $$
    SELECT e.generation, e.txt_digest::bytea, e.byte_length::bigint
    FROM (
        SELECT DISTINCT ON (v.txt_digest) v.*
        FROM rfc.byte_index_eligible v
        CROSS JOIN rfc.byte_index_control c
        LEFT JOIN rfc.byte_index_state s ON s.txt_digest = v.txt_digest AND s.format_version = 1
        WHERE c.write_until > clock_timestamp() AND c.max_bytes > rfc.byte_index_bytes()
          AND s.checksum IS NULL AND coalesce(s.retry_after, '-infinity') <= clock_timestamp()
        ORDER BY v.txt_digest, v.active DESC, v.generation DESC, v.rfc_id
    ) e
    ORDER BY e.active DESC, e.generation DESC, e.rfc_id
    LIMIT 16
$$;

CREATE FUNCTION rfc.byte_index_begin(target bytea, length bigint, count integer)
RETURNS bigint
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, rfc, pg_temp AS $$
DECLARE id bigint;
BEGIN
    -- Serialize reservations so concurrent workers cannot each spend the
    -- same filesystem credit. Admin updates can proceed between digests.
    PERFORM 1 FROM rfc.byte_index_control WHERE singleton FOR NO KEY UPDATE NOWAIT;
    IF count NOT BETWEEN 0 AND 131072 OR NOT EXISTS (SELECT FROM rfc.byte_index_control
            WHERE write_until > clock_timestamp()
              AND max_bytes >= rfc.byte_index_bytes() + count::bigint * 256 + 1048576)
       OR NOT EXISTS (SELECT FROM rfc.byte_index_eligible e
            WHERE e.txt_digest = target AND e.byte_length = length) THEN
        RETURN NULL;
    END IF;
    INSERT INTO rfc.byte_index_state (txt_digest, format_version, byte_length)
    VALUES (target, 1, length)
    ON CONFLICT (txt_digest, format_version) DO UPDATE SET retry_after = NULL
        WHERE byte_index_state.checksum IS NULL
    RETURNING posting_id INTO id;
    -- Normally there are no rows until the transaction commits. Recover a
    -- previously abandoned unsealed attempt without touching sealed data.
    DELETE FROM rfc.byte_index_postings WHERE posting_id = id;
    RETURN id;
EXCEPTION WHEN lock_not_available THEN
    RETURN NULL;
END
$$;

CREATE FUNCTION rfc.byte_index_append(id bigint, grams integer[]) RETURNS void
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, rfc, pg_temp AS $$
BEGIN
    IF cardinality(grams) NOT BETWEEN 1 AND 4096
       OR NOT EXISTS (SELECT FROM rfc.byte_index_state
                      WHERE posting_id = id AND checksum IS NULL FOR UPDATE)
       OR (SELECT count(*) FROM rfc.byte_index_postings WHERE posting_id = id)
           + cardinality(grams) > 131072 THEN
        RAISE EXCEPTION 'invalid byte index append';
    END IF;
    INSERT INTO rfc.byte_index_postings (posting_id, format_version, gram)
        SELECT id, 1, gram FROM unnest(grams) AS u(gram);
END
$$;

CREATE FUNCTION rfc.byte_index_seal(id bigint, expected integer[]) RETURNS boolean
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, rfc, pg_temp AS $$
DECLARE state rfc.byte_index_state%ROWTYPE;
DECLARE ordered integer[];
DECLARE packed bytea;
BEGIN
    SELECT * INTO state FROM rfc.byte_index_state WHERE posting_id = id FOR UPDATE;
    IF NOT FOUND OR state.checksum IS NOT NULL OR cardinality(expected) > 131072
       OR NOT EXISTS (SELECT FROM rfc.byte_index_control
                      WHERE write_until > clock_timestamp() AND max_bytes >= rfc.byte_index_bytes())
       OR NOT EXISTS (SELECT FROM rfc.byte_index_eligible e
                      WHERE e.txt_digest = state.txt_digest AND e.byte_length = state.byte_length) THEN
        RETURN false;
    END IF;
    SELECT coalesce(array_agg(gram ORDER BY gram), '{}'),
           coalesce(string_agg(int4send(gram), ''::bytea ORDER BY gram), ''::bytea)
        INTO ordered, packed FROM rfc.byte_index_postings WHERE posting_id = id;
    IF ordered IS DISTINCT FROM expected THEN
        RAISE EXCEPTION 'byte index completion mismatch';
    END IF;
    UPDATE rfc.byte_index_state SET gram_count = cardinality(ordered),
        checksum = sha256(txt_digest || int4send(format_version) || int8send(byte_length)
                          || int4send(cardinality(ordered)) || packed)
        WHERE posting_id = id;
    RETURN true;
END
$$;

CREATE FUNCTION rfc.byte_index_defer(target bytea, length bigint, oversized boolean) RETURNS void
LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog, rfc, pg_temp AS $$
    INSERT INTO rfc.byte_index_state (txt_digest, format_version, byte_length, retry_after)
    SELECT target, 1, length, CASE WHEN oversized THEN 'infinity'::timestamptz
                                  ELSE clock_timestamp() + interval '1 hour' END
    WHERE EXISTS (SELECT FROM rfc.byte_index_eligible e
                  WHERE e.txt_digest = target AND e.byte_length = length)
      AND EXISTS (SELECT FROM rfc.byte_index_control WHERE write_until > clock_timestamp())
    ON CONFLICT (txt_digest, format_version) DO UPDATE SET retry_after = excluded.retry_after
        WHERE byte_index_state.checksum IS NULL
$$;

CREATE FUNCTION rfc.byte_index_prune() RETURNS boolean
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, rfc, pg_temp AS $$
BEGIN
    PERFORM rfc.require_coordinator();
    DELETE FROM rfc.byte_index_state WHERE posting_id = (
        SELECT s.posting_id FROM rfc.byte_index_state s
        WHERE NOT EXISTS (SELECT FROM rfc.document_versions d WHERE d.txt_digest = s.txt_digest)
          AND NOT EXISTS (SELECT FROM rfc.source_observations o WHERE o.raw_digest = s.txt_digest)
          AND NOT EXISTS (SELECT FROM rfc.control_events c WHERE c.observation_digest = s.txt_digest)
        ORDER BY s.posting_id LIMIT 1
    );
    RETURN FOUND;
END
$$;

GRANT SELECT ON rfc.byte_index_control, rfc.byte_index_state, rfc.byte_index_postings TO rfc_serve;
GRANT EXECUTE ON FUNCTION rfc.byte_index_next(), rfc.byte_index_begin(bytea,bigint,integer),
    rfc.byte_index_append(bigint,integer[]), rfc.byte_index_seal(bigint,integer[]),
    rfc.byte_index_defer(bytea,bigint,boolean), rfc.byte_index_prune() TO rfc_sync;

CREATE OR REPLACE FUNCTION rfc.mark_unreachable_blobs() RETURNS void
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, rfc, pg_temp AS $$
BEGIN
    PERFORM rfc.require_coordinator();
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
        RETURNING b.digest, b.byte_length
    ) INSERT INTO rfc.blob_deletion_queue (digest, byte_length) SELECT digest, byte_length FROM removed;
    UPDATE rfc.generations SET state = 'deleted' WHERE state = 'deleting';
END
$$;

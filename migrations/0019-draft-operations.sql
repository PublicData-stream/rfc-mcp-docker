ALTER TABLE rfc.draft_outbox
    ADD COLUMN committed_at timestamptz,
    ADD COLUMN attempts integer NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    ADD COLUMN next_attempt_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    ADD COLUMN delivered_at timestamptz,
    ADD COLUMN outcome text,
    ADD CHECK ((delivered_at IS NULL AND outcome IS NULL)
            OR (delivered_at IS NOT NULL AND outcome IS NOT NULL
                AND outcome IN ('observed', 'superseded') AND attempts > 0));

-- Historical journal entries have no publication timestamp.
ALTER TABLE rfc.draft_outbox ALTER COLUMN committed_at SET DEFAULT clock_timestamp();

CREATE INDEX draft_outbox_pending ON rfc.draft_outbox (next_attempt_at, publication_sequence)
    WHERE delivered_at IS NULL;

GRANT UPDATE (attempts, next_attempt_at, delivered_at, outcome)
    ON rfc.draft_outbox TO rfc_sync;

CREATE FUNCTION rfc.observe_draft_publication(seq bigint, generation bigint, identity bytea, verb text)
RETURNS text LANGUAGE sql STABLE SECURITY DEFINER
SET search_path = pg_catalog, rfc, pg_temp AS $$
    SELECT coalesce((
        SELECT CASE
            WHEN a.publication_sequence > event.publication_sequence THEN 'superseded'
            WHEN a.publication_sequence = event.publication_sequence
                AND a.generation_id = event.generation_id THEN 'observed'
            ELSE 'conflict'
        END
        FROM rfc.draft_outbox event CROSS JOIN rfc.draft_active_generation a
        WHERE event.publication_sequence = seq AND event.generation_id = generation
            AND event.event_identity = identity AND event.action = verb
    ), 'conflict')
$$;
GRANT EXECUTE ON FUNCTION rfc.observe_draft_publication(bigint,bigint,bytea,text) TO rfc_serve;

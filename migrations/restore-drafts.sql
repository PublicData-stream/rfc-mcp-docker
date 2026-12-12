\set ON_ERROR_STOP on
BEGIN;
SELECT pg_catalog.pg_advisory_xact_lock(-2::bigint);
\ir 0015-draft-lock-grant.inc
SELECT EXISTS (SELECT FROM rfc.schema_migrations WHERE version=22) AS restore_v22
\gset
\if :restore_v22
REVOKE EXECUTE ON FUNCTION pg_catalog.pg_advisory_xact_lock_shared(bigint) FROM rfc_serve;
\endif

-- The sequence belongs to the RFC table but allocates IDs for both corpora.
-- Keep a higher existing watermark, including IDs consumed by rolled-back work.
WITH catalog AS (
    SELECT greatest((SELECT max(id) FROM rfc.generations),
                    (SELECT max(id) FROM rfc.draft_generations), 0) AS highest
), allocator AS (SELECT last_value, is_called FROM rfc.generations_id_seq)
SELECT setval('rfc.generations_id_seq', highest, true)
FROM catalog, allocator
WHERE highest > last_value OR (highest = last_value AND NOT is_called);
COMMIT;

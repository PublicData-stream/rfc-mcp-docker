\set ON_ERROR_STOP on
BEGIN;
SELECT pg_catalog.pg_advisory_xact_lock(-2::bigint);
SET LOCAL ROLE rfc_owner;
SET LOCAL search_path = pg_catalog, rfc;
ALTER DEFAULT PRIVILEGES REVOKE EXECUTE ON FUNCTIONS FROM PUBLIC;
ALTER DEFAULT PRIVILEGES REVOKE USAGE ON TYPES FROM PUBLIC;
CREATE SCHEMA IF NOT EXISTS rfc AUTHORIZATION rfc_owner;
CREATE TABLE IF NOT EXISTS rfc.schema_migrations (
    version integer PRIMARY KEY CHECK (version > 0),
    applied_at timestamptz NOT NULL DEFAULT now()
);
\if :{?online_byte_index}
DO $$
BEGIN
    IF ARRAY(SELECT version FROM rfc.schema_migrations ORDER BY version)
            <> ARRAY(SELECT generate_series(1, 13)) THEN
        RAISE EXCEPTION 'online byte index migration requires schema 13';
    END IF;
END
$$;
\endif
\if :{?upgrade_from}
SELECT encode(sha256(convert_to(coalesce(
    string_agg(encode(digest, 'hex') || ':' || byte_length, ',' ORDER BY digest), ''), 'UTF8')), 'hex')
    AS upgrade_blob_inventory
FROM rfc.blobs
\gset
SELECT ARRAY(SELECT version FROM rfc.schema_migrations ORDER BY version) =
       ARRAY(SELECT generate_series(1, :upgrade_from)) AS source_matches
\gset
\if :source_matches
\else
DO $$ BEGIN RAISE EXCEPTION 'source migration history changed before upgrade'; END $$;
\endif
SELECT :upgrade_from >= 15 AS verify_draft_inventory
\gset
\if :verify_draft_inventory
\ir upgrade-draft-inventory.inc
\set saved_draft_inventory :draft_inventory
\endif
SELECT :upgrade_from >= 18 AS verify_draft_rights
\gset
\if :verify_draft_rights
\ir upgrade-draft-rights.inc
\set saved_draft_rights_inventory :draft_rights_inventory
\endif
\endif
SELECT NOT EXISTS (SELECT FROM rfc.schema_migrations WHERE version = 1) AS apply_v1
\gset
\if :apply_v1
\ir 0001-storage.sql
INSERT INTO rfc.schema_migrations (version) VALUES (1);
\endif
SELECT NOT EXISTS (SELECT FROM rfc.schema_migrations WHERE version = 2) AS apply_v2
\gset
\if :apply_v2
\ir 0002-ingestion.sql
INSERT INTO rfc.schema_migrations (version) VALUES (2);
\endif
SELECT NOT EXISTS (SELECT FROM rfc.schema_migrations WHERE version = 3) AS apply_v3
\gset
\if :apply_v3
\ir 0003-publication.sql
INSERT INTO rfc.schema_migrations (version) VALUES (3);
\endif
SELECT NOT EXISTS (SELECT FROM rfc.schema_migrations WHERE version = 4) AS apply_v4
\gset
\if :apply_v4
\ir 0004-search.sql
INSERT INTO rfc.schema_migrations (version) VALUES (4);
\endif
SELECT NOT EXISTS (SELECT FROM rfc.schema_migrations WHERE version = 5) AS apply_v5
\gset
\if :apply_v5
\ir 0005-reviewed-pagination.sql
INSERT INTO rfc.schema_migrations (version) VALUES (5);
\endif
SELECT NOT EXISTS (SELECT FROM rfc.schema_migrations WHERE version = 6) AS apply_v6
\gset
\if :apply_v6
\ir 0006-control.sql
INSERT INTO rfc.schema_migrations (version) VALUES (6);
\endif
SELECT NOT EXISTS (SELECT FROM rfc.schema_migrations WHERE version = 7) AS apply_v7
\gset
\if :apply_v7
\ir 0007-rsync-provenance.sql
INSERT INTO rfc.schema_migrations (version) VALUES (7);
\endif
SELECT NOT EXISTS (SELECT FROM rfc.schema_migrations WHERE version = 8) AS apply_v8
\gset
\if :apply_v8
\ir 0008-txt-comparison.sql
INSERT INTO rfc.schema_migrations (version) VALUES (8);
\endif
SELECT NOT EXISTS (SELECT FROM rfc.schema_migrations WHERE version = 9) AS apply_v9
\gset
\if :apply_v9
\ir 0009-ingestion-checkpoints.sql
INSERT INTO rfc.schema_migrations (version) VALUES (9);
\endif
SELECT NOT EXISTS (SELECT FROM rfc.schema_migrations WHERE version = 10) AS apply_v10
\gset
\if :apply_v10
\ir 0010-https-processing.sql
INSERT INTO rfc.schema_migrations (version) VALUES (10);
\endif
SELECT NOT EXISTS (SELECT FROM rfc.schema_migrations WHERE version = 11) AS apply_v11
\gset
\if :apply_v11
\ir 0011-https-publication.sql
INSERT INTO rfc.schema_migrations (version) VALUES (11);
\endif
SELECT NOT EXISTS (SELECT FROM rfc.schema_migrations WHERE version = 12) AS apply_v12
\gset
\if :apply_v12
\ir 0012-source-policy.sql
INSERT INTO rfc.schema_migrations (version) VALUES (12);
\endif
SELECT NOT EXISTS (SELECT FROM rfc.schema_migrations WHERE version = 13) AS apply_v13
\gset
\if :apply_v13
\ir 0013-redistribution.sql
INSERT INTO rfc.schema_migrations (version) VALUES (13);
\endif
SELECT NOT EXISTS (SELECT FROM rfc.schema_migrations WHERE version = 14) AS apply_v14
\gset
\if :apply_v14
\ir 0014-byte-trigrams.sql
INSERT INTO rfc.schema_migrations (version) VALUES (14);
\endif
\set skip_drafts false
\if :{?online_byte_index}
-- This entry point remains the historical schema 13 to 14 online path.
\set skip_drafts true
\endif
SELECT NOT EXISTS (SELECT FROM rfc.schema_migrations WHERE version = 15) AND NOT :skip_drafts AS apply_v15
\gset
\if :apply_v15
RESET ROLE;
\ir 0015-draft-lock-grant.inc
SET LOCAL ROLE rfc_owner;
\ir 0015-internet-drafts.sql
INSERT INTO rfc.schema_migrations (version) VALUES (15);
\endif
SELECT NOT EXISTS (SELECT FROM rfc.schema_migrations WHERE version = 16) AND NOT :skip_drafts AS apply_v16
\gset
\if :apply_v16
\ir 0016-draft-acquisition.sql
INSERT INTO rfc.schema_migrations (version) VALUES (16);
\endif
SELECT NOT EXISTS (SELECT FROM rfc.schema_migrations WHERE version = 17) AND NOT :skip_drafts AS apply_v17
\gset
\if :apply_v17
\ir 0017-draft-rights.sql
INSERT INTO rfc.schema_migrations (version) VALUES (17);
\endif
SELECT NOT EXISTS (SELECT FROM rfc.schema_migrations WHERE version = 18) AND NOT :skip_drafts AS apply_v18
\gset
\if :apply_v18
\ir 0018-draft-research.sql
INSERT INTO rfc.schema_migrations (version) VALUES (18);
\endif
SELECT NOT EXISTS (SELECT FROM rfc.schema_migrations WHERE version = 19) AND NOT :skip_drafts AS apply_v19
\gset
\if :apply_v19
\ir 0019-draft-operations.sql
INSERT INTO rfc.schema_migrations (version) VALUES (19);
\endif
SELECT NOT EXISTS (SELECT FROM rfc.schema_migrations WHERE version = 20) AND NOT :skip_drafts AS apply_v20
\gset
\if :apply_v20
\ir 0020-draft-archive.sql
INSERT INTO rfc.schema_migrations (version) VALUES (20);
\endif
SELECT NOT EXISTS (SELECT FROM rfc.schema_migrations WHERE version = 21) AND NOT :skip_drafts AS apply_v21
\gset
\if :apply_v21
\ir 0021-serving-mode.sql
INSERT INTO rfc.schema_migrations (version) VALUES (21);
\endif
SELECT NOT EXISTS (SELECT FROM rfc.schema_migrations WHERE version = 22) AND NOT :skip_drafts AS apply_v22
\gset
\if :apply_v22
RESET ROLE;
\ir 0022-serving-role.inc
SET LOCAL ROLE rfc_owner;
\ir 0022-restrictions.inc
\ir 0022-serving-mode.sql
\ir 0022-private-rfc.inc
INSERT INTO rfc.schema_migrations (version) VALUES (22);
\endif
SELECT NOT EXISTS (SELECT FROM rfc.schema_migrations WHERE version = 23) AND NOT :skip_drafts AS apply_v23
\gset
\if :apply_v23
\ir 0023-private-drafts.sql
INSERT INTO rfc.schema_migrations (version) VALUES (23);
\endif
SELECT EXISTS (SELECT FROM rfc.schema_migrations WHERE version = 23) AND NOT :skip_drafts AS schema23_grants
\gset
\if :schema23_grants
\ir 0023-sync-job-grant.inc
\endif
\if :{?upgrade_from}
SELECT ARRAY(SELECT version FROM rfc.schema_migrations ORDER BY version) =
       ARRAY(SELECT generate_series(1, :upgrade_to))
   AND (SELECT concat(generation_id, '|', publication_sequence)
        FROM rfc.active_generation) IS NOT DISTINCT FROM :'upgrade_pointer'
   AND (SELECT coalesce(string_agg(id::text, ',' ORDER BY id), '')
        FROM rfc.generations WHERE state IN ('published','retained')) = :'upgrade_readable'
   AND (SELECT encode(sha256(convert_to(coalesce(
            string_agg(encode(digest, 'hex') || ':' || byte_length, ',' ORDER BY digest), ''), 'UTF8')), 'hex')
        FROM rfc.blobs) = :'upgrade_blob_inventory'
   AS target_matches
\gset
\if :target_matches
\else
DO $$ BEGIN RAISE EXCEPTION 'upgrade changed the expected history, publication, or blob inventory'; END $$;
\endif
\if :verify_draft_inventory
\ir upgrade-draft-inventory.inc
SELECT :'saved_draft_inventory' = :'draft_inventory' AS draft_inventory_matches
\gset
\if :draft_inventory_matches
\else
DO $$ BEGIN RAISE EXCEPTION 'upgrade changed the Draft generation, journal, or checkpoint inventory'; END $$;
\endif
\endif
\if :verify_draft_rights
\ir upgrade-draft-rights.inc
SELECT :'saved_draft_rights_inventory' = :'draft_rights_inventory' AS draft_rights_match
\gset
\if :draft_rights_match
\else
DO $$ BEGIN RAISE EXCEPTION 'upgrade changed the rights or acquisition inventory'; END $$;
\endif
\endif
\endif
COMMIT;

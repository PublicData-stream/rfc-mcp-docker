-- Reapply as database administrator after a schema-15 logical restore.
GRANT EXECUTE ON FUNCTION pg_catalog.pg_advisory_xact_lock_shared(bigint) TO rfc_owner;

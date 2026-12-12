-- Run as the maintenance identity before transferring control to rfc_owner.
DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_catalog.pg_roles WHERE rolname='rfc_serve_private') THEN
        CREATE ROLE rfc_serve_private LOGIN NOINHERIT;
    END IF;
END
$$;
ALTER ROLE rfc_serve_private IN DATABASE rfc SET default_transaction_read_only = on;
ALTER ROLE rfc_serve_private IN DATABASE rfc SET search_path = pg_catalog, rfc;
ALTER ROLE rfc_serve_private IN DATABASE rfc SET temp_file_limit = '32MB';
GRANT CONNECT ON DATABASE rfc TO rfc_serve_private;
REVOKE EXECUTE ON FUNCTION pg_catalog.pg_advisory_xact_lock_shared(bigint) FROM rfc_serve;

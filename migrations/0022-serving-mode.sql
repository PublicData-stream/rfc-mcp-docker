-- The historical Public pointers and outboxes retain their keys and identities.
-- Private publication has no dependency on the existence of a Public snapshot.
CREATE TABLE rfc.private_publication_lanes (
    corpus text PRIMARY KEY CHECK (corpus IN ('rfc', 'internet_draft')),
    generation_id bigint CHECK (generation_id > 0),
    publication_sequence bigint NOT NULL DEFAULT 0 CHECK (publication_sequence >= 0),
    enabled boolean NOT NULL DEFAULT false,
    CHECK ((generation_id IS NULL) = (publication_sequence = 0))
);
INSERT INTO rfc.private_publication_lanes(corpus) VALUES ('rfc'), ('internet_draft');
GRANT SELECT ON rfc.private_publication_lanes TO rfc_sync;

CREATE SCHEMA rfc_public_read AUTHORIZATION rfc_owner;
CREATE SCHEMA rfc_private_read AUTHORIZATION rfc_owner;
GRANT USAGE ON SCHEMA rfc_public_read TO rfc_serve;
GRANT USAGE ON SCHEMA rfc_private_read TO rfc_serve_private;
GRANT USAGE ON SCHEMA rfc TO rfc_serve_private;
GRANT USAGE ON TYPE rfc.digest, rfc.rfc_number, rfc.byte_offset, rfc.coverage_state
    TO rfc_serve_private;

-- Identifiers in the two read interfaces are identical. Predicates are baked
-- into their definitions at migration time and there is no session mode GUC.
DO $$
DECLARE projection text;
DECLARE serving_mode text;
DECLARE relation text;
DECLARE reader text;
BEGIN
    FOR serving_mode, projection, reader IN
        SELECT * FROM (VALUES ('public', 'rfc_public_read', 'rfc_serve'),
                              ('private', 'rfc_private_read', 'rfc_serve_private')) AS modes
    LOOP
        EXECUTE format(
            'CREATE VIEW %I.generations WITH (security_barrier=true) AS
             SELECT * FROM rfc.generations WHERE serving_mode=%L
             AND state IN (''published'', ''retained'')',
            projection, serving_mode);
        FOREACH relation IN ARRAY ARRAY[
            'generation_documents', 'generation_ingestion', 'generation_audit',
            'generation_source_evidence', 'generation_policy', 'source_rights',
            'rfc_relations', 'edge_evidence', 'relation_coverage'
        ] LOOP
            EXECUTE format(
                'CREATE VIEW %I.%I WITH (security_barrier=true) AS
                 SELECT member.* FROM rfc.%I member
                 JOIN %I.generations generation ON generation.id=member.generation_id',
                projection, relation, relation, projection);
        END LOOP;

        EXECUTE format(
            'CREATE VIEW %I.document_versions WITH (security_barrier=true) AS
             SELECT document.* FROM rfc.document_versions document WHERE EXISTS (
                 SELECT FROM %I.generation_documents member WHERE member.document_version=document.identity)',
            projection, projection);
        FOREACH relation IN ARRAY ARRAY['sections', 'document_lexemes'] LOOP
            EXECUTE format(
                'CREATE VIEW %I.%I WITH (security_barrier=true) AS
                 SELECT part.* FROM rfc.%I part WHERE EXISTS (
                     SELECT FROM %I.document_versions document WHERE document.identity=part.document_version)',
                projection, relation, relation, projection);
        END LOOP;

        EXECUTE format(
            'CREATE VIEW %I.source_observations WITH (security_barrier=true) AS
             SELECT o.identity,o.source_url,o.verification_method FROM rfc.source_observations o
             WHERE EXISTS (SELECT FROM %I.generation_documents m WHERE m.txt_observation=o.identity)',
            projection, projection);
        EXECUTE format(
            'CREATE VIEW %I.blobs WITH (security_barrier=true) AS
             SELECT b.digest,b.byte_length,b.integrity_state FROM rfc.blobs b
             WHERE EXISTS (SELECT FROM %I.document_versions d WHERE d.txt_digest=b.digest)',
            projection, projection);
        EXECUTE format(
            'CREATE VIEW %I.policy_receipts WITH (security_barrier=true) AS
             SELECT p.identity,p.receipt FROM rfc.policy_receipts p
             WHERE EXISTS (SELECT FROM %I.document_versions d WHERE d.policy_receipt=p.identity)',
            projection, projection);
        EXECUTE format(
            'CREATE VIEW %I.byte_index_control WITH (security_barrier=true) AS
             SELECT singleton,read_enabled FROM rfc.byte_index_control',
            projection);
        EXECUTE format(
            'CREATE VIEW %I.byte_index_state WITH (security_barrier=true) AS
             SELECT s.* FROM rfc.byte_index_state s JOIN %I.blobs b ON b.digest=s.txt_digest',
            projection, projection);
        EXECUTE format(
            'CREATE VIEW %I.byte_index_postings WITH (security_barrier=true) AS
             SELECT p.* FROM rfc.byte_index_postings p JOIN %I.byte_index_state s
               USING (format_version,posting_id)',
            projection, projection);

        EXECUTE format('GRANT SELECT ON ALL TABLES IN SCHEMA %I TO %I', projection, reader);
    END LOOP;
END
$$;

CREATE VIEW rfc_public_read.active_generation WITH (security_barrier=true) AS
    SELECT singleton,a.generation_id,a.publication_sequence FROM rfc.active_generation a
    WHERE a.generation_id IS NULL OR EXISTS (
        SELECT FROM rfc_public_read.generations g WHERE g.id=a.generation_id);
CREATE VIEW rfc_public_read.policy_state WITH (security_barrier=true) AS
    SELECT singleton,rights_epoch FROM rfc.policy_state;
CREATE VIEW rfc_public_read.source_restrictions WITH (security_barrier=true) AS
    SELECT r.rfc_id,r.denied FROM rfc.source_restrictions r WHERE EXISTS (
        SELECT FROM rfc_public_read.generation_documents m WHERE m.rfc_id=r.rfc_id);

CREATE VIEW rfc_private_read.active_generation WITH (security_barrier=true) AS
    SELECT true AS singleton,p.generation_id,p.publication_sequence
    FROM rfc.private_publication_lanes p
    WHERE p.corpus='rfc' AND p.enabled;
CREATE VIEW rfc_private_read.policy_state WITH (security_barrier=true) AS
    SELECT true AS singleton,safety_epoch AS rights_epoch FROM rfc.private_safety_state;
CREATE VIEW rfc_private_read.source_restrictions WITH (security_barrier=true) AS
    SELECT r.upstream_id::integer AS rfc_id,bit_or(r.denied) AS denied
    FROM rfc.effective_restriction_domains r
    WHERE r.corpus='rfc' AND r.domain<>'license'
      AND EXISTS (SELECT FROM rfc_private_read.generation_documents m WHERE m.rfc_id::text=r.upstream_id)
    GROUP BY r.upstream_id;

CREATE VIEW rfc_public_read.draft_public_generations WITH (security_barrier=true) AS
    SELECT p.* FROM rfc.draft_public_generations p JOIN rfc.draft_generations g ON g.id=p.id
    WHERE g.serving_mode='public';
CREATE VIEW rfc_public_read.draft_public_revisions WITH (security_barrier=true) AS
    SELECT r.* FROM rfc.draft_public_revisions r JOIN rfc_public_read.draft_public_generations g
      ON g.id=r.generation_id;
CREATE VIEW rfc_public_read.draft_public_artifacts WITH (security_barrier=true) AS
    SELECT a.* FROM rfc.draft_public_artifacts a JOIN rfc_public_read.draft_public_generations g
      ON g.id=a.generation_id;

-- The existing Draft views call this function. Scope direct calls from the
-- Public login to members of its readable generations as well.
CREATE OR REPLACE FUNCTION rfc.draft_denied(series text, rev smallint) RETURNS integer
LANGUAGE sql STABLE STRICT SECURITY DEFINER SET search_path=pg_catalog,rfc,pg_temp AS $$
    SELECT CASE
        WHEN session_user='rfc_serve' AND NOT EXISTS (
            SELECT FROM rfc.draft_generation_revisions r
            JOIN rfc.draft_generations g ON g.id=r.generation_id
            WHERE (r.name,r.revision)=(series,rev) AND g.serving_mode='public'
              AND g.state IN ('published','retained') AND g.manifest_format IN (8,9)
        ) THEN 0
        WHEN EXISTS (SELECT FROM rfc.draft_restrictions r WHERE (r.name,r.revision)=(series,rev)) THEN 127
        ELSE coalesce((SELECT bit_or(r.denied) FROM rfc.draft_policy_restrictions r
                       WHERE (r.name,r.revision)=(series,rev)),0)
    END
$$;

CREATE OR REPLACE FUNCTION rfc.draft_read_lock(target bigint) RETURNS boolean
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,rfc,pg_temp AS $$
BEGIN
    IF NOT EXISTS (SELECT FROM rfc.draft_generations g
        WHERE g.id=target AND g.state IN ('published','retained')
          AND (session_user<>'rfc_serve' OR g.serving_mode='public')) THEN
        RETURN false;
    END IF;
    PERFORM pg_catalog.pg_advisory_xact_lock_shared(target);
    RETURN EXISTS (SELECT FROM rfc.draft_generations g
        WHERE g.id=target AND g.state IN ('published','retained')
          AND (session_user<>'rfc_serve' OR g.serving_mode='public'));
END
$$;

GRANT SELECT ON rfc_public_read.active_generation,rfc_public_read.policy_state,
    rfc_public_read.source_restrictions,rfc_public_read.draft_public_generations,
    rfc_public_read.draft_public_revisions,rfc_public_read.draft_public_artifacts TO rfc_serve;
GRANT SELECT ON rfc_private_read.active_generation,rfc_private_read.policy_state,
    rfc_private_read.source_restrictions TO rfc_serve_private;

REVOKE SELECT ON ALL TABLES IN SCHEMA rfc FROM rfc_serve;
REVOKE SELECT (singleton,rights_epoch) ON rfc.policy_state FROM rfc_serve;
REVOKE SELECT (rfc_id,epoch,ceiling,denied) ON rfc.policy_restrictions FROM rfc_serve;
GRANT SELECT ON rfc.schema_migrations TO rfc_serve,rfc_serve_private;

CREATE FUNCTION rfc_public_read.lock_generation(target bigint) RETURNS boolean
LANGUAGE plpgsql STRICT SECURITY DEFINER SET search_path=pg_catalog,rfc_public_read,pg_temp AS $$
BEGIN
    IF NOT EXISTS (SELECT FROM rfc_public_read.generations WHERE id=target) THEN
        RETURN false;
    END IF;
    PERFORM pg_catalog.pg_advisory_xact_lock_shared(target);
    RETURN EXISTS (SELECT FROM rfc_public_read.generations WHERE id=target);
END
$$;

CREATE FUNCTION rfc_private_read.lock_generation(target bigint) RETURNS boolean
LANGUAGE plpgsql STRICT SECURITY DEFINER SET search_path=pg_catalog,rfc_private_read,pg_temp AS $$
BEGIN
    IF NOT EXISTS (SELECT FROM rfc_private_read.generations WHERE id=target) THEN
        RETURN false;
    END IF;
    PERFORM pg_catalog.pg_advisory_xact_lock_shared(target);
    RETURN EXISTS (SELECT FROM rfc_private_read.generations WHERE id=target);
END
$$;

CREATE FUNCTION rfc_public_read.lock_policy() RETURNS void
LANGUAGE sql VOLATILE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
    SELECT pg_catalog.pg_advisory_xact_lock_shared(-4::bigint)
$$;
CREATE FUNCTION rfc_private_read.lock_policy() RETURNS void
LANGUAGE sql VOLATILE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
    SELECT pg_catalog.pg_advisory_xact_lock_shared(-4::bigint)
$$;

GRANT EXECUTE ON FUNCTION rfc_public_read.lock_generation(bigint),rfc_public_read.lock_policy() TO rfc_serve;
GRANT EXECUTE ON FUNCTION rfc_private_read.lock_generation(bigint),rfc_private_read.lock_policy() TO rfc_serve_private;

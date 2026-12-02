-- Reviewed lifecycle and link facts are independent of artifact retention.
ALTER TABLE rfc.draft_generations DROP CONSTRAINT draft_generations_manifest_format_check;
ALTER TABLE rfc.draft_generations ADD CHECK (manifest_format IN (6, 7, 8));

CREATE TABLE rfc.draft_metadata_approvals (
    identity rfc.digest PRIMARY KEY,
    name text COLLATE "C" NOT NULL,
    revision smallint NOT NULL,
    facts jsonb NOT NULL CHECK (jsonb_typeof(facts) = 'object' AND octet_length(facts::text) <= 32768),
    review_ref text NOT NULL CHECK (octet_length(btrim(review_ref)) BETWEEN 1 AND 1024),
    UNIQUE (identity, name, revision)
);
CREATE INDEX draft_metadata_approval_revision ON rfc.draft_metadata_approvals (name, revision);

CREATE TABLE rfc.draft_metadata_members (
    generation_id bigint NOT NULL,
    name text COLLATE "C" NOT NULL,
    revision smallint NOT NULL,
    approval rfc.digest NOT NULL,
    PRIMARY KEY (generation_id,name,revision),
    FOREIGN KEY (generation_id,name,revision) REFERENCES rfc.draft_generation_revisions ON DELETE CASCADE,
    FOREIGN KEY (approval,name,revision) REFERENCES rfc.draft_metadata_approvals (identity,name,revision)
);
CREATE TRIGGER draft_metadata_member_building BEFORE INSERT ON rfc.draft_metadata_members
    FOR EACH ROW EXECUTE FUNCTION rfc.draft_generation_insert_guard();

ALTER FUNCTION rfc.draft_manifest_payload(bigint) RENAME TO draft_manifest_payload_v7;
CREATE FUNCTION rfc.draft_manifest_payload(target bigint) RETURNS jsonb
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog, rfc, pg_temp SET bytea_output = 'hex' AS $$
    SELECT CASE WHEN members IS NULL THEN prior
           ELSE jsonb_set(prior, '{0}', '8') || jsonb_build_array(members) END
    FROM (SELECT rfc.draft_manifest_payload_v7(target) AS prior) previous
    CROSS JOIN LATERAL (
        SELECT jsonb_agg(to_jsonb(a) ORDER BY m.name,m.revision) AS members
        FROM rfc.draft_metadata_members m JOIN rfc.draft_metadata_approvals a ON a.identity=m.approval
        WHERE m.generation_id=target
    ) approved
$$;
REVOKE EXECUTE ON FUNCTION rfc.draft_manifest_payload_v7(bigint) FROM rfc_sync;

CREATE VIEW rfc.draft_public_generations WITH (security_barrier=true) AS
SELECT g.id,g.last_publication_sequence,a.publication_sequence AS active_sequence
FROM rfc.draft_generations g LEFT JOIN rfc.draft_active_generation a ON a.generation_id=g.id
WHERE g.manifest_format=8 AND g.state IN ('published','retained');

CREATE VIEW rfc.draft_public_revisions WITH (security_barrier=true) AS
SELECT m.generation_id,m.name,m.revision,
       a.facts || jsonb_build_object(
          'latest_known', a.facts->>'tracker_revision' = lpad(m.revision::text,2,'0')
             AND NOT EXISTS (SELECT FROM rfc.draft_generation_revisions newer
                 WHERE newer.generation_id=m.generation_id AND newer.name=m.name AND newer.revision>m.revision),
          'relationships', coalesce((
               SELECT jsonb_agg(edge ORDER BY ordinal)
               FROM jsonb_array_elements(a.facts->'relationships') WITH ORDINALITY AS links(edge,ordinal)
               WHERE NOT EXISTS (
                   SELECT FROM rfc.draft_policy_restrictions d
                   WHERE d.name=edge->>'target_series' AND (d.denied & 64)<>0
               ) AND NOT EXISTS (
                   SELECT FROM rfc.draft_restrictions d WHERE d.name=edge->>'target_series'
               )
           ),'[]'::jsonb),
          'relationship_coverage', 'partial'
       ) AS facts
FROM rfc.draft_metadata_members m
JOIN rfc.draft_metadata_approvals a ON a.identity=m.approval
JOIN rfc.draft_public_generations g ON g.id=m.generation_id
WHERE (rfc.draft_denied(m.name,m.revision) & 64)=0;

CREATE VIEW rfc.draft_public_artifacts WITH (security_barrier=true) AS
SELECT m.generation_id,m.name,m.revision,m.format,p.decision,p.identity AS approval,
       a.digest,a.byte_length,rfc.draft_denied(m.name,m.revision) AS denied,m.indexes,m.operations
FROM rfc.draft_policy_members m
JOIN rfc.draft_public_revisions r USING (generation_id,name,revision)
JOIN rfc.draft_generation_artifacts a_member USING (generation_id,name,revision,format)
JOIN rfc.draft_artifact_versions a ON a.identity=a_member.artifact
JOIN rfc.draft_policy_approvals p ON p.identity=m.approval
JOIN rfc.blobs b ON b.digest=a.digest
WHERE m.format='txt' AND b.integrity_state='verified'
  AND (m.operations & 16)<>0 AND (rfc.draft_denied(m.name,m.revision) & 16)=0;

GRANT SELECT, INSERT ON rfc.draft_metadata_approvals,rfc.draft_metadata_members TO rfc_sync;
GRANT EXECUTE ON FUNCTION rfc.draft_manifest_payload(bigint) TO rfc_sync;
GRANT SELECT ON rfc.draft_public_generations,rfc.draft_public_revisions,rfc.draft_public_artifacts TO rfc_serve;
GRANT EXECUTE ON FUNCTION rfc.draft_read_lock(bigint) TO rfc_serve;
-- View expressions invoke functions with caller privileges. The wrapper keeps the ledger private.
ALTER FUNCTION rfc.draft_denied(text,smallint) SECURITY DEFINER;
GRANT EXECUTE ON FUNCTION rfc.draft_denied(text,smallint) TO rfc_serve;

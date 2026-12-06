-- Register the existing generations as Public. The legacy writer and reader
-- paths are still public-only, so prevent private membership from entering
-- these tables until the mode-specific projections and publication paths exist.
ALTER TABLE rfc.generations ADD COLUMN serving_mode text NOT NULL DEFAULT 'public'
    CONSTRAINT rfc_generation_public_only CHECK (serving_mode = 'public');
ALTER TABLE rfc.draft_generations ADD COLUMN serving_mode text NOT NULL DEFAULT 'public'
    CONSTRAINT draft_generation_public_only CHECK (serving_mode = 'public');

-- Preserve the original restriction records verbatim. This projection is
-- deliberately private to the writer: Public Serve continues to use the
-- existing restriction views and rights epoch. The domain is independent of
-- the denied operation mask; ambiguous historical evidence stays effective.
CREATE VIEW rfc.restriction_domains WITH (security_barrier=true) AS
SELECT epoch, 'rfc'::text AS corpus, rfc_id::text AS upstream_id, denied,
    reason, CASE reason
        WHEN 'rights_revoked' THEN 'license'
        WHEN 'unresolved_rights' THEN 'license'
        WHEN 'legal_obligation_changed' THEN 'license'
        WHEN 'legal_takedown' THEN 'safety'
        ELSE 'unclassified' END AS domain
FROM rfc.policy_restrictions
UNION ALL
SELECT epoch, 'internet_draft', name || '-' || lpad(revision::text,2,'0'), denied,
    reason, CASE reason
        WHEN 'rights_revoked' THEN 'license'
        WHEN 'legal_takedown' THEN 'safety'
        ELSE 'unclassified' END
FROM rfc.draft_policy_restrictions
UNION ALL
SELECT epoch, 'internet_draft', name || '-' || lpad(revision::text,2,'0'), 127,
    reason, 'safety'
FROM rfc.draft_restrictions;

-- The last effective restriction epoch is monotonic without introducing a
-- second mutable counter that could diverge during ledger replay. Rights-only
-- additions never change this value. An explicit domain-clarification ledger
-- will require its own audited epoch transition when introduced.
CREATE VIEW rfc.private_safety_state WITH (security_barrier=true) AS
SELECT coalesce(max(epoch) FILTER (WHERE domain <> 'license'), 0) AS safety_epoch
FROM rfc.restriction_domains;

GRANT SELECT ON rfc.restriction_domains, rfc.private_safety_state TO rfc_sync;

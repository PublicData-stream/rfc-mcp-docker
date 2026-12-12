-- Keep the original restriction epoch and operation mask immutable. The
-- clarification sequence is separate so Public cursors survive clarification.
CREATE TABLE rfc.restriction_clarifications (
    sequence bigint PRIMARY KEY CHECK (sequence > 0),
    restriction_epoch bigint NOT NULL CHECK (restriction_epoch > 0),
    at_rights_epoch bigint NOT NULL CHECK (at_rights_epoch >= restriction_epoch),
    evidence rfc.digest NOT NULL,
    domain text NOT NULL CHECK (domain IN ('license','safety','unclassified')),
    operator text NOT NULL,
    reviewer text NOT NULL CHECK (octet_length(btrim(reviewer)) BETWEEN 1 AND 256),
    review_ref text NOT NULL CHECK (octet_length(btrim(review_ref)) BETWEEN 1 AND 1024),
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX restriction_clarifications_history
    ON rfc.restriction_clarifications(restriction_epoch, sequence DESC);

CREATE VIEW rfc.original_restriction_evidence WITH (security_barrier=true) AS
SELECT d.*, sha256(convert_to(jsonb_build_array(
    'restriction-evidence-v1', d.epoch, d.corpus, d.upstream_id, d.denied,
    d.reason, details.ref, details.ceiling)::text,'UTF8')) AS evidence
FROM rfc.restriction_domains d
JOIN (
    SELECT epoch,'rfc' AS corpus,review_ref AS ref,ceiling FROM rfc.policy_restrictions
    UNION ALL SELECT epoch,'internet_draft',review_ref,NULL FROM rfc.draft_policy_restrictions
    UNION ALL SELECT epoch,'internet_draft',review_ref,NULL FROM rfc.draft_restrictions
) details USING (epoch,corpus);

CREATE VIEW rfc.effective_restriction_domains WITH (security_barrier=true) AS
SELECT r.epoch,r.corpus,r.upstream_id,r.denied,r.reason,
    coalesce(latest.domain,r.domain) AS domain
FROM rfc.original_restriction_evidence r
LEFT JOIN LATERAL (
    SELECT c.domain FROM rfc.restriction_clarifications c
    WHERE c.restriction_epoch=r.epoch AND c.evidence=r.evidence
    ORDER BY c.sequence DESC LIMIT 1
) latest ON true;

CREATE OR REPLACE VIEW rfc.private_safety_state WITH (security_barrier=true) AS
SELECT coalesce(max(epoch) FILTER (WHERE domain<>'license'),0)
    + (SELECT coalesce(max(sequence),0) FROM rfc.restriction_clarifications) AS safety_epoch
FROM rfc.restriction_domains;

CREATE FUNCTION rfc.record_restriction_clarification(
    target bigint, evidence bytea, domain text, reviewer text, reference text,
    expected_rights bigint, expected_clarifications bigint, recorded timestamptz
) RETURNS bigint LANGUAGE plpgsql STRICT SECURITY DEFINER
SET search_path=pg_catalog,rfc,pg_temp AS $$
DECLARE head bigint;
BEGIN
    IF NOT rfc.holds_exclusive_lock(-4) THEN
        RAISE EXCEPTION 'rights fence must be held' USING ERRCODE = '55000';
    END IF;
    SELECT coalesce(max(sequence),0) INTO head FROM rfc.restriction_clarifications;
    IF head<>expected_clarifications OR expected_rights<>(
        SELECT rights_epoch FROM rfc.policy_state WHERE singleton) THEN
        RAISE EXCEPTION 'restriction ledger head changed' USING ERRCODE='40001';
    END IF;
    IF NOT EXISTS (
        SELECT FROM rfc.original_restriction_evidence original
        JOIN rfc.effective_restriction_domains effective USING (epoch,corpus)
        WHERE original.epoch=target AND original.evidence=$2 AND original.domain='unclassified'
          AND effective.domain<>$3
    ) THEN
        RAISE EXCEPTION 'restriction evidence does not allow this clarification' USING ERRCODE='23514';
    END IF;
    INSERT INTO rfc.restriction_clarifications(sequence,restriction_epoch,at_rights_epoch,
        evidence,domain,operator,reviewer,review_ref,recorded_at)
    VALUES (head+1,target,expected_rights,evidence,domain,session_user,reviewer,reference,recorded);
    RETURN head+1;
END
$$;

CREATE FUNCTION rfc.clarify_restriction(
    target bigint, evidence bytea, domain text, reviewer text, reference text,
    expected_rights bigint, expected_clarifications bigint
) RETURNS bigint LANGUAGE sql STRICT SECURITY DEFINER SET search_path=pg_catalog,rfc,pg_temp AS $$
    SELECT rfc.record_restriction_clarification($1,$2,$3,$4,$5,$6,$7,clock_timestamp())
$$;

-- Evaluate duplicate operations within a restriction reason. A prior license
-- denial must never suppress a later safety hold for the same operation.
ALTER TABLE rfc.policy_restrictions DROP CONSTRAINT policy_restrictions_reason_check;
ALTER TABLE rfc.policy_restrictions ADD CHECK (reason IN (
    'rights_revoked','legal_obligation_changed','unresolved_rights','legal_takedown','evidence_conflict'
));

CREATE OR REPLACE FUNCTION rfc.deny_source_rights(number integer, mask integer, code text, reference text, expected bigint)
RETURNS bigint LANGUAGE plpgsql STRICT SECURITY DEFINER SET search_path = pg_catalog,rfc,pg_temp AS $$
DECLARE current_epoch bigint;
DECLARE prior integer;
BEGIN
    IF NOT rfc.holds_exclusive_lock(-4) THEN
        RAISE EXCEPTION 'rights fence must be held' USING ERRCODE='55000';
    END IF;
    SELECT rights_epoch INTO STRICT current_epoch FROM rfc.policy_state WHERE singleton FOR UPDATE;
    IF expected<>current_epoch THEN
        RAISE EXCEPTION 'rights epoch conflict (current %)', current_epoch USING ERRCODE='40001';
    END IF;
    IF mask NOT BETWEEN 1 AND 15 OR octet_length(btrim(reference)) NOT BETWEEN 1 AND 1024 THEN
        RAISE EXCEPTION 'invalid rights restriction' USING ERRCODE='23514';
    END IF;
    SELECT coalesce(bit_or(r.denied),0) INTO prior FROM rfc.effective_restriction_domains r
    WHERE r.corpus='rfc' AND r.upstream_id=number::text AND r.reason=code
      AND (code<>'evidence_conflict' OR r.domain='unclassified');
    IF (prior & mask)=mask THEN
        RETURN current_epoch;
    END IF;
    current_epoch:=current_epoch+1;
    INSERT INTO rfc.policy_restrictions(epoch,rfc_id,denied,reason,review_ref)
    VALUES (current_epoch,number,mask,code,reference);
    UPDATE rfc.policy_state SET rights_epoch=current_epoch WHERE singleton;
    RETURN current_epoch;
END
$$;

CREATE OR REPLACE FUNCTION rfc.deny_draft_rights(series text, rev smallint, mask integer, code text, reference text, expected bigint)
RETURNS bigint LANGUAGE plpgsql STRICT SECURITY DEFINER SET search_path=pg_catalog,rfc,pg_temp AS $$
DECLARE current_epoch bigint;
DECLARE prior integer;
BEGIN
    IF NOT rfc.holds_exclusive_lock(-4) THEN
        RAISE EXCEPTION 'rights fence must be held' USING ERRCODE='55000';
    END IF;
    SELECT rights_epoch INTO STRICT current_epoch FROM rfc.policy_state WHERE singleton FOR UPDATE;
    IF expected<>current_epoch THEN
        RAISE EXCEPTION 'rights epoch conflict (current %)',current_epoch USING ERRCODE='40001';
    END IF;
    IF mask NOT BETWEEN 1 AND 127 OR code NOT IN ('rights_revoked','legal_takedown','evidence_conflict')
        OR octet_length(btrim(reference)) NOT BETWEEN 1 AND 1024 THEN
        RAISE EXCEPTION 'invalid Draft restriction' USING ERRCODE='23514';
    END IF;
    SELECT coalesce(bit_or(r.denied),0) INTO prior FROM rfc.effective_restriction_domains r
    WHERE r.corpus='internet_draft' AND r.upstream_id=series || '-' || lpad(rev::text,2,'0')
      AND r.reason=code AND (code<>'evidence_conflict' OR r.domain='unclassified');
    IF (prior & mask)=mask THEN
        RETURN current_epoch;
    END IF;
    current_epoch:=current_epoch+1;
    INSERT INTO rfc.draft_policy_restrictions VALUES (current_epoch,series,rev,mask,code,reference);
    UPDATE rfc.policy_state SET rights_epoch=current_epoch WHERE singleton;
    RETURN current_epoch;
END
$$;

GRANT SELECT ON rfc.original_restriction_evidence,rfc.effective_restriction_domains,
    rfc.restriction_clarifications TO rfc_sync;
GRANT EXECUTE ON FUNCTION rfc.clarify_restriction(bigint,bytea,text,text,text,bigint,bigint) TO rfc_sync;
GRANT EXECUTE ON FUNCTION rfc.record_restriction_clarification(bigint,bytea,text,text,text,bigint,bigint,timestamptz)
    TO rfc_sync;

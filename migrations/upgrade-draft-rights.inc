SELECT encode(sha256(convert_to(jsonb_build_array(
    (SELECT jsonb_agg(to_jsonb(r) ORDER BY epoch) FROM rfc.policy_restrictions r),
    (SELECT jsonb_agg(to_jsonb(r) ORDER BY epoch) FROM rfc.draft_restrictions r),
    (SELECT jsonb_agg(to_jsonb(r) ORDER BY epoch) FROM rfc.draft_policy_restrictions r),
    (SELECT jsonb_agg(to_jsonb(a) ORDER BY identity) FROM rfc.draft_policy_approvals a),
    (SELECT jsonb_agg(to_jsonb(a) ORDER BY identity) FROM rfc.draft_metadata_approvals a),
    (SELECT jsonb_agg(to_jsonb(w) ORDER BY started_us) FROM rfc.draft_acquisition_windows w),
    (SELECT jsonb_agg(to_jsonb(w) ORDER BY started_us) FROM rfc.draft_policy_windows w)
)::text, 'UTF8')), 'hex') AS draft_rights_inventory
\gset

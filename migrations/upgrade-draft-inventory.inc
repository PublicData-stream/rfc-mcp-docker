-- Preserve the same projection across schema versions. Delivery metadata is
-- initialized separately in schema 19 and is not part of event identity.
SELECT encode(sha256(convert_to(jsonb_build_array(
    (SELECT to_jsonb(a) FROM rfc.draft_active_generation a),
    (SELECT jsonb_agg(to_jsonb(g) - 'manifest_bytes' - 'serving_mode' ORDER BY g.id) FROM rfc.draft_generations g),
    (SELECT jsonb_agg(to_jsonb(j) ORDER BY j.generation_id) FROM rfc.draft_jobs j),
    (SELECT jsonb_agg(to_jsonb(c) ORDER BY c.identity) FROM rfc.draft_checkpoints c),
    (SELECT jsonb_agg(jsonb_build_array(publication_sequence,event_identity,generation_id,action)
                      ORDER BY publication_sequence) FROM rfc.draft_outbox),
    (SELECT jsonb_build_array(last_value,is_called) FROM rfc.generations_id_seq),
    (SELECT to_jsonb(s) FROM rfc.policy_state s)
)::text, 'UTF8')), 'hex') AS draft_inventory
\gset

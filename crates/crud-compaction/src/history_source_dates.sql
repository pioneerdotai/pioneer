-- One bounded metadata page, in the same order as the scoped requests.
-- Preserve the time of the original turn for edited inputs and mutations.
SELECT CASE
    WHEN k.kind='input' AND i.id IS NOT NULL THEN
        CASE WHEN t.message_revision>0 THEN t.created_at ELSE i.created_at END
    WHEN k.kind='event' AND e.id IS NOT NULL THEN
        CASE WHEN t.message_revision>0 AND e.event_type IN ($3,$4) THEN t.created_at ELSE e.created_at END
    WHEN k.kind='context' THEN c.created_at
END AS at
FROM jsonb_array_elements($2::jsonb) WITH ORDINALITY AS req(v,n)
CROSS JOIN LATERAL (
    SELECT v->>0 AS thread, v->>1 AS kind, v->>2 AS turn_id, v->>3 AS sid
) k
LEFT JOIN thread th ON th.id=k.thread AND th.workspace_id=$1
LEFT JOIN turn t ON t.id=k.turn_id AND t.thread_id=th.id
LEFT JOIN turn_input i ON k.kind='input' AND i.id=k.sid AND i.turn_id=t.id
LEFT JOIN turn_event e ON k.kind='event' AND e.id=k.sid AND e.turn_id=t.id
LEFT JOIN turn_llm_context c ON k.kind='context' AND c.id=k.sid AND c.turn_id=t.id
ORDER BY req.n

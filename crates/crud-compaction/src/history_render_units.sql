-- A historical lane has its own checkpoint and authorization. Never substitute
-- today's continuation for that checkpoint. The caller supplies only verified
-- local leaves and acknowledgements whose exact originals will be restored.
WITH units AS MATERIALIZED (
    SELECT t.id COLLATE "default" AS id, t.turn_kind='task_run' AS receipt, p.proofs
    FROM jsonb_each($3::jsonb) p(id,proofs)
    JOIN turn t ON t.id=p.id AND t.thread_id=$2
    JOIN thread th ON th.id=t.thread_id AND th.workspace_id=$1
    WHERE t.message_revision=0 AND t.message_deleted_at IS NULL
      AND t.send_mode IN ('agent','chat')
      AND (t.turn_kind='conversation' OR (t.turn_kind='task_run' AND EXISTS (
          SELECT 1 FROM task_run r JOIN task a ON a.id=r.task_id AND a.workspace_id=$1
          WHERE r.id=t.id)))
      AND NOT EXISTS (SELECT 1 FROM turn_llm_context c
          WHERE c.turn_id=t.id COLLATE "default" AND c.source<>'system_snapshot_v1')
), eligible AS (
    SELECT u.* FROM units u
    WHERE (u.receipt OR EXISTS (SELECT 1 FROM turn_input i WHERE i.turn_id=u.id))
      AND NOT EXISTS (
          SELECT 1 FROM turn_input i LEFT JOIN compaction_input_revision r
            ON r.source_id=i.id AND r.turn_id=i.turn_id AND r.present=1 AND (r.capture_thread IS NULL OR r.capture_thread=$2)
          WHERE i.turn_id=u.id AND (u.receipt OR r.revision IS NULL OR r.capture_order>$4
            OR ($6::timestamptz IS NOT NULL AND i.created_at >= $6)
            OR NOT (u.proofs @> jsonb_build_array(jsonb_build_array('input:'||u.id,i.id,'input-revision:'||r.revision))))
      )
), events AS (
    SELECT u.id, u.receipt, e.id AS sid, r.revision, r.projection_kind AS kind,
        r.item_id, (r.present=1 AND r.projection_revision=r.revision AND r.capture_order<=$5
            AND e.thread_id=$2 AND ($6::timestamptz IS NULL OR e.created_at<$6)) AS current,
        u.proofs @> jsonb_build_array(jsonb_build_array('event:'||u.id,e.id,'event-revision:'||r.revision)) AS represented
    FROM eligible u JOIN turn_event e ON e.turn_id=u.id
    LEFT JOIN compaction_event_revision r ON r.source_id=e.id AND r.turn_id=u.id
)
SELECT id, min(sid) FILTER (WHERE kind='input_copy' AND NOT represented) AS sid,
       min(revision) FILTER (WHERE kind='input_copy' AND NOT represented) AS rev
FROM events GROUP BY id,receipt
HAVING bool_and((current AND (
    kind IN ('technical','start','input')
    OR (NOT receipt AND kind='input_copy')
    OR (receipt AND item_id='task_run_'||id AND kind IN ('task_card_update','tool_observation','update'))
    OR (receipt AND kind='assistant' AND starts_with(item_id,'task_delivery_result_') AND represented)
)) IS TRUE)
AND (NOT receipt OR bool_or(kind='assistant' AND represented))
AND count(*) FILTER (WHERE kind='input_copy' AND NOT represented)<=1

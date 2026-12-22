-- The capture and the publication predicate use the same relational keys.
-- Delivery locators can acknowledge an original outside the checkpoint tail.
-- The remaining mutable selectors belong to turns in the actual read range.
-- The bounded publication query supplies its own turn, task and task_delivery
-- candidate relations. Fetch linked parents/outputs by their real primary keys.
WITH tail AS MATERIALIZED (
    SELECT t.id,t.created_at,t.turn_kind,t.send_mode,t.message_revision
    FROM thread th CROSS JOIN LATERAL (
     SELECT t.id,t.created_at,t.turn_kind,t.send_mode,t.message_revision FROM {turn_relation}
     WHERE t.thread_id=w.thread
       AND t.insertion_ordinal>=coalesce(w.first, '-9223372036854775808'::bigint)
       AND t.id IS DISTINCT FROM w.excluded AND (w.cutoff IS NULL OR t.created_at<w.cutoff)
     ORDER BY t.insertion_ordinal OFFSET 0
    ) t WHERE NOT w.deliveries AND th.id=w.thread AND th.workspace_id=$1
), deliveries AS NOT MATERIALIZED (
    SELECT d.id,d.task_id,d.run_id,d.delivered_turn_id,d.created_at,d.status,
           a.created_at AS task_created_at,a.created_by_thread_id,a.created_by_turn_id
    FROM {delivery_relation} CROSS JOIN LATERAL (SELECT id,created_at FROM public.turn WHERE id=d.delivered_turn_id AND thread_id=w.thread OFFSET 0) t
    CROSS JOIN LATERAL (SELECT created_at,created_by_thread_id,created_by_turn_id FROM public.task WHERE id=d.task_id AND workspace_id=$1 OFFSET 0) a
    WHERE w.deliveries AND d.workspace_id=$1 AND d.target_thread_id=w.thread
      AND t.id IS DISTINCT FROM w.excluded AND (w.cutoff IS NULL OR t.created_at<w.cutoff)
      {delivery_bound}
)
-- The UNION result carries the same byte ordering as the delivery page cursor.
SELECT 't'::text COLLATE "C" AS kind, t.id COLLATE "C" AS id,
       jsonb_build_array((extract(epoch FROM t.created_at)*1000000)::bigint,t.turn_kind,
       (t.send_mode IN ('agent','chat')) IS TRUE,w.cutoff IS NOT NULL AND t.message_revision>0) AS value
-- Narrowing the rendering set must not narrow the publication witness.
FROM tail t WHERE NOT w.deliveries AND (w.expected <> 'null'::jsonb OR w.cutoff IS NOT NULL OR w.resume <> 'null'::jsonb)
UNION ALL
SELECT 'a', a.id, jsonb_build_array(a.created_by_turn_id)
FROM tail t CROSS JOIN LATERAL (
     SELECT id,created_by_turn_id,workspace_id,created_at FROM task
     WHERE workspace_id=$1 AND created_by_turn_id=t.id COLLATE "default" AND created_by_thread_id=w.thread OFFSET 0
 ) a
WHERE NOT w.deliveries AND a.workspace_id=$1 AND (w.cutoff IS NULL OR a.created_at<w.cutoff)
UNION ALL
SELECT 'r', r.id,jsonb_build_array(r.task_id)
FROM tail t JOIN task_run r ON r.id=t.id JOIN public.task a ON a.id=r.task_id AND a.workspace_id=$1
WHERE NOT w.deliveries
UNION ALL
SELECT 'd', d.id,jsonb_build_object(
       'turn',d.delivered_turn_id,'bound',d.status='delivered' AND b.delivery_id IS NOT NULL,
       'output',jsonb_build_array(b.candidate_id,b.task_run_turn_id,o.source_thread,o.source_turn,o.manifest_id,h.identity_sha256,h.message_count),
       'source',jsonb_build_array(d.task_id,d.run_id,d.status='delivered',
       w.cutoff IS NULL OR d.created_at<w.cutoff,w.cutoff IS NULL OR d.task_created_at<w.cutoff,run.task_id,
       o.task_id,o.run_id,o.workspace_id,
       c.task_run_turn_id,c.task_id,c.run_id,c.thread_id,c.turn_id,h.owner_thread,h.workspace_id,h.ready,h.expired,
       child.task_id,child.run_id,child.thread_id,child.turn_id,source.thread_id,source_thread.workspace_id,
       d.created_by_thread_id,d.created_by_turn_id))
FROM deliveries d
LEFT JOIN task_run run ON run.id=d.run_id
LEFT JOIN compaction_delivery_output b ON b.delivery_id=d.id
LEFT JOIN compaction_task_output o ON o.task_run_turn_id=b.task_run_turn_id
LEFT JOIN task_result_candidate c ON c.id=b.candidate_id
LEFT JOIN task_run_turn child ON child.id=o.task_run_turn_id
LEFT JOIN public.turn source ON source.id=o.source_turn
LEFT JOIN thread source_thread ON source_thread.id=o.source_thread
LEFT JOIN compaction_frozen_history h ON h.id=o.manifest_id

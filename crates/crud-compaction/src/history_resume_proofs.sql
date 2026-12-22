-- Only proofs intersecting a live turn can suppress a rendered message.
-- A delivery's originals belong to its source turn, not the receipt turn.
WITH live AS MATERIALIZED (SELECT jsonb_array_elements_text($1::jsonb) AS id),
units AS (
    SELECT id FROM live
    UNION
    SELECT o.source_turn FROM live l JOIN task_delivery d ON d.delivered_turn_id=l.id
    JOIN compaction_delivery_output b ON b.delivery_id=d.id
    JOIN compaction_task_output o ON o.task_run_turn_id=b.task_run_turn_id
    WHERE d.target_thread_id=$2
), scopes AS MATERIALIZED (
    SELECT prefix||id AS scope FROM units
    CROSS JOIN (VALUES ('input:'),('event:'),('item:'),('context:')) p(prefix)
), hits AS (
    SELECT k.checkpoint_id FROM scopes s
    CROSS JOIN LATERAL (SELECT checkpoint_id FROM compaction_coverage WHERE source_scope=s.scope OFFSET 0) k
    UNION
    SELECT a.checkpoint_id FROM scopes s
    CROSS JOIN LATERAL (SELECT checkpoint_id FROM compaction_checkpoint_replay_alias WHERE replay_scope=s.scope OFFSET 0) a
)
SELECT c.id FROM hits h JOIN compaction_checkpoint c ON c.id=h.checkpoint_id
JOIN compaction_operation op ON op.id=c.operation_id
WHERE (c.owner=$3 OR c.id IN (SELECT jsonb_array_elements_text($4::jsonb))) AND c.status IN ('applied','retained') AND op.status='completed' AND op.outcome='applied'

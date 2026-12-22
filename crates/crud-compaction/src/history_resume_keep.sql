-- Publication only. Consolidate a page of previously retained and newly
-- arrived units. Positions are sampled before this statement.
-- A receipt can be retired only after every member of its immutable output
-- (including its input copy) is represented. A partial output stays live.
WITH units AS MATERIALIZED (
    SELECT t.id,t.turn_kind,t.send_mode FROM jsonb_array_elements_text($1::jsonb) k(id)
    CROSS JOIN LATERAL (SELECT id,thread_id,turn_kind,send_mode FROM turn WHERE id=k.id OFFSET 0) t
    WHERE t.thread_id=$2
), receipts AS MATERIALIZED (
    SELECT t.id AS parent,d.id,o.manifest_id,h.message_count
    FROM units t JOIN task_delivery d ON d.delivered_turn_id=t.id AND d.target_thread_id=$2
    JOIN compaction_delivery_output b ON b.delivery_id=d.id
    JOIN compaction_task_output o ON o.task_run_turn_id=b.task_run_turn_id
    JOIN compaction_frozen_history h ON h.id=o.manifest_id AND h.ready=1 AND h.expired=0
    WHERE d.status='delivered' AND h.message_count>0
), originals AS MATERIALIZED (
    SELECT d.parent,d.id,m.ordinal,s->>'scope' AS scope,s->>'id' AS sid,s->>'version' AS version
    FROM receipts d CROSS JOIN LATERAL (
        SELECT ordinal,reference_json FROM compaction_frozen_message WHERE manifest_id=d.manifest_id OFFSET 0
    ) m CROSS JOIN LATERAL jsonb_array_elements(m.reference_json::jsonb->'sources') s
), represented AS MATERIALIZED (
    SELECT x.parent,x.id FROM originals x
    JOIN receipts d ON d.id=x.id
    GROUP BY x.parent,x.id,d.message_count
    HAVING count(DISTINCT x.ordinal)=d.message_count AND bool_and(
        EXISTS (SELECT 1 FROM compaction_coverage k JOIN compaction_checkpoint c ON c.id=k.checkpoint_id
            JOIN compaction_operation op ON op.id=c.operation_id
            WHERE k.source_id=x.sid AND k.source_scope=x.scope AND k.source_version=x.version
              AND (c.owner=$3 OR c.id IN (SELECT jsonb_array_elements_text($5::jsonb))) AND c.status IN ('applied','retained')
              AND (c.operation_id=$4 OR (op.status='completed' AND op.outcome='applied')))
        OR EXISTS (SELECT 1 FROM compaction_checkpoint_replay_alias a
            JOIN compaction_checkpoint c ON c.id=a.checkpoint_id JOIN compaction_operation op ON op.id=c.operation_id
            WHERE a.replay_scope=x.scope AND a.replay_id=x.sid AND a.replay_version=x.version
              AND (c.owner=$3 OR c.id IN (SELECT jsonb_array_elements_text($5::jsonb))) AND c.status IN ('applied','retained')
              AND (c.operation_id=$4 OR (op.status='completed' AND op.outcome='applied'))))
), local_sources AS (
    SELECT t.id AS parent,'input:'||t.id AS scope,i.id AS sid
    FROM units t JOIN turn_input i ON i.turn_id=t.id
    UNION ALL
    SELECT t.id,'context:'||t.id,b.id FROM units t JOIN turn_llm_context b ON b.turn_id=t.id
    WHERE b.source<>'system_snapshot_v1'
    UNION ALL
    SELECT t.id,'event:'||t.id,e.id
    FROM units t JOIN turn_event e ON e.turn_id=t.id
    LEFT JOIN compaction_event_revision r ON r.source_id=e.id AND r.turn_id=t.id AND r.present=1
    WHERE (r.projection_revision=r.revision AND (
        r.projection_kind IN ('technical','start')
        OR (r.projection_kind IN ('input','input_copy','input_revision','input_deleted')
            AND t.send_mode IN ('agent','chat') AND EXISTS (SELECT 1 FROM turn_input i WHERE i.turn_id=t.id))
        OR (t.turn_kind='task_run' AND EXISTS (SELECT 1 FROM task_run tr WHERE tr.id=t.id)
            AND (r.projection_kind='input' OR (r.item_id='task_run_'||t.id
                AND r.projection_kind IN ('task_card_update','tool_observation','update'))))
        OR EXISTS (SELECT 1 FROM represented p WHERE p.parent=t.id AND r.item_id='task_delivery_result_'||p.id)
    )) IS NOT TRUE
), required AS (
SELECT DISTINCT s.parent AS id FROM local_sources s
WHERE NOT EXISTS (
    SELECT 1 FROM compaction_coverage k JOIN compaction_checkpoint c ON c.id=k.checkpoint_id
    JOIN compaction_operation op ON op.id=c.operation_id
    WHERE k.source_id=s.sid AND k.source_scope=s.scope AND (c.owner=$3 OR c.id IN (SELECT jsonb_array_elements_text($5::jsonb))) AND c.status IN ('applied','retained')
      AND (c.operation_id=$4 OR (op.status='completed' AND op.outcome='applied'))
)
UNION SELECT parent FROM receipts d WHERE NOT EXISTS (SELECT 1 FROM represented p WHERE p.id=d.id)

), copies AS (
    -- The event may carry a versioned artifact or a capability which
    -- the text input alone does not represent. Verify a single copy by
    -- its exact revision. Multiple copies keep their entire rendering unit.
    SELECT t.id, count(*) AS n, min(r.source_id) AS sid, min(r.revision) AS rev
    FROM units t JOIN turn_event e ON e.turn_id=t.id JOIN compaction_event_revision r ON r.source_id=e.id AND r.turn_id=t.id
    WHERE r.projection_kind='input_copy' AND r.projection_revision=r.revision AND r.present=1
      AND NOT EXISTS (SELECT 1 FROM required x WHERE x.id=t.id)
      AND NOT EXISTS (SELECT 1 FROM compaction_coverage k
          JOIN compaction_checkpoint c ON c.id=k.checkpoint_id
          JOIN compaction_operation op ON op.id=c.operation_id
          WHERE k.source_scope='event:'||t.id AND k.source_id=r.source_id
            AND (c.owner=$3 OR c.id IN (SELECT jsonb_array_elements_text($5::jsonb))) AND c.status IN ('applied','retained')
            AND (c.operation_id=$4 OR (op.status='completed' AND op.outcome='applied')))
    GROUP BY t.id
)
SELECT id,NULL::text AS sid,NULL::bigint AS rev FROM required
UNION ALL SELECT id,CASE WHEN n=1 THEN sid END, rev FROM copies

-- Legacy revisions predate capture_thread. The canonical turn join scopes
-- those rows. New journal entries must also agree with the captured lane.
-- Publication only. Consolidate a page of previously retained and newly
-- arrived units. Positions are sampled before this statement.
-- A receipt can be retired only after every member of its immutable output
-- (including its input copy) is represented. A partial output stays live.
WITH units AS MATERIALIZED (
    SELECT t.id COLLATE "default" AS id,t.turn_kind,t.send_mode,t.message_deleted_at FROM jsonb_array_elements_text($1::jsonb) k(id)
    CROSS JOIN LATERAL (SELECT id,thread_id,turn_kind,send_mode,message_deleted_at FROM turn WHERE id=k.id OFFSET 0) t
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
), unit_events AS MATERIALIZED (
    -- Keep both probes anchored to the page. A different collation on
    -- turn.id otherwise turns a single unit into two full journal scans.
    SELECT t.id, e.id AS sid, e.sequence, e.event_type, r.item_id, r.revision,
        CASE WHEN r.projection_revision=r.revision THEN r.projection_kind END AS kind
    FROM units t
    CROSS JOIN LATERAL (
        SELECT id,sequence,event_type FROM turn_event WHERE turn_id=t.id OFFSET 0
    ) e
    LEFT JOIN LATERAL (
        SELECT item_id,revision,projection_revision,projection_kind FROM compaction_event_revision
        WHERE source_id=e.id AND turn_id=t.id AND present=1 OFFSET 0
    ) r ON true
), deleted AS (
    -- A tombstone supersedes earlier structural versions in message mode.
    SELECT t.id FROM units t
    CROSS JOIN LATERAL (
        SELECT e.kind FROM unit_events e
        WHERE e.id=t.id AND e.event_type IN ('turn/started','turn/message/edited','turn/message/deleted')
        ORDER BY e.sequence DESC LIMIT 1
    ) latest
    WHERE t.send_mode='message' AND t.message_deleted_at IS NOT NULL
      AND latest.kind='input_deleted'
      AND NOT EXISTS (SELECT 1 FROM turn_input i WHERE i.turn_id=t.id)
), replayed AS MATERIALIZED (
    -- An input alias represents one exact revision. A second target or a
    -- self-claim makes the copy ambiguous (ReplayAliasGraph). The covering
    -- leaf must belong to this graph, with the original thread in its manifest.
    SELECT t.id FROM units t
    JOIN turn_input i ON i.turn_id=t.id AND i.input_type='text'
    JOIN compaction_input_revision r ON r.source_id=i.id AND r.turn_id=t.id
        AND (r.capture_thread IS NULL OR r.capture_thread=$2) AND r.present=1
    JOIN compaction_checkpoint_replay_alias a ON a.replay_thread=$2
        AND a.replay_scope='input:'||t.id AND a.replay_id=i.id
        AND a.replay_version='input-revision:'||r.revision::text
    JOIN compaction_checkpoint c ON c.id=a.checkpoint_id
    JOIN compaction_operation op ON op.id=c.operation_id
    WHERE t.send_mode IN ('agent','chat') AND t.turn_kind='conversation'
      AND NOT EXISTS (SELECT 1 FROM turn_input other WHERE other.turn_id=t.id AND other.id<>i.id)
      AND (c.owner=$3 OR c.id IN (SELECT jsonb_array_elements_text($5::jsonb)))
      AND c.status IN ('applied','retained')
      AND (c.operation_id=$4 OR (op.status='completed' AND op.outcome='applied'))
    GROUP BY t.id
    HAVING count(DISTINCT (a.covered_thread,a.covered_scope,a.covered_id,a.covered_version))=1
       AND bool_and(a.tool_item_id IS NULL AND starts_with(a.covered_scope,'input:')
           AND (a.replay_thread,a.replay_scope,a.replay_id,a.replay_version)<>
               (a.covered_thread,a.covered_scope,a.covered_id,a.covered_version)
           AND EXISTS (
               SELECT 1 FROM compaction_coverage k JOIN compaction_checkpoint leaf ON leaf.id=k.checkpoint_id
               JOIN compaction_operation o ON o.id=leaf.operation_id
               JOIN compaction_manifest m ON m.operation_id=leaf.operation_id AND m.reference_only=0
                   AND m.source_scope=k.source_scope AND m.source_id=k.source_id AND m.source_version=k.source_version
               WHERE k.source_scope=a.covered_scope AND k.source_id=a.covered_id
                 AND k.source_version=a.covered_version AND m.source_thread=a.covered_thread
                 AND (leaf.owner=$3 OR leaf.id IN (SELECT jsonb_array_elements_text($5::jsonb)))
                 AND leaf.status IN ('applied','retained')
                 AND (leaf.operation_id=$4 OR (o.status='completed' AND o.outcome='applied'))))
), local_sources AS (
    SELECT t.id AS parent,'input:'||t.id AS scope,i.id AS sid
    FROM units t JOIN turn_input i ON i.turn_id=t.id
    WHERE NOT EXISTS (SELECT 1 FROM replayed x WHERE x.id=t.id)
    UNION ALL
    SELECT t.id,'context:'||t.id,b.id FROM units t JOIN turn_llm_context b ON b.turn_id=t.id
    WHERE b.source<>'system_snapshot_v1'
    UNION ALL
    SELECT t.id,'event:'||t.id,r.sid
    FROM units t JOIN unit_events r ON r.id=t.id
    WHERE (
        r.kind IN ('technical','start')
        OR (r.kind IN ('input','input_copy','input_revision','input_deleted')
            AND t.send_mode IN ('agent','chat') AND EXISTS (SELECT 1 FROM turn_input i WHERE i.turn_id=t.id))
        OR (r.kind IN ('input','input_revision','input_deleted')
            AND EXISTS (SELECT 1 FROM deleted d WHERE d.id=t.id))
        OR (t.turn_kind='task_run' AND EXISTS (SELECT 1 FROM task_run tr WHERE tr.id=t.id)
            AND (r.kind='input' OR (r.item_id='task_run_'||t.id
                AND r.kind IN ('task_card_update','tool_observation','update'))))
        OR EXISTS (SELECT 1 FROM represented p WHERE p.parent=t.id AND r.item_id='task_delivery_result_'||p.id)
    ) IS NOT TRUE
), required AS (
SELECT DISTINCT s.parent AS id FROM local_sources s
WHERE NOT EXISTS (
    SELECT 1 FROM (
        SELECT checkpoint_id FROM compaction_coverage
        WHERE source_id=s.sid AND source_scope=s.scope OFFSET 0
    ) k JOIN compaction_checkpoint c ON c.id=k.checkpoint_id
    JOIN compaction_operation op ON op.id=c.operation_id
    WHERE (c.owner=$3 OR c.id IN (SELECT jsonb_array_elements_text($5::jsonb))) AND c.status IN ('applied','retained')
      AND (c.operation_id=$4 OR (op.status='completed' AND op.outcome='applied')) OFFSET 0
)
UNION SELECT parent FROM receipts d WHERE NOT EXISTS (SELECT 1 FROM represented p WHERE p.id=d.id)

), copies AS (
    -- The event may carry a versioned artifact or a capability which
    -- the text input alone does not represent. Verify a single copy by
    -- its exact revision. Multiple copies keep their entire rendering unit.
    SELECT t.id, count(*) AS n, min(r.sid) AS sid, min(r.revision) AS rev
    FROM units t JOIN unit_events r ON r.id=t.id
    WHERE r.kind='input_copy'
      AND NOT EXISTS (SELECT 1 FROM required x WHERE x.id=t.id)
      AND (EXISTS (SELECT 1 FROM replayed x WHERE x.id=t.id)
        OR NOT EXISTS (SELECT 1 FROM compaction_coverage k
          JOIN compaction_checkpoint c ON c.id=k.checkpoint_id
          JOIN compaction_operation op ON op.id=c.operation_id
          WHERE k.source_scope='event:'||t.id AND k.source_id=r.sid
            AND (c.owner=$3 OR c.id IN (SELECT jsonb_array_elements_text($5::jsonb))) AND c.status IN ('applied','retained')
            AND (c.operation_id=$4 OR (op.status='completed' AND op.outcome='applied'))))
    GROUP BY t.id
)
SELECT id,NULL::text AS sid,NULL::bigint AS rev,false AS authoritative,false AS recheck FROM required
UNION ALL
SELECT id,NULL,NULL,false,true FROM replayed
UNION ALL
SELECT c.id,CASE WHEN n=1 THEN sid END, rev,
       (t.send_mode IN ('agent','chat') AND NOT EXISTS (SELECT 1 FROM replayed x WHERE x.id=c.id)
        AND EXISTS (
           SELECT 1 FROM turn_input i JOIN compaction_input_revision r
             ON r.source_id=i.id AND r.turn_id=i.turn_id AND r.present=1
           WHERE i.turn_id=c.id AND (r.capture_thread IS NULL OR r.capture_thread=$2)
       )) IS TRUE AS authoritative,false
FROM copies c JOIN units t ON t.id=c.id

-- A retained summary proves its own contents. Separately prove that dropping
-- whole turns before the boundary has the same effect as the ordinary reader's
-- source filtering. Unclassified rows conservatively keep the full reader.
WITH boundary AS (
    SELECT max(t.insertion_ordinal) AS first
    FROM compaction_coverage c
    JOIN turn t ON t.id = substr(c.source_scope, strpos(c.source_scope, ':') + 1)
    WHERE c.checkpoint_id = $3 AND t.thread_id = $2
      AND split_part(c.source_scope, ':', 1) IN ('input', 'context', 'event', 'item')
), launch AS (
    SELECT t.insertion_ordinal AS last FROM turn t
    JOIN thread th ON th.id = t.thread_id AND th.workspace_id = $1
    WHERE t.id = $8 AND t.thread_id = $2
), completed_plan AS MATERIALIZED (
    -- Only the final portion of a completed working-context operation describes
    -- the complete selection. Legacy operations keep the canonical prefix proof.
    SELECT op.id, plan.reference_count
    FROM compaction_checkpoint cp
    JOIN compaction_operation op ON op.id=cp.operation_id AND op.owner=cp.owner
    JOIN compaction_runner_plan plan ON plan.operation_id=op.id AND plan.ready=1
    WHERE $13 AND cp.id=$3 AND cp.owner=$4 AND cp.status='applied'
      AND op.status='completed' AND op.outcome='applied' AND op.next_portion=cp.portion+1
      AND op.snapshot::jsonb #>> '{plan,coverage_domain}'='working_context'
      AND plan.reference_count BETWEEN 0 AND 2048
), retained AS MATERIALIZED (
    SELECT m.ordinal,m.source_thread,m.source_scope,m.source_id,m.source_version,t.insertion_ordinal
    FROM completed_plan p JOIN compaction_manifest m ON m.operation_id=p.id AND m.reference_only=1
    LEFT JOIN turn t ON t.id=substr(m.source_scope,strpos(m.source_scope,':')+1)
      AND t.thread_id=m.source_thread AND split_part(m.source_scope,':',1) IN ('input','event','context','item')
), manifest_selection AS MATERIALIZED (
    SELECT coalesce(jsonb_agg(jsonb_build_object('scope',r.source_scope,'id',r.source_id,
               'version',r.source_version) ORDER BY r.ordinal)
               FILTER (WHERE r.source_thread=$2 AND r.insertion_ordinal<b.first),'[]') AS early
    FROM completed_plan p CROSS JOIN boundary b LEFT JOIN retained r ON true
    GROUP BY p.id,p.reference_count
    HAVING count(r.ordinal)=p.reference_count
       AND count(*) FILTER (WHERE r.source_thread=$2 AND r.insertion_ordinal IS NULL)=0
       AND coalesce(sum(octet_length(r.source_scope)+octet_length(r.source_id)+octet_length(r.source_version)),0)<=262144
), prefix AS (
    -- The source tables index their turn_id foreign keys under the database collation.
    SELECT t.id COLLATE "default" AS id,t.send_mode FROM turn t, boundary b
    WHERE t.thread_id = $2 AND t.insertion_ordinal < b.first AND NOT EXISTS (SELECT 1 FROM manifest_selection)
), covered AS (
    SELECT r->>'scope' AS scope,r->>'id' AS id,r->>'version' AS version
    FROM jsonb_array_elements($7::text::jsonb) AS leaves(r)
), covered_items AS (
    SELECT pair->>0 AS turn_id, pair->>1 AS item_id
    FROM jsonb_array_elements($10::text::jsonb) AS items(pair)
), possible AS (
    SELECT t.id AS turn_id, (t.send_mode IN ('agent','chat')) IS TRUE AS agent_mode,
        ((t.send_mode IN ('agent','chat')) IS TRUE OR (
            t.id NOT IN (SELECT jsonb_array_elements_text($12::text::jsonb))
            AND NOT EXISTS (
                SELECT 1 FROM compaction_event_revision e JOIN turn_event ev ON ev.id=e.source_id AND ev.turn_id=e.turn_id
                WHERE e.turn_id=t.id AND e.present=1 AND e.projection_revision=e.revision
                  AND e.projection_kind IN ('input','input_revision','input_deleted')
            )
        )) AS visible,
        'input:' || t.id AS scope, i.id, 'input-revision:' || r.revision AS version,
        NULL::boolean AS transport_filter
    FROM prefix t JOIN turn_input i ON i.turn_id=t.id
    LEFT JOIN compaction_input_revision r ON r.source_id=i.id AND r.turn_id=t.id AND r.present=1
    UNION ALL
    SELECT t.id, (t.send_mode IN ('agent','chat')) IS TRUE, true, 'context:' || t.id, c.id, 'revision:' || r.revision, NULL::boolean
    FROM prefix t JOIN turn_llm_context c ON c.turn_id=t.id
    LEFT JOIN compaction_source_revision r ON r.source_id=c.id AND r.turn_id=t.id AND r.present=1
    WHERE ($9::text::jsonb ? c.source) AND c.source <> 'system_snapshot_v1'
      AND (c.source='runtime_context_v1' AND starts_with(c.item_id,$11)) IS NOT TRUE
    UNION ALL
    SELECT t.id, (t.send_mode IN ('agent','chat')) IS TRUE, (
        e.event_type IN ('turn/started','turn/message/edited','turn/message/deleted')
        AND t.send_mode IN ('agent','chat') AND EXISTS (SELECT 1 FROM turn_input i WHERE i.turn_id=t.id)
    ) IS NOT TRUE, 'event:' || t.id, e.id, 'event-revision:' || r.revision,
        CASE WHEN e.thread_id=$2 AND r.present=1 THEN
            (e.event_type IN ('turn/started','item/completed','item/updated')
             AND r.projection_revision=r.revision
             AND (e.event_type<>'item/completed' OR NOT starts_with(COALESCE(r.item_id,''),'task_delivery_result_'))) IS TRUE
        END
    FROM prefix t JOIN turn_event e ON e.turn_id=t.id
    LEFT JOIN compaction_event_revision r ON r.source_id=e.id AND r.turn_id=t.id AND r.present=1
    WHERE NOT EXISTS (
        SELECT 1 FROM covered_items a WHERE r.projection_revision=r.revision
        AND a.turn_id=e.turn_id AND a.item_id=r.item_id
    ) AND (
        (e.event_type IN ('turn/started','turn/message/edited','turn/message/deleted') OR
            (r.projection_revision=r.revision AND r.projection_kind='input_copy')) AND
        EXISTS (SELECT 1 FROM turn_llm_context c WHERE c.turn_id=t.id AND c.source='turn_input_projection_v1')
    ) IS NOT TRUE
    AND (r.projection_revision = r.revision AND r.projection_kind IN ('technical','start')
           AND e.event_type NOT IN ('turn/started','turn/message/edited','turn/message/deleted')) IS NOT TRUE
), uncovered AS (
    SELECT p.* FROM possible p WHERE NOT EXISTS (
        SELECT 1 FROM covered c WHERE c.scope=p.scope AND c.id=p.id
          AND (c.version='' OR c.version=p.version)
    )
),
-- Only exact event revisions can be reconciled by the canonical event projector.
-- Input and provider-context exceptions keep the ordinary full reader.
event_candidates AS MATERIALIZED (
    SELECT turn_id,scope,id,version,agent_mode,transport_filter FROM uncovered
    WHERE visible AND transport_filter IS NOT NULL AND version IS NOT NULL
    LIMIT 2049
), event_budget AS (
    SELECT count(*) AS n, coalesce(sum(octet_length(scope)+octet_length(id)+octet_length(version)),0) AS bytes
    FROM event_candidates
), run_turns AS (
    SELECT DISTINCT c.turn_id FROM event_candidates c
    JOIN task_run run ON run.id=c.turn_id JOIN task a ON a.id=run.task_id AND a.workspace_id=$1
)
SELECT b.first, saved.reference_json, coalesce(ms.early,'[]') AS early,
    CASE WHEN ms.early IS NOT NULL THEN '[]'::jsonb ELSE COALESCE((SELECT jsonb_agg(jsonb_build_object('source',jsonb_build_object('scope',c.scope,'id',c.id,'version',c.version),
                    'agent_mode',c.agent_mode,'has_run',r.turn_id IS NOT NULL,'transport_filter',c.transport_filter) ORDER BY c.turn_id,c.id)
              FROM event_candidates c LEFT JOIN run_turns r USING(turn_id)), '[]') END AS events,
    CASE WHEN ms.early IS NOT NULL THEN '[]'::jsonb ELSE COALESCE((SELECT jsonb_agg(jsonb_build_array(m.turn_id,m.agent_mode))
              FROM (SELECT DISTINCT turn_id,agent_mode FROM uncovered WHERE NOT visible) m),'[]') END AS modes
FROM boundary b CROSS JOIN launch l
LEFT JOIN manifest_selection ms ON true
CROSS JOIN LATERAL (
    SELECT m.reference_json FROM task_run_conversation_snapshot s
    JOIN task_run run ON run.id=s.run_id AND run.task_id=s.task_id
    JOIN task a ON a.id=s.task_id AND a.workspace_id=s.workspace_id AND a.created_by_thread_id=$2
    JOIN turn origin ON origin.id=a.created_by_turn_id AND origin.thread_id=$2
    JOIN compaction_frozen_history h ON h.id=s.frozen_manifest_id AND h.owner_thread=$2
      AND h.workspace_id=$1 AND h.ready=1 AND h.expired=0
    -- Keep the view lookup parameterized: its shared-span arm must resolve
    -- ordinal zero only for the candidate snapshot.
    CROSS JOIN LATERAL (
        SELECT reference_json FROM compaction_frozen_message
        WHERE manifest_id=h.id AND ordinal=0 OFFSET 0
    ) m
    CROSS JOIN LATERAL (SELECT CASE WHEN m.reference_json IS JSON OBJECT
                               THEN m.reference_json::jsonb END AS value) ref
    JOIN compaction_context ctx ON ctx.owner=$4 AND ctx.thread_id=$2 AND ctx.workspace_id=$1
    JOIN compaction_checkpoint cp ON cp.id=ctx.head AND cp.id=$3 AND cp.owner=ctx.owner
      AND cp.status='applied' AND cp.identity_sha256=$5
    WHERE s.workspace_id=$1 AND s.conversation_thread_id=$2
      AND origin.insertion_ordinal >= b.first AND origin.insertion_ordinal < l.last
      AND ref.value->>'source_thread'=$2
      AND ref.value->>'unit_id'=('checkpoint:' || $4 || ':' || $3)
      AND ref.value->>'wire_sha256'=$6
      AND ref.value->'sources'=jsonb_build_array(jsonb_build_object(
          'scope','checkpoint:' || $4, 'id',$3::text, 'version',$5::text))
    ORDER BY origin.insertion_ordinal DESC, s.run_id LIMIT 1
) saved
WHERE b.first < l.last
  -- Admission may already have registered the command's own Task run. Its
  -- transport turn is inside the tail and uses the ordinary selection/fence.
  AND NOT EXISTS (
      SELECT 1 FROM turn later WHERE later.thread_id=$2 AND later.insertion_ordinal>l.last
        AND NOT (later.origin='detached_task' AND EXISTS (
            SELECT 1 FROM task_run r JOIN task a ON a.id=r.task_id
            WHERE r.id=later.id AND a.workspace_id=$1
              AND a.created_by_thread_id=$2 AND a.created_by_turn_id=$8)))
  AND CASE WHEN ms.early IS NOT NULL THEN true ELSE (SELECT n<=2048 AND bytes<=262144 AND n=(SELECT count(*) FROM uncovered WHERE visible) FROM event_budget) END

-- Select the live tail and the deliveries named by retained checkpoint sources.
WITH head AS MATERIALIZED (
    SELECT c.id,c.operation_id
    FROM compaction_checkpoint c JOIN compaction_context h ON h.head=c.id AND h.owner=c.owner
    JOIN compaction_operation op ON op.id=c.operation_id AND op.owner=c.owner
    JOIN compaction_runner_plan p ON p.operation_id=op.id
    WHERE w.deliveries AND c.id=w.delivery_checkpoint AND h.thread_id=w.thread AND h.workspace_id=$1
      AND c.status='applied' AND c.proof_version=1 AND op.status='completed' AND op.outcome='applied'
      AND op.next_portion=c.portion+1 AND op.snapshot::jsonb #>> '{plan,coverage_domain}'='working_context'
      AND p.ready=1 AND p.reference_count BETWEEN 0 AND 2048
      AND p.reference_count=(SELECT count(*) FROM compaction_manifest m WHERE m.operation_id=op.id AND m.reference_only=1)
), boundary AS MATERIALIZED (
    SELECT max(t.insertion_ordinal) AS first FROM head h JOIN compaction_coverage c ON c.checkpoint_id=h.id
    JOIN public.turn t ON t.id=split_part(c.source_scope,':',2) AND t.thread_id=w.thread
    WHERE split_part(c.source_scope,':',1) IN ('input','event','context','item')
), retained AS MATERIALIZED (
    SELECT m.source_scope,m.source_thread FROM head h JOIN compaction_manifest m ON m.operation_id=h.operation_id AND m.reference_only=1
), included_event AS (
    SELECT i.proof_json::jsonb #>> '{acknowledgement,id}' AS id,
           i.proof_json::jsonb #>> '{acknowledgement,version}' AS version
    FROM head h JOIN compaction_checkpoint_import i ON i.checkpoint_id=h.id
    UNION ALL
    SELECT c.source_id,c.source_version FROM head h
    JOIN compaction_coverage c ON c.checkpoint_id=h.id WHERE starts_with(c.source_scope,'event:')
), event_floor AS MATERIALIZED (
    -- An event actually present in this snapshot is a safe lower bound on
    -- later inserts, including an atomic delivery on an older receiving turn.
    SELECT max(r.capture_order) AS n FROM included_event i
    CROSS JOIN LATERAL (SELECT capture_order,present,revision FROM compaction_event_revision WHERE source_id=i.id COLLATE "default" LIMIT 1) r
    WHERE r.present=1 AND i.version='event-revision:'||r.revision
), keep_turn AS MATERIALIZED (
    -- Keep local references (including transport copies) and the accepted
    -- delivery of each retained child turn.
    SELECT split_part(source_scope,':',2) AS id FROM retained WHERE source_thread=w.thread
    UNION
    SELECT d.delivered_turn_id FROM (SELECT DISTINCT source_thread,split_part(source_scope,':',2) AS id
        FROM retained WHERE source_thread<>w.thread) r JOIN task_run_turn rt ON rt.turn_id=r.id AND rt.thread_id=r.source_thread
    JOIN public.task_delivery d ON d.task_id=rt.task_id AND d.run_id=rt.run_id AND d.workspace_id=$1 AND d.target_thread_id=w.thread
)
SELECT d.id FROM boundary b JOIN public.turn t ON t.thread_id=w.thread AND t.insertion_ordinal>=b.first
CROSS JOIN LATERAL (SELECT id FROM public.task_delivery WHERE delivered_turn_id=t.id AND workspace_id=$1 AND target_thread_id=w.thread OFFSET 0) d
UNION
SELECT d.id FROM keep_turn k
JOIN public.task_delivery d ON d.delivered_turn_id=k.id AND d.workspace_id=$1 AND d.target_thread_id=w.thread
UNION
SELECT d.id FROM event_floor f CROSS JOIN boundary b
JOIN public.task_delivery d ON d.workspace_id=$1 AND d.target_thread_id=w.thread
WHERE d.delivered_turn_id IS NOT NULL AND (f.n IS NULL OR b.first IS NULL)
UNION
SELECT d.id FROM event_floor f
CROSS JOIN LATERAL (
    SELECT source_id,turn_id,item_id,projection_revision,revision FROM compaction_event_revision
    -- Match the partial expression index for both ends of the range.
    WHERE (CASE WHEN present=1 AND (projection_revision IS DISTINCT FROM revision
              OR starts_with(item_id,'task_delivery_result_')) THEN capture_order END)>f.n
      AND (CASE WHEN present=1 AND (projection_revision IS DISTINCT FROM revision
              OR starts_with(item_id,'task_delivery_result_')) THEN capture_order END)<=w.event_order
    OFFSET 0
) r
CROSS JOIN LATERAL (
    -- A projected completion names exactly one delivery, even if many results
    -- share the receiving turn. Only an unprojected completion needs its turn.
    SELECT id,delivered_turn_id FROM public.task_delivery
    WHERE r.projection_revision=r.revision AND id=substr(r.item_id,length('task_delivery_result_')+1)
      AND workspace_id=$1 AND target_thread_id=w.thread AND delivered_turn_id=r.turn_id
    UNION ALL
    SELECT id,delivered_turn_id FROM public.task_delivery
    WHERE r.projection_revision IS DISTINCT FROM r.revision
      AND workspace_id=$1 AND target_thread_id=w.thread AND delivered_turn_id=r.turn_id
) d
CROSS JOIN LATERAL (SELECT turn_id FROM public.turn_event WHERE id=r.source_id AND turn_id=d.delivered_turn_id AND thread_id=w.thread AND event_type='item/completed' OFFSET 0) e

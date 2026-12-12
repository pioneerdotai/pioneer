-- Sources for the ordinary selection predicate when the reader's MVCC view
-- changed. Each driving index range supplies at most its budget plus one.
-- Give each line room for its observed keys within the request-wide bound.
WITH lane AS MATERIALIZED (
    SELECT id,thread_id,created_at,insertion_ordinal,turn_kind,send_mode,message_revision
    FROM public.turn WHERE thread_id=w.thread AND id IS DISTINCT FROM w.excluded LIMIT (lim.budget+1)
), suffix AS MATERIALIZED (
    SELECT id,thread_id,created_at,insertion_ordinal,turn_kind,send_mode,message_revision
    FROM public.turn WHERE w.first IS NOT NULL AND insertion_ordinal>=w.first
    ORDER BY insertion_ordinal LIMIT (lim.budget+1)
), turn AS MATERIALIZED (
    SELECT * FROM lane WHERE (SELECT count(*) FROM lane)<=lim.budget
    UNION ALL
    SELECT * FROM suffix WHERE (SELECT count(*) FROM lane)>lim.budget
      AND thread_id=w.thread AND id IS DISTINCT FROM w.excluded
), task AS MATERIALIZED (
    SELECT a.* FROM turn t CROSS JOIN LATERAL (
        SELECT id,workspace_id,created_at,created_by_thread_id,created_by_turn_id FROM public.task
        WHERE workspace_id=$1 AND created_by_thread_id=w.thread AND created_by_turn_id=t.id
        LIMIT (lim.budget+1)
    ) a WHERE NOT w.deliveries LIMIT (lim.budget+1)
), delivery_keys AS MATERIALIZED (
    SELECT hit.id FROM lane t CROSS JOIN LATERAL (
        SELECT id FROM public.task_delivery WHERE workspace_id=$1 AND target_thread_id=w.thread
          AND delivered_turn_id=t.id LIMIT (lim.budget+1)
    ) hit WHERE w.deliveries AND (SELECT count(*) FROM lane)<=lim.budget
      AND (w.cutoff IS NULL OR t.created_at<w.cutoff)
    UNION ALL
    SELECT id FROM public.task_delivery WHERE w.deliveries AND (SELECT count(*) FROM lane)>lim.budget
      AND workspace_id=$1 AND target_thread_id=w.thread AND delivered_turn_id IS NOT NULL
    LIMIT (lim.budget+1)
), task_delivery AS MATERIALIZED (
    SELECT d.* FROM delivery_keys k CROSS JOIN LATERAL (
        SELECT id,task_id,run_id,created_at,workspace_id,target_thread_id,delivered_turn_id,status
        FROM public.task_delivery WHERE id=k.id LIMIT 1
    ) d
), recent AS MATERIALIZED (
    SELECT 't' AS kind,turn_id AS id FROM public.compaction_turn_creation WHERE sequence>w.turn_order
    UNION ALL SELECT 'i',source_id FROM public.compaction_input_revision WHERE capture_order>w.input_order
    UNION ALL SELECT 'e',source_id FROM public.compaction_event_revision WHERE capture_order>w.event_order
    UNION ALL SELECT 'c',source_id FROM public.compaction_source_revision WHERE capture_order>w.context_order
    LIMIT (lim.budget+1)
), local_keys AS MATERIALIZED (
    -- If even the recent global range overflows, a small lane (including
    -- an empty first launch) is independently enumerable by its turn IDs.
    SELECT 't' AS kind,id FROM lane
    UNION ALL
    SELECT k.kind,k.id FROM lane t CROSS JOIN LATERAL (
        (SELECT 'i' AS kind,id FROM turn_input WHERE turn_id=t.id LIMIT (lim.budget+1))
        UNION ALL (SELECT 'e',id FROM turn_event WHERE turn_id=t.id LIMIT (lim.budget+1))
        UNION ALL (SELECT 'c',id FROM turn_llm_context WHERE turn_id=t.id LIMIT (lim.budget+1))
    ) k LIMIT (lim.budget+1)
), candidate AS MATERIALIZED (
    SELECT * FROM recent WHERE (SELECT count(*) FROM recent)<=lim.budget
    UNION ALL SELECT * FROM local_keys WHERE (SELECT count(*) FROM recent)>lim.budget
), compaction_turn_creation AS MATERIALIZED (
    SELECT r.* FROM candidate k CROSS JOIN LATERAL (
        SELECT sequence,turn_id FROM public.compaction_turn_creation WHERE turn_id=k.id LIMIT 1
    ) r WHERE k.kind='t'
), compaction_input_revision AS MATERIALIZED (
    SELECT r.* FROM candidate k CROSS JOIN LATERAL (
        SELECT source_id,turn_id,present,capture_order FROM public.compaction_input_revision WHERE source_id=k.id LIMIT 1
    ) r WHERE k.kind='i'
), compaction_event_revision AS MATERIALIZED (
    SELECT r.* FROM candidate k CROSS JOIN LATERAL (
        SELECT source_id,turn_id,present,capture_order,revision,projection_revision,projection_kind,item_id FROM public.compaction_event_revision WHERE source_id=k.id LIMIT 1
    ) r WHERE k.kind='e'
), compaction_source_revision AS MATERIALIZED (
    SELECT r.* FROM candidate k CROSS JOIN LATERAL (
        SELECT source_id,turn_id,present,capture_order FROM public.compaction_source_revision WHERE source_id=k.id LIMIT 1
    ) r WHERE k.kind='c'
)
SELECT CASE WHEN
    CASE WHEN w.deliveries THEN
        (SELECT count(*) FROM delivery_keys)>lim.budget OR
        ((SELECT count(*) FROM recent)>lim.budget AND (SELECT count(*) FROM local_keys)>lim.budget)
    ELSE
        ((SELECT count(*) FROM lane)>lim.budget AND (w.first IS NULL OR (SELECT count(*) FROM suffix)>lim.budget))
        OR (SELECT count(*) FROM task)>lim.budget
    END
    THEN NULL ELSE ({mismatch}) END AS changed

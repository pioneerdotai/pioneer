-- The four range probes use capture-order indexes, then resolve only those
-- new keys against the lane. Edits/deletions use the separate source epochs.
SELECT EXISTS (
    SELECT 1 FROM compaction_turn_creation r JOIN public.turn t ON t.id=r.turn_id
    WHERE r.sequence>w.turn_order AND t.thread_id=w.thread AND t.id IS DISTINCT FROM w.excluded
      AND (w.cutoff IS NULL OR t.created_at<w.cutoff)
    UNION ALL
    SELECT 1 FROM compaction_input_revision r JOIN public.turn t ON t.id=r.turn_id
    JOIN turn_input i ON i.turn_id=t.id AND i.id=r.source_id
    WHERE r.present=1 AND r.capture_order>w.input_order AND t.thread_id=w.thread
      AND t.id IS DISTINCT FROM w.excluded AND (w.cutoff IS NULL OR
          (t.created_at<w.cutoff AND (i.created_at<w.cutoff OR t.message_revision>0)))
    UNION ALL
    SELECT 1 FROM compaction_event_revision r JOIN public.turn t ON t.id=r.turn_id
    JOIN turn_event e ON e.turn_id=t.id AND e.id=r.source_id
    WHERE r.present=1 AND r.capture_order>w.event_order AND t.thread_id=w.thread
      -- The causal projector drops this Task card's user-role status update.
      -- Use the exact typed event revision and its admitted run relationship.
      AND (w.causal AND e.event_type='item/updated' AND r.revision=1
          AND r.projection_revision=r.revision AND r.projection_kind='task_card_update'
          AND r.item_id='task_run_'||t.id AND EXISTS (
              SELECT 1 FROM public.task_run run JOIN public.task a ON a.id=run.task_id
              WHERE run.id=t.id AND a.workspace_id=$1 AND a.created_by_thread_id=w.thread
                AND a.created_by_turn_id=w.excluded)) IS NOT TRUE
      AND t.id IS DISTINCT FROM w.excluded AND (w.cutoff IS NULL OR
          (t.created_at<w.cutoff AND (e.created_at<w.cutoff OR e.event_type IN ('turn/message/edited','turn/message/deleted'))))
    UNION ALL
    SELECT 1 FROM compaction_source_revision r JOIN public.turn t ON t.id=r.turn_id
    JOIN turn_llm_context c ON c.turn_id=t.id AND c.id=r.source_id
    WHERE r.present=1 AND r.capture_order>w.context_order AND t.thread_id=w.thread
      AND t.id IS DISTINCT FROM w.excluded AND (w.cutoff IS NULL OR (t.created_at<w.cutoff AND c.created_at<w.cutoff))
) AS changed

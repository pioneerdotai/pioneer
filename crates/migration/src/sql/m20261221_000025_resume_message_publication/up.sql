-- PostgreSQL fires AFTER triggers of the same kind in name order. Run after
-- compaction_item_epoch_update and compaction_item_update. Keep the broad
-- epoch for dispatch, grants and in-flight snapshots. Advance only a current
-- continuation, and only for the first completion of an unchanged new input.
CREATE FUNCTION compaction_resume_message_publication() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    UPDATE compaction_context c
       SET history_resume = jsonb_set(c.history_resume, '{epoch}', to_jsonb(e.version))
      FROM turn t JOIN compaction_projection_epoch e ON e.thread_id=t.thread_id
     WHERE t.id=NEW.turn_id AND c.thread_id=t.thread_id
       AND c.history_resume->>'head'=c.head
       AND c.history_resume->'epoch'=to_jsonb(e.version-1)
       AND EXISTS (SELECT 1 FROM compaction_item_revision r
                   WHERE r.source_id=NEW.id AND r.turn_id=t.id AND r.revision=2 AND r.present=1)
       -- The reader will revisit this entire turn from its append journal.
       -- Use JSON numeric comparisons so malformed cursors fail closed.
       AND jsonb_typeof(c.history_resume#>'{orders,0}')='number'
       AND EXISTS (SELECT 1 FROM turn_input i JOIN compaction_input_revision r
                   ON r.source_id=i.id AND r.turn_id=i.turn_id
                   WHERE i.turn_id=t.id AND r.capture_thread=t.thread_id
                     AND r.revision=1 AND r.present=1
                     AND to_jsonb(r.capture_order)>c.history_resume#>'{orders,0}');
    RETURN NEW;
END $$;

CREATE TRIGGER compaction_resume_message_publication AFTER UPDATE OF status ON turn_item
FOR EACH ROW WHEN (
    OLD.item_type='user_message' AND NEW.item_type=OLD.item_type
    AND OLD.status='in_progress' AND NEW.status='completed'
    AND NEW.id=OLD.id AND NEW.turn_id=OLD.turn_id AND NEW.item_id=OLD.item_id
    AND NEW.payload_payload_id IS NOT DISTINCT FROM OLD.payload_payload_id
    AND NEW.payload::text IS NOT DISTINCT FROM OLD.payload::text
) EXECUTE FUNCTION compaction_resume_message_publication();

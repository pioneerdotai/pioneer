-- Stamp the existing journal row before insertion. No second write or
-- application-level stream of changes. Tombstones can outlive their turn.
CREATE FUNCTION compaction_capture_thread() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    SELECT thread_id INTO NEW.capture_thread FROM public.turn WHERE id=NEW.turn_id;
    RETURN NEW;
END $$;
CREATE TRIGGER capture_thread BEFORE INSERT ON compaction_input_revision
    FOR EACH ROW EXECUTE FUNCTION compaction_capture_thread();
CREATE TRIGGER capture_thread BEFORE INSERT ON compaction_event_revision
    FOR EACH ROW EXECUTE FUNCTION compaction_capture_thread();
CREATE TRIGGER capture_thread BEFORE INSERT ON compaction_source_revision
    FOR EACH ROW EXECUTE FUNCTION compaction_capture_thread();

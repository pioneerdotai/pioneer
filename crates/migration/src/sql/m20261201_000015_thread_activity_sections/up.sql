ALTER TABLE workspace ADD CONSTRAINT workspace_recent_window_hours_range
    CHECK (recent_window_hours BETWEEN 1 AND 8760);

-- The initial pass uses one workspace/ID traversal for all three lists.
-- Include the activity timestamp and access class for that bounded keyset read.
CREATE INDEX idx_thread_sections_page ON thread (workspace_id, id)
    INCLUDE (last_activity_at, access_class) WHERE sidebar_visibility = 'visible';

CREATE FUNCTION pioneer_record_thread_activity(thread_key text, activity_epoch bigint)
RETURNS void LANGUAGE sql AS $$
    UPDATE thread
    SET last_activity_at = activity_epoch
    WHERE id = thread_key AND sidebar_visibility = 'visible'
      AND (last_activity_at IS NULL OR last_activity_at < activity_epoch)
$$;

CREATE FUNCTION pioneer_record_message_activity() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.published_at > 0 AND
        (TG_OP = 'INSERT' OR OLD.published_at IS DISTINCT FROM NEW.published_at) THEN
        PERFORM pioneer_record_thread_activity(NEW.thread_id, NEW.published_at);
    END IF;
    RETURN NULL;
END;
$$;

CREATE TRIGGER thread_activity_on_publication AFTER INSERT OR UPDATE OF published_at
    ON unread_message_position FOR EACH ROW EXECUTE FUNCTION pioneer_record_message_activity();

CREATE FUNCTION pioneer_record_turn_activity() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.turn_kind = 'conversation'
        AND NEW.status IN ('in_progress', 'completed', 'failed', 'interrupted', 'blocked')
        AND (TG_OP = 'INSERT' OR OLD.status IS DISTINCT FROM NEW.status) THEN
        PERFORM pioneer_record_thread_activity(NEW.thread_id, floor(extract(epoch FROM
            CASE WHEN TG_OP = 'INSERT' THEN NEW.created_at ELSE NEW.updated_at END))::bigint);
    END IF;
    RETURN NULL;
END;
$$;

CREATE TRIGGER thread_activity_on_turn AFTER INSERT OR UPDATE OF status
    ON turn FOR EACH ROW EXECUTE FUNCTION pioneer_record_turn_activity();

CREATE FUNCTION pioneer_record_run_activity() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    root_key text;
BEGIN
    IF NEW.status NOT IN ('starting', 'running', 'succeeded', 'failed', 'blocked', 'cancelled', 'timed_out', 'waiting_review')
        OR (TG_OP = 'UPDATE' AND OLD.status IS NOT DISTINCT FROM NEW.status) THEN
        RETURN NULL;
    END IF;
    -- Dispatch can be cancelled before RunStarted. The claim (starting)
    -- writes heartbeat_at as durable evidence even when started_at is absent.
    IF NEW.status NOT IN ('starting', 'running')
        AND NEW.started_at IS NULL AND NEW.heartbeat_at IS NULL THEN
        IF TG_OP = 'INSERT' THEN
            RETURN NULL;
        END IF;
        IF OLD.status NOT IN ('starting', 'running') THEN
            RETURN NULL;
        END IF;
    END IF;
    -- Match task_scope_query's causal-thread selection, including nested tasks
    -- and tasks whose creator is recorded as a turn.
    SELECT CASE WHEN origin.access_class = 'internal' THEN lineage.root_thread_id ELSE origin.id END
    INTO root_key
    FROM task member
    JOIN task root ON root.id = COALESCE(member.root_task_id, member.id)
        AND root.workspace_id = member.workspace_id AND root.root_task_id IS NULL
    LEFT JOIN turn creator ON creator.id = root.created_by_turn_id
    JOIN thread origin ON origin.id = COALESCE(root.created_by_thread_id,
        CASE WHEN root.owner_kind = 'thread' THEN root.owner_id END, creator.thread_id)
        AND origin.workspace_id = member.workspace_id
    LEFT JOIN thread_lineage lineage ON lineage.child_thread_id = origin.id
    JOIN thread display ON display.id =
        CASE WHEN origin.access_class = 'internal' THEN lineage.root_thread_id ELSE origin.id END
        AND display.workspace_id = member.workspace_id
        AND display.access_class IN ('workspace', 'private')
    LEFT JOIN task_execution_admission admission ON admission.task_id = member.id
    WHERE member.id = NEW.task_id
      AND (admission.task_id IS NULL OR admission.root_thread_id = display.id)
      AND (root.created_by_turn_id IS NULL OR (
        creator.id IS NOT NULL AND creator.thread_id = origin.id
      ));
    PERFORM pioneer_record_thread_activity(root_key, floor(extract(epoch FROM CASE
        WHEN NEW.status = 'running' THEN COALESCE(NEW.started_at, NEW.updated_at)
        WHEN NEW.status = 'starting' THEN NEW.updated_at
        ELSE COALESCE(NEW.completed_at, NEW.updated_at)
    END))::bigint);
    RETURN NULL;
END;
$$;

CREATE TRIGGER thread_activity_on_run AFTER INSERT OR UPDATE OF status
    ON task_run FOR EACH ROW EXECUTE FUNCTION pioneer_record_run_activity();

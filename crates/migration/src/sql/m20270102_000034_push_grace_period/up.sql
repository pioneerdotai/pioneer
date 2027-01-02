-- Schedule once, before fan-out. The worker rechecks the recipient's read
-- position or inbox receipt at handoff. Neither pagination nor a delivery
-- retry inserts another event, and a duplicate publication cannot extend it.
CREATE FUNCTION push_schedule_initial() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    category text := NEW.source_info->>'type';
    grace_seconds integer;
BEGIN
    -- Personal task receipts have no source_info. Match the worker's failure
    -- classification, including an error payload on a successful run.
    IF NEW.run_id IS NOT NULL THEN
        SELECT CASE WHEN r.status IN ('failed', 'timed_out') OR u.payload_json->>'error' IS NOT NULL
                    THEN 'task.failed' ELSE 'task.completed' END
          INTO category
          FROM user_notification_outbox u JOIN task_run r ON r.id = u.run_id
         WHERE u.id = NEW.receipt_id AND u.run_id = NEW.run_id;
    END IF;

    -- Queue deadlines are whole Unix seconds. Round up so clients get the
    -- full read window; failures become due in one to two seconds.
    grace_seconds := CASE
        WHEN category IN ('turn.completed', 'message.mentioned') THEN 3
        WHEN category IN ('task.completed', 'workflow.completed') THEN 5
        WHEN category IN ('turn.failed', 'task.failed', 'workflow.failed') THEN 1
        ELSE 0  -- approvals, input and review requests remain immediate
    END;
    IF grace_seconds > 0 THEN
        NEW.next_at := greatest(NEW.next_at,
            ceil(extract(epoch FROM clock_timestamp()))::bigint + grace_seconds);
    END IF;
    RETURN NEW;
END; $$;

-- Zero disables fan-out, notably for subscription-specific dismiss commands.
CREATE TRIGGER push_initial_deadline BEFORE INSERT ON push_event
    FOR EACH ROW WHEN (NEW.next_at > 0) EXECUTE FUNCTION push_schedule_initial();

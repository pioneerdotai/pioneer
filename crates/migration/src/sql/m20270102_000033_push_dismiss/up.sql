-- Scope a read to its recipient and visible thread, even for nested workflows.
CREATE INDEX idx_push_read_thread ON push_event
 (principal_id, (coalesce(source_info->>'rootId',source_info->>'threadId')));
CREATE INDEX idx_push_read_review ON push_event ((source_info->>'runId'))
 WHERE source_info->>'type'='task.review_requested';
CREATE INDEX idx_push_dismiss_pending ON push_delivery (updated_at,device_id)
 WHERE failure_class='dismiss_pending';

-- Positive evidence only. A missing row, a revoked permission or an expired
-- delivery window is not a read. Shared by reconciliation and live transitions.
CREATE FUNCTION push_was_read(e push_event) RETURNS boolean LANGUAGE plpgsql STABLE AS $$
DECLARE src jsonb := e.source_info; category text := src->>'type';
 t text := coalesce(src->>'rootId',src->>'threadId'); v text := src->>'turnId';
BEGIN
 IF e.run_id IS NOT NULL THEN
   RETURN EXISTS (SELECT FROM task_run_read WHERE principal_id=e.principal_id AND run_id=e.run_id)
     OR EXISTS (SELECT FROM user_notification_outbox u WHERE u.id=e.receipt_id
        AND u.recipient_principal_id=e.principal_id AND u.run_id=e.run_id AND u.acknowledged_at IS NOT NULL);
 ELSIF category IN ('input.requested','approval.requested') THEN
   RETURN EXISTS (SELECT FROM cli_runtime_pending_request r WHERE r.request_id=src->>'requestId'
     AND r.runtime_id=src->>'runtimeId' AND r.workspace_id=e.workspace_id
     AND r.thread_id=src->>'executionThreadId' AND r.turn_id=v AND r.initiating_principal_id=e.principal_id
     AND (extract(epoch FROM r.created_at)*1000000)::bigint=(src->>'createdMicros')::bigint
     AND (r.response_json IS NOT NULL OR r.resolved_at IS NOT NULL OR r.status IN ('expired','cancelled')));
 ELSIF category='task.review_requested' THEN
   RETURN EXISTS (SELECT FROM task_run r WHERE r.id=src->>'runId' AND r.task_id=src->>'taskId'
     AND (r.status<>'waiting_review' OR EXISTS (SELECT FROM task_event x WHERE x.run_id=r.id
        AND x.task_id=r.task_id AND x.event_type='task/run/entered_review' AND x.sequence>(src->>'sequence')::bigint)
       OR EXISTS (SELECT FROM task_result_candidate q WHERE q.run_id=r.id AND q.task_id=r.task_id
         AND q.resolved_at IS NOT NULL AND q.round=(SELECT max(round) FROM task_result_candidate WHERE run_id=r.id))));
 ELSIF category IN ('workflow.completed','workflow.failed') THEN
   IF t<>src->>'threadId' THEN
     WITH RECURSIVE chain AS (
       SELECT l.* FROM thread_lineage l WHERE l.child_thread_id=src->>'threadId' AND l.root_thread_id=t AND l.depth>0
       UNION ALL SELECT p.* FROM chain c JOIN thread_lineage p ON p.child_thread_id=c.parent_thread_id
         WHERE p.root_thread_id=t AND p.depth=c.depth-1 AND p.depth>0
     ) SELECT created_by_turn_id INTO v FROM chain WHERE depth=1 AND parent_thread_id=t AND created_by_thread_id=t;
   END IF;
 ELSIF category IS NULL OR category NOT IN ('turn.completed','turn.failed','message.mentioned') THEN
   RETURN false;
 END IF;
 -- Never use just unread_count or the originating user block for an answer.
 -- A workflow may finish long after its visible anchor was first on screen.
 RETURN EXISTS (
   SELECT FROM thread_read_cursor u JOIN LATERAL (
     SELECT k.sort_key,k.updated_at FROM thread_timeline_block k
     WHERE k.thread_id=t AND k.turn_id=v AND k.workspace_id=e.workspace_id AND
       CASE WHEN category='message.mentioned' THEN k.block_kind='user_message'
            WHEN category IN ('workflow.completed','workflow.failed') THEN k.block_kind IN ('user_message','assistant_message')
            WHEN category='turn.failed' AND src ? 'composerDeliveryId' THEN k.block_kind='detached_task_run'
            ELSE k.block_kind='assistant_message' END
     ORDER BY k.sort_key DESC LIMIT 1
   ) last_block ON true
   WHERE u.thread_id=t AND u.principal_id=e.principal_id AND last_block.sort_key<=u.last_read_sort_key
     AND (category NOT IN ('workflow.completed','workflow.failed') OR u.updated_at>=e.created_at)
     AND (NOT (src ? 'composerDeliveryId') OR u.updated_at>=last_block.updated_at)
 );
END; $$;

-- Only touch the affected source. An in-flight POST can already have reached
-- Expo. Fence its completion and stop retries; there is no HTTP in this write.
CREATE FUNCTION push_mark_dismiss() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE actor text; thread_key text; run_key text; source_hash text; review_key text;
BEGIN
 CASE TG_TABLE_NAME
 WHEN 'thread_read_cursor' THEN actor:=NEW.principal_id; thread_key:=NEW.thread_id;
 WHEN 'task_run_read' THEN actor:=NEW.principal_id; run_key:=NEW.run_id;
 WHEN 'user_notification_outbox' THEN actor:=NEW.recipient_principal_id; run_key:=NEW.run_id;
 WHEN 'cli_runtime_pending_request' THEN
   actor:=NEW.initiating_principal_id;
   source_hash:=encode(sha256(convert_to(jsonb_build_array('request',NEW.runtime_id,NEW.request_id,
     (extract(epoch FROM NEW.created_at)*1000000)::bigint)::text,'UTF8')),'hex');
 WHEN 'task_result_candidate' THEN review_key:=NEW.run_id;
 WHEN 'task_run' THEN review_key:=NEW.id;
 END CASE;
 UPDATE push_delivery j SET failure_class='dismiss_pending',next_at=0,claim=NULL,updated_at=clock_timestamp()
 FROM push_event e WHERE j.event_id=e.event_id AND j.attempts>0
   AND (j.failure_class IN ('accepted','retry') OR j.claim IS NOT NULL)
   AND ((e.principal_id=actor AND (
         (coalesce(e.source_info->>'rootId',e.source_info->>'threadId')=thread_key
          AND e.source_info->>'type' IN ('turn.completed','turn.failed','message.mentioned',
                                         'workflow.completed','workflow.failed'))
         OR e.run_id=run_key OR e.source_key=source_hash))
     OR (e.source_info->>'type'='task.review_requested' AND e.source_info->>'runId'=review_key))
   AND push_was_read(e);
 RETURN NULL;
END; $$;
CREATE TRIGGER push_cursor_read AFTER INSERT OR UPDATE OF last_read_sort_key ON thread_read_cursor
 FOR EACH ROW EXECUTE FUNCTION push_mark_dismiss();
CREATE TRIGGER push_inbox_read AFTER INSERT ON task_run_read FOR EACH ROW EXECUTE FUNCTION push_mark_dismiss();
CREATE TRIGGER push_receipt_read AFTER UPDATE OF acknowledged_at ON user_notification_outbox
 FOR EACH ROW WHEN (NEW.acknowledged_at IS NOT NULL AND OLD.acknowledged_at IS NULL) EXECUTE FUNCTION push_mark_dismiss();
CREATE TRIGGER push_request_answer AFTER UPDATE OF status,response_json,resolved_at ON cli_runtime_pending_request
 FOR EACH ROW WHEN (OLD.status='pending' AND (NEW.status<>'pending' OR NEW.response_json IS NOT NULL OR NEW.resolved_at IS NOT NULL))
 EXECUTE FUNCTION push_mark_dismiss();
CREATE TRIGGER push_candidate_done AFTER UPDATE OF resolved_at ON task_result_candidate
 FOR EACH ROW WHEN (NEW.resolved_at IS NOT NULL AND OLD.resolved_at IS NULL) EXECUTE FUNCTION push_mark_dismiss();
CREATE TRIGGER push_review_done AFTER UPDATE OF status ON task_run
 FOR EACH ROW WHEN (OLD.status='waiting_review' AND NEW.status<>'waiting_review') EXECUTE FUNCTION push_mark_dismiss();

-- Freeze one small batch for the exact original binding. next_at=0 on the
-- event skips normal fan-out; only this one delivery can ever be claimed.
CREATE FUNCTION push_dismiss_page(n bigint) RETURNS void LANGUAGE plpgsql AS $$
DECLARE first_job push_delivery; targets text[]; command_id text;
BEGIN
 SELECT * INTO first_job FROM push_delivery WHERE failure_class='dismiss_pending'
   AND updated_at<=to_timestamp(n-2) ORDER BY updated_at LIMIT 1 FOR UPDATE SKIP LOCKED;
 IF NOT FOUND THEN RETURN; END IF;
 command_id:=gen_random_uuid()::text;
 SELECT array_agg(batch.event_id ORDER BY batch.event_id) INTO targets FROM (
   SELECT event_id FROM push_delivery WHERE failure_class='dismiss_pending'
     AND device_id=first_job.device_id AND revision=first_job.revision AND subscription_id=first_job.subscription_id
   ORDER BY updated_at,event_id LIMIT 48 FOR UPDATE SKIP LOCKED
 ) batch;
 UPDATE push_delivery SET failure_class='dismiss_queued',updated_at=now()
   WHERE event_id=ANY(targets) AND subscription_id=first_job.subscription_id
     AND device_id=first_job.device_id AND revision=first_job.revision;
 INSERT INTO push_event(event_id,principal_id,workspace_id,binding_snapshot,source_info,next_at,expires_at,cleanup_at)
 SELECT command_id,e.principal_id,e.workspace_id,e.binding_snapshot,
   jsonb_build_object('type','notification.dismiss','eventIds',targets),0,n+900,n+3600
 FROM push_event e WHERE e.event_id=first_job.event_id;
 INSERT INTO push_delivery(event_id,subscription_id,device_id,revision,next_at)
 VALUES(command_id,first_job.subscription_id,first_job.device_id,first_job.revision,n);
END; $$;
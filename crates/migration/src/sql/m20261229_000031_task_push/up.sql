-- One receipt already exists when the delivery projector commits its winner.
-- Use a visibility snapshot, not wall-clock ordering, for concurrent bindings.
CREATE FUNCTION push_capture() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE n bigint := floor(extract(epoch FROM clock_timestamp()));
BEGIN
 INSERT INTO push_event(event_id,run_id,principal_id,task_id,workspace_id,receipt_id,binding_snapshot,task_sequence,next_at,expires_at,cleanup_at)
 SELECT gen_random_uuid()::text,u.run_id,u.recipient_principal_id,u.task_id,u.workspace_id,u.id,
        pg_current_snapshot()::text,coalesce((SELECT max(sequence) FROM task_event WHERE task_id=u.task_id),0),
        n, floor(extract(epoch FROM NEW.delivered_at))+3600,n+604800
 FROM user_notification_outbox u WHERE u.id=NEW.delivered_notification_id
 AND u.task_delivery_id=NEW.id AND u.recipient_principal_id=NEW.target_user_id
 AND u.workspace_id=NEW.workspace_id AND u.run_id=NEW.run_id AND u.task_id=NEW.task_id
 AND u.status='delivered' AND u.acknowledged_at IS NULL
 AND EXISTS (SELECT 1 FROM push_binding b WHERE b.principal_id=u.recipient_principal_id AND b.secret_ref IS NOT NULL)
 ON CONFLICT (run_id,principal_id) DO NOTHING;
 RETURN NULL;
END; $$;
CREATE TRIGGER push_capture_result AFTER UPDATE ON task_delivery FOR EACH ROW
 WHEN (NEW.mode='user_notification' AND NEW.status='delivered' AND OLD.status='delivering')
 EXECUTE FUNCTION push_capture();

-- The old capability remains usable exclusively for DELETE, including on FK cascades.
CREATE FUNCTION push_detach() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE n bigint := floor(extract(epoch FROM clock_timestamp()));
BEGIN
 IF OLD.secret_ref IS NOT NULL AND (TG_OP='DELETE' OR OLD.secret_ref IS DISTINCT FROM NEW.secret_ref) THEN
   INSERT INTO push_revocation(secret_ref,origin,subscription_id,next_at,expires_at)
   VALUES(OLD.secret_ref,OLD.origin,OLD.subscription_id,n,n+86400) ON CONFLICT DO NOTHING;
   DELETE FROM push_delivery WHERE device_id=OLD.device_id AND revision=OLD.revision;
 END IF;
 RETURN NULL;
END; $$;
CREATE TRIGGER push_detach_binding AFTER DELETE OR UPDATE ON push_binding FOR EACH ROW EXECUTE FUNCTION push_detach();

CREATE FUNCTION push_forget(k text) RETURNS void LANGUAGE sql AS $$
 UPDATE push_binding SET revision=revision+1,last_id=subscription_id,subscription_id=NULL,secret_ref=NULL,
 origin=NULL,session_id=NULL,bound_tx=NULL,updated_at=now() WHERE secret_ref=k
$$;
CREATE FUNCTION push_invalidate() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF TG_TABLE_NAME='auth_session' THEN
   PERFORM push_forget(secret_ref) FROM push_binding WHERE session_id=OLD.id;
 ELSIF TG_TABLE_NAME='device' THEN
   PERFORM push_forget(secret_ref) FROM push_binding WHERE device_id=OLD.id;
 ELSE
   PERFORM push_forget(secret_ref) FROM push_binding WHERE principal_id=OLD.id AND secret_ref IS NOT NULL;
 END IF;
 RETURN NULL;
END; $$;
CREATE TRIGGER push_session_stop AFTER UPDATE ON auth_session FOR EACH ROW
 WHEN (OLD.status='active' AND (NEW.status<>'active' OR NEW.revoked_at IS NOT NULL)) EXECUTE FUNCTION push_invalidate();
CREATE TRIGGER push_session_delete AFTER DELETE ON auth_session FOR EACH ROW EXECUTE FUNCTION push_invalidate();
CREATE TRIGGER push_device_stop AFTER UPDATE ON device FOR EACH ROW
 WHEN (OLD.status='active' AND (NEW.status<>'active' OR NEW.revoked_at IS NOT NULL)) EXECUTE FUNCTION push_invalidate();
CREATE TRIGGER push_principal_stop AFTER UPDATE ON gateway_principal FOR EACH ROW
 WHEN (OLD.status='active' AND (NEW.status<>'active' OR NEW.removed_at IS NOT NULL)) EXECUTE FUNCTION push_invalidate();

-- Re-admit under identity locks after the remote challenge. A uniqueness
-- conflict rolls back just this function, including its revocation trigger.
CREATE FUNCTION push_transition(g text,p text,d text,s text,o text,op text,sub text,rev bigint,k text)
RETURNS jsonb LANGUAGE plpgsql AS $$
DECLARE b push_binding;
BEGIN
 PERFORM 1 FROM auth_session x JOIN device y ON y.id=x.device_id JOIN gateway_principal z ON z.id=x.principal_id
 WHERE x.id=s AND x.gateway_id=g AND x.principal_id=p AND x.device_id=d AND x.status='active'
 AND x.activated_at IS NOT NULL AND x.revoked_at IS NULL AND (x.refresh_expires_at IS NULL OR x.refresh_expires_at>now())
 AND y.gateway_id=g AND y.principal_id=p AND y.status='active' AND y.revoked_at IS NULL
 AND z.gateway_id=g AND z.kind IN ('user','superuser') AND z.status='active' AND z.removed_at IS NULL
 FOR SHARE OF x,y,z;
 IF NOT FOUND THEN RETURN '{"error":"policy_denied"}'; END IF;
 INSERT INTO push_binding(gateway_id,principal_id,device_id) VALUES(g,p,d) ON CONFLICT DO NOTHING;
 SELECT * INTO b FROM push_binding WHERE device_id=d AND gateway_id=g AND principal_id=p FOR UPDATE;
 IF NOT FOUND THEN RETURN '{"error":"policy_denied"}'; END IF;
 IF b.secret_ref IS NOT NULL AND b.origin IS DISTINCT FROM o THEN
   PERFORM push_forget(b.secret_ref);
   SELECT * INTO STRICT b FROM push_binding WHERE device_id=d;
 END IF;
 IF op='bind' THEN
   IF o IS NULL THEN RETURN '{"error":"policy_denied"}'; END IF;
   IF b.subscription_id IS DISTINCT FROM sub THEN
     IF rev<>b.revision OR b.last_id IS NOT DISTINCT FROM sub OR EXISTS(SELECT FROM push_revocation WHERE origin=o AND subscription_id=sub)
     THEN RETURN '{"error":"conflict"}'; END IF;
     UPDATE push_binding SET revision=revision+1,last_id=subscription_id,subscription_id=sub,origin=o,secret_ref=k,
       bound_tx=pg_current_xact_id()::text,session_id=s,updated_at=now() WHERE device_id=d RETURNING * INTO b;
   ELSE
     UPDATE push_binding SET session_id=s WHERE device_id=d;
   END IF;
 ELSIF op='unbind' THEN
   IF b.subscription_id=sub AND rev=b.revision THEN
     PERFORM push_forget(b.secret_ref);
     SELECT * INTO STRICT b FROM push_binding WHERE device_id=d;
   ELSIF NOT (b.subscription_id IS NULL AND b.last_id IS NOT DISTINCT FROM sub AND rev=b.revision-1)
   THEN RETURN '{"error":"conflict"}'; END IF;
 END IF;
 RETURN jsonb_build_object('revision',b.revision,'subscription',b.subscription_id,'secret',b.secret_ref);
EXCEPTION WHEN unique_violation THEN RETURN '{"error":"conflict"}';
END; $$;

-- next_at doubles as the claim deadline. A completed queue entry leaves
-- the active range of the index. Only one bounded page per pass.
CREATE FUNCTION push_page(o text,n bigint) RETURNS void LANGUAGE plpgsql AS $$
DECLARE e push_event; r push_binding; i integer:=0; last_device text;
BEGIN
 PERFORM push_forget(b.secret_ref) FROM push_binding b JOIN auth_session s ON s.id=b.session_id
 WHERE b.secret_ref IS NOT NULL AND (b.origin IS DISTINCT FROM o OR s.refresh_expires_at<=now()) LIMIT 32;
 DELETE FROM push_event WHERE event_id IN (SELECT event_id FROM push_event WHERE cleanup_at<=n LIMIT 32 FOR UPDATE SKIP LOCKED);
 SELECT * INTO e FROM push_event WHERE next_at BETWEEN 1 AND n ORDER BY next_at LIMIT 1 FOR UPDATE SKIP LOCKED;
 IF NOT FOUND THEN RETURN; END IF;
 IF e.expires_at>n THEN
   FOR r IN SELECT * FROM push_binding WHERE principal_id=e.principal_id AND device_id>coalesce(e.cursor_id,'')
       AND origin=o AND secret_ref IS NOT NULL ORDER BY device_id LIMIT 32 LOOP
     i:=i+1; last_device:=r.device_id;
     IF pg_visible_in_snapshot(r.bound_tx::xid8,e.binding_snapshot::pg_snapshot) THEN
       INSERT INTO push_delivery(event_id,subscription_id,device_id,revision,next_at)
       VALUES(e.event_id,r.subscription_id,r.device_id,r.revision,n) ON CONFLICT DO NOTHING;
     END IF;
   END LOOP;
 END IF;
 UPDATE push_event SET cursor_id=last_device,next_at=CASE WHEN i=32 THEN n ELSE 0 END,updated_at=now() WHERE event_id=e.event_id;
END; $$;

CREATE FUNCTION push_claim(n bigint,c text,prefer_delete boolean) RETURNS jsonb LANGUAGE plpgsql AS $$
DECLARE v push_revocation; j push_delivery; e push_event;
BEGIN
 IF prefer_delete THEN
  UPDATE push_revocation SET claim=c,next_at=n+45,attempts=attempts+1,updated_at=now()
  WHERE secret_ref=(SELECT secret_ref FROM push_revocation WHERE next_at<=n ORDER BY next_at LIMIT 1 FOR UPDATE SKIP LOCKED)
  RETURNING * INTO v;
  IF FOUND THEN RETURN to_jsonb(v); END IF;
 END IF;
 UPDATE push_delivery SET claim=c,next_at=n+45,attempts=attempts+1,updated_at=now()
 WHERE (event_id,subscription_id)=(SELECT event_id,subscription_id FROM push_delivery WHERE next_at BETWEEN 1 AND n ORDER BY next_at LIMIT 1 FOR UPDATE SKIP LOCKED)
 RETURNING * INTO j;
 IF NOT FOUND THEN RETURN NULL; END IF;
 SELECT * INTO STRICT e FROM push_event WHERE event_id=j.event_id;
 RETURN to_jsonb(j)||jsonb_build_object('expires_at',e.expires_at,'workspace_id',e.workspace_id,'principal_id',e.principal_id,'run_id',e.run_id,'task_id',e.task_id);
END; $$;

-- Join the immutable outbox with live authorization and fence the network
-- handoff by the exact revision and lease. Never load a raw task result.
CREATE FUNCTION push_permit(c text,o text) RETURNS jsonb LANGUAGE sql AS $$
 SELECT jsonb_build_object('secret_ref',b.secret_ref,'principal_kind',p.kind,'role_key',p.role_key,'summary',coalesce(u.payload_json#>>'{error,error,message}',u.payload_json#>>'{result,summary}'),
 'failed',u.payload_json->>'error' IS NOT NULL,'task_sequence',e.task_sequence)
 FROM push_delivery j JOIN push_event e USING(event_id)
 JOIN push_binding b ON b.device_id=j.device_id AND b.subscription_id=j.subscription_id AND b.revision=j.revision
 JOIN device d ON d.id=b.device_id AND d.principal_id=b.principal_id AND d.gateway_id=b.gateway_id
 JOIN gateway_principal p ON p.id=b.principal_id AND p.id=e.principal_id AND p.gateway_id=b.gateway_id
 JOIN auth_session s ON s.id=b.session_id AND s.principal_id=p.id AND s.device_id=d.id
 JOIN user_notification_outbox u ON u.id=e.receipt_id AND u.recipient_principal_id=p.id AND u.run_id=e.run_id
 JOIN task t ON t.id=e.task_id AND t.workspace_id=e.workspace_id
 WHERE j.claim=c AND j.next_at>extract(epoch FROM now()) AND b.origin=o AND e.expires_at>extract(epoch FROM now())
 AND p.kind IN ('user','superuser') AND p.status='active' AND p.removed_at IS NULL AND d.status='active' AND d.revoked_at IS NULL
 AND s.status='active' AND s.revoked_at IS NULL AND (s.refresh_expires_at IS NULL OR s.refresh_expires_at>now())
 AND u.status='delivered' AND u.acknowledged_at IS NULL
$$;

CREATE FUNCTION push_finish(c text,n bigint,due bigint,outcome text) RETURNS boolean LANGUAGE plpgsql AS $$
DECLARE j push_delivery;
BEGIN
 IF due=0 THEN
   DELETE FROM push_revocation WHERE claim=c AND next_at>n;
 ELSE
   UPDATE push_revocation SET claim=NULL,next_at=due,updated_at=now() WHERE claim=c AND next_at>n;
 END IF;
 IF FOUND THEN RETURN true; END IF;
 UPDATE push_delivery SET claim=NULL,next_at=due,failure_class=outcome,updated_at=now()
 WHERE claim=c AND next_at>n RETURNING * INTO j;
 IF NOT FOUND THEN RETURN false; END IF;
 IF outcome='gone' THEN
   PERFORM push_forget(secret_ref) FROM push_binding WHERE device_id=j.device_id AND revision=j.revision AND subscription_id=j.subscription_id;
 END IF;
 RETURN true;
END; $$;
CREATE FUNCTION push_deadline(o text) RETURNS bigint LANGUAGE sql AS $$
 SELECT least((SELECT min(next_at) FROM push_event WHERE next_at>0),(SELECT min(next_at) FROM push_delivery WHERE next_at>0),
 (SELECT min(next_at) FROM push_revocation),(SELECT min(cleanup_at) FROM push_event),
 (SELECT ceil(extract(epoch FROM min(s.refresh_expires_at)))::bigint FROM push_binding b JOIN auth_session s ON b.session_id=s.id),
 (SELECT 0::bigint FROM push_binding WHERE origin IS NOT NULL AND origin IS DISTINCT FROM o LIMIT 1))
$$;
CREATE FUNCTION push_referenced(k text) RETURNS boolean LANGUAGE sql AS $$
 SELECT EXISTS(SELECT FROM push_binding WHERE secret_ref=k UNION ALL SELECT FROM push_revocation WHERE secret_ref=k)
$$;

-- Store references only. The original transaction chooses the recipient and
-- freezes the eligible binding snapshot. A replay cannot enrol another phone.
CREATE FUNCTION push_publish_source(p text,w text,t text,identity_parts jsonb,source jsonb,ttl bigint)
RETURNS void LANGUAGE plpgsql AS $$
DECLARE n bigint := floor(extract(epoch FROM clock_timestamp()));
BEGIN
 IF p IS NULL OR t IS NULL OR w IS NULL OR
    NOT EXISTS (SELECT FROM push_binding WHERE principal_id=p AND secret_ref IS NOT NULL)
 THEN RETURN; END IF;
 INSERT INTO push_event(event_id,principal_id,workspace_id,binding_snapshot,source_key,source_info,next_at,expires_at,cleanup_at)
 VALUES(gen_random_uuid()::text,p,w,pg_current_snapshot()::text,encode(sha256(convert_to(identity_parts::text,'UTF8')),'hex'),
   source || jsonb_build_object('threadId',t),n,n+ttl,n+604800)
 ON CONFLICT(principal_id,source_key) DO NOTHING;
END; $$;

CREATE FUNCTION push_turn_source() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE w text; recipient text; old_mentions jsonb := '[]';
BEGIN
 IF NEW.origin<>'user' OR NEW.turn_kind<>'conversation'
   OR NEW.initiated_by_actor_kind IS DISTINCT FROM 'principal' OR NEW.initiated_by_actor_id IS NULL
   OR NEW.message_deleted_at IS NOT NULL THEN RETURN NULL; END IF;
 SELECT workspace_id INTO w FROM thread WHERE id=NEW.thread_id AND sidebar_visibility='visible'
    AND origin_kind IN ('user','collaborative','pioneer','direct_message') AND access_class<>'internal';
 IF NOT FOUND THEN RETURN NULL; END IF;
 IF TG_OP='UPDATE' THEN old_mentions:=OLD.mentions_json::jsonb; END IF;
 -- Only structured mentions. Editing unrelated text or repeating a name does
 -- not generate a second notification for the same person and message.
 IF NEW.mentions_json<>'[]' AND (TG_OP='INSERT' OR OLD.mentions_json IS DISTINCT FROM NEW.mentions_json) THEN
   FOR recipient IN SELECT DISTINCT m->>'principal_id' FROM jsonb_array_elements(NEW.mentions_json::jsonb) m
       WHERE m->>'principal_id'<>NEW.initiated_by_actor_id AND NOT EXISTS
       (SELECT FROM jsonb_array_elements(old_mentions) prev WHERE prev->>'principal_id'=m->>'principal_id')
   LOOP
     PERFORM push_publish_source(recipient,w,NEW.thread_id,jsonb_build_array('mention',NEW.thread_id,NEW.id),
       jsonb_build_object('type','message.mentioned','turnId',NEW.id),3600);
   END LOOP;
 END IF;
 IF NEW.work_owner='turn' AND NEW.status IN ('completed','failed') AND NEW.send_mode IS DISTINCT FROM 'message'
    AND (TG_OP='INSERT' OR OLD.status IS DISTINCT FROM NEW.status) THEN
    PERFORM push_publish_source(NEW.initiated_by_actor_id,w,NEW.thread_id,jsonb_build_array('turn',NEW.thread_id,NEW.id),
       jsonb_build_object('type','turn.'||NEW.status,'turnId',NEW.id),3600);
 END IF;
 RETURN NULL;
END; $$;
CREATE TRIGGER push_on_turn AFTER INSERT OR UPDATE OF status,mentions_json ON turn
 FOR EACH ROW EXECUTE FUNCTION push_turn_source();

-- The request and its authority can be persisted in separate statements.
-- Never publish an unbound request or a response/recovery transition.
CREATE FUNCTION push_request_source() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE category text; stamp bigint; visible_thread text;
BEGIN
 IF NEW.status<>'pending' OR NEW.turn_id IS NULL OR NEW.initiating_principal_id IS NULL
  OR NEW.initiating_session_id IS NULL OR NEW.authorization_context_fingerprint IS NULL THEN RETURN NULL; END IF;
 IF NEW.request_kind IN ('user_input','workflow_questionnaire','workflow_message') THEN category:='input.requested';
 ELSIF NEW.request_kind IN ('command_approval','file_change_approval','permission_approval','native_permission') THEN category:='approval.requested';
 ELSE RETURN NULL; END IF;
 -- A permission card from an internal execution is projected into its
 -- collaboration root. Keep both identities and authorize both at handoff.
 SELECT CASE WHEN h.access_class='internal' THEN l.root_thread_id ELSE h.id END
 INTO visible_thread FROM thread h LEFT JOIN thread_lineage l ON l.child_thread_id=h.id
 WHERE h.id=NEW.thread_id AND h.workspace_id=NEW.workspace_id;
 IF visible_thread IS NULL THEN RETURN NULL; END IF;
 stamp:=(extract(epoch FROM NEW.created_at)*1000000)::bigint;
 PERFORM push_publish_source(NEW.initiating_principal_id,NEW.workspace_id,visible_thread,
   jsonb_build_array('request',NEW.runtime_id,NEW.request_id,stamp),
   jsonb_build_object('type',category,'runtimeId',NEW.runtime_id,'requestId',NEW.request_id,
      'turnId',NEW.turn_id,'executionThreadId',NEW.thread_id,'createdMicros',stamp),600);
 RETURN NULL;
END; $$;
CREATE TRIGGER push_on_request AFTER INSERT OR UPDATE OF initiating_principal_id,status ON cli_runtime_pending_request
 FOR EACH ROW EXECUTE FUNCTION push_request_source();

-- One review round per canonical entered-review event. An agent-only policy
-- or an already resolved candidate is rejected by the live projection.
CREATE FUNCTION push_review_source() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE a task_execution_admission; seq bigint;
BEGIN
 SELECT * INTO a FROM task_execution_admission WHERE task_id=NEW.task_id;
 IF NOT FOUND THEN RETURN NULL; END IF;
 SELECT max(sequence) INTO seq FROM task_event WHERE task_id=NEW.task_id AND run_id=NEW.id AND event_type='task/run/entered_review';
 IF seq IS NULL THEN RETURN NULL; END IF;
 PERFORM push_publish_source(a.initiating_principal_id,a.workspace_id,a.root_thread_id,
   jsonb_build_array('review',NEW.id,seq),
   jsonb_build_object('type','task.review_requested','runId',NEW.id,'taskId',NEW.task_id,'sequence',seq),86400);
 RETURN NULL;
END; $$;
CREATE TRIGGER push_on_review AFTER UPDATE OF status ON task_run FOR EACH ROW
 WHEN (NEW.status='waiting_review' AND OLD.status IS DISTINCT FROM NEW.status)
 EXECUTE FUNCTION push_review_source();

-- The immutable outcome journal carries the exact sequence of the run.
-- A deferred trigger also works when the journal precedes the run CAS.
CREATE FUNCTION push_workflow_source() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE outcome json; category text; origin json;
BEGIN
 outcome:=NEW.body::json->'outcome';
 IF outcome->>'status'='succeeded' THEN category:='workflow.completed';
 ELSIF outcome->>'status' IN ('failed','timed_out','tripwire') THEN category:='workflow.failed';
 ELSE RETURN NULL; END IF;
 SELECT body::json->'origin' INTO origin FROM workflow_record WHERE kind='run'
   AND id=NEW.workflow_id AND workspace_id=NEW.workspace_id AND thread_id=NEW.thread_id
   AND principal_id=NEW.principal_id AND workflow_id=outcome->>'workflowId'
   AND id=outcome->>'runId' AND body::json->>'status'=outcome->>'status';
 IF origin->>'turn' IS NULL THEN RETURN NULL; END IF;
 PERFORM push_publish_source(NEW.principal_id,NEW.workspace_id,origin->>'thread',
   jsonb_build_array('workflow',outcome->>'workflowId',NEW.workflow_id),
   jsonb_build_object('type',category,'workflowId',outcome->>'workflowId','runId',NEW.workflow_id,
     'turnId',origin->>'turn','rootId',NEW.thread_id,'outcome',outcome->>'status'),3600);
 RETURN NULL;
END; $$;
CREATE CONSTRAINT TRIGGER push_on_workflow AFTER INSERT ON workflow_record DEFERRABLE INITIALLY DEFERRED
 FOR EACH ROW WHEN (NEW.kind='event') EXECUTE FUNCTION push_workflow_source();

-- This is a lease fence. Its result is compared again after the worker has
-- authorized the recipient and prepared the presentation outside the writer.
CREATE FUNCTION push_live_source(c text,o text) RETURNS jsonb LANGUAGE plpgsql AS $$
DECLARE info jsonb; w text; p text; t text; result jsonb; label text; details jsonb;
BEGIN
 SELECT e.source_info,e.workspace_id,e.principal_id,h.id,h.name,
        jsonb_build_object('secret_ref',b.secret_ref,'principal_kind',a.kind,'role_key',a.role_key,
                           'source',e.source_info,'session',s.id)
 INTO info,w,p,t,label,result
 FROM push_delivery j JOIN push_event e USING(event_id)
 JOIN push_binding b ON b.device_id=j.device_id AND b.subscription_id=j.subscription_id AND b.revision=j.revision
 JOIN device d ON d.id=b.device_id AND d.principal_id=b.principal_id AND d.gateway_id=b.gateway_id
 JOIN gateway_principal a ON a.id=b.principal_id AND a.id=e.principal_id AND a.gateway_id=b.gateway_id
 JOIN auth_session s ON s.id=b.session_id AND s.principal_id=a.id AND s.device_id=d.id AND s.gateway_id=b.gateway_id
 JOIN thread h ON h.id=e.source_info->>'threadId' AND h.workspace_id=e.workspace_id
 JOIN workspace ws ON ws.id=e.workspace_id AND ws.is_active
 WHERE j.claim=c AND j.next_at>extract(epoch FROM now()) AND b.origin=o AND e.expires_at>extract(epoch FROM now())
 AND a.kind IN ('user','superuser') AND a.status='active' AND a.removed_at IS NULL AND d.status='active' AND d.revoked_at IS NULL
 AND s.status='active' AND s.revoked_at IS NULL AND (s.refresh_expires_at IS NULL OR s.refresh_expires_at>now())
 AND h.status<>'closed' AND h.sidebar_visibility='visible' AND h.access_class<>'internal'
 AND h.origin_kind IN ('user','collaborative','pioneer','direct_message');
 IF NOT FOUND THEN RETURN NULL; END IF;
 IF info->>'type' IN ('turn.completed','turn.failed','message.mentioned') THEN
   SELECT jsonb_build_object('author',r.author_display_name_snapshot,'revision',r.message_revision) INTO details
   FROM turn r WHERE r.id=info->>'turnId' AND r.thread_id=t AND r.message_deleted_at IS NULL
    AND r.initiated_by_actor_kind='principal' AND r.turn_kind='conversation' AND r.origin='user'
    AND CASE WHEN info->>'type'='message.mentioned' THEN
         r.initiated_by_actor_id<>p AND r.mentions_json::jsonb @> jsonb_build_array(jsonb_build_object('principal_id',p))
        ELSE r.initiated_by_actor_id=p AND r.work_owner='turn' AND r.send_mode IS DISTINCT FROM 'message'
         AND ('turn.'||r.status)=(info->>'type') AND NOT EXISTS(SELECT FROM thread_lineage l WHERE l.child_thread_id=t AND l.depth>0)
        END
    AND NOT EXISTS (SELECT FROM thread_read_cursor u JOIN thread_timeline_block k ON k.thread_id=u.thread_id
      WHERE u.thread_id=t AND u.principal_id=p AND k.turn_id=r.id AND k.sort_key<=u.last_read_sort_key
       AND k.block_kind=CASE WHEN info->>'type'='message.mentioned' THEN 'user_message' ELSE 'assistant_message' END
       AND NOT EXISTS(SELECT FROM thread_timeline_block newer WHERE newer.thread_id=t AND newer.turn_id=r.id
                      AND newer.block_kind=k.block_kind AND newer.sort_key>k.sort_key));
 ELSIF info->>'type' IN ('approval.requested','input.requested') THEN
   SELECT jsonb_build_object('fingerprint',r.authorization_context_fingerprint,'initiatorSession',r.initiating_session_id,
         'kind',r.request_kind,'title',r.payload_json->>'title','message',r.payload_json->>'message',
         'question',(SELECT string_agg(q->>'question',E'\n' ORDER BY ord)
          FROM jsonb_array_elements(CASE WHEN jsonb_typeof(r.payload_json::jsonb#>'{payload,questions}')='array'
            THEN r.payload_json::jsonb#>'{payload,questions}' ELSE '[]'::jsonb END) WITH ORDINALITY questions(q,ord)
          WHERE jsonb_typeof(q->'question')='string')) INTO details
   FROM cli_runtime_pending_request r JOIN turn v ON v.id=r.turn_id AND v.thread_id=r.thread_id
   WHERE r.request_id=info->>'requestId' AND r.runtime_id=info->>'runtimeId' AND r.workspace_id=w
     AND r.thread_id=info->>'executionThreadId' AND r.turn_id=info->>'turnId' AND r.status='pending' AND r.resolved_at IS NULL
     AND r.response_json IS NULL AND r.delivery_attempts=0
     AND (r.thread_id=t OR EXISTS (
       SELECT FROM thread_lineage l JOIN thread child ON child.id=l.child_thread_id
       WHERE l.child_thread_id=r.thread_id AND l.root_thread_id=t AND child.workspace_id=w
        AND child.access_class='internal' AND child.status<>'closed'
        AND (r.request_kind<>'native_permission' OR (r.payload_json::jsonb#>'{payload,visible_thread_ids}') ? t)
     ))
     AND (extract(epoch FROM r.created_at)*1000000)::bigint=(info->>'createdMicros')::bigint
     AND r.initiating_principal_id=p AND r.authorization_context_fingerprint IS NOT NULL
     AND (r.runtime_id='__workflow__' OR v.status IN ('in_progress','blocked'));
 ELSIF info->>'type'='task.review_requested' THEN
   SELECT jsonb_build_object('candidateId',q.id,'message',q.summary),x.title INTO details,label
    FROM task_run r JOIN task x ON x.id=r.task_id JOIN task_execution_admission a ON a.task_id=x.id
    JOIN task_result_candidate q ON q.run_id=r.id AND q.task_id=x.id
    WHERE r.id=info->>'runId' AND r.task_id=info->>'taskId' AND x.workspace_id=w AND r.status='waiting_review'
    AND a.initiating_principal_id=p AND a.root_thread_id=t AND q.status='pending_review' AND q.resolved_at IS NULL
    AND (SELECT max(sequence) FROM task_event WHERE task_id=x.id AND run_id=r.id AND event_type='task/run/entered_review')=(info->>'sequence')::bigint
    ORDER BY q.round DESC LIMIT 1;
 ELSIF info->>'type' IN ('workflow.completed','workflow.failed') THEN
   SELECT jsonb_build_object('sequence',r.version),r.body::json->>'title' INTO details,label
    FROM workflow_record r WHERE r.id=info->>'runId' AND r.kind='run' AND r.workflow_id=info->>'workflowId'
    AND r.principal_id=p AND r.workspace_id=w AND r.thread_id=info->>'rootId'
    AND r.body::json#>>'{origin,thread}'=t AND r.body::json#>>'{origin,turn}'=info->>'turnId'
    AND r.body::json->>'status'=info->>'outcome'
    AND EXISTS (SELECT FROM turn v WHERE v.id=info->>'turnId' AND v.thread_id=t AND v.message_deleted_at IS NULL);
 END IF;
 IF details IS NULL THEN RETURN NULL; END IF;
 RETURN result || jsonb_build_object('label',label,'details',details);
END; $$;

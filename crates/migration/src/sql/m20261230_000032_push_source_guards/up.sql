CREATE OR REPLACE FUNCTION push_turn_source() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE w text; recipient text; old_mentions jsonb := '[]';
BEGIN
 IF NEW.origin<>'user' OR NEW.turn_kind<>'conversation'
   OR NEW.initiated_by_actor_kind IS DISTINCT FROM 'principal' OR NEW.initiated_by_actor_id IS NULL
   OR NEW.message_deleted_at IS NOT NULL THEN RETURN NULL; END IF;
 SELECT workspace_id INTO w FROM thread WHERE id=NEW.thread_id AND sidebar_visibility='visible'
    AND origin_kind IN ('user','collaborative','pioneer','direct_message') AND access_class<>'internal';
 IF NOT FOUND THEN RETURN NULL; END IF;
 -- Only arrays contain mentions. A scalar or object must not suppress an
 -- independent completion in the same update or break a later repair.
 IF NEW.mentions_json<>'[]' AND (TG_OP='INSERT' OR OLD.mentions_json IS DISTINCT FROM NEW.mentions_json)
    AND NEW.mentions_json IS JSON ARRAY THEN
   IF TG_OP='UPDATE' AND OLD.mentions_json IS JSON ARRAY THEN
     old_mentions:=OLD.mentions_json::jsonb;
   END IF;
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

CREATE OR REPLACE FUNCTION push_workflow_source() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE outcome json; category text; run_body json; origin json;
BEGIN
 -- The workflow journal accepts opaque text. Only outcome documents and
 -- their matching run snapshots can produce a notification.
 IF NEW.body IS NOT JSON OBJECT THEN RETURN NULL; END IF;
 outcome:=NEW.body::json->'outcome';
 IF outcome->>'status'='succeeded' THEN category:='workflow.completed';
 ELSIF outcome->>'status' IN ('failed','timed_out','tripwire') THEN category:='workflow.failed';
 ELSE RETURN NULL; END IF;
 SELECT CASE WHEN body IS JSON OBJECT THEN body::json END INTO run_body
 FROM workflow_record WHERE kind='run'
   AND id=NEW.workflow_id AND workspace_id=NEW.workspace_id AND thread_id=NEW.thread_id
   AND principal_id=NEW.principal_id AND workflow_id=outcome->>'workflowId'
   AND id=outcome->>'runId';
 IF run_body->>'status' IS DISTINCT FROM outcome->>'status' THEN RETURN NULL; END IF;
 origin:=run_body->'origin';
 IF origin->>'turn' IS NULL THEN RETURN NULL; END IF;
 PERFORM push_publish_source(NEW.principal_id,NEW.workspace_id,origin->>'thread',
   jsonb_build_array('workflow',outcome->>'workflowId',NEW.workflow_id),
   jsonb_build_object('type',category,'workflowId',outcome->>'workflowId','runId',NEW.workflow_id,
     'turnId',origin->>'turn','rootId',NEW.thread_id,'outcome',outcome->>'status'),3600);
 RETURN NULL;
END; $$;

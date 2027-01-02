-- One compact, coalescing stream per workspace. Allocate revisions under the
-- feed row lock: nextval alone can skip a later commit with a smaller number.
INSERT INTO pioneer_inbox.candidate(workspace_id,run_id,revision,published_revision)
SELECT t.workspace_id,r.id,row_number() OVER history,row_number() OVER history
FROM task_run r JOIN task t ON t.id=r.task_id WHERE r.completed_at IS NOT NULL
WINDOW history AS (PARTITION BY t.workspace_id ORDER BY r.id);
INSERT INTO pioneer_inbox.feed(workspace_id,revision)
SELECT workspace_id,max(revision) FROM pioneer_inbox.candidate GROUP BY workspace_id;

-- Seed recipients once, including those without a connected device.
-- Shared completions only append one candidate and dirty the workspace.
INSERT INTO pioneer_inbox.badge(workspace_id,principal_id,is_absolute)
SELECT m.workspace_id,m.principal_id,g.kind='superuser'
FROM workspace_membership m JOIN gateway_principal g ON g.id=m.principal_id
UNION SELECT w.id,g.id,true FROM workspace w CROSS JOIN gateway_principal g WHERE g.kind='superuser';

-- Publish one snapshot after bootstrap, never a stream of historical alerts.
UPDATE pioneer_inbox.badge SET rebuilding=true
WHERE workspace_id IN (SELECT workspace_id FROM pioneer_inbox.feed);

-- The ticket fences a worker finishing an older pass against any new work,
-- including personal ACL changes which don't advance the completion cursor.
CREATE FUNCTION pioneer_inbox.wake(w text) RETURNS void LANGUAGE sql AS $$
    INSERT INTO pioneer_inbox.feed AS f(workspace_id) VALUES(w)
    ON CONFLICT(workspace_id) DO UPDATE SET pending=true,ticket=f.ticket+1
$$;
CREATE FUNCTION pioneer_inbox.owner_created() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE w text;
BEGIN
    IF TG_TABLE_NAME='workspace' THEN
        INSERT INTO pioneer_inbox.badge(workspace_id,principal_id,is_absolute)
          SELECT NEW.id,id,true FROM gateway_principal WHERE kind='superuser'
          ON CONFLICT DO NOTHING;
    ELSE
        INSERT INTO pioneer_inbox.badge(workspace_id,principal_id,is_absolute,rebuilding)
          SELECT x.id,NEW.id,true,EXISTS(SELECT 1 FROM pioneer_inbox.feed WHERE workspace_id=x.id)
          FROM workspace x WHERE true ON CONFLICT DO NOTHING;
        UPDATE pioneer_inbox.feed SET pending=true,ticket=ticket+1;
    END IF;
    RETURN NULL;
END $$;
CREATE TRIGGER inbox_workspace_created AFTER INSERT ON workspace FOR EACH ROW
EXECUTE FUNCTION pioneer_inbox.owner_created();
CREATE TRIGGER inbox_owner_created AFTER INSERT ON gateway_principal FOR EACH ROW
WHEN (NEW.kind='superuser') EXECUTE FUNCTION pioneer_inbox.owner_created();

CREATE FUNCTION pioneer_inbox.changed(w text, r text, publish_run boolean DEFAULT false) RETURNS void LANGUAGE plpgsql AS $$
DECLARE n bigint;
BEGIN
    IF w IS NULL THEN RETURN; END IF;
    INSERT INTO pioneer_inbox.feed AS f(workspace_id,revision) VALUES(w,1)
      ON CONFLICT(workspace_id) DO UPDATE SET revision=f.revision+1,pending=true,ticket=f.ticket+1 RETURNING revision INTO n;
    INSERT INTO pioneer_inbox.candidate AS c(workspace_id,run_id,revision,published_revision) VALUES(w,r,n,n)
      ON CONFLICT(workspace_id,run_id) DO UPDATE SET revision=excluded.revision,
        published_revision=CASE WHEN publish_run THEN excluded.revision ELSE c.published_revision END;
END $$;

CREATE FUNCTION pioneer_inbox.run_changed() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE w text;
BEGIN
    IF OLD.completed_at IS NULL AND NEW.completed_at IS NULL THEN RETURN NULL; END IF;
    IF TG_OP='UPDATE' AND OLD.task_id IS DISTINCT FROM NEW.task_id THEN
        SELECT workspace_id INTO w FROM task WHERE id=OLD.task_id;
        PERFORM pioneer_inbox.changed(w,OLD.id);
    END IF;
    IF TG_OP='UPDATE' AND (OLD.status,OLD.completed_at,OLD.inbox_sequence,OLD.error_json,OLD.task_id)
       IS NOT DISTINCT FROM (NEW.status,NEW.completed_at,NEW.inbox_sequence,NEW.error_json,NEW.task_id)
       THEN RETURN NULL; END IF;
    SELECT workspace_id INTO w FROM task WHERE id=coalesce(NEW.task_id,OLD.task_id);
    -- Metadata refreshes retain the original position. A new terminal
    -- transition on a reused run ID must be ordered after earlier reads.
    PERFORM pioneer_inbox.changed(w,coalesce(NEW.id,OLD.id),TG_OP='INSERT' OR
        (NEW.status,NEW.completed_at,NEW.inbox_sequence,NEW.task_id)
        IS DISTINCT FROM (OLD.status,OLD.completed_at,OLD.inbox_sequence,OLD.task_id));
    RETURN NULL;
END $$;
CREATE TRIGGER inbox_run AFTER INSERT OR DELETE OR UPDATE OF status,completed_at,inbox_sequence,error_json,task_id
ON task_run FOR EACH ROW EXECUTE FUNCTION pioneer_inbox.run_changed();

-- Changes in authoritative scope invalidate the cursor, never a user's
-- read boundary. A personal grant/revocation only touches that recipient.
CREATE FUNCTION pioneer_inbox.invalidate(w text, p text, narrow boolean) RETURNS void LANGUAGE plpgsql AS $$
BEGIN
    IF w IS NULL THEN RETURN; END IF;
    IF p IS NULL THEN
        INSERT INTO pioneer_inbox.feed AS f(workspace_id,epoch,review)
          VALUES(w,CASE WHEN narrow THEN 0 ELSE 1 END,1)
          ON CONFLICT(workspace_id) DO UPDATE SET
            epoch=f.epoch+excluded.epoch,review=f.review+1,pending=true,ticket=f.ticket+1;
    ELSE
        PERFORM pioneer_inbox.wake(w);
        INSERT INTO pioneer_inbox.badge AS b(workspace_id,principal_id,stamp) VALUES(w,p,1)
          ON CONFLICT(workspace_id,principal_id) DO UPDATE SET
            position=CASE WHEN narrow THEN b.position ELSE 0 END,
            rebuilding=b.rebuilding OR (NOT narrow AND b.unread>0),
            review_after=CASE WHEN narrow AND b.unread>0 THEN '' END,stamp=b.stamp+1;
    END IF;
END $$;

CREATE FUNCTION pioneer_inbox.scope_changed() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE w text; p text; narrow boolean:=TG_OP='DELETE';
BEGIN
    IF TG_OP='UPDATE' AND TG_TABLE_NAME IN ('workspace_membership','thread_membership') THEN
        IF (OLD.created_at,OLD.inbox_after_sequence) IS NOT DISTINCT FROM
           (NEW.created_at,NEW.inbox_after_sequence) THEN RETURN NULL; END IF;
    END IF;
    IF TG_TABLE_NAME='thread_membership' THEN
        -- A sequenced grant cannot expose an older completion.
        IF TG_OP='INSERT' AND NEW.inbox_after_sequence IS NOT NULL AND
            NEW.inbox_after_sequence=(SELECT completion_sequence FROM task_inbox_activation WHERE id=1)
            THEN RETURN NULL; END IF;
        SELECT workspace_id INTO w FROM thread WHERE id=coalesce(NEW.thread_id,OLD.thread_id);
        p:=coalesce(NEW.principal_id,OLD.principal_id);
    ELSIF TG_TABLE_NAME='workspace_membership' THEN
        w:=coalesce(NEW.workspace_id,OLD.workspace_id);
        p:=coalesce(NEW.principal_id,OLD.principal_id);
        IF TG_OP='INSERT' AND NEW.inbox_after_sequence IS NOT NULL AND
            NEW.inbox_after_sequence=(SELECT completion_sequence FROM task_inbox_activation WHERE id=1) THEN
            -- A new member starts at the committed head. Absolute access
            -- uses the principal interval and is independently reconciled.
            PERFORM pioneer_inbox.wake(w);
            INSERT INTO pioneer_inbox.badge AS b(workspace_id,principal_id,position,epoch,review,stamp)
            SELECT w,p,coalesce(f.revision,0),coalesce(f.epoch,0),coalesce(f.review,0),1
            FROM (VALUES(1)) v(i) LEFT JOIN pioneer_inbox.feed f ON f.workspace_id=w WHERE true
            ON CONFLICT(workspace_id,principal_id) DO UPDATE SET
                position=CASE WHEN b.is_absolute THEN b.position ELSE excluded.position END,
                review_after=CASE WHEN b.unread>0 THEN '' END,stamp=b.stamp+1;
            RETURN NULL;
        END IF;
    ELSIF TG_TABLE_NAME='workspace' THEN
        w:=NEW.id;
        narrow:=NOT NEW.is_active;
    ELSIF TG_TABLE_NAME='gateway_principal' THEN
        UPDATE pioneer_inbox.feed SET pending=true,ticket=ticket+1
          WHERE workspace_id IN (SELECT workspace_id FROM pioneer_inbox.badge WHERE principal_id=NEW.id);
        -- A status change fences outstanding batches. On restore, resume at
        -- the saved cursor unless the principal's eligibility interval moved.
        UPDATE pioneer_inbox.badge SET stamp=stamp+1,
          position=CASE WHEN (OLD.inbox_after_sequence,OLD.created_at) IS DISTINCT FROM
            (NEW.inbox_after_sequence,NEW.created_at) THEN 0 ELSE position END,
          rebuilding=rebuilding OR (unread>0 AND (OLD.inbox_after_sequence,OLD.created_at) IS DISTINCT FROM
            (NEW.inbox_after_sequence,NEW.created_at))
          WHERE principal_id=NEW.id;
        RETURN NULL;
    ELSIF TG_TABLE_NAME='thread_lineage' THEN
        IF TG_OP='UPDATE' AND OLD.root_thread_id IS NOT DISTINCT FROM NEW.root_thread_id THEN RETURN NULL; END IF;
        SELECT workspace_id INTO w FROM thread WHERE id=coalesce(NEW.child_thread_id,OLD.child_thread_id);
    ELSE
        w:=coalesce(NEW.workspace_id,OLD.workspace_id);
        IF TG_TABLE_NAME='thread' AND TG_OP='UPDATE' THEN
            narrow:=(NEW.access_class='private' OR NEW.inbox_workspace_after_sequence IS NOT NULL)
              AND (OLD.origin_kind,OLD.created_by_actor_kind,OLD.created_by_actor_id)
                IS NOT DISTINCT FROM (NEW.origin_kind,NEW.created_by_actor_kind,NEW.created_by_actor_id);
        END IF;
    END IF;
    PERFORM pioneer_inbox.invalidate(w,p,narrow);
    RETURN NULL;
END $$;
CREATE TRIGGER inbox_workspace_member AFTER INSERT OR DELETE OR UPDATE OF created_at,inbox_after_sequence ON workspace_membership
FOR EACH ROW EXECUTE FUNCTION pioneer_inbox.scope_changed();
CREATE TRIGGER inbox_thread_member AFTER INSERT OR DELETE OR UPDATE OF created_at,inbox_after_sequence ON thread_membership
FOR EACH ROW EXECUTE FUNCTION pioneer_inbox.scope_changed();
CREATE TRIGGER inbox_workspace AFTER UPDATE OF is_active ON workspace FOR EACH ROW
WHEN (OLD.is_active IS DISTINCT FROM NEW.is_active) EXECUTE FUNCTION pioneer_inbox.scope_changed();
CREATE TRIGGER inbox_principal AFTER UPDATE OF role_key,status,inbox_after_sequence,created_at ON gateway_principal
FOR EACH ROW WHEN ((OLD.role_key,OLD.status,OLD.inbox_after_sequence,OLD.created_at) IS DISTINCT FROM
(NEW.role_key,NEW.status,NEW.inbox_after_sequence,NEW.created_at)) EXECUTE FUNCTION pioneer_inbox.scope_changed();
CREATE TRIGGER inbox_thread AFTER UPDATE OF access_class,inbox_workspace_after_sequence,inbox_workspace_started_at,created_by_actor_id,created_by_actor_kind,origin_kind
ON thread FOR EACH ROW WHEN ((OLD.access_class,OLD.inbox_workspace_after_sequence,OLD.inbox_workspace_started_at,OLD.created_by_actor_id,OLD.created_by_actor_kind,OLD.origin_kind)
IS DISTINCT FROM (NEW.access_class,NEW.inbox_workspace_after_sequence,NEW.inbox_workspace_started_at,NEW.created_by_actor_id,NEW.created_by_actor_kind,NEW.origin_kind))
EXECUTE FUNCTION pioneer_inbox.scope_changed();
CREATE TRIGGER inbox_thread_delete AFTER DELETE ON thread FOR EACH ROW EXECUTE FUNCTION pioneer_inbox.scope_changed();
CREATE TRIGGER inbox_lineage AFTER UPDATE OF root_thread_id OR DELETE ON thread_lineage FOR EACH ROW EXECUTE FUNCTION pioneer_inbox.scope_changed();
CREATE TRIGGER inbox_task AFTER UPDATE OF root_task_id,owner_kind,owner_id,created_by_thread_id,created_by_turn_id ON task FOR EACH ROW
WHEN ((OLD.root_task_id,OLD.owner_kind,OLD.owner_id,OLD.created_by_thread_id,OLD.created_by_turn_id)
IS DISTINCT FROM (NEW.root_task_id,NEW.owner_kind,NEW.owner_id,NEW.created_by_thread_id,NEW.created_by_turn_id))
EXECUTE FUNCTION pioneer_inbox.scope_changed();
CREATE TRIGGER inbox_task_delete AFTER DELETE ON task FOR EACH ROW EXECUTE FUNCTION pioneer_inbox.scope_changed();

-- A retry can move the occurrence contract to another physical attempt.
-- Recheck the bounded group, not every scheduled execution of this task.
CREATE FUNCTION pioneer_inbox.touch_group(r text) RETURNS void LANGUAGE plpgsql AS $$
DECLARE w text; grp text; ids text[]; item text;
BEGIN
    SELECT t.workspace_id,x.run_group_id INTO w,grp FROM task_run x JOIN task t ON t.id=x.task_id WHERE x.id=r;
    IF w IS NULL THEN RETURN; END IF;
    SELECT array_agg(id) INTO ids FROM (SELECT id FROM task_run WHERE run_group_id=grp
        AND completed_at IS NOT NULL LIMIT 101) q;
    IF ids IS NULL THEN RETURN; END IF;
    IF cardinality(ids)>100 THEN PERFORM pioneer_inbox.invalidate(w,NULL,false); RETURN; END IF;
    FOREACH item IN ARRAY ids LOOP PERFORM pioneer_inbox.changed(w,item); END LOOP;
END $$;

CREATE FUNCTION pioneer_inbox.contract_changed() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE t text; w text;
BEGIN
    IF TG_TABLE_NAME='task_occurrence_contract' THEN
        IF TG_OP<>'INSERT' THEN PERFORM pioneer_inbox.touch_group(OLD.run_id); END IF;
        IF TG_OP='INSERT' OR (TG_OP='UPDATE' AND NEW.run_id<>OLD.run_id) THEN
            PERFORM pioneer_inbox.touch_group(NEW.run_id);
        END IF;
    ELSIF TG_TABLE_NAME='task_run' THEN
        PERFORM pioneer_inbox.touch_group(NEW.id);
        IF OLD.run_group_id<>NEW.run_group_id THEN PERFORM pioneer_inbox.touch_group(OLD.run_group_id); END IF;
    ELSE
        IF TG_TABLE_NAME='task_execution_admission' AND TG_OP='UPDATE' THEN
            IF OLD.root_thread_id IS NOT DISTINCT FROM NEW.root_thread_id THEN RETURN NULL; END IF;
        END IF;
        IF TG_TABLE_NAME='linked_task_origin' THEN
            t:=coalesce(NEW.id,OLD.id);
        ELSE
            t:=coalesce(NEW.task_id,OLD.task_id);
        END IF;
        w:=coalesce(NEW.workspace_id,OLD.workspace_id);
        -- Admission, actor and linked origin normally precede the first run.
        IF EXISTS(SELECT 1 FROM task_run WHERE task_id=t AND completed_at IS NOT NULL)
           OR (TG_TABLE_NAME='linked_task_origin' AND TG_OP='DELETE') THEN
            PERFORM pioneer_inbox.invalidate(w,NULL,false);
        END IF;
    END IF;
    RETURN NULL;
END $$;
CREATE TRIGGER inbox_occurrence AFTER INSERT OR DELETE ON task_occurrence_contract
FOR EACH ROW EXECUTE FUNCTION pioneer_inbox.contract_changed();
CREATE TRIGGER inbox_occurrence_update AFTER UPDATE OF run_id,task_id,occurrence_id,delivery_plan_json ON task_occurrence_contract
FOR EACH ROW WHEN ((OLD.run_id,OLD.task_id,OLD.occurrence_id,OLD.delivery_plan_json) IS DISTINCT FROM
(NEW.run_id,NEW.task_id,NEW.occurrence_id,NEW.delivery_plan_json)) EXECUTE FUNCTION pioneer_inbox.contract_changed();
CREATE TRIGGER inbox_retry AFTER UPDATE OF run_group_id,task_id,attempt_number,retry_of_run_id,parent_run_id,run_number ON task_run
FOR EACH ROW WHEN ((OLD.run_group_id,OLD.task_id,OLD.attempt_number,OLD.retry_of_run_id,OLD.parent_run_id,OLD.run_number)
IS DISTINCT FROM (NEW.run_group_id,NEW.task_id,NEW.attempt_number,NEW.retry_of_run_id,NEW.parent_run_id,NEW.run_number))
EXECUTE FUNCTION pioneer_inbox.contract_changed();
CREATE TRIGGER inbox_admission AFTER INSERT OR DELETE OR UPDATE OF root_thread_id ON task_execution_admission
FOR EACH ROW EXECUTE FUNCTION pioneer_inbox.contract_changed();
CREATE TRIGGER inbox_actor AFTER INSERT OR DELETE ON task_actor_contract
FOR EACH ROW EXECUTE FUNCTION pioneer_inbox.contract_changed();
CREATE TRIGGER inbox_actor_update AFTER UPDATE OF creator_json ON task_actor_contract
FOR EACH ROW WHEN (NEW.creator_json IS DISTINCT FROM OLD.creator_json) EXECUTE FUNCTION pioneer_inbox.contract_changed();
CREATE TRIGGER inbox_link AFTER INSERT OR DELETE ON linked_task_origin
FOR EACH ROW EXECUTE FUNCTION pioneer_inbox.contract_changed();

-- NULL means delivered, [] means replace the inbox. Keep at most one
-- bounded pending patch per recipient, in the same commit as the badge.
CREATE FUNCTION pioneer_inbox.merge_changes(prior jsonb,delta jsonb) RETURNS jsonb LANGUAGE sql IMMUTABLE AS $$
    SELECT CASE WHEN prior IS NULL THEN delta
        WHEN prior='[]'::jsonb OR delta='[]'::jsonb OR jsonb_array_length(prior)+jsonb_array_length(delta)>100
        THEN '[]'::jsonb ELSE prior||delta END
$$;

CREATE FUNCTION pioneer_inbox_outgoing(prev_w text,prev_p text) RETURNS jsonb LANGUAGE sql STABLE AS $$
    SELECT coalesce(jsonb_agg(jsonb_build_array(workspace_id,principal_id,stamp,outgoing)
        ORDER BY workspace_id,principal_id),'[]'::jsonb)
    FROM (SELECT workspace_id,principal_id,stamp,outgoing FROM pioneer_inbox.badge
        WHERE outgoing IS NOT NULL AND (workspace_id,principal_id)>(prev_w,prev_p)
        ORDER BY workspace_id,principal_id LIMIT 32) q
$$;

-- Only acknowledge the exact version handed off to workspace/push.
CREATE FUNCTION pioneer_inbox_sent(receipts jsonb) RETURNS bigint LANGUAGE sql AS $$
    WITH locked AS (
        SELECT b.workspace_id,b.principal_id FROM pioneer_inbox.badge b
        JOIN jsonb_to_recordset(receipts) AS v(w text,p text,s bigint)
          ON (b.workspace_id,b.principal_id,b.stamp)=(v.w,v.p,v.s)
        WHERE b.outgoing IS NOT NULL FOR UPDATE OF b SKIP LOCKED
    ), cleared AS (
        UPDATE pioneer_inbox.badge b SET outgoing=NULL FROM locked l
        WHERE (b.workspace_id,b.principal_id)=(l.workspace_id,l.principal_id) RETURNING 1
    ) SELECT count(*) FROM cleared
$$;

-- Receipt writes serialize with the same recipient's projection. Inserting
-- the row also fences the first bootstrap racing a receipt on another device.
CREATE FUNCTION pioneer_inbox.ack() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE w text; p text; g bigint;
BEGIN
    IF TG_TABLE_NAME='task_run_read' THEN
        SELECT t.workspace_id INTO w FROM task_run r JOIN task t ON t.id=r.task_id WHERE r.id=NEW.run_id;
        p:=NEW.principal_id;
    ELSE
        SELECT t.workspace_id INTO w FROM task_run r JOIN task t ON t.id=r.task_id
          WHERE r.id=NEW.run_id AND r.task_id=NEW.task_id AND t.workspace_id=NEW.workspace_id;
        p:=NEW.recipient_principal_id;
    END IF;
    IF w IS NULL THEN RETURN NULL; END IF;
    INSERT INTO pioneer_inbox.badge(workspace_id,principal_id) VALUES(w,p) ON CONFLICT DO NOTHING;
    UPDATE pioneer_inbox.badge SET stamp=stamp+1 WHERE workspace_id=w AND principal_id=p RETURNING generation INTO g;
    DELETE FROM pioneer_inbox.member WHERE workspace_id=w AND principal_id=p AND run_id=NEW.run_id AND generation=g;
    IF FOUND THEN
        UPDATE pioneer_inbox.badge SET unread=unread-1,
            outgoing=pioneer_inbox.merge_changes(outgoing,jsonb_build_array(NEW.run_id))
            WHERE workspace_id=w AND principal_id=p;
    END IF;
    RETURN NULL;
END $$;
CREATE TRIGGER inbox_receipt AFTER INSERT ON task_run_read FOR EACH ROW EXECUTE FUNCTION pioneer_inbox.ack();
CREATE TRIGGER inbox_ack AFTER INSERT OR UPDATE OF acknowledged_at ON user_notification_outbox
FOR EACH ROW WHEN (NEW.acknowledged_at IS NOT NULL) EXECUTE FUNCTION pioneer_inbox.ack();

-- Readers never advance a cursor or take a row lock. A newer completion
-- leaves the last committed value usable. ACL invalidation, in contrast,
-- hides the old projection until the affected references have been checked.
CREATE FUNCTION pioneer_inbox_total(w text,p text,a boolean) RETURNS bigint LANGUAGE sql STABLE AS $$
    SELECT b.unread FROM pioneer_inbox.badge b LEFT JOIN pioneer_inbox.feed f USING(workspace_id)
    WHERE b.workspace_id=w AND b.principal_id=p AND b.is_absolute=a
      AND EXISTS (SELECT 1 FROM gateway_principal g WHERE g.id=p AND g.status='active')
      AND NOT b.rebuilding AND b.review_after IS NULL AND b.review=coalesce(f.review,0)
      AND b.epoch=coalesce(f.epoch,0)
$$;

-- One keyset page of recipients from one pending workspace. Pass the first
-- ticket through to finish, even if more changes arrive midway through a page.
CREATE FUNCTION pioneer_inbox_work(prev_w text,prev_p text) RETURNS jsonb LANGUAGE sql STABLE AS $$
    SELECT jsonb_build_object('workspace',f.workspace_id,'ticket',f.ticket,
      'recipients',coalesce((SELECT jsonb_agg(jsonb_build_array(q.principal_id,q.is_absolute) ORDER BY q.principal_id)
        FROM (SELECT b.principal_id,b.is_absolute FROM pioneer_inbox.badge b
          WHERE b.workspace_id=f.workspace_id AND b.principal_id>CASE WHEN f.workspace_id=prev_w THEN prev_p ELSE '' END
            -- Retain read boundaries on revocation. Once obsolete references
            -- have been removed, future broadcasts can skip former members.
            AND EXISTS (SELECT 1 FROM gateway_principal g WHERE g.id=b.principal_id AND g.status='active')
            AND (b.is_absolute OR b.unread>0 OR EXISTS (
                SELECT 1 FROM workspace_membership m WHERE m.workspace_id=b.workspace_id AND m.principal_id=b.principal_id))
            AND (b.rebuilding OR b.review_after IS NOT NULL OR b.review<>f.review
                 OR b.epoch<>f.epoch OR b.position<>f.revision)
          ORDER BY b.principal_id LIMIT 32) q),'[]'::jsonb))
    FROM pioneer_inbox.feed f WHERE f.pending AND f.workspace_id>=prev_w
      AND (f.workspace_id>prev_w OR prev_p<>'') ORDER BY f.workspace_id LIMIT 1
$$;

CREATE FUNCTION pioneer_inbox_finish(w text,expected bigint) RETURNS boolean LANGUAGE plpgsql AS $$
BEGIN
    -- Never occupy the shared writer waiting on a concurrent completion.
    PERFORM 1 FROM pioneer_inbox.feed WHERE workspace_id=w FOR UPDATE SKIP LOCKED;
    IF NOT FOUND THEN RETURN NULL; END IF;
    UPDATE pioneer_inbox.feed SET pending=false
      WHERE workspace_id=w AND ticket=expected AND pending;
    RETURN FOUND;
END $$;

-- Already indexed members retain their exact receipt across ACL changes.
-- A completion ahead of the worker belongs to the first covering interval
-- only if it also qualifies under the recipient's grant and publication order.
CREATE FUNCTION pioneer_inbox_read_at(w text,p text,r text,seq bigint,eligible boolean)
RETURNS timestamptz LANGUAGE sql STABLE AS $$
    SELECT coalesce(
        (SELECT b.read_at FROM pioneer_inbox.member m JOIN pioneer_inbox.boundary b
           USING(workspace_id,principal_id,generation)
         WHERE m.workspace_id=w AND m.principal_id=p AND m.run_id=r),
        CASE WHEN eligible THEN (
            SELECT x.read_at FROM pioneer_inbox.candidate c
            CROSS JOIN LATERAL (
                SELECT b.after_revision,b.through_sequence,b.read_at FROM pioneer_inbox.boundary b
                WHERE b.workspace_id=w AND b.principal_id=p AND b.through_revision>=c.published_revision
                ORDER BY b.through_revision,b.generation LIMIT 1
            ) x WHERE c.workspace_id=w AND c.run_id=r AND c.published_revision>x.after_revision
                AND (seq IS NULL OR seq<=x.through_sequence)
        ) END)
$$;

CREATE FUNCTION pioneer_inbox_contains(w text,p text,a boolean,r text) RETURNS boolean LANGUAGE sql STABLE AS $$
    SELECT pioneer_inbox_total(w,p,a)>0 AND EXISTS (
        SELECT 1 FROM pioneer_inbox.member m JOIN pioneer_inbox.badge b USING(workspace_id,principal_id,generation)
        WHERE m.workspace_id=w AND m.principal_id=p AND m.run_id=r)
$$;
CREATE FUNCTION pioneer_inbox_page(w text,p text,a boolean,at_key timestamptz,id_key text,n integer)
RETURNS SETOF text LANGUAGE plpgsql STABLE ROWS 30 AS $$
DECLARE g bigint;
BEGIN
    IF coalesce(pioneer_inbox_total(w,p,a),0)=0 THEN RETURN; END IF;
    SELECT generation INTO g FROM pioneer_inbox.badge WHERE workspace_id=w AND principal_id=p;
    IF at_key IS NULL THEN
        RETURN QUERY SELECT run_id FROM pioneer_inbox.member WHERE workspace_id=w AND principal_id=p AND generation=g
          ORDER BY completed_at DESC,run_id DESC LIMIT n;
    ELSE
        RETURN QUERY SELECT run_id FROM pioneer_inbox.member WHERE workspace_id=w AND principal_id=p AND generation=g
          AND (completed_at,run_id)<(at_key,id_key) ORDER BY completed_at DESC,run_id DESC LIMIT n;
    END IF;
END $$;

-- Read eligibility without holding a writer. Concurrent devices may read
-- the same batch; only one can advance its cursor. A racing receipt or ACL
-- mutation fences the batch even when it did not remove an active member.
CREATE FUNCTION pioneer_inbox_batch(w text,p text,a boolean) RETURNS jsonb LANGUAGE plpgsql STABLE AS $$
DECLARE b pioneer_inbox.badge; rebuilding boolean; e bigint; head bigint; ids jsonb; last_id bigint; guard bigint; after_id text;
BEGIN
    SELECT * INTO b FROM pioneer_inbox.badge WHERE workspace_id=w AND principal_id=p;
    SELECT epoch,revision,review INTO e,head,guard FROM pioneer_inbox.feed WHERE workspace_id=w;
    e:=coalesce(e,0); head:=coalesce(head,0);
    guard:=coalesce(guard,0);
    rebuilding:=coalesce(b.rebuilding,false) OR b.epoch IS DISTINCT FROM e OR b.is_absolute IS DISTINCT FROM a;
    IF b.epoch IS DISTINCT FROM e OR b.is_absolute IS DISTINCT FROM a THEN
        b.position:=0;
    ELSIF (b.review<>guard OR b.review_after IS NOT NULL) AND b.unread>0 THEN
        after_id:=CASE WHEN b.review<>guard THEN '' ELSE b.review_after END;
        SELECT jsonb_agg(run_id),CASE WHEN count(*)=100 THEN max(run_id) END INTO ids,after_id
        FROM (SELECT run_id FROM pioneer_inbox.member WHERE workspace_id=w AND principal_id=p
            AND generation=b.generation AND run_id>after_id ORDER BY run_id LIMIT 100) q;
        RETURN jsonb_build_object('ids',coalesce(ids,'[]'::jsonb),'position',b.position,
          'epoch',e,'stamp',b.stamp,'review',guard,'after',after_id,'reset',true,'rebuilding',rebuilding,
          'more',after_id IS NOT NULL OR b.position<head OR rebuilding);
    END IF;
    SELECT jsonb_agg(run_id),max(revision) INTO ids,last_id FROM
      (SELECT run_id,revision FROM pioneer_inbox.candidate
       WHERE workspace_id=w AND revision>b.position AND revision<=head ORDER BY revision LIMIT 100) q;
    RETURN jsonb_build_object('ids',coalesce(ids,'[]'::jsonb),'position',coalesce(last_id,head),
      'epoch',e,'stamp',coalesce(b.stamp,0),'review',guard,
      'reset',rebuilding OR b.review IS DISTINCT FROM guard OR b.review_after IS NOT NULL,
      'rebuilding',rebuilding AND coalesce(last_id,head)<head,'more',coalesce(last_id,head)<head);
END $$;

CREATE FUNCTION pioneer_inbox_apply(w text,p text,a boolean,batch jsonb,eligible jsonb) RETURNS integer LANGUAGE plpgsql AS $$
DECLARE g bigint; removed bigint; added bigint; delta jsonb;
BEGIN
    -- Skip a busy device. Its ticket stays pending and later recipients
    -- can progress without waiting on this recipient's read transaction.
    PERFORM 1 FROM pioneer_inbox.badge WHERE workspace_id=w AND principal_id=p
      AND stamp=(batch->>'stamp')::bigint AND is_absolute=a FOR UPDATE SKIP LOCKED;
    IF NOT FOUND THEN RETURN -1; END IF;
    UPDATE pioneer_inbox.badge SET stamp=stamp+1,position=(batch->>'position')::bigint,
      epoch=(batch->>'epoch')::bigint,is_absolute=a,
      review=(batch->>'review')::bigint,review_after=batch->>'after',rebuilding=(batch->>'rebuilding')::boolean
      WHERE workspace_id=w AND principal_id=p AND stamp=(batch->>'stamp')::bigint
      RETURNING generation INTO g;
    IF NOT FOUND THEN RETURN -1; END IF;
    DELETE FROM pioneer_inbox.member AS m WHERE workspace_id=w AND principal_id=p AND generation=g
      AND m.run_id IN (SELECT jsonb_array_elements_text(batch->'ids'))
      AND NOT EXISTS (SELECT 1 FROM task_run r WHERE r.id=m.run_id AND r.completed_at=m.completed_at
          AND r.id IN (SELECT jsonb_array_elements_text(eligible)));
    GET DIAGNOSTICS removed=ROW_COUNT;
    INSERT INTO pioneer_inbox.member(workspace_id,principal_id,run_id,generation,completed_at)
      SELECT w,p,r.id,g,r.completed_at FROM task_run r WHERE r.id IN (SELECT jsonb_array_elements_text(eligible))
      AND r.completed_at IS NOT NULL ON CONFLICT DO NOTHING;
    GET DIAGNOSTICS added=ROW_COUNT;
    IF (batch->>'reset')::boolean THEN
        IF batch->>'after' IS NULL AND NOT (batch->>'rebuilding')::boolean THEN
            delta:='[]'::jsonb;
        END IF;
    ELSIF added+removed>0 OR jsonb_array_length(eligible)>0 THEN
        delta:=batch->'ids';
    END IF;
    IF added<>removed OR delta IS NOT NULL THEN
        UPDATE pioneer_inbox.badge SET unread=unread+added-removed,
            outgoing=CASE WHEN delta IS NULL THEN outgoing ELSE pioneer_inbox.merge_changes(outgoing,delta) END
            WHERE workspace_id=w AND principal_id=p;
    END IF;
    RETURN (added+removed)::integer;
END $$;

-- One row covers both the current index generation and the committed tail
-- the worker has not reached. Read both clocks in the same MVCC snapshot.
-- No lock on the producer or scan of completions is required.
CREATE FUNCTION pioneer_inbox_read_all(w text,p text,a boolean,at_time timestamptz) RETURNS boolean LANGUAGE plpgsql AS $$
DECLARE b pioneer_inbox.badge; head bigint; seq bigint;
BEGIN
    SELECT * INTO b FROM pioneer_inbox.badge WHERE workspace_id=w AND principal_id=p FOR UPDATE;
    IF NOT FOUND THEN RETURN false; END IF;
    IF pioneer_inbox_total(w,p,a) IS NULL THEN RETURN NULL; END IF;
    SELECT coalesce(f.revision,0),act.completion_sequence INTO STRICT head,seq
        FROM task_inbox_activation act LEFT JOIN pioneer_inbox.feed f ON f.workspace_id=w WHERE act.id=1;
    IF b.unread>0 OR b.position<head THEN
        INSERT INTO pioneer_inbox.boundary(workspace_id,principal_id,generation,after_revision,through_revision,through_sequence,read_at)
            VALUES(w,p,b.generation,b.position,head,seq,at_time);
        UPDATE pioneer_inbox.badge SET generation=generation+1,unread=0,stamp=stamp+1,
            position=head,outgoing='[]'::jsonb WHERE workspace_id=w AND principal_id=p;
        RETURN true;
    END IF;
    RETURN false;
END $$;

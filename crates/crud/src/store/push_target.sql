-- Opening has its own retention window. It never consumes a worker claim or
-- uses unread state as proof of authority. A tap can beat the HTTP response.
WITH receipt AS MATERIALIZED (
 SELECT e.workspace_id AS ws,e.principal_id AS actor,e.source_info AS src,e.task_id,e.run_id
 FROM push_event e JOIN push_delivery j USING(event_id)
 JOIN push_binding b ON b.device_id=j.device_id AND b.revision=j.revision AND b.subscription_id=j.subscription_id
 JOIN gateway_principal p ON p.id=e.principal_id AND p.gateway_id=b.gateway_id AND p.id=b.principal_id
 JOIN device d ON d.id=j.device_id AND d.principal_id=p.id AND d.gateway_id=b.gateway_id
 JOIN auth_session s ON s.id=b.session_id AND s.device_id=d.id AND s.principal_id=p.id AND s.gateway_id=b.gateway_id
 JOIN workspace w ON w.id=e.workspace_id AND w.is_active
 WHERE b.gateway_id=$1 AND b.principal_id=$2 AND b.device_id=$3 AND b.session_id=$4
 AND b.origin=$5 AND b.subscription_id=$6 AND e.event_id=$7 AND b.secret_ref IS NOT NULL
 AND e.cleanup_at>extract(epoch FROM now()) AND j.attempts>0
 AND (j.failure_class IN ('accepted','dismiss_pending','dismiss_queued','retry') OR j.claim IS NOT NULL)
 AND p.kind IN ('user','superuser') AND p.status='active' AND p.removed_at IS NULL AND d.status='active' AND d.revoked_at IS NULL
 AND s.status='active' AND s.revoked_at IS NULL AND (s.refresh_expires_at IS NULL OR s.refresh_expires_at>now())
)
SELECT (
 SELECT jsonb_build_object('workspace',ws,'source',target.info,'details',target.details)
 FROM receipt
 JOIN LATERAL (
    SELECT jsonb_build_object('type','task','taskId',task_id,'runId',run_id) info,
      jsonb_build_object('occurrences',COALESCE((
        SELECT jsonb_agg(jsonb_build_object('threadId',v.thread_id,'turnId',v.id) ORDER BY v.id)
        FROM (
          SELECT tr.turn_id FROM task_run_turn tr
          WHERE tr.task_id=receipt.task_id AND tr.run_id=receipt.run_id
            AND tr.sequence=(SELECT max(sequence) FROM task_run_turn WHERE run_id=receipt.run_id)
          UNION
          SELECT td.delivered_turn_id FROM task_delivery td WHERE td.task_id=receipt.task_id
            AND td.run_id=receipt.run_id AND td.workspace_id=ws AND td.status='delivered'
        ) matching JOIN turn v ON v.id=matching.turn_id AND v.message_deleted_at IS NULL
      ),'[]'::jsonb)) details
    WHERE task_id IS NOT NULL AND run_id IS NOT NULL
    UNION ALL
    SELECT src,'{}'::jsonb FROM turn v
    WHERE v.id=src->>'turnId' AND v.thread_id=src->>'threadId' AND v.message_deleted_at IS NULL
      AND v.origin='user' AND v.turn_kind='conversation' AND v.initiated_by_actor_kind='principal'
      AND ((src->>'type'='message.mentioned' AND v.initiated_by_actor_id<>actor
         AND v.mentions_json::jsonb @> jsonb_build_array(jsonb_build_object('principal_id',actor)))
       OR (src->>'type' IN ('turn.completed','turn.failed') AND v.initiated_by_actor_id=actor
         AND v.work_owner='turn' AND v.send_mode IS DISTINCT FROM 'message'
         AND NOT EXISTS (SELECT FROM thread_lineage l WHERE l.child_thread_id=v.thread_id AND l.depth>0)
         AND ('turn.'||v.status)=(src->>'type')))
    UNION ALL
    SELECT src,'{}'::jsonb FROM (/* composer source */) answer
    WHERE answer.delivery_id=src->>'composerDeliveryId' AND answer.principal_id=actor
      AND answer.workspace_id=ws AND answer.source_info=src
    UNION ALL
    SELECT src,jsonb_build_object('pending',r.status='pending' AND r.response_json IS NULL AND r.resolved_at IS NULL
          AND r.delivery_attempts=0 AND (r.runtime_id='__workflow__' OR v.status IN ('in_progress','blocked')),
          'runtimeKind',r.runtime_kind,'initiatorSession',r.initiating_session_id,'fingerprint',r.authorization_context_fingerprint)
    FROM cli_runtime_pending_request r JOIN turn v ON v.id=r.turn_id AND v.thread_id=r.thread_id
    WHERE src->>'type' IN ('approval.requested','input.requested') AND r.request_id=src->>'requestId'
      AND r.runtime_id=src->>'runtimeId' AND r.thread_id=src->>'executionThreadId' AND r.turn_id=src->>'turnId'
      AND r.workspace_id=ws AND r.initiating_principal_id=actor AND v.message_deleted_at IS NULL
      AND r.status NOT IN ('expired','cancelled') AND r.authorization_context_fingerprint IS NOT NULL
      AND (r.status<>'pending' OR (r.response_json IS NULL AND r.resolved_at IS NULL AND r.delivery_attempts=0
        AND (r.runtime_id='__workflow__' OR v.status IN ('in_progress','blocked'))))
      AND (extract(epoch FROM r.created_at)*1000000)::bigint=(src->>'createdMicros')::bigint
      AND (r.thread_id=src->>'threadId' OR EXISTS (
        SELECT FROM thread_lineage l JOIN thread child ON child.id=l.child_thread_id
        WHERE l.child_thread_id=r.thread_id AND l.root_thread_id=src->>'threadId'
         AND child.workspace_id=ws AND child.access_class='internal'
         AND (r.request_kind<>'native_permission' OR (r.payload_json::jsonb#>'{payload,visible_thread_ids}') ? (src->>'threadId'))))
    UNION ALL
    SELECT src,jsonb_build_object('candidateId',q.id,'anchorTurnId',
        CASE WHEN x.created_by_thread_id=src->>'threadId' THEN x.created_by_turn_id END)
    FROM task_run r JOIN task x ON x.id=r.task_id JOIN task_result_candidate q ON q.run_id=r.id AND q.task_id=x.id
    WHERE src->>'type'='task.review_requested' AND x.id=src->>'taskId' AND r.id=src->>'runId'
      AND x.workspace_id=ws AND EXISTS (SELECT FROM task_execution_admission ta WHERE ta.task_id=x.id
        AND ta.workspace_id=ws AND ta.initiating_principal_id=actor AND ta.root_thread_id=src->>'threadId')
      AND r.status='waiting_review' AND q.status IN ('pending_review','extraction_failed')
      AND q.resolved_at IS NULL AND q.round=(SELECT max(round) FROM task_result_candidate WHERE run_id=r.id)
      AND (SELECT max(sequence) FROM task_event WHERE task_id=x.id AND run_id=r.id
        AND event_type='task/run/entered_review')=(src->>'sequence')::bigint
    UNION ALL
    SELECT src || jsonb_build_object('threadId',wr.thread_id,'turnId',anchor.id),jsonb_build_object('nested',v.thread_id<>wr.thread_id)
    FROM workflow_record wr JOIN turn v ON v.id=src->>'turnId' AND v.thread_id=src->>'threadId'
    JOIN turn anchor ON anchor.thread_id=wr.thread_id AND anchor.id=CASE WHEN v.thread_id=wr.thread_id THEN v.id
    ELSE (
      WITH RECURSIVE chain AS (
        SELECT l.* FROM thread_lineage l JOIN thread child ON child.id=l.child_thread_id
        WHERE child.id=v.thread_id AND child.access_class='internal' AND child.workspace_id=ws
          AND l.root_thread_id=wr.thread_id AND l.depth>0
        UNION ALL
        SELECT parent.* FROM chain c JOIN thread_lineage parent ON parent.child_thread_id=c.parent_thread_id
        WHERE parent.root_thread_id=wr.thread_id AND parent.depth=c.depth-1 AND parent.depth>0
      )
      SELECT created_by_turn_id FROM chain WHERE depth=1 AND parent_thread_id=wr.thread_id AND created_by_thread_id=wr.thread_id
    ) END
    WHERE src->>'type' IN ('workflow.completed','workflow.failed') AND wr.kind='run' AND wr.id=src->>'runId'
      AND wr.principal_id=actor AND wr.workspace_id=ws AND wr.thread_id=src->>'rootId' AND wr.workflow_id=src->>'workflowId'
      AND wr.body::json#>>'{origin,thread}'=v.thread_id AND wr.body::json#>>'{origin,turn}'=v.id
      AND wr.body::json->>'status'=src->>'outcome' AND v.message_deleted_at IS NULL AND anchor.message_deleted_at IS NULL
 ) target ON true
 WHERE target.info->>'type'='task' OR EXISTS (
    SELECT FROM thread h WHERE h.id=target.info->>'threadId' AND h.workspace_id=ws
      AND h.status<>'closed' AND h.sidebar_visibility='visible' AND h.access_class<>'internal'
      AND h.origin_kind IN ('user','collaborative','pioneer','direct_message'))
) AS result

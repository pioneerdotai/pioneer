-- Keep the existing lease function for regular sources. Include the runtime
-- kind in both snapshots so the worker can apply the same check as Respond.
WITH base AS MATERIALIZED (SELECT push_live_source($1,$2) AS doc)
SELECT CASE WHEN EXISTS (SELECT FROM push_delivery j JOIN push_event e USING(event_id)
  WHERE j.claim=$1 AND e.source_info->>'type' IN ('workflow.completed','workflow.failed') AND push_was_read(e))
THEN NULL ELSE COALESCE((
    -- A control carries only opaque IDs for the original subscription. Never
    -- resolve a thread, render fallback text or follow fan-out for this job.
    SELECT jsonb_build_object('secret_ref',b.secret_ref,'principal_kind',p.kind,
      'source',e.source_info,'session',s.id,'details','{}'::jsonb)
    FROM push_delivery j JOIN push_event e USING(event_id)
    JOIN push_binding b ON b.device_id=j.device_id AND b.subscription_id=j.subscription_id AND b.revision=j.revision
    JOIN gateway_principal p ON p.id=b.principal_id AND p.id=e.principal_id AND p.gateway_id=b.gateway_id
    JOIN device d ON d.id=b.device_id AND d.principal_id=p.id AND d.gateway_id=b.gateway_id
    JOIN auth_session s ON s.id=b.session_id AND s.principal_id=p.id AND s.device_id=d.id AND s.gateway_id=b.gateway_id
    WHERE j.claim=$1 AND j.next_at>extract(epoch FROM now()) AND b.origin=$2 AND b.secret_ref IS NOT NULL
      AND e.source_info->>'type'='notification.dismiss' AND e.expires_at>extract(epoch FROM now())
      AND p.kind IN ('user','superuser') AND p.status='active' AND p.removed_at IS NULL
      AND d.status='active' AND d.revoked_at IS NULL AND s.status='active' AND s.revoked_at IS NULL
      AND (s.refresh_expires_at IS NULL OR s.refresh_expires_at>now())
), (
    SELECT CASE WHEN doc#>>'{source,type}' IN ('approval.requested','input.requested')
                THEN jsonb_set(doc,'{details,runtimeKind}',to_jsonb(r.runtime_kind))
                ELSE doc END
    FROM base LEFT JOIN cli_runtime_pending_request r
      ON r.request_id=doc#>>'{source,requestId}' AND r.runtime_id=doc#>>'{source,runtimeId}'
), (
    SELECT jsonb_build_object('secret_ref',b.secret_ref,'principal_kind',a.kind,'role_key',a.role_key,
             'source',matched.source_info,'session',s.id,'label',matched.label,'details',matched.details)
    FROM push_delivery j JOIN push_event e USING(event_id)
    JOIN push_binding b ON b.device_id=j.device_id AND b.subscription_id=j.subscription_id AND b.revision=j.revision
    JOIN device d ON d.id=b.device_id AND d.principal_id=b.principal_id AND d.gateway_id=b.gateway_id
    JOIN gateway_principal a ON a.id=b.principal_id AND a.id=e.principal_id AND a.gateway_id=b.gateway_id
    JOIN auth_session s ON s.id=b.session_id AND s.principal_id=a.id AND s.device_id=d.id AND s.gateway_id=b.gateway_id
    JOIN workspace ws ON ws.id=e.workspace_id AND ws.is_active
    JOIN thread h ON h.workspace_id=e.workspace_id AND h.id=CASE
      WHEN e.source_info->>'type' IN ('workflow.completed','workflow.failed') THEN e.source_info->>'rootId'
      ELSE e.source_info->>'threadId' END
    JOIN LATERAL (
      SELECT answer.source_info, h.name AS label, jsonb_build_object('revision',answer.message_revision) AS details
      FROM (/* composer source */) answer
      WHERE answer.delivery_id=e.source_info->>'composerDeliveryId'
        AND answer.principal_id=e.principal_id AND answer.workspace_id=e.workspace_id
        AND answer.source_info=e.source_info
        AND NOT EXISTS (
          SELECT FROM thread_read_cursor u JOIN thread_timeline_block k ON k.thread_id=u.thread_id
          WHERE u.thread_id=h.id AND u.principal_id=e.principal_id AND k.turn_id=e.source_info->>'turnId'
            AND k.sort_key<=u.last_read_sort_key AND k.updated_at<=u.updated_at
            AND k.block_kind=CASE WHEN e.source_info->>'type'='turn.completed'
                                  THEN 'assistant_message' ELSE 'detached_task_run' END
            AND NOT EXISTS (SELECT FROM thread_timeline_block newer WHERE newer.thread_id=h.id
              AND newer.turn_id=k.turn_id AND newer.block_kind=k.block_kind AND newer.sort_key>k.sort_key)
        )
      UNION ALL
      -- A failed extraction can still require human revision or rejection.
      -- Never send parser diagnostics. Policy and TaskReview are checked in Gateway.
      SELECT e.source_info, x.title, jsonb_build_object('candidateId',q.id)
      FROM task_run r JOIN task x ON x.id=r.task_id JOIN task_execution_admission ta ON ta.task_id=x.id
      JOIN task_result_candidate q ON q.run_id=r.id AND q.task_id=x.id
      WHERE e.source_info->>'type'='task.review_requested' AND r.id=e.source_info->>'runId'
        AND x.id=e.source_info->>'taskId' AND x.workspace_id=e.workspace_id AND r.status='waiting_review'
        AND ta.initiating_principal_id=e.principal_id AND ta.root_thread_id=h.id
        AND q.status='extraction_failed' AND q.resolved_at IS NULL
        AND q.round=(SELECT max(round) FROM task_result_candidate WHERE run_id=r.id)
        AND (SELECT max(sequence) FROM task_event WHERE task_id=x.id AND run_id=r.id
             AND event_type='task/run/entered_review')=(e.source_info->>'sequence')::bigint
      UNION ALL
      -- Follow the actual execution chain to a visible occurrence. Root membership
      -- alone is insufficient: require the exact owner, run, origin and outcome.
      SELECT e.source_info || jsonb_build_object('threadId',h.id,'turnId',anchor.id),
             wr.body::json->>'title', jsonb_build_object('sequence',wr.version)
      FROM workflow_record wr
      JOIN turn v ON v.id=e.source_info->>'turnId' AND v.thread_id=e.source_info->>'threadId'
      JOIN LATERAL (
        WITH RECURSIVE chain AS (
          SELECT l.* FROM thread_lineage l
          WHERE l.child_thread_id=v.thread_id AND l.root_thread_id=h.id AND l.depth>0
          UNION ALL
          SELECT parent.* FROM chain c JOIN thread_lineage parent ON parent.child_thread_id=c.parent_thread_id
          WHERE parent.root_thread_id=h.id AND parent.depth=c.depth-1 AND parent.depth>0
        )
        SELECT created_by_turn_id FROM chain WHERE depth=1 AND parent_thread_id=h.id AND created_by_thread_id=h.id
      ) link ON true
      JOIN turn anchor ON anchor.thread_id=h.id AND anchor.id=link.created_by_turn_id
      JOIN thread child ON child.id=v.thread_id AND child.workspace_id=h.workspace_id AND child.access_class='internal'
      WHERE e.source_info->>'type' IN ('workflow.completed','workflow.failed')
        AND wr.id=e.source_info->>'runId' AND wr.kind='run' AND wr.workflow_id=e.source_info->>'workflowId'
        AND wr.principal_id=e.principal_id AND wr.workspace_id=e.workspace_id AND wr.thread_id=h.id
        AND wr.body::json#>>'{origin,thread}'=v.thread_id AND wr.body::json#>>'{origin,turn}'=v.id
        AND wr.body::json->>'status'=e.source_info->>'outcome'
        AND v.message_deleted_at IS NULL AND anchor.message_deleted_at IS NULL
    ) matched ON true
    WHERE j.claim=$1 AND j.next_at>extract(epoch FROM now()) AND b.origin=$2 AND e.expires_at>extract(epoch FROM now())
      AND a.kind IN ('user','superuser') AND a.status='active' AND a.removed_at IS NULL
      AND d.status='active' AND d.revoked_at IS NULL AND s.status='active' AND s.revoked_at IS NULL
      AND (s.refresh_expires_at IS NULL OR s.refresh_expires_at>now())
      AND h.status<>'closed' AND h.sidebar_visibility='visible' AND h.access_class<>'internal'
      AND h.origin_kind IN ('user','collaborative','pioneer','direct_message')
)) END AS result

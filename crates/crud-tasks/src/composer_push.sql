-- The same provenance must hold at commit and at both network handoff checks.
-- A detached Composer launch has two visible turns. Deduplicate on the user's
-- launch but route to the occurrence containing the actual answer.
SELECT d.id AS delivery_id, d.workspace_id, a.initiating_principal_id AS principal_id,
       src.thread_id, src.id AS launch_id, result.message_revision,
       jsonb_build_object(
           'type', CASE WHEN r.status='succeeded' AND d.error_snapshot_json IS NULL
                        THEN 'turn.completed' ELSE 'turn.failed' END,
           'threadId', src.thread_id, 'turnId', result.id,
           'composerDeliveryId', d.id, 'launchTurnId', src.id
       ) AS source_info
FROM task_delivery d
JOIN task x ON x.id=d.task_id AND x.workspace_id=d.workspace_id
JOIN task_run r ON r.id=d.run_id AND r.task_id=x.id
JOIN task_execution_admission a ON a.task_id=x.id AND a.workspace_id=d.workspace_id
JOIN turn src ON src.id=x.created_by_turn_id AND src.thread_id=a.root_thread_id
JOIN turn result ON result.id=d.delivered_turn_id AND result.thread_id=src.thread_id
JOIN thread h ON h.id=src.thread_id AND h.workspace_id=d.workspace_id
WHERE d.status='delivered' AND d.mode='thread' AND d.thread_target='origin_thread'
  AND d.target_thread_id=src.thread_id AND r.status IN ('succeeded','failed','timed_out')
  AND r.parent_run_id IS NULL AND x.parent_task_id IS NULL AND x.executor_kind='agent'
  AND x.owner_kind='thread' AND x.owner_id=src.thread_id AND x.created_by_thread_id=src.thread_id
  AND x.metadata_json#>>'{composerWork,launch,turn_id}'=src.id
  AND x.metadata_json#>>'{composerWork,launch,thread_id}'=src.thread_id
  AND src.origin='user' AND src.turn_kind='conversation' AND src.work_owner='detached_task'
  AND src.initiated_by_actor_kind='principal' AND src.initiated_by_actor_id=a.initiating_principal_id
  AND src.message_deleted_at IS NULL AND src.send_mode IS DISTINCT FROM 'message'
  AND result.origin='detached_task' AND result.turn_kind='task_run' AND result.id=r.id
  AND result.message_deleted_at IS NULL
  AND h.sidebar_visibility='visible' AND h.access_class<>'internal' AND h.status<>'closed'
  AND h.origin_kind IN ('user','collaborative','pioneer','direct_message')

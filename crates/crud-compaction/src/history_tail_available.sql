-- A missing necessary condition only selects the complete reader up front.
-- This lookup never grants permission to skip any messages.
-- Keep this predicate a necessary subset of history_checkpoint_tail.sql.
WITH boundary AS (
 SELECT max(t.insertion_ordinal) AS first FROM compaction_coverage c
 JOIN turn t ON t.id=substr(c.source_scope,strpos(c.source_scope,':')+1)
 WHERE c.checkpoint_id=$3 AND t.thread_id=$2 AND split_part(c.source_scope,':',1) IN ('input','context','event','item')
)
SELECT 1 FROM boundary b JOIN turn launch ON launch.id=$4 AND launch.thread_id=$2
JOIN task a ON a.workspace_id=$1 AND a.created_by_thread_id=$2
JOIN turn o ON o.id=a.created_by_turn_id AND o.thread_id=$2
JOIN task_run r ON r.task_id=a.id
JOIN task_run_conversation_snapshot s ON s.run_id=r.id AND s.task_id=r.task_id AND s.workspace_id=$1 AND s.conversation_thread_id=$2
JOIN compaction_frozen_history f ON f.id=s.frozen_manifest_id AND f.owner_thread=$2 AND f.workspace_id=$1 AND f.ready=1 AND f.expired=0
WHERE b.first IS NOT NULL AND o.insertion_ordinal>=b.first AND o.insertion_ordinal<launch.insertion_ordinal LIMIT 1

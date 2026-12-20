-- A missing necessary condition only selects the complete reader up front.
-- This lookup never grants permission to skip any messages.
-- Keep this predicate a necessary subset of history_checkpoint_tail.sql.
WITH boundary AS (
 SELECT max(t.insertion_ordinal) AS first FROM compaction_coverage c
 JOIN turn t ON t.id=substr(c.source_scope,strpos(c.source_scope,':')+1)
 WHERE c.checkpoint_id=$3 AND t.thread_id=$2 AND split_part(c.source_scope,':',1) IN ('input','context','event','item')
)
SELECT 1 FROM boundary b
JOIN turn launch ON launch.id=$4 AND launch.thread_id=$2
JOIN thread th ON th.id=launch.thread_id AND th.workspace_id=$1
WHERE b.first < launch.insertion_ordinal

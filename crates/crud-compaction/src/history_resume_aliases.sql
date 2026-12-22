-- Even an empty tail must carry the replay identities of its summary.
-- Read only sealed aliases and verify the covered identity in this graph.
-- A replay alias may target a leaf of a different (imported) checkpoint.
WITH nodes AS MATERIALIZED (
    SELECT c.id,c.operation_id
    FROM compaction_checkpoint c JOIN compaction_operation op ON op.id=c.operation_id
    JOIN compaction_context x ON x.owner=c.owner AND x.workspace_id=$1
    WHERE (c.owner=$2 OR c.id IN (SELECT jsonb_array_elements_text($3::jsonb)))
        AND op.owner=c.owner AND op.status='completed' AND op.outcome='applied'
        AND c.proof_version=1 AND c.format_version=1 AND c.portion<op.next_portion
        AND c.status IN ('applied','retained')
), page AS MATERIALIZED (
    SELECT a.* FROM nodes n JOIN compaction_checkpoint_replay_alias a ON a.checkpoint_id=n.id
    WHERE a.insertion_ordinal>$4 ORDER BY a.insertion_ordinal LIMIT 128
)
SELECT a.*,
    (a.tool_item_id IS NULL AND starts_with(a.replay_scope,'input:')
       AND (a.replay_thread,a.replay_scope,a.replay_id,a.replay_version)=
           (a.covered_thread,a.covered_scope,a.covered_id,a.covered_version)) AS ambiguous,
    EXISTS (
        SELECT 1 FROM compaction_coverage k JOIN nodes n ON n.id=k.checkpoint_id
        JOIN compaction_manifest m ON m.operation_id=n.operation_id AND m.reference_only=0
            AND m.source_scope=k.source_scope AND m.source_id=k.source_id AND m.source_version=k.source_version
        WHERE k.source_scope=a.covered_scope AND k.source_id=a.covered_id
            AND k.source_version=a.covered_version AND m.source_thread=a.covered_thread
    ) AS represented
FROM page a ORDER BY a.insertion_ordinal

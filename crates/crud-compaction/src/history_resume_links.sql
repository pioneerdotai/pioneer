-- Only during preparation. Follow the actual immutable checkpoint references,
-- including previous portions. Never infer a grant from a thread relationship.
WITH RECURSIVE tree(id) AS (
    SELECT $1::text
    UNION
    SELECT link.id FROM tree v JOIN compaction_checkpoint c ON c.id=v.id
    CROSS JOIN LATERAL (
        SELECT c.previous AS id WHERE c.previous IS NOT NULL
        UNION ALL
        SELECT k.source_id COLLATE "default" FROM compaction_coverage k
        WHERE k.checkpoint_id=c.id AND starts_with(k.source_scope,'checkpoint:')
    ) link
)
SELECT b.id,c.owner,c.identity_sha256,
       o.snapshot::jsonb #>> '{plan,coverage_domain}'='working_context' AS working,
       c.proof_version=1 AND c.format_version=1 AND x.workspace_id=$3
       AND c.status IN ('applied','retained') AND o.status='completed'
       AND o.outcome='applied' AND c.portion<o.next_portion AS valid
FROM tree b LEFT JOIN compaction_checkpoint c ON c.id=b.id
LEFT JOIN compaction_operation o ON o.id=c.operation_id AND o.owner=c.owner
LEFT JOIN compaction_context x ON x.owner=c.owner
WHERE c.owner IS DISTINCT FROM $2
-- Limit the returned dependencies, after filtering out local nodes.
-- One extra row makes overflow detectable by the caller.
LIMIT 65537

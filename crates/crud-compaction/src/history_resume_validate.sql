-- Probe immutable keys in one page, without recursively opening the chain.
-- A newer foreign head never substitutes for the exact checkpoint imported.
SELECT NOT EXISTS (
    SELECT 1 FROM jsonb_each($1::jsonb) k
    WHERE NOT EXISTS (
        SELECT 1 FROM compaction_checkpoint c
        JOIN compaction_context x ON x.owner=c.owner AND x.workspace_id=$2
        JOIN compaction_operation o ON o.id=c.operation_id AND o.owner=c.owner
        WHERE c.id=k.key AND c.owner=k.value->>0 AND c.identity_sha256=k.value->>1
          AND c.proof_version=1 AND c.format_version=1 AND c.portion<o.next_portion
          AND c.status IN ('applied','retained') AND o.status='completed' AND o.outcome='applied'
    )
) AS valid

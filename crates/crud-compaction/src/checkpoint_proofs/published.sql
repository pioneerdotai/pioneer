-- Only closed, published evidence can be reused. Recursion discovers nearby
-- nodes, it does not authorize them. UNION also bounds cycles by identity.
WITH RECURSIVE tree(id) AS (
    SELECT $1::text
    UNION
    SELECT link.id FROM tree v
    JOIN compaction_checkpoint c ON c.id=v.id AND c.proof_version=1 AND c.format_version=1
    JOIN compaction_operation op ON op.id=c.operation_id AND op.owner=c.owner
        AND c.portion<op.next_portion
        AND (c.status='applied' OR (c.status='retained' AND op.status='completed'))
    JOIN compaction_context x ON x.owner=c.owner AND x.workspace_id=$2
    CROSS JOIN LATERAL (
        SELECT c.previous AS id WHERE c.previous IS NOT NULL
        UNION ALL
        SELECT k.source_id COLLATE "default" FROM compaction_coverage k
        WHERE k.checkpoint_id=c.id AND starts_with(k.source_scope,'checkpoint:')
    ) link
), roots AS MATERIALIZED (
    SELECT id, row_number() OVER () AS n FROM tree LIMIT $3
), packed AS MATERIALIZED (
    SELECT r.n, row_to_json(node)::text AS payload
    FROM roots r
    CROSS JOIN LATERAL (
        SELECT c.id,c.owner,c.operation_id,c.previous,c.identity_sha256,c.proof_version,c.format_version,c.status,
               c.portion<op.next_portion AS coverage_closed,x.workspace_id,x.thread_id,p.manifest_id,
               c.selection::text AS selection,c.projection_version,op.snapshot::text AS op_snapshot,
               h.owner_thread AS origin_thread,h.message_count,h.import_count,
               (SELECT json_agg(json_build_array(k.source_scope,k.source_id,k.source_version,
                   (SELECT m.source_thread FROM compaction_manifest m
                    WHERE m.operation_id=c.operation_id AND m.reference_only=0
                      AND m.source_scope=k.source_scope COLLATE "default"
                      AND m.source_id=k.source_id COLLATE "default"
                      AND m.source_version=k.source_version COLLATE "default"
                    ORDER BY m.source_thread LIMIT 1),
                   (SELECT m.source_thread FROM compaction_manifest m
                    WHERE m.operation_id=c.operation_id AND m.reference_only=0
                      AND m.source_scope=k.source_scope COLLATE "default"
                      AND m.source_id=k.source_id COLLATE "default"
                      AND m.source_version=k.source_version COLLATE "default"
                    ORDER BY m.source_thread DESC LIMIT 1)
               )) FROM (SELECT source_scope,source_id,source_version FROM compaction_coverage
                        WHERE checkpoint_id=c.id LIMIT $4) k) AS owned,
               (SELECT json_agg(a) FROM (SELECT * FROM compaction_checkpoint_replay_alias
                        WHERE checkpoint_id=c.id LIMIT $4) a) AS aliases,
               (SELECT json_agg(a) FROM (SELECT * FROM compaction_checkpoint_event_input
                        WHERE checkpoint_id=c.id LIMIT $4) a) AS events,
               (SELECT json_agg(a) FROM (SELECT * FROM compaction_checkpoint_import
                        WHERE checkpoint_id=c.id LIMIT $4) a) AS imports
        FROM compaction_checkpoint c
        JOIN compaction_operation op ON op.id=c.operation_id AND op.owner=c.owner
        JOIN compaction_context x ON x.owner=c.owner
        LEFT JOIN compaction_operation_projection p ON p.operation_id=c.operation_id
        LEFT JOIN compaction_frozen_history h ON h.id=p.manifest_id AND h.workspace_id=x.workspace_id
        -- Match published_checkpoint() even when a retained portion has
        -- already been sealed but its operation has not finished yet.
        WHERE c.id=r.id AND c.proof_version=1 AND c.format_version=1
          AND (c.status='applied' OR (c.status='retained' AND op.status='completed'))
          AND c.portion<op.next_portion AND x.workspace_id=$2
          AND octet_length(c.selection::text)<=$5 AND octet_length(op.snapshot::text)<=$5
          -- A single import can exceed the response budget. Gate its stored
          -- size before building the JSON aggregate, then charge actual bytes.
          AND coalesce((SELECT sum(bytes) FROM (
              SELECT bytes FROM compaction_checkpoint_import
              WHERE checkpoint_id=c.id LIMIT $4
          ) sizes),0)<=$5
    ) node
), budget AS (
    SELECT payload, sum(octet_length(payload)) OVER (ORDER BY n) AS used FROM packed
)
-- Omitted nodes are fetched on demand. Never return a partial node.
SELECT payload FROM budget WHERE used<=$5

-- A turn is the smallest independent unit the canonical renderer can open:
-- inputs, tool calls and observations can depend on one another within it.
-- Resolve only units retained at the cut and journal arrivals in this lane.
WITH keys AS (
    SELECT jsonb_array_elements_text($2::jsonb) AS id
    UNION SELECT turn_id FROM compaction_input_revision
        WHERE capture_thread=$1 AND capture_order>$3 AND capture_order<=$6 AND present=1
    UNION SELECT turn_id FROM compaction_event_revision
        WHERE capture_thread=$1 AND capture_order>$4 AND capture_order<=$7 AND present=1
    UNION SELECT turn_id FROM compaction_source_revision
        WHERE capture_thread=$1 AND capture_order>$5 AND capture_order<=$8 AND present=1
)
SELECT id FROM keys WHERE id>$9 ORDER BY id LIMIT 128

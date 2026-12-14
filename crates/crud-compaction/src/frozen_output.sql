-- Common case only. Identical logical view for exactly one complete span,
-- no import rows and two healthy final layouts. More complex cases use
-- the ordinary bounded reader. The header hold already protects expiry.
WITH eligible AS MATERIALIZED (
 SELECT h.id, h.message_count, s.source_manifest
 FROM json_array_elements_text($1::text::json) w(id)
 CROSS JOIN LATERAL (
   SELECT h.* FROM compaction_frozen_history h
   WHERE h.id=w.id AND h.workspace_id=$2 AND h.ready=1 AND h.expired=0
     AND h.storage_registered=1 AND h.message_count BETWEEN 1 AND $4
     AND h.next_ordinal=h.message_count AND h.import_count=0 AND h.next_import=0
     AND h.imports_sha256=$5
   LIMIT 1
 ) h
 CROSS JOIN LATERAL (
   SELECT s.source_manifest FROM compaction_frozen_span s
    WHERE s.manifest_id=h.id AND s.kind=0 AND s.start=0 AND s."end"=h.message_count
        AND s.source_manifest<>'' LIMIT 1
 ) s
 WHERE (SELECT count(*) FROM (SELECT 1 FROM compaction_frozen_span a
        WHERE a.manifest_id=h.id AND a.kind IN (0,1) LIMIT 2) spans)=1
   AND (SELECT count(*) FROM compaction_frozen_layout l
        WHERE l.manifest_id=h.id AND l.kind IN (0,1)
          AND l.active=1 AND l.pending=0 AND l.failed=0
          AND l.compared BETWEEN 0 AND (1-l.kind)*h.message_count
          AND l.copy_next BETWEEN 0 AND (1-l.kind)*h.message_count
          AND (l.copy_to IS NULL OR l.copy_to BETWEEN 0 AND (1-l.kind)*h.message_count)
          AND l.cleanup_to BETWEEN 0 AND (1-l.kind)*h.message_count
          AND l.cleanup_next BETWEEN 0 AND l.cleanup_to)=2
), sized AS MATERIALIZED (
 SELECT w.id, d.ordinal, d.reference_json, d.bytes,
        sum(d.bytes) OVER (ORDER BY w.id,d.ordinal) AS total
 FROM eligible w CROSS JOIN LATERAL (
   SELECT d.ordinal,d.reference_json,d.bytes FROM compaction_frozen_message_data d
   WHERE d.manifest_id=w.source_manifest AND d.ordinal>=0 AND d.ordinal<w.message_count
     AND d.bytes BETWEEN 1 AND $3 AND d.bytes=octet_length(d.reference_json)
   ORDER BY d.ordinal LIMIT $4
 ) d
)
SELECT id,ordinal,reference_json FROM sized WHERE total<=$3 ORDER BY id,ordinal

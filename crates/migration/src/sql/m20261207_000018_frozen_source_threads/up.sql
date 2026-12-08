-- Track mutations of physical message rows without altering the sweep
-- revision, pending bit, or scheduling. All eligible manifests own their
-- physical rows. The pre-existing work row is retained across cleanup.
CREATE FUNCTION frozen_reference_content_changed() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN
        UPDATE compaction_frozen_sweep_work
        SET reference_content_revision = reference_content_revision + 1
        WHERE kind=0 AND manifest_id IN (SELECT manifest_id FROM new_references);
    ELSIF TG_OP = 'DELETE' THEN
        UPDATE compaction_frozen_sweep_work
        SET reference_content_revision = reference_content_revision + 1
        WHERE kind=0 AND manifest_id IN (SELECT manifest_id FROM old_references);
    ELSE
        UPDATE compaction_frozen_sweep_work
        SET reference_content_revision = reference_content_revision + 1
        WHERE kind=0 AND manifest_id IN (
            SELECT manifest_id FROM old_references
            UNION SELECT manifest_id FROM new_references
        );
    END IF;
    RETURN NULL;
END;
$$;

CREATE TRIGGER frozen_reference_content_insert AFTER INSERT ON compaction_frozen_message_data
REFERENCING NEW TABLE AS new_references
FOR EACH STATEMENT EXECUTE FUNCTION frozen_reference_content_changed();

CREATE TRIGGER frozen_reference_content_update AFTER UPDATE ON compaction_frozen_message_data
REFERENCING OLD TABLE AS old_references NEW TABLE AS new_references
FOR EACH STATEMENT EXECUTE FUNCTION frozen_reference_content_changed();

CREATE TRIGGER frozen_reference_content_delete AFTER DELETE ON compaction_frozen_message_data
REFERENCING OLD TABLE AS old_references
FOR EACH STATEMENT EXECUTE FUNCTION frozen_reference_content_changed();

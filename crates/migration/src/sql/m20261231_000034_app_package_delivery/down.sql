-- Older Gateways can only own connection uploads. Their orphan sweeper
-- reclaims the temporary files for discontinued agent sessions.
DELETE FROM skill_upload_session WHERE connection_id IS NULL;
ALTER TABLE skill_upload_session
    DROP CONSTRAINT package_upload_owner,
    DROP COLUMN agent_principal_id,
    DROP COLUMN agent_request_hash,
    DROP COLUMN source_project_id,
    DROP COLUMN source_revision_id,
    ALTER COLUMN connection_id SET NOT NULL;

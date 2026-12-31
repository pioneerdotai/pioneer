ALTER TABLE skill_upload_session
    ALTER COLUMN connection_id DROP NOT NULL,
    ADD COLUMN agent_principal_id text,
    ADD COLUMN agent_request_hash text,
    ADD COLUMN source_project_id text,
    ADD COLUMN source_revision_id text,
    ADD CONSTRAINT package_upload_owner CHECK (
        (connection_id IS NOT NULL AND agent_principal_id IS NULL AND agent_request_hash IS NULL
         AND source_project_id IS NULL AND source_revision_id IS NULL)
        OR (connection_id IS NULL AND purpose = 'app' AND agent_principal_id IS NOT NULL
            AND agent_request_hash IS NOT NULL AND (source_project_id IS NULL) = (source_revision_id IS NULL))
    ) NOT VALID;

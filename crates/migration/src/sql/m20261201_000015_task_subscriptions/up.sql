-- The policy change feed is published after ACL commit. Subscription admission
-- also needs an in-transaction fence for changes that invalidate a read proof.
CREATE FUNCTION pioneer_task_read_authority_changed() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    UPDATE authorization_policy_state
        SET task_read_revision = task_read_revision + 1
        WHERE singleton_id = 1;
    RETURN NULL;
END;
$$;

CREATE TRIGGER task_subscription_principal_authority_update
AFTER UPDATE OF kind, role_key, status ON gateway_principal
FOR EACH ROW
WHEN (OLD.kind IS DISTINCT FROM NEW.kind OR
      OLD.role_key IS DISTINCT FROM NEW.role_key OR
      OLD.status IS DISTINCT FROM NEW.status)
EXECUTE FUNCTION pioneer_task_read_authority_changed();
CREATE TRIGGER task_subscription_principal_authority_delete
AFTER DELETE ON gateway_principal
FOR EACH STATEMENT EXECUTE FUNCTION pioneer_task_read_authority_changed();

CREATE TRIGGER task_subscription_workspace_authority_update
AFTER UPDATE OF is_active ON workspace
FOR EACH ROW
WHEN (OLD.is_active IS DISTINCT FROM NEW.is_active)
EXECUTE FUNCTION pioneer_task_read_authority_changed();
CREATE TRIGGER task_subscription_workspace_authority_delete
AFTER DELETE ON workspace
FOR EACH STATEMENT EXECUTE FUNCTION pioneer_task_read_authority_changed();

CREATE TRIGGER task_subscription_root_authority_update
AFTER UPDATE OF access_class, workspace_id, created_by_actor_kind, created_by_actor_id ON thread
FOR EACH ROW
WHEN (OLD.access_class IS DISTINCT FROM NEW.access_class OR
      OLD.workspace_id IS DISTINCT FROM NEW.workspace_id OR
      OLD.created_by_actor_kind IS DISTINCT FROM NEW.created_by_actor_kind OR
      OLD.created_by_actor_id IS DISTINCT FROM NEW.created_by_actor_id)
EXECUTE FUNCTION pioneer_task_read_authority_changed();
CREATE TRIGGER task_subscription_root_authority_delete
AFTER DELETE ON thread
FOR EACH STATEMENT EXECUTE FUNCTION pioneer_task_read_authority_changed();

CREATE TRIGGER task_subscription_workspace_membership_update
AFTER UPDATE OF workspace_id, principal_id ON workspace_membership
FOR EACH ROW
WHEN (OLD.workspace_id IS DISTINCT FROM NEW.workspace_id OR
      OLD.principal_id IS DISTINCT FROM NEW.principal_id)
EXECUTE FUNCTION pioneer_task_read_authority_changed();
CREATE TRIGGER task_subscription_workspace_membership_delete
AFTER DELETE ON workspace_membership
FOR EACH STATEMENT EXECUTE FUNCTION pioneer_task_read_authority_changed();

CREATE TRIGGER task_subscription_thread_membership_update
AFTER UPDATE OF thread_id, principal_id ON thread_membership
FOR EACH ROW
WHEN (OLD.thread_id IS DISTINCT FROM NEW.thread_id OR
      OLD.principal_id IS DISTINCT FROM NEW.principal_id)
EXECUTE FUNCTION pioneer_task_read_authority_changed();
CREATE TRIGGER task_subscription_thread_membership_delete
AFTER DELETE ON thread_membership
FOR EACH STATEMENT EXECUTE FUNCTION pioneer_task_read_authority_changed();

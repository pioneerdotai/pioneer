CREATE OR REPLACE FUNCTION "compaction_root_human_input"()
RETURNS trigger LANGUAGE plpgsql
AS $trigger$
BEGIN
    IF (NEW.origin='user' AND NEW.turn_kind='conversation'
            AND NEW.initiated_by_actor_kind='principal'
            AND EXISTS(SELECT 1 FROM thread h WHERE h.id=NEW.thread_id AND h.origin_kind IN ('user','collaborative','direct_message'))
            AND NOT EXISTS(SELECT 1 FROM thread_lineage WHERE child_thread_id=NEW.thread_id)) IS NOT TRUE THEN
        RETURN NEW;
    END IF;
    INSERT INTO compaction_context (owner
                                  , workspace_id
                                  , thread_id)
    SELECT 'native:' || octet_length(h.workspace_id) || ':' || h.workspace_id || ':' || octet_length(h.id) || ':' || h.id
         , h.workspace_id
         , h.id
    FROM thread AS h
         INNER JOIN compaction_root_activity AS a ON a.thread_id = h.id
    WHERE h.id = new.thread_id
    ON CONFLICT (owner) DO NOTHING;

    INSERT INTO compaction_execution_stop (owner
                                         , turn_id)
    SELECT c.owner
         , a.user_turn_id
    FROM compaction_root_activity AS a
         INNER JOIN compaction_context AS c ON c.thread_id = a.thread_id
         INNER JOIN thread AS h ON h.id = a.thread_id
                               AND c.workspace_id = h.workspace_id
    WHERE a.thread_id = new.thread_id
      AND a.user_turn_id <> new.id
      AND c.owner = 'native:' || octet_length(h.workspace_id) || ':' || h.workspace_id || ':' || octet_length(h.id) || ':' || h.id
    ON CONFLICT (owner
               , turn_id) DO NOTHING;

    UPDATE compaction_history_check
    SET state = 'finished'
      , outcome = 'cancelled'
      , revision = revision + 1
      , attempt_deadline_ms = NULL
    WHERE turn_id = (SELECT user_turn_id
                     FROM compaction_root_activity
                     WHERE thread_id = new.thread_id)
      AND turn_id <> new.id
      AND purpose = 'root_conversation'
      AND state = 'pending';

    INSERT INTO compaction_root_activity (thread_id
                                        , user_turn_id
                                        , last_user_activity_ms)
    VALUES (new.thread_id
          , new.id
          , CAST(floor(EXTRACT(EPOCH FROM new.created_at) * 1000) AS bigint))
    ON CONFLICT (thread_id)
       DO UPDATE
         SET user_turn_id = new.id
           , last_user_activity_ms = GREATEST(compaction_root_activity.last_user_activity_ms
                                            , CAST(floor(EXTRACT(EPOCH FROM new.created_at) * 1000) AS bigint));
    RETURN NEW;
END;
$trigger$;

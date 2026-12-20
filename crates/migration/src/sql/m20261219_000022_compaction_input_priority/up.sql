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
    -- Retire discovery and fence the old check's ACK. An admitted batch
    -- still owns its immutable input and can publish under its original CAS.
    -- Only explicit Stop writes an execution fence.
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

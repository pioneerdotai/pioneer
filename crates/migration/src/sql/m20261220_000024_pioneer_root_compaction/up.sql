CREATE OR REPLACE FUNCTION "compaction_root_human_input"()
RETURNS trigger LANGUAGE plpgsql
AS $trigger$
BEGIN
    IF (NEW.origin='user' AND NEW.turn_kind='conversation'
            AND NEW.initiated_by_actor_kind='principal'
            AND EXISTS(SELECT 1 FROM thread h WHERE h.id=NEW.thread_id AND h.origin_kind IN ('user','collaborative','direct_message', 'pioneer'))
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

CREATE OR REPLACE FUNCTION "compaction_root_answer_completed"()
RETURNS trigger LANGUAGE plpgsql
AS $trigger$
BEGIN
    IF (NEW.status='completed' AND OLD.status<>'completed'
            AND NEW.origin='user' AND NEW.turn_kind='conversation'
            AND NEW.initiated_by_actor_kind='principal' AND NEW.work_owner='turn'
            AND EXISTS(SELECT 1 FROM turn_item i WHERE i.turn_id=NEW.id
                AND i.item_type='agent_message' AND i.status='completed')
            AND EXISTS(SELECT 1 FROM turn_event e WHERE e.turn_id=NEW.id AND e.event_type='turn/completed')) IS NOT TRUE THEN
        RETURN NEW;
    END IF;
    INSERT INTO compaction_root_activity (thread_id
                                        , user_turn_id
                                        , last_user_activity_ms)
    SELECT h.id
         , new.id
         , CAST(floor(EXTRACT(EPOCH FROM e.created_at) * 1000) AS bigint)
    FROM thread AS h
         INNER JOIN turn_event AS e ON e.turn_id = new.id
                                   AND e.thread_id = h.id
                                   AND e.event_type = 'turn/completed'
    WHERE h.id = new.thread_id
      AND h.origin_kind IN ('user', 'collaborative', 'direct_message', 'pioneer')
      AND NOT EXISTS (SELECT 1
                      FROM thread_lineage AS l
                      WHERE l.child_thread_id = h.id)
    ORDER BY CAST(floor(EXTRACT(EPOCH FROM e.created_at) * 1000) AS bigint) DESC
           , e.id DESC
    LIMIT 1
    ON CONFLICT (thread_id)
       DO UPDATE
         SET last_user_activity_ms = GREATEST(compaction_root_activity.last_user_activity_ms, excluded.last_user_activity_ms);

    INSERT INTO compaction_history_check (turn_id
                                        , state
                                        , managed
                                        , purpose)
    SELECT a.user_turn_id
         , 'pending'
         , 1
         , 'root_conversation'
    FROM compaction_root_activity AS a
    WHERE a.thread_id = new.thread_id
    ON CONFLICT (turn_id)
       DO UPDATE
         SET state = 'pending'
           , outcome = NULL
           , revision = compaction_history_check.revision + 1
           , failures = 0
           , next_attempt_ms = 0
           , attempt_deadline_ms = NULL
           , diagnostic = NULL
           , config_hash = NULL
           , managed = 1
           , purpose = 'root_conversation';
    RETURN NEW;
END;
$trigger$;

CREATE OR REPLACE FUNCTION "compaction_root_task_delivered"()
RETURNS trigger LANGUAGE plpgsql
AS $trigger$
BEGIN
    IF (NEW.status='delivered' AND OLD.status<>'delivered') IS NOT TRUE THEN
        RETURN NEW;
    END IF;
    INSERT INTO compaction_root_activity (thread_id
                                        , user_turn_id
                                        , last_user_activity_ms)
    SELECT h.id
         , k.created_by_turn_id
         , max(CAST(floor(EXTRACT(EPOCH FROM acknowledgement.created_at) * 1000) AS bigint))
    FROM task_delivery AS d
         INNER JOIN thread AS h ON h.id = d.target_thread_id
                               AND h.workspace_id = d.workspace_id
         INNER JOIN compaction_delivery_output AS b ON b.delivery_id = d.id
         INNER JOIN compaction_task_output AS s ON s.task_run_turn_id = b.task_run_turn_id
                                               AND s.task_id = d.task_id
                                               AND s.run_id = d.run_id
                                               AND s.workspace_id = d.workspace_id
         INNER JOIN task_result_candidate AS c ON c.id = b.candidate_id
                                              AND c.status = 'accepted'
                                              AND c.task_run_turn_id = s.task_run_turn_id
                                              AND c.task_id = s.task_id
                                              AND c.run_id = s.run_id
                                              AND c.thread_id = s.source_thread
                                              AND c.turn_id = s.source_turn
         INNER JOIN task AS k ON k.id = d.task_id
                             AND k.workspace_id = d.workspace_id
         INNER JOIN turn_event AS acknowledgement ON acknowledgement.turn_id = d.delivered_turn_id
                                                 AND acknowledgement.thread_id = h.id
                                                 AND acknowledgement.event_type = 'item/completed'
         INNER JOIN compaction_event_revision AS receipt ON receipt.source_id = acknowledgement.id
                                                        AND receipt.turn_id = acknowledgement.turn_id
                                                        AND receipt.present = 1
                                                        AND receipt.projection_revision = receipt.revision
                                                        AND receipt.item_id = 'task_delivery_result_' || d.id
         INNER JOIN turn AS published ON published.id = d.delivered_turn_id
                                     AND published.thread_id = h.id
    WHERE d.mode = 'thread'
      AND d.status = 'delivered'
      AND d.delivered_at IS NOT NULL
      AND d.error_snapshot_json IS NULL
      AND h.origin_kind IN ('user', 'collaborative', 'direct_message', 'pioneer')
      AND NOT EXISTS (SELECT 1
                      FROM thread_lineage AS l
                      WHERE l.child_thread_id = h.id)
      AND EXISTS (SELECT 1
                  FROM turn_item AS i
                  WHERE i.turn_id = published.id
                    AND i.item_id = 'task_delivery_result_' || d.id
                    AND i.status = 'completed')
      AND d.id = new.id
      AND k.metadata_json IS JSON
      AND (CASE WHEN k.metadata_json IS JSON THEN k.metadata_json::jsonb END
           #> '{composerWork,version}') = '1'::jsonb
      AND CAST(CASE
                 WHEN k.metadata_json IS JSON
                   THEN k.metadata_json
                 ELSE '{}'
               END AS pg_catalog.json) #>> '{composerWork,launch,thread_id}' = h.id
      AND EXISTS (SELECT 1
                  FROM turn AS human
                  WHERE human.id = CAST(CASE
                                          WHEN k.metadata_json IS JSON
                                            THEN k.metadata_json
                                          ELSE '{}'
                                        END AS pg_catalog.json) #>> '{composerWork,launch,turn_id}'
                    AND human.thread_id = h.id
                    AND human.origin = 'user'
                    AND human.turn_kind = 'conversation'
                    AND human.initiated_by_actor_kind = 'principal'
                    AND human.work_owner = 'detached_task'
                    AND k.created_by_turn_id = human.id
                    AND k.created_by_thread_id = h.id)
    GROUP BY h.id, k.created_by_turn_id
    ON CONFLICT (thread_id)
       DO UPDATE
         SET last_user_activity_ms = GREATEST(compaction_root_activity.last_user_activity_ms, excluded.last_user_activity_ms);

    INSERT INTO compaction_history_check (turn_id
                                        , state
                                        , managed
                                        , purpose)
    SELECT a.user_turn_id
         , 'pending'
         , 1
         , 'root_conversation'
    FROM compaction_root_activity AS a
    WHERE a.thread_id = new.target_thread_id
      AND EXISTS (SELECT 1
                  FROM task_delivery AS d
                       INNER JOIN thread AS h ON h.id = d.target_thread_id
                                             AND h.workspace_id = d.workspace_id
                       INNER JOIN compaction_delivery_output AS b ON b.delivery_id = d.id
                       INNER JOIN compaction_task_output AS s ON s.task_run_turn_id = b.task_run_turn_id
                                                             AND s.task_id = d.task_id
                                                             AND s.run_id = d.run_id
                                                             AND s.workspace_id = d.workspace_id
                       INNER JOIN task_result_candidate AS c ON c.id = b.candidate_id
                                                            AND c.status = 'accepted'
                                                            AND c.task_run_turn_id = s.task_run_turn_id
                                                            AND c.task_id = s.task_id
                                                            AND c.run_id = s.run_id
                                                            AND c.thread_id = s.source_thread
                                                            AND c.turn_id = s.source_turn
                       INNER JOIN task AS k ON k.id = d.task_id
                                           AND k.workspace_id = d.workspace_id
                       INNER JOIN turn_event AS acknowledgement ON acknowledgement.turn_id = d.delivered_turn_id
                                                               AND acknowledgement.thread_id = h.id
                                                               AND acknowledgement.event_type = 'item/completed'
                       INNER JOIN compaction_event_revision AS receipt ON receipt.source_id = acknowledgement.id
                                                                      AND receipt.turn_id = acknowledgement.turn_id
                                                                      AND receipt.present = 1
                                                                      AND receipt.projection_revision = receipt.revision
                                                                      AND receipt.item_id = 'task_delivery_result_' || d.id
                       INNER JOIN turn AS published ON published.id = d.delivered_turn_id
                                                   AND published.thread_id = h.id
                  WHERE d.mode = 'thread'
                    AND d.status = 'delivered'
                    AND d.delivered_at IS NOT NULL
                    AND d.error_snapshot_json IS NULL
                    AND h.origin_kind IN ('user', 'collaborative', 'direct_message', 'pioneer')
                    AND NOT EXISTS (SELECT 1
                                    FROM thread_lineage AS l
                                    WHERE l.child_thread_id = h.id)
                    AND EXISTS (SELECT 1
                                FROM turn_item AS i
                                WHERE i.turn_id = published.id
                                  AND i.item_id = 'task_delivery_result_' || d.id
                                  AND i.status = 'completed')
                    AND d.id = new.id)
    ON CONFLICT (turn_id)
       DO UPDATE
         SET state = 'pending'
           , outcome = NULL
           , revision = compaction_history_check.revision + 1
           , failures = 0
           , next_attempt_ms = 0
           , attempt_deadline_ms = NULL
           , diagnostic = NULL
           , config_hash = NULL
           , managed = 1
           , purpose = 'root_conversation';
    RETURN NEW;
END;
$trigger$;

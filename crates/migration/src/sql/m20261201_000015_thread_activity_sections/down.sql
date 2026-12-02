DROP TRIGGER thread_activity_on_run ON task_run;
DROP TRIGGER thread_activity_on_turn ON turn;
DROP TRIGGER thread_activity_on_publication ON unread_message_position;
DROP FUNCTION pioneer_record_run_activity();
DROP FUNCTION pioneer_record_turn_activity();
DROP FUNCTION pioneer_record_message_activity();
DROP FUNCTION pioneer_record_thread_activity(text, bigint);
DROP INDEX idx_thread_sections_page;
ALTER TABLE workspace DROP CONSTRAINT workspace_recent_window_hours_range;

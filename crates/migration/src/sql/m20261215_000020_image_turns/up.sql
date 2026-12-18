ALTER TABLE "turn"
    DROP CONSTRAINT "turn_send_mode_check",
    ADD CONSTRAINT "turn_send_mode_check" CHECK ("send_mode" IN (
        'message', 'chat', 'agent', 'image', 'video', 'speech', 'decision', 'transcription', 'audio'
    )) NOT VALID;
ALTER TABLE "turn" VALIDATE CONSTRAINT "turn_send_mode_check";
ALTER TABLE "turn_runtime_snapshot"
    DROP CONSTRAINT "turn_runtime_snapshot_mode_check",
    ADD CONSTRAINT "turn_runtime_snapshot_mode_check" CHECK ("mode" IN (
        'message', 'chat', 'agent', 'image', 'video', 'speech', 'decision', 'transcription', 'audio'
    )) NOT VALID;
ALTER TABLE "turn_runtime_snapshot" VALIDATE CONSTRAINT "turn_runtime_snapshot_mode_check";

DROP TRIGGER push_capture_result ON task_delivery;
DROP TRIGGER push_detach_binding ON push_binding;
DROP TRIGGER push_principal_stop ON gateway_principal;
DROP TRIGGER push_device_stop ON device;
DROP TRIGGER push_session_stop ON auth_session;
DROP TRIGGER push_session_delete ON auth_session;
DROP TRIGGER push_on_turn ON turn;
DROP TRIGGER push_on_request ON cli_runtime_pending_request;
DROP TRIGGER push_on_review ON task_run;
DROP TRIGGER push_on_workflow ON workflow_record;
DROP FUNCTION push_turn_source(),push_request_source(),push_review_source(),push_workflow_source(),push_live_source(text,text);
DROP FUNCTION push_publish_source(text,text,text,jsonb,jsonb,bigint);
DROP FUNCTION push_capture(),push_detach(),push_invalidate(),push_transition(text,text,text,text,text,text,text,bigint,text),
push_page(text,bigint),push_claim(bigint,text,boolean),push_permit(text,text),push_finish(text,bigint,bigint,text),push_deadline(text),push_referenced(text);
DROP FUNCTION push_forget(text);

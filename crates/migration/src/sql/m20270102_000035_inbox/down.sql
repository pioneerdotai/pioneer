-- Preserve bulk acknowledgements when reverting to per-run receipts.
INSERT INTO task_run_read(principal_id,run_id,read_at)
SELECT m.principal_id,m.run_id,b.read_at::text FROM pioneer_inbox.member m
JOIN pioneer_inbox.boundary b USING(workspace_id,principal_id,generation)
JOIN task_run r ON r.id=m.run_id JOIN gateway_principal p ON p.id=m.principal_id
ON CONFLICT DO NOTHING;
DROP FUNCTION pioneer_inbox_read_all(text,text,boolean,timestamptz);
DROP FUNCTION pioneer_inbox_apply(text,text,boolean,jsonb,jsonb);
DROP FUNCTION pioneer_inbox_outgoing(text,text);
DROP FUNCTION pioneer_inbox_sent(jsonb);
DROP FUNCTION pioneer_inbox_work(text,text);
DROP FUNCTION pioneer_inbox_finish(text,bigint);
DROP FUNCTION pioneer_inbox_batch(text,text,boolean);
DROP FUNCTION pioneer_inbox_contains(text,text,boolean,text);
DROP FUNCTION pioneer_inbox_page(text,text,boolean,timestamptz,text,integer);
DROP FUNCTION pioneer_inbox_read_at(text,text,text,bigint,boolean);
DROP FUNCTION pioneer_inbox_total(text,text,boolean);
DROP SCHEMA pioneer_inbox CASCADE;

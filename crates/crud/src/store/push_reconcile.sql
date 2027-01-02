SELECT coalesce(jsonb_agg(e.event_id ORDER BY e.event_id),'[]'::jsonb) AS result
FROM push_delivery j JOIN push_event e USING(event_id)
JOIN push_binding b ON b.device_id=j.device_id AND b.subscription_id=j.subscription_id AND b.revision=j.revision
JOIN gateway_principal p ON p.id=b.principal_id AND p.id=e.principal_id AND p.gateway_id=b.gateway_id
JOIN device d ON d.id=b.device_id AND d.principal_id=p.id AND d.gateway_id=b.gateway_id
JOIN auth_session s ON s.id=b.session_id AND s.principal_id=p.id AND s.device_id=d.id AND s.gateway_id=b.gateway_id
WHERE b.gateway_id=$1 AND b.principal_id=$2 AND b.device_id=$3 AND b.session_id=$4
  AND b.origin=$5 AND b.subscription_id=$6 AND b.secret_ref IS NOT NULL
  AND j.event_id IN (SELECT jsonb_array_elements_text($7::jsonb)) AND j.attempts>0
  AND p.kind IN ('user','superuser') AND p.status='active' AND p.removed_at IS NULL
  AND d.status='active' AND d.revoked_at IS NULL AND s.status='active' AND s.revoked_at IS NULL
  AND (s.refresh_expires_at IS NULL OR s.refresh_expires_at>now())
  AND (j.failure_class IN ('dismiss_pending','dismiss_queued') OR push_was_read(e))
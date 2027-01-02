use axum::Router;
use axum::middleware;
use axum::routing::{get, post};

use super::GatewayHttpState;
use super::avatars::{agent_avatar_route, member_avatar_route};
use super::content::{artifact_content_route, artifact_projection_route};
use super::health::{health, native_diagnostics, ready};
use super::plugins::{app_icon_route, plugin_icon_route};
use super::views::view_grant_route;

pub(crate) fn gateway_router(state: GatewayHttpState) -> Router {
    let gateway = operational_router::<GatewayHttpState>(
        state.readiness(),
        Some(state.message_processor.clone()),
    )
        .route("/", get(crate::transport::ws::root_websocket))
        .route(pioneer_gateway_links::PATH, get(crate::transport::ws::gateway_link))
        .route("/rtc", get(super::calls::upgrade))
        .route("/rtc/v1", get(super::calls::upgrade))
        .route("/rtc/validate", get(super::calls::validate))
        .route("/rtc/v1/validate", get(super::calls::validate))
        .route("/apps/host", get(crate::host_api::websocket))
        .route(
            "/storage/workspaces/{workspace_id}/artifacts/{artifact_id}/versions/{version_id}/content",
            get(artifact_content_route).head(artifact_content_route),
        )
        .route(
            "/storage/workspaces/{workspace_id}/artifacts/{artifact_id}/versions/{version_id}/projections/{projection_kind}",
            get(artifact_projection_route).head(artifact_projection_route),
        )
        .route(
            "/storage/views/{opaque_grant}",
            get(view_grant_route).head(view_grant_route),
        )
        .route(
            "/storage/members/{principal_id}/avatar/{avatar_revision}",
            get(member_avatar_route).head(member_avatar_route),
        )
        .route(
            "/storage/system/agent/avatar/{avatar_revision}",
            get(agent_avatar_route).head(agent_avatar_route),
        )
        .route(
            "/storage/workspaces/{workspace_id}/plugins/{plugin_id}/icons/{icon_revision}",
            get(plugin_icon_route).head(plugin_icon_route),
        )
        .route("/storage/workspaces/{workspace_id}/apps/{app_id}/icons/{icon_revision}", get(app_icon_route).head(app_icon_route))
        .layer(middleware::from_fn(super::header_policy::enforce))
        .merge(
            Router::new()
                .route("/storage/app-packages/{id}",axum::routing::put(upload_app_package))
                .route("/apps/host/render", post(crate::host_api::render::request))
                .layer(middleware::from_fn(super::header_policy::enforce_app)),
        )
        .merge(Router::new().route("/storage/app-views/{grant}/", axum::routing::any(super::apps::app_view_root)).route("/storage/app-views/{grant}/{*path}", axum::routing::any(super::apps::app_view)).layer(middleware::from_fn(super::header_policy::enforce_app)))
        .merge(
            Router::new()
                .route(
                    "/webhooks/tasks/{trigger_id}/{secret}",
                    post(super::webhooks::task_webhook_route),
                )
                .route(
                    "/webhooks/workflows/{trigger_id}/{secret}",
                    post(super::webhooks::workflow_webhook_route),
                )
                .layer(middleware::from_fn(super::header_policy::enforce_webhook)),
        )
        .with_state(state.clone());
    Router::new()
        .fallback_service(gateway)
        .layer(middleware::from_fn_with_state(
            state,
            super::apps::route_origin,
        ))
}

async fn upload_app_package(
    axum::extract::State(state): axum::extract::State<GatewayHttpState>,
    axum::extract::Path(id): axum::extract::Path<String>,
    headers: axum::http::HeaderMap,
    body: axum::body::Body,
) -> Result<axum::Json<serde_json::Value>, axum::http::StatusCode> {
    use axum::http::{StatusCode, header};
    if headers.contains_key(header::ORIGIN)
        || headers.contains_key(header::COOKIE)
        || headers.get_all(header::AUTHORIZATION).iter().count() != 1
        || headers.get_all("upload-offset").iter().count() != 1
    {
        return Err(StatusCode::BAD_REQUEST);
    }
    let proof = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .ok_or(StatusCode::NOT_FOUND)?;
    let offset = headers
        .get("upload-offset")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.parse().ok())
        .ok_or(StatusCode::BAD_REQUEST)?;
    let received = state
        .message_processor
        .receive_app_package_chunk(&id, proof, offset, body)
        .await?;
    Ok(axum::Json(serde_json::json!({"received_bytes":received})))
}

fn operational_router<S>(
    readiness: super::state::ReadinessState,
    processor: Option<std::sync::Arc<crate::message::MessageProcessor>>,
) -> Router<S>
where
    S: Clone + Send + Sync + 'static,
{
    Router::new()
        .route("/health", get(health))
        .route(
            "/ready",
            get({
                let readiness = readiness.clone();
                let processor = processor.clone();
                move || ready(readiness.clone(), processor.clone())
            }),
        )
        .route(
            "/health/native",
            get(move || native_diagnostics(readiness.clone(), processor.clone())),
        )
}

#[cfg(test)]
mod tests {
    use axum::body::Body;
    use axum::http::{Request, StatusCode};
    use tower::ServiceExt;

    use super::*;

    #[tokio::test]
    async fn health_and_readiness_are_minimal_and_unknown_paths_stay_unregistered() {
        let readiness = super::super::state::ReadinessState::default();
        let app = operational_router::<()>(readiness.clone(), None);

        let health = app
            .clone()
            .oneshot(Request::get("/health").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(health.status(), StatusCode::OK);

        let not_ready = app
            .clone()
            .oneshot(Request::get("/ready").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(not_ready.status(), StatusCode::SERVICE_UNAVAILABLE);

        readiness.set_status(pioneer_protocol::GatewayReadinessStatus::Operational);
        let ready = app
            .clone()
            .oneshot(Request::get("/ready").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(ready.status(), StatusCode::OK);

        let diagnostics = app
            .clone()
            .oneshot(Request::get("/health/native").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(diagnostics.status(), StatusCode::OK);

        for path in [
            "/ws",
            "/socket",
            "/api/v1/ws",
            "/healthz",
            "/readyz",
            "/webhooks/test",
        ] {
            let response = app
                .clone()
                .oneshot(Request::get(path).body(Body::empty()).unwrap())
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::NOT_FOUND, "path {path}");
        }
    }
}

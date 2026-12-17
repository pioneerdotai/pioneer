//! Uniform per-request header bounds for the Gateway HTTP/WS edge.

use axum::body::{Body, HttpBody as _};
use axum::http::{HeaderValue, Request, header};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};

use super::auth::new_request_id;
use super::errors::HttpError;

pub(super) const MAX_REQUEST_HEADER_BYTES: usize = 16 * 1024;
pub(crate) const MAX_WEBSOCKET_MESSAGE_BYTES: usize = 16 * 1024 * 1024;
pub(crate) const MAX_WEBSOCKET_FRAME_BYTES: usize = 16 * 1024 * 1024;
const VIEW_GRANT_PATH_PREFIX: &str = "/storage/views/";

pub(super) async fn enforce(request: Request<Body>, next: Next) -> Response {
    enforce_policy(request, next, false).await
}

/// Only the explicitly mounted webhook router permits request bodies. All
/// established routes continue to reject non-empty bodies before route work.
pub(super) async fn enforce_webhook(request: Request<Body>, next: Next) -> Response {
    enforce_policy(request, next, true).await
}

pub(super) async fn enforce_app(request: Request<Body>, next: Next) -> Response {
    enforce_policy(request, next, true).await
}

async fn enforce_policy(request: Request<Body>, next: Next, allow_body: bool) -> Response {
    let is_view_grant_request = request.uri().path().starts_with(VIEW_GRANT_PATH_PREFIX)
        || request.uri().path().starts_with("/webhooks/tasks/")
        || request.uri().path().starts_with("/webhooks/workflows/")
        || request.uri().path().starts_with("/storage/app-views/");
    let response = if !headers_within_limit(request.headers()) {
        HttpError::bad_request(new_request_id()).into_response()
    } else {
        let mut content_lengths = request.headers().get_all(header::CONTENT_LENGTH).iter();
        let content_length_is_valid = match content_lengths.next() {
            None => true,
            Some(value) => value.as_bytes() == b"0" && content_lengths.next().is_none(),
        };
        if !allow_body
            && (!content_length_is_valid
                || request.headers().contains_key(header::TRANSFER_ENCODING)
                || !request.body().is_end_stream())
        {
            HttpError::bad_request(new_request_id()).into_response()
        } else {
            next.run(request).await
        }
    };

    protect_view_grant_referrer(response, is_view_grant_request)
}

pub(super) fn headers_within_limit(headers: &axum::http::HeaderMap) -> bool {
    // Count the serialized `name: value\r\n` representation plus the final
    // empty line. Hyper also bounds header count; this limit owns aggregate
    // bytes and must not omit per-field framing overhead.
    headers
        .iter()
        .try_fold(2usize, |total, (name, value)| {
            total
                .checked_add(name.as_str().len())?
                .checked_add(value.as_bytes().len())
                .and_then(|total| total.checked_add(4))
        })
        .is_some_and(|bytes| bytes <= MAX_REQUEST_HEADER_BYTES)
}

fn protect_view_grant_referrer(mut response: Response, is_view_grant_request: bool) -> Response {
    if is_view_grant_request {
        response.headers_mut().insert(
            header::REFERRER_POLICY,
            HeaderValue::from_static("no-referrer"),
        );
    }
    response
}

#[cfg(test)]
mod tests {
    use axum::Router;
    use axum::body::Body;
    use axum::http::Request;
    use axum::http::StatusCode;
    use axum::middleware;
    use axum::routing::get;
    use tower::ServiceExt;

    use super::*;

    #[tokio::test]
    async fn oversized_headers_are_rejected_before_route_work() {
        let app = Router::new()
            .route("/", get(|| async { StatusCode::NO_CONTENT }))
            .layer(middleware::from_fn(enforce));
        let request = Request::get("/")
            .header("x-oversized", "a".repeat(MAX_REQUEST_HEADER_BYTES))
            .body(Body::empty())
            .unwrap();

        let response = app.oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn request_bodies_are_rejected_before_route_work() {
        let app = Router::new()
            .route("/", get(|| async { StatusCode::NO_CONTENT }))
            .layer(middleware::from_fn(enforce));

        for request in [
            Request::get("/")
                .header(header::CONTENT_LENGTH, "1")
                .body(Body::from("x"))
                .unwrap(),
            Request::get("/")
                .header(header::TRANSFER_ENCODING, "chunked")
                .body(Body::empty())
                .unwrap(),
            Request::get("/")
                .header(header::CONTENT_LENGTH, "0")
                .header(header::CONTENT_LENGTH, "0")
                .body(Body::empty())
                .unwrap(),
            Request::get("/")
                .body(Body::from("unframed-in-process-body"))
                .unwrap(),
        ] {
            let response = app.clone().oneshot(request).await.unwrap();
            assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        }
    }

    #[tokio::test]
    async fn view_grant_responses_never_expose_referrers_even_on_early_errors() {
        let app = Router::new()
            .route(
                "/storage/views/{opaque_grant}",
                get(|| async { StatusCode::NOT_FOUND }),
            )
            .layer(middleware::from_fn(enforce));

        for request in [
            Request::get("/storage/views/opaque")
                .body(Body::empty())
                .unwrap(),
            Request::get("/storage/views/opaque")
                .header(header::CONTENT_LENGTH, "1")
                .body(Body::from("x"))
                .unwrap(),
        ] {
            let response = app.clone().oneshot(request).await.unwrap();
            assert_eq!(response.headers()[header::REFERRER_POLICY], "no-referrer");
        }

        let ordinary = app
            .oneshot(Request::get("/health").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert!(ordinary.headers().get(header::REFERRER_POLICY).is_none());
    }
    #[tokio::test]
    async fn only_the_webhook_router_accepts_bodies_and_retains_header_bounds() {
        use axum::routing::post;
        let ordinary = Router::new()
            .route("/ordinary", post(|| async { StatusCode::NO_CONTENT }))
            .layer(middleware::from_fn(enforce));
        let webhook = Router::new()
            .route(
                "/webhooks/tasks/{trigger}/{secret}",
                post(|| async { StatusCode::ACCEPTED }),
            )
            .route(
                "/webhooks/workflows/{trigger}/{secret}",
                post(|| async { StatusCode::ACCEPTED }),
            )
            .layer(middleware::from_fn(enforce_webhook));
        let app = ordinary.merge(webhook);
        for (path, expected) in [
            ("/ordinary", StatusCode::BAD_REQUEST),
            ("/webhooks/tasks/opaque/secret", StatusCode::ACCEPTED),
            ("/webhooks/workflows/opaque/secret", StatusCode::ACCEPTED),
        ] {
            let response = app
                .clone()
                .oneshot(
                    Request::post(path)
                        .header(header::CONTENT_LENGTH, "7")
                        .body(Body::from("payload"))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), expected);
            if expected == StatusCode::ACCEPTED {
                assert_eq!(response.headers()[header::REFERRER_POLICY], "no-referrer");
            }
        }
        let response = app
            .oneshot(
                Request::post("/webhooks/tasks/opaque/secret")
                    .header("x-large", "x".repeat(MAX_REQUEST_HEADER_BYTES))
                    .body(Body::from("payload"))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        assert_eq!(response.headers()[header::REFERRER_POLICY], "no-referrer");
    }
}

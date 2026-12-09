use std::any::Any;

use axum::{
    Json, Router,
    extract::{MatchedPath, Request},
    http::{HeaderMap, HeaderValue, StatusCode, header::CACHE_CONTROL},
    middleware::{Next, from_fn},
    response::{IntoResponse, Response},
};
use serde_json::json;
use tower_http::{
    catch_panic::CatchPanicLayer,
    trace::{DefaultOnResponse, TraceLayer},
};
use tracing::Level;
use uuid::Uuid;

const REQUEST_ID: &str = "x-request-id";
const MAX_ID_LENGTH: usize = 128;

pub(super) fn apply(router: Router) -> Router {
    router
        .layer(CatchPanicLayer::custom(internal_error))
        .layer(
            TraceLayer::new_for_http()
                .make_span_with(|request: &Request| {
                    let route = request.extensions().get::<MatchedPath>().map(MatchedPath::as_str);
                    let id = request.headers().get(REQUEST_ID).and_then(|value| value.to_str().ok());
                    tracing::info_span!("http_request", method = %request.method(), route, request_id = id)
                })
                .on_response(DefaultOnResponse::new().level(Level::INFO)),
        )
        .layer(from_fn(request_id))
}

async fn request_id(mut request: Request, next: Next) -> Response {
    let id = safe_request_id(request.headers()).unwrap_or_else(|| {
        Uuid::now_v7()
            .to_string()
            .parse()
            .expect("UUID is valid ASCII")
    });
    request.headers_mut().insert(REQUEST_ID, id.clone());
    let mut response = next.run(request).await;
    response.headers_mut().insert(REQUEST_ID, id);
    response
}

fn safe_request_id(headers: &HeaderMap) -> Option<HeaderValue> {
    let mut entries = headers.get_all(REQUEST_ID).iter();
    let value = entries.next()?;
    let bytes = value.as_bytes();
    if entries.next().is_some() || bytes.len() > MAX_ID_LENGTH {
        return None;
    }
    let (first, rest) = bytes.split_first()?;
    if first.is_ascii_alphanumeric()
        && rest
            .iter()
            .all(|byte| byte.is_ascii_alphanumeric() || b"._:-".contains(byte))
    {
        Some(value.clone())
    } else {
        None
    }
}

fn internal_error(_: Box<dyn Any + Send + 'static>) -> Response {
    (
        StatusCode::INTERNAL_SERVER_ERROR,
        [(CACHE_CONTROL, "no-store")],
        Json(json!({"detail": "internal server error"})),
    )
        .into_response()
}

#[cfg(test)]
mod tests {
    use axum::{
        body::{Body, to_bytes},
        http::Request,
        routing::get,
    };
    use tower::ServiceExt;

    use super::*;

    #[tokio::test]
    async fn panic_before_response_is_safe_and_preserves_correlation() {
        async fn fail() -> StatusCode {
            panic!("private failure details")
        }
        let response = apply(Router::new().route("/failure", get(fail)))
            .oneshot(
                Request::get("/failure")
                    .header(REQUEST_ID, "safe-id")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(response.headers()[REQUEST_ID], "safe-id");
        assert_eq!(response.headers()[CACHE_CONTROL], "no-store");
        let body = to_bytes(response.into_body(), 1024).await.unwrap();
        assert_eq!(body.as_ref(), br#"{"detail":"internal server error"}"#);
    }
}

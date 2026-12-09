mod middleware;

use std::sync::Arc;

use axum::{Json, Router, extract::State, http::StatusCode, routing::get};
use serde_json::{Value, json};

use crate::core::lifecycle::Lifecycle;

pub(crate) fn router(lifecycle: Arc<Lifecycle>, websocket: Router) -> Router {
    let operations = Router::new()
        .route(
            "/health/live",
            get(|| async { Json(json!({"status": "ok"})) }),
        )
        .route("/health/ready", get(ready))
        .with_state(lifecycle);
    middleware::apply(
        operations
            .merge(websocket)
            .fallback(|| async { (StatusCode::NOT_FOUND, Json(json!({"detail": "Not Found"}))) })
            .method_not_allowed_fallback(|| async {
                (
                    StatusCode::METHOD_NOT_ALLOWED,
                    Json(json!({"detail": "Method Not Allowed"})),
                )
            }),
    )
}

async fn ready(State(lifecycle): State<Arc<Lifecycle>>) -> (StatusCode, Json<Value>) {
    if lifecycle.is_ready() {
        (StatusCode::OK, Json(json!({"status": "ready"})))
    } else {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({"status": "unavailable"})),
        )
    }
}

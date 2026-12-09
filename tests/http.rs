use andruha_websocket_gateway::Application;
use axum::{
    Router,
    body::{Body, to_bytes},
    http::{Request, StatusCode},
    response::Response,
};
use serde_json::{Value, json};
use tower::ServiceExt;
use uuid::Uuid;

async fn get(router: &Router, path: &str, request_ids: &[&str]) -> Response {
    let mut request = Request::builder().uri(path);
    for id in request_ids {
        request = request.header("x-request-id", *id);
    }
    router
        .clone()
        .oneshot(request.body(Body::empty()).unwrap())
        .await
        .unwrap()
}

async fn json_body(response: Response) -> Value {
    let body = to_bytes(response.into_body(), 1024).await.unwrap();
    serde_json::from_slice(&body).unwrap()
}

#[tokio::test]
async fn health_reports_lifecycle_and_does_not_share_state_between_apps() {
    let app = Application::operational();
    let other = Application::operational();
    let live = get(&app.router(), "/health/live", &[]).await;
    assert_eq!(live.status(), StatusCode::OK);
    assert_eq!(json_body(live).await, json!({"status": "ok"}));
    let pending = get(&app.router(), "/health/ready", &[]).await;
    assert_eq!(pending.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(json_body(pending).await, json!({"status": "unavailable"}));

    app.start();
    let ready = get(&app.router(), "/health/ready", &[]).await;
    assert_eq!(ready.status(), StatusCode::OK);
    assert_eq!(json_body(ready).await, json!({"status": "ready"}));
    assert_eq!(
        get(&other.router(), "/health/ready", &[]).await.status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
    app.stop();
    assert_eq!(
        get(&app.router(), "/health/ready", &[]).await.status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
}

#[tokio::test]
async fn http_returns_safe_request_ids_on_success_and_route_errors() {
    let router = Application::operational().router();
    let safe = get(&router, "/health/live", &["internal-request:123"]).await;
    assert_eq!(safe.headers()["x-request-id"], "internal-request:123");
    for ids in [
        vec![],
        vec!["unsafe request id"],
        vec!["internal", "duplicate"],
    ] {
        let response = get(&router, "/not-found", &ids).await;
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
        assert!(Uuid::parse_str(response.headers()["x-request-id"].to_str().unwrap()).is_ok());
        assert_eq!(json_body(response).await, json!({"detail": "Not Found"}));
    }
}

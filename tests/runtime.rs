use std::{process::Command, time::Duration};

use andruha_websocket_gateway::Application;
use tokio::{net::TcpListener, sync::oneshot, time::timeout};

const BINARY: &str = env!("CARGO_BIN_EXE_andruha-websocket-gateway");

#[test]
fn gateway_bootstrap_reports_invalid_configuration() {
    for (vars, expected) in [
        (vec![("PORT", "0")], "PORT must be between 1 and 65535"),
        (vec![("LOG_LEVEL", "quiet")], "invalid LOG_LEVEL"),
        (vec![("DEV_LOGS", "enabled")], "DEV_LOGS must be a boolean"),
        (
            vec![("WS_ALLOWED_ORIGINS", "http://localhost:5173")],
            "requires WS_ALLOWED_ORIGINS and JWT_PUBLIC_KEYS",
        ),
        (
            vec![("WS_KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")],
            "KAFKA_SASL_USERNAME is required for SASL_SSL",
        ),
    ] {
        let output = Command::new(BINARY)
            .env_clear()
            .envs(vars)
            .output()
            .unwrap();
        assert!(!output.status.success());
        assert!(
            String::from_utf8_lossy(&output.stderr).contains(expected),
            "{:?}",
            output.stderr
        );
    }
}

#[tokio::test]
async fn healthcheck_command_verifies_readiness_over_http() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let (stop, stopping) = oneshot::channel();
    let service = tokio::spawn(Application::operational().serve(listener, async {
        stopping.await.unwrap();
    }));
    let output = tokio::task::spawn_blocking(move || {
        Command::new(BINARY)
            .arg("healthcheck")
            .env_clear()
            .env("HOST", "0.0.0.0")
            .env("PORT", port.to_string())
            .output()
            .unwrap()
    })
    .await
    .unwrap();
    assert!(output.status.success(), "{:?}", output.stderr);
    stop.send(()).unwrap();
    timeout(Duration::from_secs(2), service)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

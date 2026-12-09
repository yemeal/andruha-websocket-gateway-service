use std::time::Duration;

use axum::{
    body::Body,
    http::{Request, header::HOST},
};
use hyper::client::conn::http1;
use hyper_util::rt::TokioIo;
use tokio::{net::TcpStream, time::timeout};

use crate::ServiceError;

pub(crate) async fn check(host: &str, port: u16) -> Result<(), ServiceError> {
    let host = match host {
        "0.0.0.0" => "127.0.0.1",
        "::" => "::1",
        other => other,
    };
    timeout(Duration::from_secs(2), async {
        let stream = TcpStream::connect((host, port)).await?;
        let (mut client, connection) = http1::handshake(TokioIo::new(stream)).await?;
        let request = Request::get("/health/ready")
            .header(HOST, "localhost")
            .body(Body::empty())?;
        tokio::pin!(connection);
        tokio::select! {
            response = client.send_request(request) => {
                if response?.status().is_success() {
                    Ok(())
                } else {
                    Err("gateway is not ready".into())
                }
            }
            _ = &mut connection => Err("health connection closed before its response".into()),
        }
    })
    .await?
}

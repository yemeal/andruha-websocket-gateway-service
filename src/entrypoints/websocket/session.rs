use std::{future::pending, time::Duration};

use axum::extract::ws::{CloseFrame, Message, WebSocket};
use serde_json::json;
use tokio::time::{Instant, sleep_until, timeout};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::{Endpoint, protocol};
use crate::{application::realtime::Connection, domain::Session};

const WRITE_TIMEOUT: Duration = Duration::from_secs(1);
const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(25);
const PONG_TIMEOUT: Duration = Duration::from_secs(10);
const EXPIRY_NOTICE: Duration = Duration::from_secs(60);

enum End {
    PeerGone,
    Close(u16, &'static str),
}

pub(super) async fn reject_unavailable(mut socket: WebSocket) {
    send_close(&mut socket, 1013, "transport.realtime_unavailable").await;
}

pub(super) async fn maintain(
    mut socket: WebSocket,
    session: Session,
    endpoint: &Endpoint,
    mut connection: Option<Connection>,
) {
    let expires_at = Instant::from_std(session.expires_at);
    let overflow = connection
        .as_ref()
        .map(|connection| connection.overflow.clone());
    let subscription = connection
        .as_ref()
        .map(|connection| connection.subscription.clone());
    let result = tokio::select! {
        biased;
        _ = sleep_until(expires_at) => Err(End::Close(4401, "auth.token_expired")),
        _ = endpoint.lifecycle.stopping.cancelled() => Err(End::Close(1012, "transport.shutdown")),
        _ = cancelled(subscription) => Err(End::Close(1013, "transport.realtime_unavailable")),
        _ = cancelled(overflow) => Err(End::Close(1013, "transport.slow_client")),
        result = drive(&mut socket, &session, endpoint, connection.as_mut()) => result,
    };
    if let Err(End::Close(code, reason)) = result {
        send_close(&mut socket, code, reason).await;
    }
    if let Some(connection) = connection {
        connection.unregister().await;
    }
}

async fn cancelled(token: Option<CancellationToken>) {
    match token {
        Some(token) => token.cancelled().await,
        None => pending().await,
    }
}

async fn drive(
    socket: &mut WebSocket,
    session: &Session,
    endpoint: &Endpoint,
    mut connection: Option<&mut Connection>,
) -> Result<(), End> {
    if let Some(connection) = &connection {
        let receipts_available = endpoint
            .commands
            .as_ref()
            .is_some_and(|commands| commands.receipts_available());
        let ready = json!({
            "type": "connection.ready.v1",
            "payload": {
                "connectionId": connection.route.connection,
                "sendAvailable": endpoint.commands.is_some(),
                "receiptsAvailable": receipts_available,
            },
        });
        send(socket, Message::Text(ready.to_string().into())).await?;
    }
    let mut heartbeat = Heartbeat::new();
    let mut expiry_notice_sent = false;
    let expires_at = Instant::from_std(session.expires_at);
    let warn_at = expires_at
        .checked_sub(EXPIRY_NOTICE)
        .unwrap_or_else(Instant::now);
    loop {
        tokio::select! {
            frame = socket.recv() => {
                match (frame, &endpoint.commands) {
                    (Some(Ok(Message::Ping(_))), _) => {}
                    (Some(Ok(Message::Pong(pong))), _) => {
                        if heartbeat.confirm(&pong)
                            && let Some(connection) = &connection
                            && connection.refresh().await.is_err()
                        {
                            return Err(End::Close(1013, "transport.realtime_unavailable"));
                        }
                    }
                    (Some(Ok(Message::Text(text))), Some(commands)) => {
                        let connection_id = connection.as_ref().map(|connection| connection.route.connection);
                        let reply = protocol::submit(commands, session, connection_id, text.as_str()).await;
                        if Instant::now() >= expires_at {
                            return Err(End::Close(4401, "auth.token_expired"));
                        }
                        send(socket, Message::Text(reply.to_string().into())).await?;
                    }
                    (Some(Ok(Message::Text(_) | Message::Binary(_))), _) => {
                        return Err(End::Close(1013, "transport.unavailable"));
                    }
                    (Some(Ok(Message::Close(_)) | Err(_)) | None, _) => return Ok(()),
                }
            }
            notice = async {
                match connection.as_mut() {
                    Some(connection) => connection.incoming.recv().await,
                    None => pending().await,
                }
            } => {
                let Some(notice) = notice else {
                    return Err(End::Close(1013, "transport.realtime_unavailable"));
                };
                let text = serde_json::to_string(&notice).expect("notice has only serializable fields");
                send(socket, Message::Text(text.into())).await?;
            }
            _ = sleep_until(heartbeat.next), if connection.is_some() => {
                send(socket, heartbeat.ping()?).await?;
            }
            _ = sleep_until(warn_at), if connection.is_some() && !expiry_notice_sent => {
                let warning = json!({"type": "auth.expiring.v1"});
                send(socket, Message::Text(warning.to_string().into())).await?;
                expiry_notice_sent = true;
            }
        }
    }
}

async fn send(socket: &mut WebSocket, message: Message) -> Result<(), End> {
    match timeout(WRITE_TIMEOUT, socket.send(message)).await {
        Ok(Ok(())) => Ok(()),
        Ok(Err(_)) => Err(End::PeerGone),
        Err(_) => Err(End::Close(1013, "transport.slow_client")),
    }
}

async fn send_close(socket: &mut WebSocket, code: u16, reason: &'static str) {
    let close = Message::Close(Some(CloseFrame {
        code,
        reason: reason.into(),
    }));
    let _ = send(socket, close).await;
}

struct Heartbeat {
    next: Instant,
    sent: Option<Uuid>,
}

impl Heartbeat {
    fn new() -> Self {
        Self {
            next: Instant::now() + HEARTBEAT_INTERVAL,
            sent: None,
        }
    }

    fn ping(&mut self) -> Result<Message, End> {
        if self.sent.is_some() {
            tracing::debug!("websocket_heartbeat_timeout");
            return Err(End::Close(1013, "transport.heartbeat_timeout"));
        }
        let nonce = Uuid::now_v7();
        self.sent = Some(nonce);
        self.next = Instant::now() + PONG_TIMEOUT;
        Ok(Message::Ping(nonce.as_bytes().to_vec().into()))
    }

    fn confirm(&mut self, pong: &[u8]) -> bool {
        if self.sent.is_none_or(|nonce| nonce.as_bytes() != pong) {
            return false;
        }
        self.sent = None;
        self.next = Instant::now() + HEARTBEAT_INTERVAL;
        true
    }
}

use std::{future::pending, time::Duration};

use axum::extract::ws::{CloseFrame, Message, WebSocket};
use serde_json::json;
use tokio::time::{Instant, sleep_until, timeout};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::{Endpoint, presence, protocol, sync, typing};
use crate::{
    application::{
        realtime::{Connection, Notice},
        typing::TypingChange,
    },
    domain::Session,
};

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
    access_token: Option<&str>,
) {
    let expires_at = Instant::from_std(session.expires_at);
    let overflow = connection
        .as_ref()
        .map(|connection| connection.overflow.clone());
    let subscription = connection
        .as_ref()
        .map(|connection| connection.subscription.clone());
    let mut presence = endpoint
        .realtime
        .as_ref()
        .and_then(|realtime| realtime.presence())
        .zip(access_token)
        .zip(connection.as_ref())
        .map(|((presence, token), connection)| {
            presence::PresenceSession::new(presence, token, connection.route, session.expires_at)
        });
    let mut typing = endpoint
        .realtime
        .as_ref()
        .and_then(|realtime| realtime.typing())
        .zip(access_token)
        .map(|(typing, token)| typing::TypingSession::new(typing, token));
    let result = tokio::select! {
        biased;
        _ = sleep_until(expires_at) => Err(End::Close(4401, "auth.token_expired")),
        _ = endpoint.lifecycle.stopping.cancelled() => Err(End::Close(1012, "transport.shutdown")),
        _ = cancelled(subscription) => Err(End::Close(1013, "transport.realtime_unavailable")),
        _ = cancelled(overflow) => Err(End::Close(1013, "transport.slow_client")),
        result = drive(&mut socket, &session, endpoint, connection.as_mut(), &mut typing, &mut presence, access_token) => result,
    };
    let confirmed_close = result.is_ok();
    if let Err(End::Close(code, reason)) = result {
        send_close(&mut socket, code, reason).await;
    }
    if let Some(connection) = connection {
        if let Some(typing) = typing.as_mut() {
            typing.clear(&connection).await;
        }
        connection.unregister(confirmed_close).await;
    }
    if let Some(presence) = presence.as_mut() {
        presence.clear().await;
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
    typing: &mut Option<typing::TypingSession<'_>>,
    presence_session: &mut Option<presence::PresenceSession<'_>>,
    access_token: Option<&str>,
) -> Result<(), End> {
    let mut journal = endpoint
        .realtime
        .as_ref()
        .and_then(|realtime| realtime.journal())
        .zip(access_token)
        .map(|(reader, token)| sync::JournalSession::new(reader, token));
    if let Some(connection) = &connection {
        let receipts_available = endpoint
            .commands
            .as_ref()
            .is_some_and(|commands| commands.receipts_available());
        let mut ready = json!({
            "type": "connection.ready.v1",
            "payload": {
                "connectionId": connection.route.connection,
                "sendAvailable": endpoint.commands.is_some(),
                "receiptsAvailable": receipts_available,
            },
        });
        if journal.is_some() {
            ready["payload"]["syncAvailable"] = true.into();
        }
        if typing.is_some() {
            ready["payload"]["typingAvailable"] = true.into();
            ready["payload"]["typingListAvailable"] = true.into();
            ready["payload"]["typingGroupAvailable"] = true.into();
        }
        if presence_session.is_some() {
            ready["payload"]["presenceAvailable"] = true.into();
            ready["payload"]["presenceListAvailable"] = true.into();
        }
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
                match frame {
                    Some(Ok(Message::Ping(_))) => {}
                    Some(Ok(Message::Pong(pong))) => {
                        if heartbeat.confirm(&pong)
                            && let Some(connection) = &connection
                        {
                            if connection.refresh().await.is_err() {
                                return Err(End::Close(1013, "transport.realtime_unavailable"));
                            }
                            if let Some(typing) = typing.as_mut() {
                                typing.refresh(connection).await;
                            }
                        }
                    }
                    Some(Ok(Message::Text(text))) => {
                        let frame = protocol::Frame::parse(text.as_str());
                        if let Some(protocol::Frame::Sync { request_id, payload }) = frame {
                            let code = match journal.as_mut() {
                                Some(reader) => {
                                    if reader.start(request_id, payload.cursor) {
                                        continue;
                                    }
                                    "transport.busy"
                                }
                                None => "transport.unavailable",
                            };
                            let reply = protocol::error(Some(request_id), code, true);
                            send(socket, Message::Text(reply.to_string().into())).await?;
                            continue;
                        }
                        if let Some(protocol::Frame::PresenceListWatch { request_id, payload }) = frame {
                            if let Some(presence) = presence_session.as_mut() {
                                let reply = presence.watch_list(request_id, &payload.dialog_ids).await;
                                if Instant::now() >= expires_at {
                                    return Err(End::Close(4401, "auth.token_expired"));
                                }
                                send(socket, Message::Text(reply.to_string().into())).await?;
                            }
                            continue;
                        }
                        if let Some(protocol::Frame::PresenceWatch { request_id, payload }) = frame {
                            if let Some(presence) = presence_session.as_mut() {
                                let direct_peer = payload.dialog_id.and_then(|dialog| typing.as_ref()?.peer_in(dialog));
                                let reply = presence.handle(request_id, payload, direct_peer).await;
                                if Instant::now() >= expires_at {
                                    return Err(End::Close(4401, "auth.token_expired"));
                                }
                                send(socket, Message::Text(reply.to_string().into())).await?;
                            }
                            continue;
                        }
                        let input = match frame.map(protocol::Frame::into_typing) {
                            Some(Ok(request)) => {
                                if let (Some(typing), Some(connection)) = (typing.as_mut(), &connection)
                                    && let Some(reply) = typing.handle(connection, request).await
                                {
                                    send(socket, Message::Text(reply.to_string().into())).await?;
                                }
                                continue;
                            }
                            Some(Err(command)) => Some(command),
                            None => None,
                        };
                        let Some(commands) = &endpoint.commands else {
                            return Err(End::Close(1013, "transport.unavailable"));
                        };
                        let connection_id = connection.as_ref().map(|connection| connection.route.connection);
                        let reply = protocol::submit(commands, session, connection_id, input).await;
                        if Instant::now() >= expires_at {
                            return Err(End::Close(4401, "auth.token_expired"));
                        }
                        send(socket, Message::Text(reply.to_string().into())).await?;
                    }
                    Some(Ok(Message::Binary(_))) => {
                        return Err(End::Close(1013, "transport.unavailable"));
                    }
                    Some(Ok(Message::Close(_))) => return Ok(()),
                    Some(Err(_)) | None => return Err(End::PeerGone),
                }
            }
            reply = sync::receive(journal.as_mut()) => {
                if Instant::now() >= expires_at {
                    return Err(End::Close(4401, "auth.token_expired"));
                }
                send(socket, Message::Text(reply.into())).await?;
            }
            change = presence::receive(presence_session.as_mut()) => {
                send(socket, Message::Text(change.to_string().into())).await?;
            }
            outbound = receive(connection.as_deref_mut()) => {
                let text = match outbound {
                    Some(Outbound::Notice(notice)) => {
                        serde_json::to_string(&notice).expect("notice has only serializable fields")
                    }
                    Some(Outbound::Typing(change)) => {
                        let Some(notification) = typing.as_ref().and_then(|watch| watch.notification(change)) else {
                            continue;
                        };
                        notification.to_string()
                    }
                    None => return Err(End::Close(1013, "transport.realtime_unavailable")),
                };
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

enum Outbound {
    Notice(Notice),
    Typing(TypingChange),
}

async fn receive(connection: Option<&mut Connection>) -> Option<Outbound> {
    let Some(connection) = connection else {
        return pending().await;
    };
    tokio::select! {
        biased;
        notice = connection.incoming.recv() => notice.map(Outbound::Notice),
        typing = connection.typing.recv() => typing.map(Outbound::Typing),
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

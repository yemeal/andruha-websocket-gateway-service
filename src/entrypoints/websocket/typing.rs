use std::time::{Duration, Instant};

use chrono::Utc;
use serde_json::{Value, json};
use uuid::Uuid;

use super::protocol::TypingRequest;
use crate::application::{
    realtime::Connection,
    typing::{Typing, TypingChange, TypingWatch},
};

const SUBSCRIBE_INTERVAL: Duration = Duration::from_millis(250);

pub(super) struct TypingSession<'a> {
    typing: &'a Typing,
    access_token: &'a str,
    current: Option<TypingWatch>,
    last_lookup: Option<Instant>,
}

impl<'a> TypingSession<'a> {
    pub fn new(typing: &'a Typing, access_token: &'a str) -> Self {
        Self {
            typing,
            access_token,
            current: None,
            last_lookup: None,
        }
    }

    pub fn dialog_id(&self) -> Option<Uuid> {
        self.current.as_ref().map(|watch| watch.dialog_id)
    }

    pub async fn handle(
        &mut self,
        connection: &Connection,
        request: TypingRequest,
    ) -> Option<Value> {
        match request {
            TypingRequest::Watch(dialog_id) => {
                if self.dialog_id() != dialog_id {
                    self.current = None;
                    connection.watch_typing(None);
                    self.subscribe(connection, dialog_id).await;
                }
                Some(json!({
                    "type": "typing.watched.v1",
                    "payload": {"dialogId": self.dialog_id()},
                }))
            }
            TypingRequest::Update { dialog_id, started } => {
                if let Some(watch) = self
                    .current
                    .as_mut()
                    .filter(|watch| watch.dialog_id == dialog_id)
                    && self
                        .typing
                        .update(
                            watch,
                            connection.route.user,
                            started,
                            Instant::now(),
                            Utc::now().timestamp_millis(),
                        )
                        .await
                        .is_err()
                {
                    tracing::debug!("websocket_typing_publish_unavailable");
                }
                None
            }
        }
    }

    async fn subscribe(&mut self, connection: &Connection, dialog_id: Option<Uuid>) {
        let Some(dialog_id) = dialog_id else {
            return;
        };
        let now = Instant::now();
        if self
            .last_lookup
            .is_some_and(|last| now.duration_since(last) < SUBSCRIBE_INTERVAL)
        {
            return;
        }
        self.last_lookup = Some(now);
        match self
            .typing
            .watch(dialog_id, connection.route.user, self.access_token)
            .await
        {
            Ok(watch) => {
                self.current = watch;
                connection.watch_typing(self.dialog_id());
            }
            Err(_) => tracing::debug!("websocket_typing_lookup_unavailable"),
        }
    }
}

pub(super) fn notification(change: TypingChange, watch: Option<Uuid>) -> Option<Value> {
    let remaining = change
        .expires_at
        .saturating_sub(Utc::now().timestamp_millis());
    if watch != Some(change.dialog_id) || (change.started && remaining <= 0) {
        return None;
    }
    Some(json!({
        "type": "typing.changed.v1",
        "payload": {
            "dialogId": change.dialog_id,
            "userId": change.user_id,
            "leaseId": change.lease_id,
            "state": if change.started { "STARTED" } else { "STOPPED" },
            "expiresAt": change.expires_at,
            "expiresInMs": remaining.max(0),
        },
    }))
}

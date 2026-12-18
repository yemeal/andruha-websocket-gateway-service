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
    include_list: bool,
}

impl<'a> TypingSession<'a> {
    pub fn new(typing: &'a Typing, access_token: &'a str) -> Self {
        Self {
            typing,
            access_token,
            current: None,
            last_lookup: None,
            include_list: false,
        }
    }

    pub fn dialog_id(&self) -> Option<Uuid> {
        self.current.as_ref().map(|watch| watch.dialog_id)
    }

    pub fn peer_in(&self, dialog_id: Uuid) -> Option<Uuid> {
        self.current
            .as_ref()
            .filter(|watch| watch.dialog_id == dialog_id)
            .and_then(TypingWatch::peer)
    }

    pub async fn handle(
        &mut self,
        connection: &Connection,
        request: TypingRequest,
    ) -> Option<Value> {
        match request {
            TypingRequest::Watch {
                dialog_id,
                include_list,
                group_revision,
            } => {
                if let Some(include_list) = include_list {
                    self.include_list = include_list;
                }
                let group = self.current.as_ref().and_then(TypingWatch::group);
                if self.dialog_id() != dialog_id
                    || group_revision.is_some_and(|revision| {
                        group.is_none_or(|current| current.revision != revision)
                    })
                {
                    self.clear(connection).await;
                    self.subscribe(connection, dialog_id).await;
                }
                connection.watch_typing(
                    self.dialog_id(),
                    self.include_list,
                    self.current.as_ref().and_then(TypingWatch::group),
                );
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
            .watch(dialog_id, connection.route, self.access_token)
            .await
        {
            Ok(watch) => self.current = watch,
            Err(_) => tracing::debug!("websocket_typing_lookup_unavailable"),
        }
    }

    pub async fn refresh(&mut self, connection: &Connection) {
        if let Some(group) = self.current.as_ref().and_then(TypingWatch::group)
            && matches!(
                self.typing.refresh_group(group, connection.route).await,
                Ok(false)
            )
        {
            self.clear(connection).await;
        }
    }

    pub async fn clear(&mut self, connection: &Connection) {
        connection.watch_typing(None, self.include_list, None);
        if let Some(group) = self.current.take().and_then(|watch| watch.group())
            && self
                .typing
                .unwatch_group(group, connection.route)
                .await
                .is_err()
        {
            tracing::debug!("websocket_typing_unwatch_unavailable");
        }
    }

    pub fn notification(&self, change: TypingChange) -> Option<Value> {
        let remaining = change
            .expires_at
            .saturating_sub(Utc::now().timestamp_millis());
        let eligible = if let Some(revision) = change.group_revision {
            self.current
                .as_ref()
                .and_then(TypingWatch::group)
                .is_some_and(|group| {
                    group.dialog_id == change.dialog_id && group.revision == revision
                })
        } else {
            self.include_list || self.dialog_id() == Some(change.dialog_id)
        };
        if !eligible || (change.started && remaining <= 0) {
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
}

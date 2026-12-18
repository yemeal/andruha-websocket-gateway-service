use std::{
    future::pending,
    time::{Duration, Instant},
};

use serde_json::{Value, json};
use uuid::Uuid;

use super::protocol::PresencePayload;
use crate::application::{
    presence::{
        Activity, DirectCatalog, ListObservation, MAX_VISIBLE_MEMBERS, Observation, OpenPresence,
        Presence,
    },
    realtime::Route,
};

const SUBSCRIBE_INTERVAL: Duration = Duration::from_millis(250);

pub(super) struct PresenceSession<'a> {
    presence: &'a Presence,
    token: &'a str,
    route: Route,
    expires: Instant,
    observation: Option<(Uuid, Observation<'a>)>,
    last_request: Option<Instant>,
    list_route: Route,
    list: Option<(Uuid, ListObservation<'a>)>,
    catalog: DirectCatalog,
    last_list_request: Option<Instant>,
}

impl<'a> PresenceSession<'a> {
    pub fn new(presence: &'a Presence, token: &'a str, route: Route, expires: Instant) -> Self {
        Self {
            presence,
            token,
            route,
            expires,
            observation: None,
            last_request: None,
            list_route: Route {
                connection: Uuid::now_v7(),
                ..route
            },
            list: None,
            catalog: DirectCatalog::default(),
            last_list_request: None,
        }
    }

    pub async fn handle(
        &mut self,
        id: Uuid,
        payload: PresencePayload,
        direct_peer: Option<Uuid>,
    ) -> Value {
        if let Some((_, observation)) = self.observation.take() {
            observation.close().await;
        }
        let mut items = Vec::new();
        if let Some(dialog_id) = payload.dialog_id
            && payload
                .member_ids
                .as_ref()
                .is_none_or(|members| !members.is_empty() && members.len() <= MAX_VISIBLE_MEMBERS)
        {
            let now = Instant::now();
            if self
                .last_request
                .is_some_and(|last| now.duration_since(last) < SUBSCRIBE_INTERVAL)
            {
                return snapshot(id, Some(dialog_id), items, true);
            }
            self.last_request = Some(now);
            match self
                .presence
                .open(OpenPresence {
                    dialog_id,
                    members: payload.member_ids.as_deref(),
                    direct_peer,
                    route: self.route,
                    lifetime: self.expires.saturating_duration_since(now),
                    access_token: self.token,
                })
                .await
            {
                Ok(view) => {
                    items = view.activities.into_iter().map(encode_activity).collect();
                    self.observation = view.observation.map(|observation| (dialog_id, observation));
                }
                Err(_) => {
                    tracing::debug!("websocket_presence_snapshot_unavailable");
                    return snapshot(id, Some(dialog_id), items, true);
                }
            }
        }
        snapshot(id, payload.dialog_id, items, false)
    }

    pub async fn clear(&mut self) {
        if let Some((_, observation)) = self.observation.take() {
            observation.close().await;
        }
        self.clear_list().await;
    }

    async fn clear_list(&mut self) {
        if let Some((_, observation)) = self.list.take() {
            observation.close().await;
        }
    }

    pub async fn watch_list(&mut self, id: Uuid, dialogs: &[Uuid]) -> Value {
        if dialogs.len() > MAX_VISIBLE_MEMBERS {
            return list_snapshot(id, &[], false);
        }
        if dialogs.is_empty() {
            self.clear_list().await;
            return list_snapshot(id, &[], false);
        }
        let now = Instant::now();
        if self
            .last_list_request
            .is_some_and(|last| now.duration_since(last) < SUBSCRIBE_INTERVAL)
        {
            return list_snapshot(id, &[], true);
        }
        self.last_list_request = Some(now);
        self.clear_list().await;
        match self
            .presence
            .sidebar_peers(&mut self.catalog, dialogs, self.route.user, self.token)
            .await
        {
            Ok((users, retryable)) if users.is_empty() => list_snapshot(id, &[], retryable),
            Ok((users, retryable)) => match self
                .presence
                .observe_list(
                    users,
                    self.list_route,
                    self.expires.saturating_duration_since(Instant::now()),
                )
                .await
            {
                Ok((items, observation)) => {
                    self.list = Some((id, observation));
                    list_snapshot(id, &items, retryable)
                }
                Err(_) => list_snapshot(id, &[], true),
            },
            Err(_) => list_snapshot(id, &[], true),
        }
    }
}

pub(super) async fn receive(session: Option<&mut PresenceSession<'_>>) -> Value {
    let Some(session) = session else {
        return pending().await;
    };
    tokio::select! {
        change = receive_detail(session.observation.as_mut()) => change,
        change = receive_list(session.list.as_mut()) => change,
    }
}

async fn receive_detail(observation: Option<&mut (Uuid, Observation<'_>)>) -> Value {
    if let Some((dialog, observation)) = observation
        && let Some(activity) = observation.next().await
    {
        let mut payload = encode_activity(activity);
        payload["dialogId"] = json!(dialog);
        return json!({"type": "presence.changed.v1", "payload": payload});
    }
    pending().await
}

async fn receive_list(observation: Option<&mut (Uuid, ListObservation<'_>)>) -> Value {
    let Some((id, observation)) = observation else {
        return pending().await;
    };
    let items = observation.next().await;
    json!({"type": "presence.list.changed.v1", "requestId": id, "payload": {"items": online_items(&items)}})
}

fn online_items(items: &[Activity]) -> Vec<Value> {
    items
        .iter()
        .map(|activity| json!({"userId": activity.user_id, "online": activity.online}))
        .collect()
}

fn list_snapshot(id: Uuid, items: &[Activity], retryable: bool) -> Value {
    json!({"type": "presence.list.snapshot.v1", "requestId": id, "payload": {"items": online_items(items), "retryable": retryable}})
}

fn encode_activity(activity: Activity) -> Value {
    json!({
        "userId": activity.user_id, "online": activity.online,
        "lastSeenAt": activity.last_seen_at, "expiresInMs": activity.expires_in_ms,
    })
}

fn snapshot(
    request_id: Uuid,
    dialog_id: Option<Uuid>,
    items: Vec<Value>,
    retryable: bool,
) -> Value {
    json!({"type": "presence.snapshot.v1", "requestId": request_id,
        "payload": {"dialogId": dialog_id, "items": items, "retryable": retryable}})
}

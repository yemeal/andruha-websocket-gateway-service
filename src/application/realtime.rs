use std::{
    collections::HashMap,
    future::Future,
    pin::Pin,
    sync::{Arc, Mutex},
};

use serde::{Deserialize, Serialize};
use tokio::sync::mpsc::{self, error::TrySendError};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

const OUTBOUND_CAPACITY: usize = 256;

#[derive(Clone, Copy)]
pub(crate) struct Route {
    pub user: Uuid,
    pub node: Uuid,
    pub connection: Uuid,
}

#[derive(Clone, Copy)]
pub(crate) enum Lease {
    Register,
    Refresh,
    Remove,
}

#[derive(Debug)]
pub(crate) struct RouteUnavailable;

pub(crate) type RouteOperation<'a, T> =
    Pin<Box<dyn Future<Output = Result<T, RouteUnavailable>> + Send + 'a>>;

pub(crate) trait RouteRegistry: Send + Sync {
    fn update(&self, route: Route, lease: Lease) -> RouteOperation<'_, ()>;
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub(crate) struct Delivery {
    pub target_user: Uuid,
    pub notice: Notice,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(tag = "type", deny_unknown_fields, rename_all_fields = "camelCase")]
pub(crate) enum Notice {
    #[serde(rename = "sync.required.v1")]
    SyncRequired { event_id: Uuid },
    #[serde(rename = "message.persisted.v1")]
    Persisted {
        event_id: Uuid,
        request_id: Uuid,
        payload: Persisted,
    },
    #[serde(rename = "message.rejected.v1")]
    Rejected {
        event_id: Uuid,
        request_id: Uuid,
        payload: Rejected,
    },
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub(crate) struct Persisted {
    pub client_message_id: Uuid,
    pub message_id: Uuid,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub(crate) struct Rejected {
    pub client_message_id: Uuid,
    pub code: RejectionCode,
    pub retryable: bool,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub(crate) enum RejectionCode {
    #[serde(rename = "dialog.not_found")]
    DialogNotFound,
    #[serde(rename = "message.send_conflict")]
    SendConflict,
    #[serde(rename = "messaging.idempotency_payload_mismatch")]
    IdempotencyPayloadMismatch,
    #[serde(rename = "message.invalid_content")]
    InvalidContent,
}

pub(crate) struct Realtime {
    node: Uuid,
    registry: Arc<dyn RouteRegistry>,
    local: Mutex<Local>,
}

#[derive(Default)]
struct Local {
    subscription: Option<CancellationToken>,
    users: HashMap<Uuid, HashMap<Uuid, Outbound>>,
}

struct Outbound {
    queue: mpsc::Sender<Notice>,
    overflow: CancellationToken,
}

pub(crate) struct Connection {
    pub route: Route,
    pub incoming: mpsc::Receiver<Notice>,
    pub overflow: CancellationToken,
    pub subscription: CancellationToken,
    realtime: Arc<Realtime>,
}

impl Realtime {
    pub fn new(registry: Arc<dyn RouteRegistry>) -> Self {
        Self {
            node: Uuid::now_v7(),
            registry,
            local: Mutex::default(),
        }
    }

    pub fn node(&self) -> Uuid {
        self.node
    }

    pub fn online(&self) {
        self.local.lock().unwrap().subscription = Some(CancellationToken::new());
    }

    pub fn offline(&self) {
        if let Some(subscription) = self.local.lock().unwrap().subscription.take() {
            subscription.cancel();
        }
    }

    pub async fn register(self: &Arc<Self>, user: Uuid) -> Result<Connection, RouteUnavailable> {
        let connection = self.attach(user)?;
        self.registry
            .update(connection.route, Lease::Register)
            .await?;
        if connection.subscription.is_cancelled() {
            connection.unregister().await;
            return Err(RouteUnavailable);
        }
        Ok(connection)
    }

    fn attach(self: &Arc<Self>, user: Uuid) -> Result<Connection, RouteUnavailable> {
        let mut local = self.local.lock().unwrap();
        let subscription = local.subscription.clone().ok_or(RouteUnavailable)?;
        let route = Route {
            user,
            node: self.node,
            connection: Uuid::now_v7(),
        };
        let (queue, incoming) = mpsc::channel(OUTBOUND_CAPACITY);
        let overflow = CancellationToken::new();
        local.users.entry(user).or_default().insert(
            route.connection,
            Outbound {
                queue,
                overflow: overflow.clone(),
            },
        );
        Ok(Connection {
            route,
            incoming,
            overflow,
            subscription,
            realtime: self.clone(),
        })
    }

    pub fn deliver(&self, delivery: Delivery) {
        let local = self.local.lock().unwrap();
        if let Some(connections) = local.users.get(&delivery.target_user) {
            for connection in connections.values() {
                if matches!(
                    connection.queue.try_send(delivery.notice.clone()),
                    Err(TrySendError::Full(_))
                ) && !connection.overflow.is_cancelled()
                {
                    tracing::warn!("websocket_outbound_queue_overflow");
                    connection.overflow.cancel();
                }
            }
        }
    }
}

impl Connection {
    pub async fn refresh(&self) -> Result<(), RouteUnavailable> {
        self.realtime
            .registry
            .update(self.route, Lease::Refresh)
            .await
    }

    pub async fn unregister(&self) {
        if self
            .realtime
            .registry
            .update(self.route, Lease::Remove)
            .await
            .is_err()
        {
            tracing::debug!("websocket_route_remove_failed");
        }
    }
}

impl Drop for Connection {
    fn drop(&mut self) {
        let mut local = self.realtime.local.lock().unwrap();
        if let Some(connections) = local.users.get_mut(&self.route.user) {
            connections.remove(&self.route.connection);
            if connections.is_empty() {
                local.users.remove(&self.route.user);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct AvailableRegistry;

    impl RouteRegistry for AvailableRegistry {
        fn update(&self, _: Route, _: Lease) -> RouteOperation<'_, ()> {
            Box::pin(async { Ok(()) })
        }
    }

    #[tokio::test]
    async fn overflowing_one_socket_preserves_delivery_to_another() {
        let realtime = Arc::new(Realtime::new(Arc::new(AvailableRegistry)));
        realtime.online();
        let user = Uuid::now_v7();
        let slow = realtime.register(user).await.unwrap();
        let mut active = realtime.register(user).await.unwrap();
        for _ in 0..256 {
            let event_id = Uuid::now_v7();
            realtime.deliver(Delivery {
                target_user: user,
                notice: Notice::SyncRequired { event_id },
            });
            assert!(
                matches!(active.incoming.try_recv(), Ok(Notice::SyncRequired { event_id: received }) if received == event_id)
            );
        }
        assert!(!slow.overflow.is_cancelled());

        let next_event = Uuid::now_v7();
        realtime.deliver(Delivery {
            target_user: user,
            notice: Notice::SyncRequired {
                event_id: next_event,
            },
        });
        assert!(slow.overflow.is_cancelled());
        assert!(!active.overflow.is_cancelled());
        assert!(
            matches!(active.incoming.try_recv(), Ok(Notice::SyncRequired { event_id }) if event_id == next_event)
        );
    }
}

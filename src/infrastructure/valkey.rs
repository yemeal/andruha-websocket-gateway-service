use std::{sync::Arc, time::Duration};

use futures_util::StreamExt;
use redis::{
    Client, Script,
    aio::{ConnectionManager, ConnectionManagerConfig, PubSub},
};
use serde::{Deserialize, Serialize};
use tokio::{
    sync::OnceCell,
    time::{self, timeout},
};
use uuid::Uuid;

mod group_typing;
mod presence;

use crate::{
    ServiceError,
    application::{
        ports::{
            CommandLimiter, PublishError, TypingOperation, TypingPublisher, TypingUnavailable,
        },
        realtime::{
            Delivery, Lease, Realtime, Route, RouteOperation, RouteRegistry, RouteUnavailable,
        },
        typing::{GroupTyping, TypingChange},
    },
    core::lifecycle::Lifecycle,
};

const KEY_PREFIX: &str = "andruha:ws:v1";
const LEASE_MILLIS: u64 = 75_000;
const VALKEY_TIMEOUT: Duration = Duration::from_secs(1);
const SUBSCRIPTION_PROBE_INTERVAL: Duration = Duration::from_secs(5);
const SUBSCRIPTION_RETRY_DELAY: Duration = Duration::from_secs(1);
const MAX_NOTICE_BYTES: usize = 1024;
const TYPING_PUBLISH_TIMEOUT: Duration = Duration::from_millis(200);
const COMMAND_WINDOW_MILLIS: u64 = 10_000;
const COMMAND_LIMIT_PER_USER: u64 = 20;
const COMMAND_LIMIT_PER_CONNECTION: u64 = 10;

const RESERVE_COMMAND: &str = r#"
local time = redis.call('TIME')
local now = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)
local window = tonumber(ARGV[2])
local retry_after = 0
for i, key in ipairs(KEYS) do
    redis.call('ZREMRANGEBYSCORE', key, '-inf', now - window)
    if redis.call('ZCARD', key) >= tonumber(ARGV[i + 2]) then
        local oldest = redis.call('ZRANGE', key, 0, 0, 'WITHSCORES')
        retry_after = math.max(retry_after, tonumber(oldest[2]) + window - now)
    end
end
if retry_after > 0 then
    return retry_after
end
for _, key in ipairs(KEYS) do
    redis.call('ZADD', key, now, ARGV[1])
    redis.call('PEXPIRE', key, window)
end
return 0
"#;

const ROUTE_NOTICE: &str = r#"
if KEYS[2] then
    local revision = tonumber(redis.call('GET', KEYS[2])) or 0
    local expected = tonumber(ARGV[3])
    if ARGV[4] == 'advance' then
        if expected >= revision then redis.call('SET', KEYS[2], expected, 'PX', ARGV[5]) end
    elseif revision ~= expected then
        return 0
    end
end
local time = redis.call('TIME')
local now = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)
local key = KEYS[1]
redis.call('ZREMRANGEBYSCORE', key, '-inf', now)
local nodes, recipients = {}, 0
for _, route in ipairs(redis.call('ZRANGE', key, 0, -1)) do
    local node = string.match(route, '^([%x%-]+):[%x%-]+$')
    if node and not nodes[node] then
        nodes[node] = true
        recipients = recipients + redis.call('PUBLISH', ARGV[1] .. node, ARGV[2])
    end
end
return recipients
"#;
const UPDATE_ROUTE: &str = concat!(
    include_str!("presence/common.lua"),
    "\n",
    include_str!("presence/update_route.lua")
);

pub(crate) struct Valkey {
    client: Client,
    connection: OnceCell<ConnectionManager>,
    update_route: Script,
    route_notice: Script,
    reserve_command: Script,
    presence: Option<presence::PresenceScripts>,
    watch_group_typing: Script,
}

enum GroupRouting {
    Advance(GroupTyping),
    Current(GroupTyping),
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct TypingDelivery {
    target_user: Uuid,
    dialog_id: Uuid,
    user_id: Uuid,
    lease_id: Uuid,
    started: bool,
    expires_at: i64,
}

impl Valkey {
    pub fn new(url: &str) -> Result<Self, ServiceError> {
        let _ = rustls::crypto::ring::default_provider().install_default();
        let client = Client::open(url).map_err(|_| "invalid WS_VALKEY_URL")?;
        Ok(Self {
            client,
            connection: OnceCell::new(),
            update_route: Script::new(UPDATE_ROUTE),
            route_notice: Script::new(ROUTE_NOTICE),
            reserve_command: Script::new(RESERVE_COMMAND),
            presence: None,
            watch_group_typing: Script::new(group_typing::WATCH_GROUP),
        })
    }

    pub fn with_presence(mut self) -> Self {
        self.presence = Some(presence::PresenceScripts::new());
        self
    }

    async fn manager(&self) -> redis::RedisResult<ConnectionManager> {
        let manager = self
            .connection
            .get_or_try_init(|| async {
                let config = ConnectionManagerConfig::new()
                    .set_connection_timeout(Some(VALKEY_TIMEOUT))
                    .set_response_timeout(Some(VALKEY_TIMEOUT))
                    .set_number_of_retries(1);
                ConnectionManager::new_with_config(self.client.clone(), config).await
            })
            .await?;
        Ok(manager.clone())
    }

    async fn ping(&self) -> redis::RedisResult<()> {
        redis::cmd("PING")
            .query_async(&mut self.manager().await?)
            .await
    }

    pub async fn is_available(&self) -> bool {
        matches!(timeout(VALKEY_TIMEOUT, self.ping()).await, Ok(Ok(())))
    }

    pub async fn route(
        &self,
        delivery: &Delivery,
        group: Option<GroupTyping>,
    ) -> Result<usize, RouteUnavailable> {
        let payload = serde_json::to_vec(delivery).expect("delivery has only serializable fields");
        self.route_payload(
            routes_key(delivery.target_user),
            payload,
            VALKEY_TIMEOUT,
            group.map(GroupRouting::Advance),
        )
        .await
    }

    async fn route_payload(
        &self,
        key: String,
        payload: Vec<u8>,
        deadline: Duration,
        revision: Option<GroupRouting>,
    ) -> Result<usize, RouteUnavailable> {
        let routing = async {
            let mut routing = self.route_notice.prepare_invoke();
            routing
                .key(key)
                .arg(format!("{KEY_PREFIX}:gateway:"))
                .arg(payload);
            if let Some(revision) = revision {
                let (group, operation) = match revision {
                    GroupRouting::Advance(group) => (group, "advance"),
                    GroupRouting::Current(group) => (group, "check"),
                };
                routing
                    .key(group_typing::revision_key(group.dialog_id))
                    .arg(group.revision)
                    .arg(operation)
                    .arg(LEASE_MILLIS * 2);
            }
            routing
                .invoke_async::<usize>(&mut self.manager().await?)
                .await
        };
        timeout(deadline, routing)
            .await
            .map_err(|_| RouteUnavailable)?
            .map_err(|_| RouteUnavailable)
    }
    async fn subscribe(&self, node: Uuid) -> Result<PubSub, RouteUnavailable> {
        let operation = async {
            self.ping().await?;
            let mut subscription = self.client.get_async_pubsub().await?;
            subscription
                .subscribe(format!("{KEY_PREFIX}:gateway:{node}"))
                .await?;
            redis::RedisResult::Ok(subscription)
        };
        timeout(VALKEY_TIMEOUT, operation)
            .await
            .map_err(|_| RouteUnavailable)?
            .map_err(|_| RouteUnavailable)
    }

    pub async fn start_subscriber(
        self: Arc<Self>,
        realtime: Arc<Realtime>,
        lifecycle: Arc<Lifecycle>,
    ) {
        let subscription = self.subscribe(realtime.node()).await.ok();
        lifecycle.set_dependency_unavailable(subscription.is_none());
        if subscription.is_some() {
            realtime.online();
        }
        lifecycle
            .sessions
            .clone()
            .spawn(self.listen(realtime, lifecycle, subscription));
    }

    async fn listen(
        self: Arc<Self>,
        realtime: Arc<Realtime>,
        lifecycle: Arc<Lifecycle>,
        mut subscription: Option<PubSub>,
    ) {
        let run = async {
            loop {
                if let Some(active) = subscription.take() {
                    receive(active, &realtime).await;
                    realtime.offline();
                    lifecycle.set_dependency_unavailable(true);
                    tracing::warn!("websocket_valkey_subscription_lost");
                }
                time::sleep(SUBSCRIPTION_RETRY_DELAY).await;
                subscription = self.subscribe(realtime.node()).await.ok();
                if subscription.is_some() {
                    realtime.online();
                    lifecycle.set_dependency_unavailable(false);
                    tracing::info!("websocket_valkey_subscription_ready");
                }
            }
        };
        tokio::select! {
            _ = lifecycle.stopping.cancelled() => {}
            _ = run => {}
        }
    }
}

async fn receive(subscription: PubSub, realtime: &Realtime) {
    let (mut commands, mut messages) = subscription.split();
    let mut probe = time::interval_at(
        time::Instant::now() + SUBSCRIPTION_PROBE_INTERVAL,
        SUBSCRIPTION_PROBE_INTERVAL,
    );
    loop {
        tokio::select! {
            message = messages.next() => {
                let Some(message) = message else { return };
                let payload = message.get_payload_bytes();
                if payload.len() > MAX_NOTICE_BYTES {
                    tracing::warn!("websocket_valkey_notice_invalid");
                } else if let Ok(delivery) = serde_json::from_slice::<Delivery>(payload) {
                    realtime.deliver(delivery);
                } else if let Ok(delivery) = serde_json::from_slice::<TypingDelivery>(payload) {
                    realtime.deliver_typing(delivery.target_user, TypingChange {
                        dialog_id: delivery.dialog_id,
                        group_revision: None,
                        user_id: delivery.user_id,
                        lease_id: delivery.lease_id,
                        started: delivery.started,
                        expires_at: delivery.expires_at,
                    });
                } else if let Ok(delivery) = serde_json::from_slice::<group_typing::GroupDelivery>(payload) {
                    delivery.deliver(realtime);
                } else if let Ok(change) = serde_json::from_slice::<presence::PresenceDelivery>(payload) {
                    if let Some(presence) = realtime.presence() {
                        presence.deliver(change.into());
                    }
                } else {
                    tracing::warn!("websocket_valkey_notice_invalid");
                }
            }
            _ = probe.tick() => {
                if !matches!(timeout(VALKEY_TIMEOUT, commands.ping::<()>()).await, Ok(Ok(()))) {
                    return;
                }
            }
        }
    }
}

impl TypingPublisher for Valkey {
    fn publish_typing(&self, recipient: Uuid, change: TypingChange) -> TypingOperation<'_, ()> {
        Box::pin(async move {
            let payload = serde_json::to_vec(&TypingDelivery {
                target_user: recipient,
                dialog_id: change.dialog_id,
                user_id: change.user_id,
                lease_id: change.lease_id,
                started: change.started,
                expires_at: change.expires_at,
            })
            .map_err(|_| TypingUnavailable)?;
            self.route_payload(routes_key(recipient), payload, TYPING_PUBLISH_TIMEOUT, None)
                .await
                .map(|_| ())
                .map_err(|_| TypingUnavailable)
        })
    }

    fn publish_group(&self, group: GroupTyping, change: TypingChange) -> TypingOperation<'_, ()> {
        Box::pin(self.route_group_typing(group, change))
    }

    fn watch_group(
        &self,
        group: GroupTyping,
        route: Route,
        renew: bool,
    ) -> TypingOperation<'_, bool> {
        Box::pin(self.watch_group_typing(group, route, renew))
    }

    fn unwatch_group(&self, group: GroupTyping, route: Route) -> TypingOperation<'_, ()> {
        Box::pin(self.unwatch_group_typing(group, route))
    }
}

impl RouteRegistry for Valkey {
    fn update(&self, route: Route, lease: Lease) -> RouteOperation<'_, ()> {
        let operation = match lease {
            Lease::Register => "register",
            Lease::Refresh => "refresh",
            Lease::Remove => "remove",
        };
        self.write_route(route, operation)
    }

    fn close(&self, route: Route, confirmed: bool) -> RouteOperation<'_, ()> {
        self.write_route(route, if confirmed { "close" } else { "remove" })
    }
}

impl Valkey {
    fn write_route(&self, route: Route, operation: &'static str) -> RouteOperation<'_, ()> {
        Box::pin(async move {
            let update = async {
                self.update_route
                    .key(routes_key(route.user))
                    .arg(format!("{}:{}", route.node, route.connection))
                    .arg(operation)
                    .arg(LEASE_MILLIS)
                    .arg(route.user.to_string())
                    .arg(u8::from(self.presence.is_some()))
                    .invoke_async::<bool>(&mut self.manager().await?)
                    .await
            };
            match timeout(VALKEY_TIMEOUT, update).await {
                Ok(Ok(true)) => Ok(()),
                _ => Err(RouteUnavailable),
            }
        })
    }
}

impl CommandLimiter for Valkey {
    fn reserve(
        &self,
        user: Uuid,
        connection: Uuid,
        command: Uuid,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), PublishError>> + Send + '_>>
    {
        Box::pin(async move {
            let reserve = async {
                let user_key = format!("{KEY_PREFIX}:user:{{{user}}}");
                self.reserve_command
                    .key(format!("{user_key}:commands"))
                    .key(format!("{user_key}:connection:{connection}:commands"))
                    .arg(command.to_string())
                    .arg(COMMAND_WINDOW_MILLIS)
                    .arg(COMMAND_LIMIT_PER_USER)
                    .arg(COMMAND_LIMIT_PER_CONNECTION)
                    .invoke_async::<u64>(&mut self.manager().await?)
                    .await
            };
            match timeout(VALKEY_TIMEOUT, reserve).await {
                Ok(Ok(0)) => Ok(()),
                Ok(Ok(retry_after_ms)) => Err(PublishError::RateLimited(retry_after_ms)),
                _ => Err(PublishError::Unavailable),
            }
        })
    }
}

fn routes_key(user: Uuid) -> String {
    format!("{KEY_PREFIX}:user:{{{user}}}:routes")
}

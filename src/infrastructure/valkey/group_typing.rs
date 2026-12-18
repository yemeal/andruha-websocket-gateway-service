use serde::{Deserialize, Serialize};
use tokio::time::timeout;
use uuid::Uuid;

use super::{GroupRouting, KEY_PREFIX, LEASE_MILLIS, TYPING_PUBLISH_TIMEOUT, Valkey};
use crate::application::{
    ports::TypingUnavailable,
    realtime::{Realtime, Route},
    typing::{GroupTyping, TypingChange},
};

// Only a fresh, authorized group read may create a revision. A Pong can renew
// its existing lease but cannot revive a previous revision after membership changes.
pub(super) const WATCH_GROUP: &str = r#"
local revision = tonumber(redis.call('GET', KEYS[2])) or 0
local expected = tonumber(ARGV[3])
if revision > expected or (ARGV[4] == 'renew' and revision ~= expected) then return 0 end
local time = redis.call('TIME')
local now = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)
local ttl = tonumber(ARGV[2])
redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', now)
if ARGV[4] == 'renew' and not redis.call('ZSCORE', KEYS[1], ARGV[1]) then return 0 end
redis.call('SET', KEYS[2], expected, 'PX', ttl * 2)
redis.call('ZADD', KEYS[1], now + ttl, ARGV[1])
redis.call('PEXPIRE', KEYS[1], ttl)
return 1
"#;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub(super) struct GroupDelivery {
    dialog_id: Uuid,
    group_revision: u64,
    user_id: Uuid,
    lease_id: Uuid,
    started: bool,
    expires_at: i64,
}

impl GroupDelivery {
    pub(super) fn deliver(self, realtime: &Realtime) {
        realtime.deliver_group_typing(
            GroupTyping {
                dialog_id: self.dialog_id,
                revision: self.group_revision,
            },
            TypingChange {
                dialog_id: self.dialog_id,
                group_revision: Some(self.group_revision),
                user_id: self.user_id,
                lease_id: self.lease_id,
                started: self.started,
                expires_at: self.expires_at,
            },
        );
    }
}

impl Valkey {
    pub(super) async fn route_group_typing(
        &self,
        group: GroupTyping,
        change: TypingChange,
    ) -> Result<(), TypingUnavailable> {
        let payload = serde_json::to_vec(&GroupDelivery {
            dialog_id: change.dialog_id,
            group_revision: group.revision,
            user_id: change.user_id,
            lease_id: change.lease_id,
            started: change.started,
            expires_at: change.expires_at,
        })
        .map_err(|_| TypingUnavailable)?;
        self.route_payload(
            routes_key(group),
            payload,
            TYPING_PUBLISH_TIMEOUT,
            Some(GroupRouting::Current(group)),
        )
        .await
        .map(|_| ())
        .map_err(|_| TypingUnavailable)
    }

    pub(super) async fn watch_group_typing(
        &self,
        group: GroupTyping,
        route: Route,
        renew: bool,
    ) -> Result<bool, TypingUnavailable> {
        let operation = async {
            self.watch_group_typing
                .key(routes_key(group))
                .key(revision_key(group.dialog_id))
                .arg(member(route))
                .arg(LEASE_MILLIS)
                .arg(group.revision)
                .arg(if renew { "renew" } else { "watch" })
                .invoke_async::<bool>(&mut self.manager().await?)
                .await
        };
        timeout(TYPING_PUBLISH_TIMEOUT, operation)
            .await
            .map_err(|_| TypingUnavailable)?
            .map_err(|_| TypingUnavailable)
    }

    pub(super) async fn unwatch_group_typing(
        &self,
        group: GroupTyping,
        route: Route,
    ) -> Result<(), TypingUnavailable> {
        let operation = async {
            redis::cmd("ZREM")
                .arg(routes_key(group))
                .arg(member(route))
                .query_async::<()>(&mut self.manager().await?)
                .await
        };
        timeout(TYPING_PUBLISH_TIMEOUT, operation)
            .await
            .map_err(|_| TypingUnavailable)?
            .map_err(|_| TypingUnavailable)
    }
}

fn member(route: Route) -> String {
    format!("{}:{}", route.node, route.connection)
}

fn routes_key(group: GroupTyping) -> String {
    format!(
        "{KEY_PREFIX}:group:{{{}}}:typing:{}",
        group.dialog_id, group.revision
    )
}

pub(super) fn revision_key(dialog: Uuid) -> String {
    format!("{KEY_PREFIX}:group:{{{dialog}}}:revision")
}

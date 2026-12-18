use std::time::Duration;

use redis::Script;
use serde::Deserialize;
use tokio::time::timeout;
use uuid::Uuid;

use super::{KEY_PREFIX, VALKEY_TIMEOUT, Valkey};
use crate::application::{
    ports::{PresenceOperation, PresenceRegistry, PresenceUnavailable},
    presence::{Activity, Change, LiveSnapshot},
    realtime::Route,
};

const FLUSH_LIMIT: usize = 100;
const CLAIM_MILLIS: u64 = 5_000;

pub(super) struct PresenceScripts {
    snapshot: Script,
    collect: Script,
    confirm: Script,
}

impl PresenceScripts {
    pub fn new() -> Self {
        Self {
            snapshot: Script::new(concat!(
                include_str!("../presence/common.lua"),
                "\n",
                include_str!("../presence/snapshot.lua")
            )),
            collect: Script::new(concat!(
                include_str!("../presence/common.lua"),
                "\n",
                include_str!("../presence/collect.lua")
            )),
            confirm: Script::new(concat!(
                include_str!("../presence/common.lua"),
                "\n",
                include_str!("../presence/confirm.lua")
            )),
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub(super) struct PresenceDelivery {
    user_id: Uuid,
    online: bool,
    last_seen_at: Option<i64>,
    revision: u64,
}

impl From<PresenceDelivery> for Change {
    fn from(delivery: PresenceDelivery) -> Self {
        Self {
            activity: Activity {
                user_id: delivery.user_id,
                online: delivery.online,
                last_seen_at: delivery.last_seen_at,
                expires_in_ms: None,
            },
            revision: delivery.revision,
        }
    }
}

impl PresenceRegistry for Valkey {
    fn snapshot<'a>(
        &'a self,
        users: &'a [Uuid],
        watcher: Option<(Route, Duration)>,
    ) -> PresenceOperation<'a, LiveSnapshot> {
        Box::pin(async move {
            let scripts = self.presence.as_ref().ok_or(PresenceUnavailable)?;
            let (member, ttl) = watcher.map_or_else(
                || (String::new(), 0),
                |(route, duration)| {
                    (
                        watcher_member(route),
                        u64::try_from(duration.as_millis()).unwrap_or(u64::MAX),
                    )
                },
            );
            let (revision, values): (u64, Vec<(u64, i64)>) = run(async {
                let mut script = scripts.snapshot.prepare_invoke();
                script.arg(member).arg(ttl);
                for user in users {
                    script.arg(user.to_string());
                }
                script.invoke_async(&mut self.manager().await?).await
            })
            .await?;
            if users.len() != values.len() {
                return Err(PresenceUnavailable);
            }
            let activities = users
                .iter()
                .zip(values)
                .map(|(&user_id, (remaining, last_seen))| Activity {
                    user_id,
                    online: remaining > 0,
                    last_seen_at: (last_seen > 0).then_some(last_seen),
                    expires_in_ms: (remaining > 0).then_some(remaining),
                })
                .collect();
            Ok(LiveSnapshot {
                revision,
                activities,
            })
        })
    }

    fn unwatch<'a>(&'a self, subjects: &'a [Uuid], route: Route) -> PresenceOperation<'a, ()> {
        Box::pin(async move {
            if subjects.is_empty() {
                return Ok(());
            }
            let member = watcher_member(route);
            run(async {
                let mut pipe = redis::pipe();
                for subject in subjects {
                    pipe.cmd("ZREM")
                        .arg(format!("{KEY_PREFIX}:user:{{{subject}}}:presence-watchers"))
                        .arg(&member)
                        .ignore();
                }
                pipe.query_async::<()>(&mut self.manager().await?).await
            })
            .await
        })
    }

    fn collect(&self, claim: Uuid) -> PresenceOperation<'_, Vec<(Uuid, i64)>> {
        Box::pin(async move {
            let scripts = self.presence.as_ref().ok_or(PresenceUnavailable)?;
            let rows: Vec<(String, i64)> = run(async {
                scripts
                    .collect
                    .arg(claim.to_string())
                    .arg(FLUSH_LIMIT)
                    .arg(CLAIM_MILLIS)
                    .invoke_async(&mut self.manager().await?)
                    .await
            })
            .await?;
            rows.into_iter()
                .map(|(user, stamp)| Ok((user.parse().map_err(|_| PresenceUnavailable)?, stamp)))
                .collect()
        })
    }

    fn confirm<'a>(&'a self, claim: Uuid, records: &'a [(Uuid, i64)]) -> PresenceOperation<'a, ()> {
        Box::pin(async move {
            let scripts = self.presence.as_ref().ok_or(PresenceUnavailable)?;
            run(async {
                let mut script = scripts.confirm.prepare_invoke();
                script.arg(claim.to_string());
                for (user, stamp) in records {
                    script.arg(user.to_string()).arg(*stamp);
                }
                script.invoke_async(&mut self.manager().await?).await
            })
            .await
        })
    }
}

async fn run<T>(
    operation: impl Future<Output = redis::RedisResult<T>>,
) -> Result<T, PresenceUnavailable> {
    timeout(VALKEY_TIMEOUT, operation)
        .await
        .map_err(|_| PresenceUnavailable)?
        .map_err(|_| PresenceUnavailable)
}

fn watcher_member(route: Route) -> String {
    format!("{}:{}", route.node, route.connection)
}

use std::{collections::HashMap, future::Future, pin::Pin, time::Duration};

use uuid::Uuid;

use super::{
    presence::{Audience, DirectPage, LiveSnapshot},
    realtime::Route,
    typing::{GroupTyping, TypingAudience, TypingChange},
};
use crate::domain::{Command, Session};

pub(crate) type JournalRead<'a> =
    Pin<Box<dyn Future<Output = Result<super::sync::Page, super::sync::ReadError>> + Send + 'a>>;

pub(crate) trait Journal: Send + Sync {
    fn read<'a>(&'a self, token: &'a str, cursor: Option<&'a str>) -> JournalRead<'a>;
}

pub(crate) trait VerifyAccessToken: Send + Sync {
    fn verify(&self, token: &str) -> Option<Session>;
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum PublishError {
    Busy,
    Unavailable,
    RateLimited(u64),
}

pub(crate) trait CommandLimiter: Send + Sync {
    fn reserve(
        &self,
        user: Uuid,
        connection: Uuid,
        command: Uuid,
    ) -> Pin<Box<dyn Future<Output = Result<(), PublishError>> + Send + '_>>;
}

pub(crate) trait CommandPublisher: Send + Sync {
    fn publish(
        &self,
        command: Command,
    ) -> Pin<Box<dyn Future<Output = Result<(), PublishError>> + Send + '_>>;
}

#[derive(Debug)]
pub(crate) struct TypingUnavailable;

pub(crate) type TypingOperation<'a, T> =
    Pin<Box<dyn Future<Output = Result<T, TypingUnavailable>> + Send + 'a>>;

pub(crate) trait TypingAudienceLookup: Send + Sync {
    fn find<'a>(
        &'a self,
        dialog_id: Uuid,
        actor_id: Uuid,
        access_token: &'a str,
    ) -> TypingOperation<'a, Option<TypingAudience>>;
}

pub(crate) trait TypingPublisher: Send + Sync {
    fn publish_typing(&self, recipient: Uuid, change: TypingChange) -> TypingOperation<'_, ()>;

    fn publish_group(&self, group: GroupTyping, change: TypingChange) -> TypingOperation<'_, ()>;

    fn watch_group(
        &self,
        group: GroupTyping,
        route: Route,
        renew: bool,
    ) -> TypingOperation<'_, bool>;

    fn unwatch_group(&self, group: GroupTyping, route: Route) -> TypingOperation<'_, ()>;
}

#[derive(Debug)]
pub(crate) struct PresenceUnavailable;

pub(crate) type PresenceOperation<'a, T> =
    Pin<Box<dyn Future<Output = Result<T, PresenceUnavailable>> + Send + 'a>>;

pub(crate) trait PresenceAudience: Send + Sync {
    fn audience<'a>(
        &'a self,
        dialog_id: Uuid,
        actor_id: Uuid,
        access_token: &'a str,
    ) -> PresenceOperation<'a, Option<Audience>>;

    fn direct_page<'a>(
        &'a self,
        actor_id: Uuid,
        token: &'a str,
        cursor: Option<&'a str>,
    ) -> PresenceOperation<'a, DirectPage>;
}

pub(crate) trait PresenceRegistry: Send + Sync {
    fn snapshot<'a>(
        &'a self,
        users: &'a [Uuid],
        watcher: Option<(Route, Duration)>,
    ) -> PresenceOperation<'a, LiveSnapshot>;

    fn unwatch<'a>(&'a self, subjects: &'a [Uuid], route: Route) -> PresenceOperation<'a, ()>;

    fn collect(&self, claim: Uuid) -> PresenceOperation<'_, Vec<(Uuid, i64)>>;

    fn confirm<'a>(&'a self, claim: Uuid, records: &'a [(Uuid, i64)]) -> PresenceOperation<'a, ()>;
}

pub(crate) trait LastSeenStore: Send + Sync {
    fn read<'a>(&'a self, users: &'a [Uuid]) -> PresenceOperation<'a, HashMap<Uuid, Option<i64>>>;

    fn record<'a>(&'a self, records: &'a [(Uuid, i64)]) -> PresenceOperation<'a, ()>;
}

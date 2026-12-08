use std::{future::Future, pin::Pin};

use uuid::Uuid;

use super::typing::TypingChange;
use crate::domain::{Command, Session};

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

pub(crate) trait DirectPeerLookup: Send + Sync {
    fn find<'a>(
        &'a self,
        dialog_id: Uuid,
        actor_id: Uuid,
        access_token: &'a str,
    ) -> TypingOperation<'a, Option<Uuid>>;
}

pub(crate) trait TypingPublisher: Send + Sync {
    fn publish_typing(&self, recipient: Uuid, change: TypingChange) -> TypingOperation<'_, ()>;
}

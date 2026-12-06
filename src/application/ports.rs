use std::{future::Future, pin::Pin};

use uuid::Uuid;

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

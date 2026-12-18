use std::{
    sync::Arc,
    time::{Duration, Instant},
};

use uuid::Uuid;

use super::{
    ports::{TypingAudienceLookup, TypingPublisher, TypingUnavailable},
    realtime::Route,
};

const REFRESH_INTERVAL: Duration = Duration::from_secs(3);
const TTL_MILLIS: i64 = 5_000;

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub(crate) struct GroupTyping {
    pub dialog_id: Uuid,
    pub revision: u64,
}

#[derive(Clone, Copy)]
pub(crate) enum TypingAudience {
    Direct(Uuid),
    Group(GroupTyping),
}

#[derive(Clone, Copy)]
pub(crate) struct TypingChange {
    pub dialog_id: Uuid,
    pub group_revision: Option<u64>,
    pub user_id: Uuid,
    pub lease_id: Uuid,
    pub started: bool,
    pub expires_at: i64,
}

pub(crate) struct Typing {
    audiences: Arc<dyn TypingAudienceLookup>,
    publisher: Arc<dyn TypingPublisher>,
}

pub(crate) struct TypingWatch {
    pub dialog_id: Uuid,
    audience: TypingAudience,
    lease_id: Uuid,
    last_start: Option<Instant>,
    active: bool,
}

impl TypingWatch {
    pub fn peer(&self) -> Option<Uuid> {
        match self.audience {
            TypingAudience::Direct(peer) => Some(peer),
            TypingAudience::Group(_) => None,
        }
    }

    pub fn group(&self) -> Option<GroupTyping> {
        match self.audience {
            TypingAudience::Direct(_) => None,
            TypingAudience::Group(group) => Some(group),
        }
    }
}

impl Typing {
    pub fn new(
        audiences: Arc<dyn TypingAudienceLookup>,
        publisher: Arc<dyn TypingPublisher>,
    ) -> Self {
        Self {
            audiences,
            publisher,
        }
    }

    pub async fn watch(
        &self,
        dialog_id: Uuid,
        route: Route,
        access_token: &str,
    ) -> Result<Option<TypingWatch>, TypingUnavailable> {
        let Some(audience) = self
            .audiences
            .find(dialog_id, route.user, access_token)
            .await?
        else {
            return Ok(None);
        };
        if let TypingAudience::Group(group) = audience
            && !self.publisher.watch_group(group, route, false).await?
        {
            return Ok(None);
        }
        Ok(Some(TypingWatch {
            dialog_id,
            audience,
            lease_id: Uuid::now_v7(),
            last_start: None,
            active: false,
        }))
    }

    pub async fn refresh_group(
        &self,
        group: GroupTyping,
        route: Route,
    ) -> Result<bool, TypingUnavailable> {
        self.publisher.watch_group(group, route, true).await
    }

    pub async fn unwatch_group(
        &self,
        group: GroupTyping,
        route: Route,
    ) -> Result<(), TypingUnavailable> {
        self.publisher.unwatch_group(group, route).await
    }

    pub async fn update(
        &self,
        watch: &mut TypingWatch,
        actor_id: Uuid,
        started: bool,
        now: Instant,
        timestamp: i64,
    ) -> Result<(), TypingUnavailable> {
        if started {
            if watch
                .last_start
                .is_some_and(|last| now.duration_since(last) < REFRESH_INTERVAL)
            {
                return Ok(());
            }
            watch.last_start = Some(now);
        } else if !watch.active {
            return Ok(());
        }
        watch.active = started;
        let change = TypingChange {
            dialog_id: watch.dialog_id,
            group_revision: watch.group().map(|group| group.revision),
            user_id: actor_id,
            lease_id: watch.lease_id,
            started,
            expires_at: timestamp + if started { TTL_MILLIS } else { 0 },
        };
        match watch.audience {
            TypingAudience::Direct(peer) => self.publisher.publish_typing(peer, change).await,
            TypingAudience::Group(group) => self.publisher.publish_group(group, change).await,
        }
    }
}

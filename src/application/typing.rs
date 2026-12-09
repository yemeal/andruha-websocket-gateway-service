use std::{
    sync::Arc,
    time::{Duration, Instant},
};

use uuid::Uuid;

use super::ports::{DirectPeerLookup, TypingPublisher, TypingUnavailable};

const REFRESH_INTERVAL: Duration = Duration::from_secs(3);
const TTL_MILLIS: i64 = 5_000;

#[derive(Clone, Copy)]
pub(crate) struct TypingChange {
    pub dialog_id: Uuid,
    pub user_id: Uuid,
    pub lease_id: Uuid,
    pub started: bool,
    pub expires_at: i64,
}

pub(crate) struct Typing {
    peers: Arc<dyn DirectPeerLookup>,
    publisher: Arc<dyn TypingPublisher>,
}

pub(crate) struct TypingWatch {
    pub dialog_id: Uuid,
    peer_id: Uuid,
    lease_id: Uuid,
    last_start: Option<Instant>,
    active: bool,
}

impl Typing {
    pub fn new(peers: Arc<dyn DirectPeerLookup>, publisher: Arc<dyn TypingPublisher>) -> Self {
        Self { peers, publisher }
    }

    pub async fn watch(
        &self,
        dialog_id: Uuid,
        actor_id: Uuid,
        access_token: &str,
    ) -> Result<Option<TypingWatch>, TypingUnavailable> {
        Ok(self
            .peers
            .find(dialog_id, actor_id, access_token)
            .await?
            .map(|peer_id| TypingWatch {
                dialog_id,
                peer_id,
                lease_id: Uuid::now_v7(),
                last_start: None,
                active: false,
            }))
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
            user_id: actor_id,
            lease_id: watch.lease_id,
            started,
            expires_at: timestamp + if started { TTL_MILLIS } else { 0 },
        };
        self.publisher.publish_typing(watch.peer_id, change).await
    }
}

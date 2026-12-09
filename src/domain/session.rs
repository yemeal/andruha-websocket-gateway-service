use std::time::Instant;

use uuid::Uuid;

pub(crate) struct Session {
    pub actor_id: Uuid,
    pub expires_at: Instant,
}

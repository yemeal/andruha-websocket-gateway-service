use std::sync::atomic::{AtomicBool, Ordering};

use tokio_util::{sync::CancellationToken, task::TaskTracker};

#[derive(Default)]
pub(crate) struct Lifecycle {
    ready: AtomicBool,
    dependency_unavailable: AtomicBool,
    kafka_unavailable: AtomicBool,
    pub stopping: CancellationToken,
    pub sessions: TaskTracker,
}

impl Lifecycle {
    pub fn is_ready(&self) -> bool {
        self.ready.load(Ordering::Acquire)
            && !self.dependency_unavailable.load(Ordering::Acquire)
            && !self.kafka_unavailable.load(Ordering::Acquire)
            && !self.stopping.is_cancelled()
    }

    pub fn start(&self) {
        self.ready.store(true, Ordering::Release);
    }

    pub fn set_dependency_unavailable(&self, unavailable: bool) {
        self.dependency_unavailable
            .store(unavailable, Ordering::Release);
    }

    pub fn set_kafka_unavailable(&self, unavailable: bool) {
        self.kafka_unavailable.store(unavailable, Ordering::Release);
    }

    pub fn stop(&self) {
        self.stopping.cancel();
        self.sessions.close();
    }
}

#[cfg(test)]
mod tests {
    use super::Lifecycle;

    #[test]
    fn both_dependencies_must_recover_and_shutdown_is_final() {
        let lifecycle = Lifecycle::default();
        assert!(!lifecycle.is_ready());
        lifecycle.start();
        assert!(lifecycle.is_ready());

        lifecycle.set_dependency_unavailable(true);
        lifecycle.set_kafka_unavailable(true);
        lifecycle.set_dependency_unavailable(false);
        assert!(!lifecycle.is_ready());
        lifecycle.set_kafka_unavailable(false);
        assert!(lifecycle.is_ready());

        lifecycle.stop();
        lifecycle.set_dependency_unavailable(false);
        lifecycle.set_kafka_unavailable(false);
        assert!(!lifecycle.is_ready());
        assert!(lifecycle.stopping.is_cancelled());
        assert!(lifecycle.sessions.is_closed());
    }
}

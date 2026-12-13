use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use rdkafka::Message;
use tokio::time;
use tokio_util::sync::CancellationToken;

use crate::{
    ServiceError,
    application::{realtime::Delivery, typing::GroupTyping},
    core::{lifecycle::Lifecycle, settings::KafkaSettings},
    infrastructure::{
        kafka_events::{EventReader, EventTopicProbe, dispatch_event},
        valkey::Valkey,
    },
};

const RETRY_DELAY: Duration = Duration::from_secs(1);
const READY_INTERVAL: Duration = Duration::from_secs(1);
const ROUTING_ATTEMPTS: u32 = 3;

pub(crate) fn start(
    lifecycle: Arc<Lifecycle>,
    kafka: KafkaSettings,
    group: String,
    valkey: Arc<Valkey>,
) -> Result<(), ServiceError> {
    let assigned = Arc::new(AtomicBool::new(false));
    let reader = EventReader::new(&kafka, &group, assigned.clone())?;
    lifecycle.set_dependency_unavailable(true);
    lifecycle.sessions.spawn(report_readiness(
        lifecycle.clone(),
        assigned.clone(),
        reader.readiness_probe(),
        valkey.clone(),
    ));
    lifecycle.sessions.spawn(supervise(
        lifecycle.stopping.clone(),
        kafka,
        group,
        assigned,
        valkey,
        reader,
    ));
    Ok(())
}

async fn report_readiness(
    lifecycle: Arc<Lifecycle>,
    assigned: Arc<AtomicBool>,
    topic: EventTopicProbe,
    valkey: Arc<Valkey>,
) {
    let mut tick = time::interval(READY_INTERVAL);
    tick.set_missed_tick_behavior(time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            _ = lifecycle.stopping.cancelled() => return,
            _ = tick.tick() => {}
        }
        let available = assigned.load(Ordering::Acquire)
            && valkey.is_available().await
            && topic.is_available().await
            && assigned.load(Ordering::Acquire);
        lifecycle.set_dependency_unavailable(!available);
    }
}

async fn supervise(
    stopping: CancellationToken,
    kafka: KafkaSettings,
    group: String,
    assigned: Arc<AtomicBool>,
    valkey: Arc<Valkey>,
    mut reader: EventReader,
) {
    loop {
        let result = consume(&reader, &valkey, &stopping).await;
        assigned.store(false, Ordering::Release);
        drop(reader);
        match result {
            Ok(()) => return,
            Err(error) => tracing::warn!(%error, "websocket_event_consumer_restarting"),
        }
        reader = loop {
            tokio::select! {
                _ = stopping.cancelled() => return,
                _ = time::sleep(RETRY_DELAY) => {}
            }
            match EventReader::new(&kafka, &group, assigned.clone()) {
                Ok(reader) => break reader,
                Err(error) => tracing::warn!(%error, "websocket_event_consumer_unavailable"),
            }
        };
    }
}

async fn consume(
    reader: &EventReader,
    valkey: &Valkey,
    stopping: &CancellationToken,
) -> Result<(), ServiceError> {
    loop {
        let record = tokio::select! {
            biased;
            _ = stopping.cancelled() => return Ok(()),
            record = reader.receive() => record?,
        };
        match dispatch_event::for_delivery(record.key(), record.payload().unwrap_or_default()) {
            Ok(event) => {
                let delivery = Delivery {
                    target_user: event.target_user,
                    notice: event.notice,
                };
                route_with_retry(valkey, &delivery, event.group_revision).await;
            }
            Err(failure) => reader.quarantine(&record, failure).await?,
        }
        reader.acknowledge(&record)?;
    }
}

async fn route_with_retry(valkey: &Valkey, delivery: &Delivery, group: Option<GroupTyping>) {
    for attempt in 1..=ROUTING_ATTEMPTS {
        if let Ok(recipients) = valkey.route(delivery, group).await {
            tracing::debug!(recipients, "websocket_event_routing_completed");
            return;
        }
        if attempt < ROUTING_ATTEMPTS {
            let jitter = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_or(0, |time| u64::from(time.subsec_nanos() % 100));
            time::sleep(Duration::from_millis(u64::from(attempt) * 100 + jitter)).await;
        }
    }
    // The durable sync projection is already available in Messages.
    tracing::warn!(
        reason = "registry_unavailable",
        "websocket_event_routing_dropped"
    );
}

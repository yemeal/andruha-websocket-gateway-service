use std::{
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use base64::{Engine, engine::general_purpose::STANDARD};
use rdkafka::{
    ClientConfig, ClientContext, Message,
    consumer::{BaseConsumer, CommitMode, Consumer, ConsumerContext, Rebalance, StreamConsumer},
    message::BorrowedMessage,
    producer::{FutureProducer, FutureRecord, Producer},
};
use serde_json::json;
use uuid::Uuid;

use self::dispatch_event::InvalidEvent;
use crate::{ServiceError, core::settings::KafkaSettings};

pub(crate) mod dispatch_event;

const EVENTS: &str = "messaging.events.v1";
const EVENTS_DLQ: &str = "messaging.events.v1.dlq";
const CONSUMER: &str = "andruha-websocket-gateway-event-dispatcher";
const METADATA_TIMEOUT: Duration = Duration::from_secs(2);
const DEAD_LETTER_NAMESPACE: Uuid = Uuid::from_u128(0xe4b84d0e_a47c_4b1a_b11f_3c94836a7cdf);

struct GroupState(Arc<AtomicBool>);

impl ClientContext for GroupState {}

impl ConsumerContext for GroupState {
    fn pre_rebalance(&self, _: &BaseConsumer<Self>, _: &Rebalance<'_>) {
        self.0.store(false, Ordering::Release);
    }

    fn post_rebalance(&self, _: &BaseConsumer<Self>, rebalance: &Rebalance<'_>) {
        self.0
            .store(matches!(rebalance, Rebalance::Assign(_)), Ordering::Release);
    }
}

pub(crate) struct EventReader {
    consumer: StreamConsumer<GroupState>,
    dead_letters: FutureProducer,
}

pub(crate) struct EventTopicProbe(FutureProducer);

impl EventTopicProbe {
    pub async fn is_available(&self) -> bool {
        let client = self.0.clone();
        tokio::task::spawn_blocking(move || {
            client
                .client()
                .fetch_metadata(Some(EVENTS), METADATA_TIMEOUT)
                .is_ok_and(|metadata| {
                    metadata.topics().iter().any(|topic| {
                        topic.name() == EVENTS
                            && topic.error().is_none()
                            && !topic.partitions().is_empty()
                            && topic.partitions().iter().all(|partition| {
                                partition.leader() >= 0 && partition.error().is_none()
                            })
                    })
                })
        })
        .await
        .unwrap_or(false)
    }
}

impl EventReader {
    pub fn new(
        settings: &KafkaSettings,
        group: &str,
        assigned: Arc<AtomicBool>,
    ) -> Result<Self, ServiceError> {
        let config = client_config(settings)?;
        let consumer: StreamConsumer<GroupState> = config
            .clone()
            .set("group.id", group)
            .set("group.protocol", "classic")
            .set("allow.auto.create.topics", "false")
            .set("auto.offset.reset", "earliest")
            .set("enable.auto.commit", "false")
            .set("enable.auto.offset.store", "false")
            .set("session.timeout.ms", "10000")
            .set("max.poll.interval.ms", "30000")
            .create_with_context(GroupState(assigned))?;
        let dead_letters = config
            .clone()
            .set("acks", "all")
            .set("enable.idempotence", "true")
            .set("allow.auto.create.topics", "false")
            .set("message.timeout.ms", "4000")
            .set("message.max.bytes", "2097152")
            .create()?;
        consumer.subscribe(&[EVENTS])?;
        Ok(Self {
            consumer,
            dead_letters,
        })
    }

    pub fn readiness_probe(&self) -> EventTopicProbe {
        EventTopicProbe(self.dead_letters.clone())
    }

    pub async fn receive(&self) -> Result<BorrowedMessage<'_>, ServiceError> {
        Ok(self.consumer.recv().await?)
    }

    pub fn acknowledge(&self, record: &BorrowedMessage<'_>) -> Result<(), ServiceError> {
        // A failed commit ends this consumer before any later offset can be acknowledged.
        tokio::task::block_in_place(|| self.consumer.commit_message(record, CommitMode::Sync))?;
        Ok(())
    }

    pub async fn quarantine(
        &self,
        record: &BorrowedMessage<'_>,
        failure: InvalidEvent,
    ) -> Result<(), ServiceError> {
        let source_key = format!(
            "{}:{}:{}",
            record.topic(),
            record.partition(),
            record.offset()
        );
        let id = Uuid::new_v5(&DEAD_LETTER_NAMESPACE, source_key.as_bytes());
        let key = record.key();
        let value = json!({
            "deadLetterId": id,
            "failedAt": chrono::Utc::now().to_rfc3339(),
            "consumer": CONSUMER,
            "source": {
                "topic": record.topic(), "partition": record.partition(), "offset": record.offset(),
                "keyBase64": key.map(|key| STANDARD.encode(key)),
            },
            "failure": {"code": failure.code, "stage": failure.stage, "retryable": false},
            "originalValueBase64": STANDARD.encode(record.payload().unwrap_or_default()),
        });
        let payload = serde_json::to_vec(&value)?;
        let mut dead_letter = FutureRecord::to(EVENTS_DLQ).payload(&payload);
        if let Some(key) = key {
            dead_letter = dead_letter.key(key);
        }
        self.dead_letters
            .send(dead_letter, Duration::ZERO)
            .await
            .map_err(|(error, _)| error)?;
        tracing::warn!(
            code = failure.code,
            stage = failure.stage,
            "websocket_event_quarantined"
        );
        Ok(())
    }
}

fn client_config(settings: &KafkaSettings) -> Result<ClientConfig, ServiceError> {
    let mut config = ClientConfig::new();
    config
        .set("client.id", CONSUMER)
        .set("socket.timeout.ms", "3000");
    match settings {
        KafkaSettings::Loopback(servers) => {
            if servers.iter().any(|server| {
                !server
                    .parse::<SocketAddr>()
                    .is_ok_and(|address| address.ip().is_loopback())
            }) {
                return Err("isolated Kafka requires loopback bootstrap addresses".into());
            }
            config
                .set("bootstrap.servers", servers.join(","))
                .set("security.protocol", "PLAINTEXT");
        }
        KafkaSettings::Scram {
            servers,
            username,
            password,
            mechanism,
            ca,
        } => {
            if !matches!(mechanism.as_str(), "SCRAM-SHA-256" | "SCRAM-SHA-512") {
                return Err("KAFKA_SASL_MECHANISM must be SCRAM-SHA-256 or SCRAM-SHA-512".into());
            }
            config
                .set("bootstrap.servers", servers.join(","))
                .set("security.protocol", "SASL_SSL")
                .set("sasl.mechanism", mechanism)
                .set("sasl.username", username)
                .set("sasl.password", password)
                .set("ssl.endpoint.identification.algorithm", "https");
            if let Some(ca) = ca {
                let path = ca.to_str().ok_or("KAFKA_SSL_CA_FILE must be UTF-8")?;
                config.set("ssl.ca.location", path);
            }
        }
    }
    Ok(config)
}

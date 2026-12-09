use std::{future::Future, io, net::SocketAddr, path::Path, pin::Pin, sync::Arc, time::Duration};

use chrono::{DateTime, SecondsFormat, Utc};
use rskafka::{
    client::{
        ClientBuilder, Credentials, SaslConfig,
        partition::{Compression, OffsetAt, PartitionClient, UnknownTopicHandling},
    },
    record::Record,
};
use rustls::{
    ClientConfig, RootCertStore,
    pki_types::{CertificateDer, pem::PemObject},
};
use serde_json::json;
use tokio::{
    sync::Semaphore,
    time::{self, timeout},
};

use crate::{
    ServiceError,
    application::ports::{CommandPublisher, PublishError},
    core::lifecycle::Lifecycle,
    domain::{Command, CommandPayload, ReceiptKind},
};

const TOPIC: &str = "messaging.commands.v1";
const PRODUCER: &str = "andruha-websocket-gateway-service";
const MAX_PENDING_PUBLISHES: usize = 32;
const PUBLISH_TIMEOUT: Duration = Duration::from_secs(3);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const READY_INTERVAL: Duration = Duration::from_secs(1);

pub(crate) struct KafkaPublisher {
    partitions: Vec<PartitionClient>,
    capacity: Semaphore,
}

impl KafkaPublisher {
    pub async fn on_loopback(brokers: Vec<SocketAddr>) -> Result<Self, ServiceError> {
        if brokers.is_empty() || brokers.iter().any(|broker| !broker.ip().is_loopback()) {
            return Err("isolated Kafka requires loopback bootstrap addresses".into());
        }
        let servers = brokers
            .into_iter()
            .map(|broker| broker.to_string())
            .collect();
        Self::connect(ClientBuilder::new(servers)).await
    }

    pub async fn with_scram(
        brokers: Vec<String>,
        username: String,
        password: String,
        mechanism: &str,
        ca_file: Option<&Path>,
    ) -> Result<Self, ServiceError> {
        let credentials = Credentials::new(username, password);
        let sasl = match mechanism {
            "SCRAM-SHA-256" => SaslConfig::ScramSha256(credentials),
            "SCRAM-SHA-512" => SaslConfig::ScramSha512(credentials),
            _ => return Err("KAFKA_SASL_MECHANISM must be SCRAM-SHA-256 or SCRAM-SHA-512".into()),
        };
        let builder = ClientBuilder::new(brokers)
            .sasl_config(sasl)
            .tls_config(Arc::new(tls_config(ca_file)?));
        Self::connect(builder).await
    }

    async fn connect(builder: ClientBuilder) -> Result<Self, ServiceError> {
        timeout(CONNECT_TIMEOUT, async move {
            let client = builder.client_id(PRODUCER).build().await?;
            let topic = client
                .list_topics()
                .await?
                .into_iter()
                .find(|topic| topic.name == TOPIC && !topic.partitions.is_empty())
                .ok_or_else(|| io::Error::other("Kafka command topic is missing"))?;
            let mut partitions = Vec::with_capacity(topic.partitions.len());
            for partition in topic.partitions {
                partitions.push(
                    client
                        .partition_client(TOPIC, partition, UnknownTopicHandling::Error)
                        .await?,
                );
            }
            Ok(Self {
                partitions,
                capacity: Semaphore::new(MAX_PENDING_PUBLISHES),
            })
        })
        .await?
    }

    pub fn start_readiness_probe(self: Arc<Self>, lifecycle: Arc<Lifecycle>) {
        lifecycle.sessions.clone().spawn(async move {
            let probe = async {
                let mut tick = time::interval(READY_INTERVAL);
                tick.set_missed_tick_behavior(time::MissedTickBehavior::Delay);
                loop {
                    tick.tick().await;
                    lifecycle.set_kafka_unavailable(!self.is_available().await);
                }
            };
            tokio::select! {
                _ = lifecycle.stopping.cancelled() => {}
                _ = probe => {}
            }
        });
    }

    async fn is_available(&self) -> bool {
        let available = async {
            for partition in &self.partitions {
                if partition.get_offset(OffsetAt::Latest).await.is_err() {
                    return false;
                }
            }
            true
        };
        timeout(PUBLISH_TIMEOUT, available).await.unwrap_or(false)
    }
}

impl CommandPublisher for KafkaPublisher {
    fn publish(
        &self,
        command: Command,
    ) -> Pin<Box<dyn Future<Output = Result<(), PublishError>> + Send + '_>> {
        Box::pin(async move {
            let _permit = self
                .capacity
                .try_acquire()
                .map_err(|_| PublishError::Busy)?;
            let key = command.dialog_id.to_string().into_bytes();
            let index = (kafka_key_hash(&key) & 0x7fff_ffff) as usize % self.partitions.len();
            let record = encode_command(command, key);
            let publish = self.partitions[index].produce(vec![record], Compression::NoCompression);
            if matches!(timeout(PUBLISH_TIMEOUT, publish).await, Ok(Ok(offsets)) if offsets.len() == 1)
            {
                return Ok(());
            }
            tracing::warn!("websocket_kafka_command_unconfirmed");
            Err(PublishError::Unavailable)
        })
    }
}

fn tls_config(ca_file: Option<&Path>) -> Result<ClientConfig, ServiceError> {
    let mut roots = RootCertStore::empty();
    if let Some(path) = ca_file {
        for certificate in CertificateDer::pem_file_iter(path)? {
            roots.add(certificate?)?;
        }
        if roots.is_empty() {
            return Err("KAFKA_SSL_CA_FILE must contain a PEM certificate".into());
        }
    } else {
        roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    }
    Ok(
        ClientConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
            .with_safe_default_protocol_versions()?
            .with_root_certificates(roots)
            .with_no_client_auth(),
    )
}

fn encode_command(command: Command, key: Vec<u8>) -> Record {
    let command_type = crate::application::command_type(&command.payload);
    let timestamp = DateTime::<Utc>::from(command.issued_at);
    let payload = match command.payload {
        CommandPayload::Send {
            client_message_id,
            content,
        } => json!({
            "userId": command.actor_id,
            "dialogId": command.dialog_id,
            "clientMessageId": client_message_id,
            "text": content.text(),
            "attachmentIds": content.attachment_ids(),
        }),
        CommandPayload::Receipt {
            kind,
            through_message_id,
        } => json!({
            "userId": command.actor_id,
            "dialogId": command.dialog_id,
            "kind": match kind { ReceiptKind::Delivered => "DELIVERED", ReceiptKind::Read => "READ" },
            "throughMessageId": through_message_id,
        }),
    };
    let envelope = json!({
        "commandId": command.id,
        "commandType": command_type,
        "schemaVersion": 1,
        "issuedAt": timestamp.to_rfc3339_opts(SecondsFormat::Millis, true),
        "producer": PRODUCER,
        "correlationId": command.request_id,
        "payload": payload,
    });
    Record {
        key: Some(key),
        value: Some(envelope.to_string().into_bytes()),
        headers: Default::default(),
        timestamp,
    }
}

// The Kafka Java client's Murmur2 partition hash for a record key.
fn kafka_key_hash(key: &[u8]) -> u32 {
    const M: u32 = 0x5bd1_e995;
    let mut hash = 0x9747_b28c ^ (key.len() as u32);
    let (chunks, tail) = key.as_chunks::<4>();
    for &bytes in chunks {
        let value = u32::from_le_bytes(bytes).wrapping_mul(M);
        let value = (value ^ (value >> 24)).wrapping_mul(M);
        hash = hash.wrapping_mul(M) ^ value;
    }
    if !tail.is_empty() {
        let mut bytes = [0; 4];
        bytes[..tail.len()].copy_from_slice(tail);
        hash = (hash ^ u32::from_le_bytes(bytes)).wrapping_mul(M);
    }
    hash = (hash ^ (hash >> 13)).wrapping_mul(M);
    hash ^ (hash >> 15)
}

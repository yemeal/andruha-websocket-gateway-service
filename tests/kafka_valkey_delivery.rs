use std::{
    collections::HashMap,
    env,
    net::SocketAddr,
    process::{Child, Command},
    sync::Arc,
    time::Duration,
};

use andruha_websocket_gateway::{Application, HandshakePolicy};
use base64::{Engine, engine::general_purpose::STANDARD};
use futures_util::{SinkExt, StreamExt};
use jsonwebtoken::{Algorithm, DecodingKey, EncodingKey, Header, encode, get_current_timestamp};
use rdkafka::{
    ClientConfig, Offset, TopicPartitionList,
    consumer::{BaseConsumer, CommitMode, Consumer},
};
use rsa::{
    RsaPrivateKey,
    pkcs8::{EncodePrivateKey, EncodePublicKey, LineEnding},
};
use rskafka::{
    client::{
        Client, ClientBuilder,
        partition::{Compression, OffsetAt, PartitionClient, UnknownTopicHandling},
    },
    record::Record,
};
use serde_json::{Value, json};
use tokio::{
    net::{TcpListener, TcpStream},
    time::{sleep, timeout},
};
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream, connect_async,
    tungstenite::{Message, client::IntoClientRequest, http::header},
};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

const EVENTS: &str = "messaging.events.v1";
const DEAD_LETTERS: &str = "messaging.events.v1.dlq";
const PARTITION: i32 = 0;
const ORIGIN: &str = "http://localhost:5173";
const ISSUER: &str = "andruha-identity-service";
const KEY_ID: &str = "integration-identity";
const DEADLINE: Duration = Duration::from_secs(20);
const OFFSET_QUERY_TIMEOUT: Duration = Duration::from_secs(3);

type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;

#[tokio::test]
#[ignore = "requires isolated Kafka and Valkey in WS_TEST_KAFKA_BOOTSTRAP and WS_TEST_VALKEY_URL"]
async fn dispatcher_quarantines_unsupported_version_and_delivers_next_event_in_partition() {
    let valkey = env::var("WS_TEST_VALKEY_URL").unwrap();
    let broker = EventBroker::start(&valkey).await;
    let gateway = Gateway::start(&valkey).await;
    let user = Uuid::now_v7();
    let mut socket = gateway.connect(user).await;

    let mut unsupported = message_edit(user, Uuid::now_v7());
    unsupported["schemaVersion"] = json!(99);
    let edited_id = Uuid::now_v7();
    let records = broker
        .publish(user, &[unsupported.clone(), message_edit(user, edited_id)])
        .await;
    let (broker, dead_letter_key, dead_letter) = broker.dead_letter_for(records[0]).await;

    assert_eq!(dead_letter_key, Some(user.to_string().into_bytes()));
    assert_eq!(
        dead_letter["failure"],
        json!({"code": "event.unsupported_version", "stage": "UNSUPPORTED_VERSION", "retryable": false})
    );
    let original = STANDARD
        .decode(dead_letter["originalValueBase64"].as_str().unwrap())
        .unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&original).unwrap(),
        unsupported
    );
    assert_eq!(next_json(&mut socket).await, sync_notice(edited_id));
    broker.wait_for_commit(records[1] + 1).await;
}

#[tokio::test]
#[ignore = "requires isolated Kafka and Valkey in WS_TEST_KAFKA_BOOTSTRAP and WS_TEST_VALKEY_URL"]
async fn offline_event_is_committed_and_next_live_event_reaches_the_reconnected_socket() {
    let valkey = env::var("WS_TEST_VALKEY_URL").unwrap();
    let broker = EventBroker::start(&valkey).await;
    let gateway = Gateway::start(&valkey).await;
    let user = Uuid::now_v7();
    let offline = broker
        .publish(user, &[message_edit(user, Uuid::now_v7())])
        .await;
    broker.wait_for_commit(offline[0] + 1).await;

    let mut socket = gateway.connect(user).await;
    let live_id = Uuid::now_v7();
    let live = broker.publish(user, &[message_edit(user, live_id)]).await;

    assert_eq!(next_json(&mut socket).await, sync_notice(live_id));
    broker.wait_for_commit(live[0] + 1).await;
}

#[tokio::test]
#[ignore = "requires isolated Kafka and Valkey in WS_TEST_KAFKA_BOOTSTRAP and WS_TEST_VALKEY_URL"]
async fn persisted_result_reaches_both_sender_sockets_without_leaking_to_another_user() {
    let valkey = env::var("WS_TEST_VALKEY_URL").unwrap();
    let broker = EventBroker::start(&valkey).await;
    let first = Gateway::start(&valkey).await;
    let second = Gateway::start(&valkey).await;
    let sender = Uuid::now_v7();
    let peer = Uuid::now_v7();
    let mut sender_tab = first.connect(sender).await;
    let mut sender_phone = second.connect(sender).await;
    let mut peer_socket = second.connect(peer).await;
    let event_id = Uuid::now_v7();
    let request_id = Uuid::now_v7();
    let message_id = Uuid::now_v7();
    let client_message_id = Uuid::now_v7();
    let persisted = json!({
        "eventId": event_id,
        "eventType": "message.persisted.v1",
        "schemaVersion": 1,
        "occurredAt": "2026-12-01T10:00:00Z",
        "producer": "andruha-messages-dialogues-service",
        "correlationId": request_id,
        "payload": {
            "targetUserId": sender,
            "clientMessageId": client_message_id,
            "message": {
                "messageId": message_id, "senderId": sender, "dialogId": Uuid::now_v7(),
                "sentAt": "2026-12-01T10:00:00Z", "text": "sender's message", "attachments": [],
            },
        },
    });
    broker.publish(sender, &[persisted]).await;
    let peer_event = Uuid::now_v7();
    let later = broker
        .publish(peer, &[message_edit(peer, peer_event)])
        .await;

    let expected = json!({
        "type": "message.persisted.v1", "requestId": request_id, "eventId": event_id,
        "payload": {"messageId": message_id, "clientMessageId": client_message_id},
    });
    assert_eq!(next_json(&mut sender_tab).await, expected);
    assert_eq!(next_json(&mut sender_phone).await, expected);
    assert_eq!(next_json(&mut peer_socket).await, sync_notice(peer_event));
    broker.wait_for_commit(later[0] + 1).await;
}

fn message_edit(user: Uuid, event: Uuid) -> Value {
    json!({
        "eventId": event,
        "eventType": "message.edited.v1",
        "schemaVersion": 1,
        "occurredAt": "2026-12-01T10:00:00Z",
        "producer": "andruha-messages-dialogues-service",
        "correlationId": Uuid::now_v7(),
        "payload": {
            "targetUserId": user,
            "dialogId": Uuid::now_v7(),
            "messageId": Uuid::now_v7(),
            "position": 1,
            "version": 2,
            "isDeleted": false,
        }
    })
}

fn sync_notice(event: Uuid) -> Value {
    json!({"type": "sync.required.v1", "eventId": event})
}

struct EventBroker {
    partition: PartitionClient,
    observer: Arc<BaseConsumer>,
    dead_letters: Vec<(PartitionClient, i64)>,
    _dispatcher: Dispatcher,
}

impl EventBroker {
    async fn start(valkey: &str) -> Self {
        let address = env::var("WS_TEST_KAFKA_BOOTSTRAP").unwrap();
        let group = format!("ws-delivery-test-{}", Uuid::now_v7());
        let broker = timeout(DEADLINE, ClientBuilder::new(vec![address.clone()]).build())
            .await
            .expect("Kafka must answer bootstrap")
            .unwrap();
        let topic = timeout(DEADLINE, broker.list_topics())
            .await
            .expect("Kafka must list configured topics")
            .unwrap();
        let mut offsets = TopicPartitionList::new();
        let mut partition = None;
        let mut dead_letters = Vec::new();
        for topic in topic {
            if topic.name != EVENTS && topic.name != DEAD_LETTERS {
                continue;
            }
            for number in topic.partitions {
                let reader = partition_client(&broker, &topic.name, number).await;
                let end = timeout(DEADLINE, reader.get_offset(OffsetAt::Latest))
                    .await
                    .expect("Kafka must report the partition tail")
                    .unwrap();
                if topic.name == EVENTS {
                    offsets
                        .add_partition_offset(EVENTS, number, Offset::Offset(end))
                        .unwrap();
                    if number == PARTITION {
                        partition = Some(reader);
                    }
                } else {
                    dead_letters.push((reader, end));
                }
            }
        }
        assert!(!dead_letters.is_empty(), "the test DLQ must be provisioned");
        let observer: BaseConsumer = ClientConfig::new()
            .set("bootstrap.servers", &address)
            .set("group.id", &group)
            .set("enable.auto.commit", "false")
            .set("socket.timeout.ms", "5000")
            .create()
            .unwrap();
        let observer = tokio::task::spawn_blocking(move || {
            observer.assign(&offsets).unwrap();
            observer.commit(&offsets, CommitMode::Sync).unwrap();
            Arc::new(observer)
        })
        .await
        .unwrap();
        Self {
            partition: partition.expect("the test events topic must have partition 0"),
            observer,
            dead_letters,
            _dispatcher: Dispatcher::start(&address, valkey, &group),
        }
    }

    async fn publish(&self, user: Uuid, events: &[Value]) -> Vec<i64> {
        let records = events
            .iter()
            .map(|event| Record {
                key: Some(user.to_string().into_bytes()),
                value: Some(serde_json::to_vec(event).unwrap()),
                headers: Default::default(),
                timestamp: chrono::Utc::now(),
            })
            .collect();
        timeout(
            DEADLINE,
            self.partition.produce(records, Compression::NoCompression),
        )
        .await
        .expect("Kafka must accept the test events")
        .unwrap()
    }

    async fn wait_for_commit(&self, expected: i64) {
        timeout(DEADLINE, async {
            loop {
                let observer = self.observer.clone();
                let offset = tokio::task::spawn_blocking(move || {
                    let mut partitions = TopicPartitionList::new();
                    partitions.add_partition(EVENTS, PARTITION);
                    observer
                        .committed_offsets(partitions, OFFSET_QUERY_TIMEOUT)
                        .unwrap()
                        .find_partition(EVENTS, PARTITION)
                        .unwrap()
                        .offset()
                })
                .await
                .unwrap();
                if matches!(offset, Offset::Offset(offset) if offset >= expected) {
                    return;
                }
                sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("the dispatcher must commit through the test event");
    }

    async fn dead_letter_for(mut self, expected: i64) -> (Self, Option<Vec<u8>>, Value) {
        let (key, envelope) = timeout(DEADLINE, async {
            loop {
                for (reader, offset) in &mut self.dead_letters {
                    let (records, _) = reader.fetch_records(*offset, 0..65_536, 100).await.unwrap();
                    for entry in records {
                        *offset = entry.offset + 1;
                        let envelope: Value =
                            serde_json::from_slice(&entry.record.value.unwrap()).unwrap();
                        let source = &envelope["source"];
                        if source["topic"] == EVENTS
                            && source["partition"] == PARTITION
                            && source["offset"] == expected
                        {
                            return (entry.record.key, envelope);
                        }
                    }
                }
            }
        })
        .await
        .expect("Kafka must retain a DLQ record for the unsupported event");
        (self, key, envelope)
    }
}

async fn partition_client(broker: &Client, topic: &str, number: i32) -> PartitionClient {
    timeout(
        DEADLINE,
        broker.partition_client(topic, number, UnknownTopicHandling::Error),
    )
    .await
    .expect("Kafka must expose the configured partition")
    .unwrap()
}

struct Dispatcher(Child);

impl Dispatcher {
    fn start(broker: &str, valkey: &str, group: &str) -> Self {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        drop(listener);
        Self(
            Command::new(env!("CARGO_BIN_EXE_andruha-websocket-gateway"))
                .arg("event-dispatcher")
                .env("HOST", "127.0.0.1")
                .env("PORT", port.to_string())
                .env("WS_VALKEY_URL", valkey)
                .env("WS_KAFKA_BOOTSTRAP_SERVERS", broker)
                .env("WS_KAFKA_DISPATCHER_GROUP", group)
                .env("KAFKA_ALLOW_LOCAL_PLAINTEXT", "1")
                .spawn()
                .unwrap(),
        )
    }
}

impl Drop for Dispatcher {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

struct Gateway {
    address: SocketAddr,
    signing_key: EncodingKey,
    stopping: CancellationToken,
}

impl Gateway {
    async fn start(valkey: &str) -> Self {
        let key = RsaPrivateKey::new(&mut rand::rngs::OsRng, 2048).unwrap();
        let public = key
            .to_public_key()
            .to_public_key_pem(LineEnding::LF)
            .unwrap();
        let private = key.to_pkcs8_pem(LineEnding::LF).unwrap();
        let policy = HandshakePolicy::new(
            [ORIGIN.parse().unwrap()],
            HashMap::from([(
                KEY_ID.into(),
                DecodingKey::from_rsa_pem(public.as_bytes()).unwrap(),
            )]),
            ISSUER,
        )
        .unwrap();
        let app = Application::with_realtime(policy, valkey).await.unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let stopping = CancellationToken::new();
        tokio::spawn(app.serve(listener, stopping.clone().cancelled_owned()));
        Self {
            address,
            signing_key: EncodingKey::from_rsa_pem(private.as_bytes()).unwrap(),
            stopping,
        }
    }

    async fn connect(&self, user: Uuid) -> Socket {
        let mut header = Header::new(Algorithm::RS256);
        header.kid = Some(KEY_ID.into());
        header.typ = Some("at+jwt".into());
        let token = encode(
            &header,
            &json!({"iss": ISSUER, "sub": user, "aud": ["andruha-websocket-gateway-service"], "exp": get_current_timestamp() + 180}),
            &self.signing_key,
        )
        .unwrap();
        let mut request = format!("ws://{}/ws", self.address)
            .into_client_request()
            .unwrap();
        request
            .headers_mut()
            .insert(header::ORIGIN, ORIGIN.parse().unwrap());
        request.headers_mut().insert(
            header::COOKIE,
            format!("access_token={token}").parse().unwrap(),
        );
        let (mut socket, _) = timeout(DEADLINE, connect_async(request))
            .await
            .expect("the gateway must answer the authenticated handshake")
            .unwrap();
        assert_eq!(next_json(&mut socket).await["type"], "connection.ready.v1");
        socket
    }
}

impl Drop for Gateway {
    fn drop(&mut self) {
        self.stopping.cancel();
    }
}

async fn next_json(socket: &mut Socket) -> Value {
    timeout(DEADLINE, async {
        loop {
            match socket.next().await.unwrap().unwrap() {
                Message::Text(frame) => return serde_json::from_str(frame.as_str()).unwrap(),
                Message::Ping(_) => socket.flush().await.unwrap(),
                frame => panic!("expected a protocol message, received {frame:?}"),
            }
        }
    })
    .await
    .expect("the socket must receive the expected frame")
}

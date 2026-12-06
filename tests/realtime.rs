use std::{collections::HashMap, env, net::SocketAddr, time::Duration};

use andruha_websocket_gateway::{Application, HandshakePolicy};
use axum::http::header;
use futures_util::StreamExt;
use jsonwebtoken::{Algorithm, DecodingKey, EncodingKey, Header, encode, get_current_timestamp};
use rsa::{
    RsaPrivateKey,
    pkcs8::{EncodePrivateKey, EncodePublicKey, LineEnding},
};
use serde_json::{Value, json};
use tokio::{net::TcpListener, time::timeout};
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async};
use uuid::Uuid;

const ISSUER: &str = "andruha-identity-service";
const ORIGIN: &str = "https://messenger.test";
const DEADLINE: Duration = Duration::from_secs(15);
type Client = WebSocketStream<MaybeTlsStream<tokio::net::TcpStream>>;

#[tokio::test]
#[ignore = "requires an isolated Valkey in WS_TEST_VALKEY_URL"]
async fn authenticated_socket_receives_ready_after_route_registration() {
    let url = env::var("WS_TEST_VALKEY_URL").unwrap();
    let identity = RsaPrivateKey::new(&mut rand::rngs::OsRng, 2048).unwrap();
    let app = Application::with_realtime(policy(&identity), &url)
        .await
        .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (shutdown, stopped) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(app.serve(listener, async {
        let _ = stopped.await;
    }));

    let mut socket = connect(address, &identity, Uuid::now_v7()).await;
    let ready = next_json(&mut socket).await;
    assert_eq!(ready["type"], "connection.ready.v1");
    let connection = ready["payload"]["connectionId"].as_str().unwrap();
    assert!(connection.parse::<Uuid>().is_ok());

    socket.close(None).await.unwrap();
    shutdown.send(()).unwrap();
    server.await.unwrap().unwrap();
}

#[tokio::test]
#[ignore = "requires an isolated Valkey in WS_TEST_VALKEY_URL"]
async fn socket_route_is_registered_refreshed_by_pong_and_removed_on_close() {
    use futures_util::SinkExt;
    use redis::AsyncCommands;
    use tokio_tungstenite::tungstenite::Message;

    let url = env::var("WS_TEST_VALKEY_URL").unwrap();
    let client = redis::Client::open(url.as_str()).unwrap();
    let mut registry = timeout(DEADLINE, client.get_multiplexed_async_connection())
        .await
        .unwrap()
        .unwrap();
    let identity = RsaPrivateKey::new(&mut rand::rngs::OsRng, 2048).unwrap();
    let address = start_gateway(&identity, &url).await;
    let actor = Uuid::now_v7();
    let mut socket = connect(address, &identity, actor).await;

    let ready = next_json(&mut socket).await;
    assert_eq!(ready["type"], "connection.ready.v1");
    let connection = ready["payload"]["connectionId"].as_str().unwrap();
    let route_key = format!("andruha:ws:v1:user:{{{actor}}}:routes");
    let routes: Vec<(String, f64)> =
        timeout(DEADLINE, registry.zrange_withscores(&route_key, 0, -1))
            .await
            .unwrap()
            .unwrap();
    let [(route, original_expiry)] = routes.as_slice() else {
        panic!("the ready socket must have one registered route");
    };
    assert!(route.ends_with(&format!(":{connection}")));

    let ping = timeout(Duration::from_secs(40), socket.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(matches!(ping, Message::Ping(ref nonce) if !nonce.is_empty()));
    let ttl_before_pong: i64 = timeout(DEADLINE, registry.pttl(&route_key))
        .await
        .unwrap()
        .unwrap();
    assert!((1..75_000).contains(&ttl_before_pong));
    // Tungstenite queues a matching protocol Pong when it reads the Ping.
    timeout(DEADLINE, socket.flush()).await.unwrap().unwrap();

    let renewed_ttl: i64 = timeout(DEADLINE, async {
        loop {
            let expiry: Option<f64> = registry.zscore(&route_key, route).await.unwrap();
            if expiry.is_some_and(|expiry| expiry > *original_expiry) {
                return registry.pttl(&route_key).await.unwrap();
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("a matching Pong must renew the registered lease");
    assert!((ttl_before_pong + 1..=75_000).contains(&renewed_ttl));

    timeout(DEADLINE, socket.close(None))
        .await
        .unwrap()
        .unwrap();
    timeout(DEADLINE, async {
        loop {
            let remains: bool = registry.exists(&route_key).await.unwrap();
            if !remains {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("closing the socket must remove its route");
}

#[tokio::test]
#[ignore = "requires an isolated Valkey in WS_TEST_VALKEY_URL"]
async fn socket_without_a_matching_pong_closes_for_reconnect_and_removes_its_route() {
    use redis::AsyncCommands;
    use tokio_tungstenite::tungstenite::Message;

    let url = env::var("WS_TEST_VALKEY_URL").unwrap();
    let client = redis::Client::open(url.as_str()).unwrap();
    let mut registry = timeout(DEADLINE, client.get_multiplexed_async_connection())
        .await
        .unwrap()
        .unwrap();
    let identity = RsaPrivateKey::new(&mut rand::rngs::OsRng, 2048).unwrap();
    let address = start_gateway(&identity, &url).await;
    let actor = Uuid::now_v7();
    let mut socket = connect(address, &identity, actor).await;
    assert_eq!(next_json(&mut socket).await["type"], "connection.ready.v1");

    let route_key = format!("andruha:ws:v1:user:{{{actor}}}:routes");
    let registered: bool = timeout(DEADLINE, registry.exists(&route_key))
        .await
        .unwrap()
        .unwrap();
    assert!(registered);

    let ping = timeout(Duration::from_secs(40), socket.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(matches!(ping, Message::Ping(ref nonce) if !nonce.is_empty()));

    // Keep the socket unpolled so Tungstenite never sends its queued Pong.
    timeout(DEADLINE, async {
        loop {
            let remains: bool = registry.exists(&route_key).await.unwrap();
            if !remains {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("a socket missing its Pong must release its route before the lease expires");

    let frame = timeout(DEADLINE, socket.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let Message::Close(Some(close)) = frame else {
        panic!("the gateway must send a close frame after the heartbeat times out");
    };
    assert_eq!(u16::from(close.code), 1013);
    assert_eq!(close.reason.as_str(), "transport.heartbeat_timeout");
}

#[tokio::test]
#[ignore = "requires an isolated Valkey in WS_TEST_VALKEY_URL"]
async fn realtime_without_kafka_reports_that_commands_use_http() {
    let url = env::var("WS_TEST_VALKEY_URL").unwrap();
    let identity = RsaPrivateKey::new(&mut rand::rngs::OsRng, 2048).unwrap();
    let address = start_gateway(&identity, &url).await;
    let mut socket = connect(address, &identity, Uuid::now_v7()).await;

    let ready = next_json(&mut socket).await;
    assert_eq!(ready["type"], "connection.ready.v1");
    assert_eq!(ready["payload"]["sendAvailable"], false);
    assert_eq!(ready["payload"]["receiptsAvailable"], false);
}

#[tokio::test]
#[ignore = "requires isolated Kafka and Valkey in WS_TEST_KAFKA_BOOTSTRAP and WS_TEST_VALKEY_URL"]
async fn realtime_declines_disabled_commands_and_keeps_text_sending_available() {
    use futures_util::SinkExt;
    use tokio_tungstenite::tungstenite::Message;

    let url = env::var("WS_TEST_VALKEY_URL").unwrap();
    let broker = env::var("WS_TEST_KAFKA_BOOTSTRAP").unwrap();
    let identity = RsaPrivateKey::new(&mut rand::rngs::OsRng, 2048).unwrap();
    let key = PublicKeyFile::new(&identity);
    let (address, _gateway) = start_command_gateway(&url, &broker, &key).await;
    let mut socket = connect(address, &identity, Uuid::now_v7()).await;
    let ready = next_json(&mut socket).await;
    assert_eq!(ready["type"], "connection.ready.v1");
    assert_eq!(ready["payload"]["sendAvailable"], true);

    let dialog_id = Uuid::now_v7();
    let requests = [
        (
            "receipt.advance.v1",
            json!({"dialogId": dialog_id, "throughMessageId": Uuid::now_v7(), "kind": "READ"}),
            "command.receipts_disabled",
        ),
        (
            "message.send.v1",
            json!({"dialogId": dialog_id, "clientMessageId": Uuid::now_v7(), "text": "hello", "attachmentIds": [Uuid::now_v7()]}),
            "command.attachments_disabled",
        ),
    ];
    for (command_type, payload, code) in requests {
        let request_id = Uuid::now_v7();
        let request = json!({"type": command_type, "requestId": request_id, "payload": payload});
        socket
            .send(Message::text(request.to_string()))
            .await
            .unwrap();
        assert_eq!(
            next_json(&mut socket).await,
            json!({"type": "error.v1", "requestId": request_id, "payload": {"code": code, "retryable": false}})
        );
    }
    assert_eq!(ready["payload"]["receiptsAvailable"], false);

    let text_request = json!({
        "type": "message.send.v1",
        "requestId": Uuid::now_v7(),
        "payload": {
            "dialogId": dialog_id, "clientMessageId": Uuid::now_v7(),
            "text": "hello", "attachmentIds": [],
        },
    });
    socket
        .send(Message::text(text_request.to_string()))
        .await
        .unwrap();
    let accepted = next_json(&mut socket).await;
    assert_eq!(accepted["type"], "command.accepted.v1");
    assert_eq!(accepted["requestId"], text_request["requestId"]);
}

#[tokio::test]
#[ignore = "requires isolated Kafka and Valkey in WS_TEST_KAFKA_BOOTSTRAP and WS_TEST_VALKEY_URL"]
async fn realtime_accepts_the_text_limit_with_json_escaped_unicode() {
    use futures_util::SinkExt;
    use tokio_tungstenite::tungstenite::Message;

    let url = env::var("WS_TEST_VALKEY_URL").unwrap();
    let broker = env::var("WS_TEST_KAFKA_BOOTSTRAP").unwrap();
    let identity = RsaPrivateKey::new(&mut rand::rngs::OsRng, 2048).unwrap();
    let key = PublicKeyFile::new(&identity);
    let (address, _gateway) = start_command_gateway(&url, &broker, &key).await;
    let mut socket = connect(address, &identity, Uuid::now_v7()).await;
    assert_eq!(next_json(&mut socket).await["type"], "connection.ready.v1");

    let dialog_id = Uuid::now_v7();
    for (length, reply_type) in [(4096, "command.accepted.v1"), (4097, "error.v1")] {
        let request_id = Uuid::now_v7();
        let message_id = Uuid::now_v7();
        let text = "\\ud83d\\ude42".repeat(length);
        let body = format!(
            r#"{{"type":"message.send.v1","requestId":"{request_id}","payload":{{"dialogId":"{dialog_id}","clientMessageId":"{message_id}","text":"{text}","attachmentIds":[]}}}}"#
        );
        socket.send(Message::text(body)).await.unwrap();
        let reply = next_json(&mut socket).await;
        assert_eq!(reply["type"], reply_type);
        assert_eq!(reply["requestId"], json!(request_id));
        if length == 4097 {
            assert_eq!(reply["payload"]["code"], "command.invalid");
        }
    }
}

#[tokio::test]
async fn configured_gateway_reports_kafka_loss_and_recovery() {
    use axum::{
        body::Body,
        http::{Request, StatusCode},
    };
    use rdkafka::mocking::MockCluster;
    use tower::ServiceExt;

    let kafka = MockCluster::new(1).unwrap();
    kafka.create_topic("messaging.commands.v1", 1, 1).unwrap();
    let broker = kafka.bootstrap_servers().parse().unwrap();
    let identity = RsaPrivateKey::new(&mut rand::rngs::OsRng, 2048).unwrap();
    let gateway = Application::with_loopback_kafka(policy(&identity), vec![broker])
        .await
        .unwrap();
    gateway.start();

    let status = async |path| {
        let request = Request::builder().uri(path).body(Body::empty()).unwrap();
        gateway.router().oneshot(request).await.unwrap().status()
    };
    assert_eq!(status("/health/ready").await, StatusCode::OK);

    kafka.broker_down(-1).unwrap();
    timeout(DEADLINE, async {
        while status("/health/ready").await != StatusCode::SERVICE_UNAVAILABLE {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("a stopped Kafka broker must take the Gateway out of readiness");
    assert_eq!(status("/health/live").await, StatusCode::OK);

    kafka.broker_up(-1).unwrap();
    timeout(DEADLINE, async {
        while status("/health/ready").await != StatusCode::OK {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the Gateway must become ready when Kafka recovers");
}

#[tokio::test]
async fn websocket_does_not_confirm_a_command_while_the_broker_ack_is_pending() {
    use futures_util::SinkExt;
    use rdkafka::mocking::MockCluster;
    use tokio_tungstenite::tungstenite::Message;

    let kafka = MockCluster::new(1).unwrap();
    kafka.create_topic("messaging.commands.v1", 1, 1).unwrap();
    let broker = kafka.bootstrap_servers().parse().unwrap();
    let identity = RsaPrivateKey::new(&mut rand::rngs::OsRng, 2048).unwrap();
    let gateway = Application::with_loopback_kafka(policy(&identity), vec![broker])
        .await
        .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(gateway.serve(listener, std::future::pending()));
    let mut socket = connect(address, &identity, Uuid::now_v7()).await;

    kafka
        .broker_round_trip_time(-1, Duration::from_millis(750))
        .unwrap();
    let request_id = Uuid::now_v7();
    let command = json!({
        "type": "message.send.v1",
        "requestId": request_id,
        "payload": {
            "dialogId": Uuid::now_v7(), "clientMessageId": Uuid::now_v7(),
            "text": "broker ACK", "attachmentIds": [],
        },
    });
    socket
        .send(Message::text(command.to_string()))
        .await
        .unwrap();
    assert!(
        timeout(Duration::from_millis(150), socket.next())
            .await
            .is_err()
    );
    let accepted = next_json(&mut socket).await;
    assert_eq!(accepted["type"], "command.accepted.v1");
    assert_eq!(accepted["requestId"], json!(request_id));
    server.abort();
}

#[tokio::test]
#[ignore = "requires an isolated Valkey in WS_TEST_VALKEY_URL"]
async fn dispatcher_reports_when_kafka_metadata_stops_responding() {
    use axum::{body::Body, http::StatusCode};
    use hyper::Request;
    use hyper_util::rt::TokioIo;
    use rdkafka::mocking::MockCluster;

    let kafka = MockCluster::new(1).unwrap();
    kafka.create_topic("messaging.events.v1", 1, 1).unwrap();
    kafka.create_topic("messaging.events.v1.dlq", 1, 1).unwrap();
    let valkey = env::var("WS_TEST_VALKEY_URL").unwrap();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    drop(listener);
    let _dispatcher = Dispatcher(
        std::process::Command::new(env!("CARGO_BIN_EXE_andruha-websocket-gateway"))
            .arg("event-dispatcher")
            .env("HOST", "127.0.0.1")
            .env("PORT", address.port().to_string())
            .env("WS_VALKEY_URL", valkey)
            .env("WS_KAFKA_BOOTSTRAP_SERVERS", kafka.bootstrap_servers())
            .env("KAFKA_ALLOW_LOCAL_PLAINTEXT", "1")
            .env("WS_KAFKA_DISPATCHER_GROUP", "readiness-test")
            .env("LOG_LEVEL", "OFF")
            .spawn()
            .unwrap(),
    );

    let wait_for = async |expected: StatusCode| {
        timeout(DEADLINE, async {
            loop {
                if let Ok(stream) = tokio::net::TcpStream::connect(address).await {
                    let (mut client, connection) =
                        hyper::client::conn::http1::handshake(TokioIo::new(stream))
                            .await
                            .unwrap();
                    let request = Request::builder()
                        .uri("/health/ready")
                        .body(Body::empty())
                        .unwrap();
                    let connection = tokio::spawn(connection);
                    let status = client.send_request(request).await.unwrap().status();
                    connection.abort();
                    if status == expected {
                        return;
                    }
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("dispatcher readiness must become {expected}"));
    };

    wait_for(StatusCode::OK).await;
    kafka
        .broker_round_trip_time(-1, Duration::from_secs(8))
        .unwrap();
    timeout(
        Duration::from_secs(6),
        wait_for(StatusCode::SERVICE_UNAVAILABLE),
    )
    .await
    .expect("an old consumer assignment must not make an unresponsive broker ready");
    kafka.broker_round_trip_time(-1, Duration::ZERO).unwrap();
    wait_for(StatusCode::OK).await;
}

fn policy(identity: &RsaPrivateKey) -> HandshakePolicy {
    let public = identity
        .to_public_key()
        .to_public_key_pem(LineEnding::LF)
        .unwrap();
    HandshakePolicy::new(
        [ORIGIN.parse().unwrap()],
        HashMap::from([(
            "identity-test".into(),
            DecodingKey::from_rsa_pem(public.as_bytes()).unwrap(),
        )]),
        ISSUER,
    )
    .unwrap()
}

async fn connect(address: SocketAddr, identity: &RsaPrivateKey, actor: Uuid) -> Client {
    let mut jwt = Header::new(Algorithm::RS256);
    jwt.kid = Some("identity-test".into());
    jwt.typ = Some("at+jwt".into());
    let token = encode(
        &jwt,
        &json!({
            "iss": ISSUER,
            "sub": actor,
            "aud": ["andruha-websocket-gateway-service"],
            "exp": get_current_timestamp() + 120,
        }),
        &EncodingKey::from_rsa_pem(identity.to_pkcs8_pem(LineEnding::LF).unwrap().as_bytes())
            .unwrap(),
    )
    .unwrap();
    let mut request = format!("ws://{address}/ws").into_client_request().unwrap();
    request
        .headers_mut()
        .insert(header::ORIGIN, ORIGIN.parse().unwrap());
    request.headers_mut().insert(
        header::COOKIE,
        format!("access_token={token}").parse().unwrap(),
    );
    timeout(DEADLINE, connect_async(request))
        .await
        .unwrap()
        .unwrap()
        .0
}

async fn next_json(client: &mut Client) -> Value {
    let message = timeout(DEADLINE, client.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    serde_json::from_str(message.to_text().unwrap()).unwrap()
}

#[tokio::test]
#[ignore = "requires isolated Kafka and Valkey in WS_TEST_KAFKA_BOOTSTRAP and WS_TEST_VALKEY_URL"]
async fn kafka_event_reaches_all_target_sockets_on_two_nodes_without_snapshot() {
    use rskafka::{
        client::{ClientBuilder, partition::UnknownTopicHandling},
        record::Record,
    };

    let url = env::var("WS_TEST_VALKEY_URL").unwrap();
    let broker = env::var("WS_TEST_KAFKA_BOOTSTRAP").unwrap();
    let identity = RsaPrivateKey::new(&mut rand::rngs::OsRng, 2048).unwrap();
    let node_a = start_gateway(&identity, &url).await;
    let node_b = start_gateway(&identity, &url).await;
    let _dispatcher = Dispatcher::spawn(&broker, &url);
    let target = Uuid::now_v7();
    let mut tab = connect(node_a, &identity, target).await;
    let mut second_tab = connect(node_a, &identity, target).await;
    let mut phone = connect(node_b, &identity, target).await;
    let mut another_user = connect(node_b, &identity, Uuid::now_v7()).await;
    for socket in [&mut tab, &mut second_tab, &mut phone, &mut another_user] {
        assert_eq!(next_json(socket).await["type"], "connection.ready.v1");
    }

    let kafka = ClientBuilder::new(vec![broker]).build().await.unwrap();
    let partition = kafka
        .partition_client("messaging.events.v1", 0, UnknownTopicHandling::Error)
        .await
        .unwrap();
    let event_id = Uuid::now_v7();
    let event = json!({
        "eventId": event_id,
        "eventType": "message.created.v1",
        "schemaVersion": 1,
        "occurredAt": "2026-12-02T10:00:00Z",
        "producer": "andruha-messages-dialogues-service",
        "correlationId": Uuid::now_v7(),
        "payload": {
            "targetUserId": target,
            "message": {
                "messageId": Uuid::now_v7(),
                "dialogId": Uuid::now_v7(),
                "senderId": Uuid::now_v7(),
                "sentAt": "2026-12-02T10:00:00Z",
                "text": "old group snapshot",
                "attachments": [],
            }
        }
    });
    partition
        .produce(
            vec![Record {
                key: Some(target.to_string().into_bytes()),
                value: Some(serde_json::to_vec(&event).unwrap()),
                headers: Default::default(),
                timestamp: chrono::Utc::now(),
            }],
            rskafka::client::partition::Compression::NoCompression,
        )
        .await
        .unwrap();

    let hint = json!({"type": "sync.required.v1", "eventId": event_id});
    for socket in [&mut tab, &mut second_tab, &mut phone] {
        assert_eq!(next_json(socket).await, hint);
    }
    assert!(
        timeout(Duration::from_millis(250), another_user.next())
            .await
            .is_err()
    );
}

async fn start_gateway(identity: &RsaPrivateKey, valkey_url: &str) -> SocketAddr {
    let app = Application::with_realtime(policy(identity), valkey_url)
        .await
        .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(app.serve(listener, std::future::pending()));
    address
}

struct Dispatcher(std::process::Child);

impl Dispatcher {
    fn spawn(broker: &str, valkey_url: &str) -> Self {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        drop(listener);
        Self(
            std::process::Command::new(env!("CARGO_BIN_EXE_andruha-websocket-gateway"))
                .arg("event-dispatcher")
                .env("HOST", "127.0.0.1")
                .env("PORT", port.to_string())
                .env("WS_VALKEY_URL", valkey_url)
                .env("WS_KAFKA_BOOTSTRAP_SERVERS", broker)
                .env("KAFKA_ALLOW_LOCAL_PLAINTEXT", "1")
                .env(
                    "WS_KAFKA_DISPATCHER_GROUP",
                    format!("realtime-test-{}", Uuid::now_v7()),
                )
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

#[tokio::test]
#[ignore = "requires isolated Kafka and Valkey in WS_TEST_KAFKA_BOOTSTRAP and WS_TEST_VALKEY_URL"]
async fn realtime_delivers_the_legacy_idempotency_rejection_to_its_sender() {
    use rskafka::{
        client::{
            ClientBuilder,
            partition::{Compression, UnknownTopicHandling},
        },
        record::Record,
    };

    let url = env::var("WS_TEST_VALKEY_URL").unwrap();
    let broker = env::var("WS_TEST_KAFKA_BOOTSTRAP").unwrap();
    let identity = RsaPrivateKey::new(&mut rand::rngs::OsRng, 2048).unwrap();
    let address = start_gateway(&identity, &url).await;
    let _dispatcher = Dispatcher::spawn(&broker, &url);
    let target = Uuid::now_v7();
    let mut sender = connect(address, &identity, target).await;
    assert_eq!(next_json(&mut sender).await["type"], "connection.ready.v1");

    let kafka = ClientBuilder::new(vec![broker]).build().await.unwrap();
    let partition = kafka
        .partition_client("messaging.events.v1", 0, UnknownTopicHandling::Error)
        .await
        .unwrap();
    let codes = [
        "messaging.idempotency_payload_mismatch",
        "message.send_conflict",
    ];
    let dialog_id = Uuid::now_v7();
    let events = codes.map(|code| {
        json!({
            "eventId": Uuid::now_v7(),
            "eventType": "message.rejected.v1",
            "schemaVersion": 1,
            "occurredAt": "2026-08-18T01:30:00.000Z",
            "producer": "andruha-messages-dialogues-service",
            "correlationId": Uuid::now_v7(),
            "causationId": Uuid::now_v7(),
            "payload": {
                "targetUserId": target,
                "clientMessageId": Uuid::now_v7(),
                "dialogId": dialog_id,
                "code": code,
                "retryable": false,
            },
        })
    });
    let records = events
        .iter()
        .map(|event| Record {
            key: Some(target.to_string().into_bytes()),
            value: Some(serde_json::to_vec(event).unwrap()),
            headers: Default::default(),
            timestamp: chrono::Utc::now(),
        })
        .collect();
    partition
        .produce(records, Compression::NoCompression)
        .await
        .unwrap();

    for (event, code) in events.iter().zip(codes) {
        assert_eq!(
            next_json(&mut sender).await,
            json!({
                "type": "message.rejected.v1",
                "eventId": event["eventId"],
                "requestId": event["correlationId"],
                "payload": {
                    "clientMessageId": event["payload"]["clientMessageId"],
                    "code": code,
                    "retryable": false,
                },
            })
        );
    }
}

#[tokio::test]
#[ignore = "requires isolated Kafka and Valkey in WS_TEST_KAFKA_BOOTSTRAP and WS_TEST_VALKEY_URL"]
async fn kafka_dispatcher_keeps_the_binary_source_key_on_the_dead_letter_record() {
    use base64::{Engine, engine::general_purpose::STANDARD};
    use rskafka::{
        client::{
            ClientBuilder,
            partition::{Compression, OffsetAt, UnknownTopicHandling},
        },
        record::Record,
    };

    let broker = env::var("WS_TEST_KAFKA_BOOTSTRAP").unwrap();
    let valkey = env::var("WS_TEST_VALKEY_URL").unwrap();
    let kafka = ClientBuilder::new(vec![broker.clone()])
        .build()
        .await
        .unwrap();
    let dlq = kafka
        .list_topics()
        .await
        .unwrap()
        .into_iter()
        .find(|topic| topic.name == "messaging.events.v1.dlq")
        .unwrap();
    let mut partitions = Vec::new();
    for partition in dlq.partitions {
        let reader = kafka
            .partition_client(&dlq.name, partition, UnknownTopicHandling::Error)
            .await
            .unwrap();
        let offset = reader.get_offset(OffsetAt::Latest).await.unwrap();
        partitions.push((reader, offset));
    }

    let _dispatcher = Dispatcher::spawn(&broker, &valkey);
    let value = format!("invalid JSON {}", Uuid::now_v7());
    let key = [0, 0x80, 0xff];
    kafka
        .partition_client("messaging.events.v1", 0, UnknownTopicHandling::Error)
        .await
        .unwrap()
        .produce(
            vec![Record {
                key: Some(key.to_vec()),
                value: Some(value.as_bytes().to_vec()),
                headers: Default::default(),
                timestamp: chrono::Utc::now(),
            }],
            Compression::NoCompression,
        )
        .await
        .unwrap();

    let original = STANDARD.encode(value.as_bytes());
    let (actual_key, envelope) = timeout(DEADLINE, async {
        loop {
            for (reader, offset) in &mut partitions {
                let (records, _) = reader.fetch_records(*offset, 0..65_536, 100).await.unwrap();
                for entry in records {
                    *offset = entry.offset + 1;
                    let envelope: Value =
                        serde_json::from_slice(&entry.record.value.unwrap()).unwrap();
                    if envelope["originalValueBase64"] == original {
                        return (entry.record.key, envelope);
                    }
                }
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(envelope["source"]["keyBase64"], STANDARD.encode(key));
    assert_eq!(actual_key.as_deref(), Some(key.as_slice()));
}

#[tokio::test]
#[ignore = "requires isolated Kafka and Valkey in WS_TEST_KAFKA_BOOTSTRAP and WS_TEST_VALKEY_URL"]
async fn kafka_dispatcher_quarantines_an_invalid_event_with_original_record() {
    use base64::{Engine, engine::general_purpose::STANDARD};
    use rskafka::{
        client::{
            ClientBuilder,
            partition::{Compression, OffsetAt, UnknownTopicHandling},
        },
        record::Record,
    };

    let valkey = env::var("WS_TEST_VALKEY_URL").unwrap();
    let broker = env::var("WS_TEST_KAFKA_BOOTSTRAP").unwrap();
    let kafka = ClientBuilder::new(vec![broker.clone()])
        .build()
        .await
        .unwrap();
    let topic = kafka
        .list_topics()
        .await
        .unwrap()
        .into_iter()
        .find(|topic| topic.name == "messaging.events.v1.dlq")
        .unwrap();
    let mut dlq_partitions = Vec::new();
    for partition in topic.partitions {
        let partition = kafka
            .partition_client(&topic.name, partition, UnknownTopicHandling::Error)
            .await
            .unwrap();
        let offset = partition.get_offset(OffsetAt::Latest).await.unwrap();
        dlq_partitions.push((partition, offset));
    }

    let _dispatcher = Dispatcher::spawn(&broker, &valkey);
    let value = format!("invalid JSON {}", Uuid::now_v7());
    let events = kafka
        .partition_client("messaging.events.v1", 0, UnknownTopicHandling::Error)
        .await
        .unwrap();
    let offsets = events
        .produce(
            vec![Record {
                key: None,
                value: Some(value.as_bytes().to_vec()),
                headers: Default::default(),
                timestamp: chrono::Utc::now(),
            }],
            Compression::NoCompression,
        )
        .await
        .unwrap();
    let original = STANDARD.encode(value.as_bytes());
    let dead_letter = timeout(DEADLINE, async {
        loop {
            for (partition, offset) in &mut dlq_partitions {
                let (records, _) = partition
                    .fetch_records(*offset, 0..65_536, 100)
                    .await
                    .unwrap();
                for entry in records {
                    *offset = entry.offset + 1;
                    let record: Value =
                        serde_json::from_slice(&entry.record.value.unwrap()).unwrap();
                    if record["originalValueBase64"] == original {
                        return record;
                    }
                }
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(dead_letter["source"]["topic"], "messaging.events.v1");
    assert_eq!(dead_letter["source"]["partition"], 0);
    assert_eq!(dead_letter["source"]["offset"], offsets[0]);
    assert_eq!(dead_letter["failure"]["stage"], "DECODE");
    assert_eq!(dead_letter["failure"]["retryable"], false);
}

#[tokio::test]
#[ignore = "requires isolated Kafka and Valkey in WS_TEST_KAFKA_BOOTSTRAP and WS_TEST_VALKEY_URL"]
async fn kafka_command_quota_is_shared_across_gateway_nodes() {
    use futures_util::SinkExt;
    use tokio_tungstenite::tungstenite::Message;

    let url = env::var("WS_TEST_VALKEY_URL").unwrap();
    let broker = env::var("WS_TEST_KAFKA_BOOTSTRAP").unwrap();
    let identity = RsaPrivateKey::new(&mut rand::rngs::OsRng, 2048).unwrap();
    let key = PublicKeyFile::new(&identity);
    let (a, _gateway_a) = start_command_gateway(&url, &broker, &key).await;
    let (b, _gateway_b) = start_command_gateway(&url, &broker, &key).await;
    let actor = Uuid::now_v7();
    let mut tab = connect(a, &identity, actor).await;
    let mut phone = connect(b, &identity, actor).await;
    let mut new_tab = connect(b, &identity, actor).await;
    for socket in [&mut tab, &mut phone, &mut new_tab] {
        assert_eq!(next_json(socket).await["type"], "connection.ready.v1");
    }

    let dialog = Uuid::now_v7();
    let command = |dialog_id| {
        Message::text(
            json!({
                "type": "message.send.v1",
                "requestId": Uuid::now_v7(),
                "payload": {
                    "dialogId": dialog_id,
                    "clientMessageId": Uuid::now_v7(),
                    "text": "quota test",
                    "attachmentIds": [],
                }
            })
            .to_string(),
        )
    };
    for socket in [&mut tab, &mut phone] {
        for _ in 0..10 {
            socket.send(command(dialog)).await.unwrap();
            assert_eq!(next_json(socket).await["type"], "command.accepted.v1");
        }
    }
    for socket in [&mut tab, &mut new_tab] {
        socket.send(command(dialog)).await.unwrap();
        let denied = next_json(socket).await;
        assert_eq!(denied["type"], "error.v1");
        assert_eq!(denied["payload"]["code"], "rate_limited");
        assert_eq!(denied["payload"]["retryable"], true);
        assert!(denied["payload"]["retryAfterMs"].as_u64().unwrap() > 0);
    }
    let mut other = connect(b, &identity, Uuid::now_v7()).await;
    assert_eq!(next_json(&mut other).await["type"], "connection.ready.v1");
    other.send(command(dialog)).await.unwrap();
    assert_eq!(next_json(&mut other).await["type"], "command.accepted.v1");
}

struct PublicKeyFile(std::path::PathBuf);

impl PublicKeyFile {
    fn new(identity: &RsaPrivateKey) -> Self {
        let file = env::temp_dir().join(format!("gateway-realtime-{}.pem", Uuid::now_v7()));
        std::fs::write(
            &file,
            identity
                .to_public_key()
                .to_public_key_pem(LineEnding::LF)
                .unwrap(),
        )
        .unwrap();
        Self(file)
    }
}

impl Drop for PublicKeyFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

async fn start_command_gateway(
    url: &str,
    broker: &str,
    key: &PublicKeyFile,
) -> (SocketAddr, Dispatcher) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    drop(listener);
    let gateway = Dispatcher(
        std::process::Command::new(env!("CARGO_BIN_EXE_andruha-websocket-gateway"))
            .env("HOST", "127.0.0.1")
            .env("PORT", address.port().to_string())
            .env("WS_ALLOWED_ORIGINS", ORIGIN)
            .env(
                "JWT_PUBLIC_KEYS",
                json!({"identity-test": key.0}).to_string(),
            )
            .env("JWT_ISSUER", ISSUER)
            .env("WS_VALKEY_URL", url)
            .env("WS_KAFKA_BOOTSTRAP_SERVERS", broker)
            .env("KAFKA_ALLOW_LOCAL_PLAINTEXT", "1")
            .spawn()
            .unwrap(),
    );
    timeout(DEADLINE, async {
        while tokio::net::TcpStream::connect(address).await.is_err() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    (address, gateway)
}

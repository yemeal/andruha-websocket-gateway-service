use std::{collections::HashMap, env, net::SocketAddr, time::Duration};

use andruha_websocket_gateway::{Application, HandshakePolicy};
use axum::http::header;
use futures_util::{SinkExt, StreamExt};
use jsonwebtoken::{Algorithm, DecodingKey, EncodingKey, Header, encode, get_current_timestamp};
use rsa::{
    RsaPrivateKey,
    pkcs8::{EncodePrivateKey, EncodePublicKey, LineEnding},
};
use rskafka::client::{ClientBuilder, partition::OffsetAt, partition::UnknownTopicHandling};
use serde_json::{Value, json};
use tokio::{net::TcpListener, time::timeout};
use tokio_tungstenite::{
    connect_async,
    tungstenite::{Message, client::IntoClientRequest},
};
use uuid::Uuid;

const TOPIC: &str = "messaging.commands.v1";
const GATEWAY: &str = "andruha-websocket-gateway-service";
const ISSUER: &str = "andruha-identity-service";
const ORIGIN: &str = "https://messenger.test";
const BROKER_TIMEOUT: Duration = Duration::from_secs(15);

#[tokio::test]
#[ignore = "requires an isolated loopback Kafka topic in WS_TEST_KAFKA_BOOTSTRAP"]
async fn accepts_validated_websocket_commands_after_broker_ack() {
    let broker: SocketAddr = env::var("WS_TEST_KAFKA_BOOTSTRAP")
        .unwrap()
        .parse()
        .unwrap();
    let kafka = ClientBuilder::new(vec![broker.to_string()])
        .build()
        .await
        .unwrap();
    let topic = kafka
        .list_topics()
        .await
        .unwrap()
        .into_iter()
        .find(|topic| topic.name == TOPIC)
        .unwrap();
    let mut partitions = Vec::new();
    for id in topic.partitions {
        let partition = kafka
            .partition_client(TOPIC, id, UnknownTopicHandling::Error)
            .await
            .unwrap();
        let offset = partition.get_offset(OffsetAt::Latest).await.unwrap();
        partitions.push((partition, offset));
    }

    let identity = RsaPrivateKey::new(&mut rand::rngs::OsRng, 2048).unwrap();
    let public = identity
        .to_public_key()
        .to_public_key_pem(LineEnding::LF)
        .unwrap();
    let policy = HandshakePolicy::new(
        [ORIGIN.parse().unwrap()],
        HashMap::from([(
            "identity-test".into(),
            DecodingKey::from_rsa_pem(public.as_bytes()).unwrap(),
        )]),
        ISSUER,
    )
    .unwrap();
    let app = Application::with_loopback_kafka(policy, vec![broker])
        .await
        .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(app.serve(listener, std::future::pending()));

    let actor = Uuid::now_v7();
    let dialog = Uuid::now_v7();
    let client_message = Uuid::now_v7();
    let mut jwt = Header::new(Algorithm::RS256);
    jwt.kid = Some("identity-test".into());
    jwt.typ = Some("at+jwt".into());
    let token = encode(
        &jwt,
        &json!({
            "iss": ISSUER, "sub": actor, "aud": [GATEWAY],
            "exp": get_current_timestamp() + 60,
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
    let (mut socket, _) = connect_async(request).await.unwrap();

    let mut send = json!({
        "type": "message.send.v1", "requestId": Uuid::now_v7(),
        "payload": {
            "dialogId": dialog, "clientMessageId": client_message,
            "text": "cafe\u{301}", "attachmentIds": [],
        },
    });
    send["payload"]["userId"] = json!(Uuid::now_v7());
    socket.send(Message::text(send.to_string())).await.unwrap();
    let rejected = timeout(BROKER_TIMEOUT, socket.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let rejected: Value = serde_json::from_str(rejected.to_text().unwrap()).unwrap();
    assert_eq!(rejected["type"], "error.v1");
    assert_eq!(rejected["payload"]["code"], "command.invalid");
    send["payload"].as_object_mut().unwrap().remove("userId");
    let receipt = json!({
        "type": "receipt.advance.v1", "requestId": Uuid::now_v7(),
        "payload": {"dialogId": dialog, "kind": "READ", "throughMessageId": Uuid::now_v7()},
    });
    let mut accepted = Vec::new();
    for frame in [&send, &receipt] {
        socket.send(Message::text(frame.to_string())).await.unwrap();
        let response = timeout(BROKER_TIMEOUT, socket.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let response: Value = serde_json::from_str(response.to_text().unwrap()).unwrap();
        assert_eq!(response["type"], "command.accepted.v1");
        assert_eq!(response["requestId"], frame["requestId"]);
        assert_eq!(response["payload"]["commandType"], frame["type"]);
        accepted.push(response["payload"]["commandId"].clone());
    }

    let mut recorded = Vec::new();
    for (partition, offset) in partitions {
        let (records, _) = partition
            .fetch_records(offset, 0..65_536, 100)
            .await
            .unwrap();
        for entry in records {
            let record = entry.record;
            if record.key.as_deref() == Some(dialog.to_string().as_bytes()) {
                recorded.push(serde_json::from_slice::<Value>(&record.value.unwrap()).unwrap());
            }
        }
    }
    assert_eq!(recorded.len(), 2);
    for ((envelope, frame), command) in recorded.iter().zip([send, receipt]).zip(accepted) {
        assert_eq!(envelope["commandId"], command);
        assert_eq!(envelope["correlationId"], frame["requestId"]);
        assert_eq!(envelope["commandType"], frame["type"]);
        assert_eq!(envelope["schemaVersion"], 1);
        assert_eq!(envelope["producer"], GATEWAY);
        assert_eq!(envelope["payload"]["userId"], json!(actor));
        assert_eq!(envelope["payload"]["dialogId"], json!(dialog));
    }
    assert_eq!(
        recorded[0]["payload"]["clientMessageId"],
        json!(client_message)
    );
    assert_eq!(recorded[0]["payload"]["text"], "café");
    assert_eq!(recorded[1]["payload"]["kind"], "READ");
    socket.close(None).await.unwrap();
    server.abort();
}

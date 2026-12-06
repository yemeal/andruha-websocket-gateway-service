use std::{
    collections::HashMap, future::pending, io, net::SocketAddr, sync::OnceLock, time::Duration,
};

use andruha_websocket_gateway::{Application, HandshakePolicy};
use axum::http::{StatusCode, header};
use futures_util::{SinkExt, StreamExt};
use jsonwebtoken::{Algorithm, DecodingKey, EncodingKey, Header, encode, get_current_timestamp};
use rand::rngs::OsRng;
use rdkafka::{mocking::MockCluster, producer::DefaultProducerContext};
use rsa::{
    RsaPrivateKey,
    pkcs8::{EncodePrivateKey, EncodePublicKey, LineEnding},
};
use serde_json::{Value, json};
use tokio::{
    net::{TcpListener, TcpStream},
    task::JoinHandle,
    time::timeout,
};
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream, connect_async,
    tungstenite::{
        Error, Message,
        client::IntoClientRequest,
        error::ProtocolError,
        handshake::client::Request,
        protocol::frame::{
            Frame,
            coding::{Data, OpCode},
        },
    },
};
use uuid::Uuid;

const ORIGIN: &str = "https://messenger.test";
const ISSUER: &str = "andruha-identity-service";
const AUDIENCE: &str = "andruha-websocket-gateway-service";
const KEY_ID: &str = "protocol-test";
const DEADLINE: Duration = Duration::from_secs(5);
const WIRE_LIMIT: usize = 64 * 1024;
type Client = WebSocketStream<MaybeTlsStream<TcpStream>>;

struct Server {
    address: SocketAddr,
    task: JoinHandle<io::Result<()>>,
}

impl Server {
    async fn start(application: Application) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let task = tokio::spawn(application.serve(listener, pending()));
        Self { address, task }
    }

    fn request(&self, path: &str) -> Request {
        format!("ws://{}{path}", self.address)
            .into_client_request()
            .unwrap()
    }

    fn authorized_request(&self, path: &str) -> Request {
        let mut request = self.request(path);
        request
            .headers_mut()
            .insert(header::ORIGIN, ORIGIN.parse().unwrap());
        request.headers_mut().insert(
            header::COOKIE,
            format!("access_token={}", access_token()).parse().unwrap(),
        );
        request
    }

    async fn connect(&self) -> Client {
        let (client, response) = timeout(DEADLINE, connect_async(self.authorized_request("/ws")))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(response.status(), StatusCode::SWITCHING_PROTOCOLS);
        client
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        self.task.abort();
    }
}

fn keys() -> &'static (EncodingKey, Vec<u8>) {
    static KEYS: OnceLock<(EncodingKey, Vec<u8>)> = OnceLock::new();
    KEYS.get_or_init(|| {
        let private = RsaPrivateKey::new(&mut OsRng, 2048).unwrap();
        let signing = private.to_pkcs8_pem(LineEnding::LF).unwrap();
        let public = private
            .to_public_key()
            .to_public_key_pem(LineEnding::LF)
            .unwrap();
        (
            EncodingKey::from_rsa_pem(signing.as_bytes()).unwrap(),
            public.into_bytes(),
        )
    })
}

fn policy() -> HandshakePolicy {
    let public = DecodingKey::from_rsa_pem(&keys().1).unwrap();
    HandshakePolicy::new(
        [ORIGIN.parse().unwrap()],
        HashMap::from([(KEY_ID.into(), public)]),
        ISSUER,
    )
    .unwrap()
}

fn access_token() -> String {
    let mut header = Header::new(Algorithm::RS256);
    header.kid = Some(KEY_ID.into());
    header.typ = Some("at+jwt".into());
    let claims = json!({
        "iss": ISSUER,
        "aud": [AUDIENCE],
        "sub": "9c809ae8-561b-45f7-a718-80d3e3866681",
        "exp": get_current_timestamp() + 120,
    });
    encode(&header, &claims, &keys().0).unwrap()
}

async fn assert_handshake_denied(request: Request, status: StatusCode) {
    let denied = timeout(DEADLINE, connect_async(request))
        .await
        .unwrap()
        .unwrap_err();
    let Error::Http(response) = denied else {
        panic!("expected HTTP denial, got {denied:?}");
    };
    assert_eq!(response.status(), status);
    assert!(response.headers().contains_key("x-request-id"));
}

async fn command_gateway() -> (MockCluster<'static, DefaultProducerContext>, Server) {
    let broker = MockCluster::new(1).unwrap();
    broker.create_topic("messaging.commands.v1", 1, 1).unwrap();
    let endpoint = broker.bootstrap_servers().parse().unwrap();
    let gateway = Application::with_loopback_kafka(policy(), vec![endpoint])
        .await
        .unwrap();
    (broker, Server::start(gateway).await)
}

async fn send(client: &mut Client, frame: Message) {
    timeout(DEADLINE, client.send(frame))
        .await
        .unwrap()
        .unwrap();
}

async fn receive(client: &mut Client) -> Message {
    timeout(DEADLINE, client.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
}

async fn json_reply(client: &mut Client) -> Value {
    serde_json::from_str(receive(client).await.to_text().unwrap()).unwrap()
}

fn text_command(request_id: Uuid, client_message_id: Uuid) -> Value {
    json!({
        "type": "message.send.v1",
        "requestId": request_id,
        "payload": {
            "dialogId": "b7dbfdd8-e27a-456f-a9f9-eb4c2b9bc031",
            "clientMessageId": client_message_id,
            "text": "Здравствуйте",
            "attachmentIds": [],
        },
    })
}

fn invalid_command(request_id: Option<Uuid>) -> Value {
    json!({
        "type": "error.v1",
        "requestId": request_id,
        "payload": {"code": "command.invalid", "retryable": false},
    })
}

#[tokio::test]
async fn websocket_upgrade_requires_exactly_one_allowed_origin() {
    let server = Server::start(Application::websocket(policy())).await;
    for origins in [
        &[][..],
        &["null"],
        &["http://messenger.test"],
        &[ORIGIN, ORIGIN],
    ] {
        let mut request = server.authorized_request("/ws");
        request.headers_mut().remove(header::ORIGIN);
        for origin in origins {
            request
                .headers_mut()
                .append(header::ORIGIN, origin.parse().unwrap());
        }
        assert_handshake_denied(request, StatusCode::FORBIDDEN).await;
    }
    let _accepted = server.connect().await;
}

#[tokio::test]
async fn websocket_upgrade_requires_one_unambiguous_access_cookie() {
    let server = Server::start(Application::websocket(policy())).await;
    let token = access_token();
    let access = format!("access_token={token}");

    let mut bearer_only = server.authorized_request("/ws");
    bearer_only.headers_mut().remove(header::COOKIE);
    bearer_only.headers_mut().insert(
        header::AUTHORIZATION,
        format!("Bearer {token}").parse().unwrap(),
    );
    assert_handshake_denied(bearer_only, StatusCode::UNAUTHORIZED).await;

    for cookies in [
        vec!["access_token=".into()],
        vec![format!("{access}; {access}")],
        vec![access.clone(), access.clone()],
    ] {
        let mut request = server.authorized_request("/ws");
        request.headers_mut().remove(header::COOKIE);
        for cookie in cookies {
            request
                .headers_mut()
                .append(header::COOKIE, cookie.parse().unwrap());
        }
        assert_handshake_denied(request, StatusCode::UNAUTHORIZED).await;
    }

    let mut request = server.authorized_request("/ws");
    request.headers_mut().insert(
        header::COOKIE,
        format!("preferences=compact; {access}; theme=dark")
            .parse()
            .unwrap(),
    );
    let (_client, response) = timeout(DEADLINE, connect_async(request))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(response.status(), StatusCode::SWITCHING_PROTOCOLS);
}

#[tokio::test]
async fn operational_mode_does_not_expose_a_websocket_upgrade() {
    let server = Server::start(Application::operational()).await;
    assert_handshake_denied(server.authorized_request("/ws"), StatusCode::NOT_FOUND).await;
}

#[tokio::test]
async fn websocket_without_command_transport_answers_ping_and_closes_on_a_command() {
    let server = Server::start(Application::websocket(policy())).await;
    let mut client = server.connect().await;
    send(&mut client, Message::Ping(b"protocol-ping".to_vec().into())).await;
    assert_eq!(
        receive(&mut client).await,
        Message::Pong(b"protocol-ping".to_vec().into())
    );

    let command = text_command(Uuid::now_v7(), Uuid::now_v7());
    send(&mut client, Message::text(command.to_string())).await;
    let Message::Close(Some(close)) = receive(&mut client).await else {
        panic!("expected an unavailable command transport close frame");
    };
    assert_eq!(u16::from(close.code), 1013);
    assert_eq!(close.reason.as_str(), "transport.unavailable");
}

#[tokio::test]
async fn invalid_text_frames_preserve_the_socket_and_correlate_parsed_commands() {
    let (_broker, server) = command_gateway().await;
    let mut client = server.connect().await;
    let request_id = Uuid::now_v7();
    let dialog_id = "b7dbfdd8-e27a-456f-a9f9-eb4c2b9bc031";
    let through_message_id = Uuid::now_v7();

    for raw in [
        "{".to_owned(),
        json!({"type": "receipt.advance.v2", "requestId": request_id, "payload": {}}).to_string(),
        json!({
            "type": "receipt.advance.v1",
            "requestId": request_id,
            "payload": {"dialogId": dialog_id, "kind": "read", "throughMessageId": through_message_id},
        })
        .to_string(),
    ] {
        send(&mut client, Message::text(raw)).await;
        assert_eq!(json_reply(&mut client).await, invalid_command(None));
    }

    let mut command = text_command(request_id, Uuid::now_v7());
    command["payload"]["text"] = json!("   ");
    send(&mut client, Message::text(command.to_string())).await;
    assert_eq!(
        json_reply(&mut client).await,
        invalid_command(Some(request_id))
    );

    let receipt_id = Uuid::now_v7();
    let receipt = json!({
        "type": "receipt.advance.v1",
        "requestId": receipt_id,
        "payload": {"dialogId": dialog_id, "kind": "DELIVERED", "throughMessageId": through_message_id},
    });
    send(&mut client, Message::text(receipt.to_string())).await;
    let response = json_reply(&mut client).await;
    let command_id = response["payload"]["commandId"]
        .as_str()
        .unwrap()
        .parse::<Uuid>()
        .unwrap();
    assert_eq!(
        response,
        json!({
            "type": "command.accepted.v1",
            "requestId": receipt_id,
            "payload": {"commandType": "receipt.advance.v1", "commandId": command_id},
        })
    );
}

#[tokio::test]
async fn websocket_can_retry_an_unconfirmed_send_with_the_same_client_message_id() {
    let (broker, server) = command_gateway().await;
    let mut client = server.connect().await;
    let client_message_id = Uuid::now_v7();
    let request_id = Uuid::now_v7();
    let mut command = text_command(request_id, client_message_id);

    broker
        .broker_round_trip_time(-1, Duration::from_secs(4))
        .unwrap();
    send(&mut client, Message::text(command.to_string())).await;
    assert_eq!(
        json_reply(&mut client).await,
        json!({
            "type": "error.v1", "requestId": request_id,
            "payload": {"code": "transport.unavailable", "retryable": true},
        }),
    );

    broker.broker_round_trip_time(-1, Duration::ZERO).unwrap();
    let retry_id = Uuid::now_v7();
    command["requestId"] = json!(retry_id);
    send(&mut client, Message::text(command.to_string())).await;
    let accepted = json_reply(&mut client).await;
    assert_eq!(accepted["type"], "command.accepted.v1");
    assert_eq!(accepted["requestId"], json!(retry_id));
    assert_eq!(
        accepted["payload"]["clientMessageId"],
        json!(client_message_id)
    );
    assert_eq!(accepted["payload"]["commandType"], "message.send.v1");
}

#[tokio::test]
async fn websocket_closes_on_binary_even_when_text_commands_are_available() {
    let (_broker, server) = command_gateway().await;
    let mut client = server.connect().await;

    send(&mut client, Message::Binary(b"unsupported".to_vec().into())).await;
    let Message::Close(Some(close)) = receive(&mut client).await else {
        panic!("expected an unsupported binary transport close frame");
    };
    assert_eq!(u16::from(close.code), 1013);
    assert_eq!(close.reason.as_str(), "transport.unavailable");
}

fn padded_message(request_id: Uuid, length: usize) -> Vec<u8> {
    let mut wire = text_command(request_id, Uuid::now_v7())
        .to_string()
        .into_bytes();
    wire.resize(length, b' ');
    wire
}

async fn send_fragments(client: &mut Client, wire: &[u8]) {
    let (beginning, end) = wire.split_at(WIRE_LIMIT / 2);
    for (bytes, opcode, last) in [(beginning, Data::Text, false), (end, Data::Continue, true)] {
        send(
            client,
            Message::Frame(Frame::message(bytes.to_vec(), OpCode::Data(opcode), last)),
        )
        .await;
    }
}

async fn assert_terminated(client: &mut Client) {
    let next = timeout(DEADLINE, client.next())
        .await
        .expect("an oversized message must terminate the WebSocket");
    match next {
        None | Some(Ok(Message::Close(_))) | Some(Err(Error::ConnectionClosed)) => {}
        Some(Err(Error::Protocol(ProtocolError::ResetWithoutClosingHandshake))) => {}
        Some(Err(Error::Io(error))) if error.kind() == io::ErrorKind::ConnectionReset => {}
        other => panic!("expected the oversized message to terminate the socket, got {other:?}"),
    }
}

#[tokio::test]
async fn websocket_enforces_the_frame_and_reassembled_message_limits() {
    let (_broker, server) = command_gateway().await;
    let mut client = server.connect().await;
    let request_id = Uuid::now_v7();
    send_fragments(&mut client, &padded_message(request_id, WIRE_LIMIT)).await;
    let accepted = json_reply(&mut client).await;
    assert_eq!(accepted["type"], "command.accepted.v1");
    assert_eq!(accepted["requestId"], json!(request_id));

    send_fragments(&mut client, &padded_message(Uuid::now_v7(), WIRE_LIMIT + 1)).await;
    assert_terminated(&mut client).await;

    let mut client = server.connect().await;
    let oversized = String::from_utf8(padded_message(Uuid::now_v7(), WIRE_LIMIT + 1)).unwrap();
    send(&mut client, Message::text(oversized)).await;
    assert_terminated(&mut client).await;
}

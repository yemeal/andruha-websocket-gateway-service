use std::{collections::HashMap, time::Duration};

use andruha_websocket_gateway::{Application, HandshakePolicy};
use axum::http::{StatusCode, header};
use futures_util::StreamExt;
use jsonwebtoken::{Algorithm, DecodingKey, EncodingKey, Header, encode, get_current_timestamp};
use rand::rngs::OsRng;
use rsa::{
    RsaPrivateKey,
    pkcs8::{EncodePrivateKey, EncodePublicKey, LineEnding},
};
use serde_json::json;
use tokio::sync::oneshot;
use tokio::{net::TcpListener, time::timeout};
use tokio_tungstenite::{
    connect_async,
    tungstenite::{Message, client::IntoClientRequest},
};

const ISSUER: &str = "andruha-identity-service";
const AUDIENCE: &str = "andruha-websocket-gateway-service";
const KEY_ID: &str = "identity-test";
const ORIGIN: &str = "https://messenger.test";
const USER_ID: &str = "9c809ae8-561b-45f7-a718-80d3e3866681";

fn identity_keys() -> (EncodingKey, DecodingKey) {
    let private = RsaPrivateKey::new(&mut OsRng, 2048).unwrap();
    let signing_pem = private.to_pkcs8_pem(LineEnding::LF).unwrap();
    let public_pem = private
        .to_public_key()
        .to_public_key_pem(LineEnding::LF)
        .unwrap();
    (
        EncodingKey::from_rsa_pem(signing_pem.as_bytes()).unwrap(),
        DecodingKey::from_rsa_pem(public_pem.as_bytes()).unwrap(),
    )
}

fn access_token(signing_key: &EncodingKey, audience: &str, exp: u64) -> String {
    let mut jwt_header = Header::new(Algorithm::RS256);
    jwt_header.kid = Some(KEY_ID.into());
    jwt_header.typ = Some("at+jwt".into());
    let claims = json!({"iss": ISSUER, "sub": USER_ID, "aud": [audience], "exp": exp});
    encode(&jwt_header, &claims, signing_key).unwrap()
}

#[tokio::test]
async fn authenticated_connection_is_closed_at_access_token_expiry() {
    let (signing_key, public_key) = identity_keys();
    let policy = HandshakePolicy::new(
        [ORIGIN.parse().unwrap()],
        HashMap::from([(KEY_ID.into(), public_key)]),
        ISSUER,
    )
    .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let app = Application::websocket(policy);
    let server = tokio::spawn(app.serve(listener, std::future::pending()));

    let token = access_token(&signing_key, AUDIENCE, get_current_timestamp() + 4);
    let mut request = format!("ws://{address}/ws").into_client_request().unwrap();
    request
        .headers_mut()
        .insert(header::ORIGIN, ORIGIN.parse().unwrap());
    request.headers_mut().insert(
        header::COOKIE,
        format!("access_token={token}").parse().unwrap(),
    );
    let (mut socket, response) = timeout(Duration::from_secs(2), connect_async(request))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(response.status(), StatusCode::SWITCHING_PROTOCOLS);
    let frame = timeout(Duration::from_secs(6), socket.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let Message::Close(Some(close)) = frame else {
        panic!("expected an expiry close frame");
    };
    assert_eq!(u16::from(close.code), 4401);
    assert_eq!(close.reason, "auth.token_expired");
    server.abort();
}

#[tokio::test]
async fn handshake_denies_foreign_origin_wrong_audience_and_expired_token() {
    let (signing_key, public_key) = identity_keys();
    let policy = HandshakePolicy::new(
        [ORIGIN.parse().unwrap()],
        HashMap::from([(KEY_ID.into(), public_key)]),
        ISSUER,
    )
    .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let app = Application::websocket(policy);
    let server = tokio::spawn(app.serve(listener, std::future::pending()));
    let now = get_current_timestamp();
    let cases = [
        (
            "https://messenger.test.invalid",
            AUDIENCE,
            now + 60,
            StatusCode::FORBIDDEN,
        ),
        (
            ORIGIN,
            "andruha-messages-dialogues-service",
            now + 60,
            StatusCode::UNAUTHORIZED,
        ),
        (ORIGIN, AUDIENCE, now - 1, StatusCode::UNAUTHORIZED),
    ];
    for (origin, audience, expiry, status) in cases {
        let token = access_token(&signing_key, audience, expiry);
        let mut request = format!("ws://{address}/ws").into_client_request().unwrap();
        request
            .headers_mut()
            .insert(header::ORIGIN, origin.parse().unwrap());
        request.headers_mut().insert(
            header::COOKIE,
            format!("access_token={token}").parse().unwrap(),
        );
        let error = timeout(Duration::from_secs(2), connect_async(request))
            .await
            .unwrap()
            .unwrap_err();
        let tokio_tungstenite::tungstenite::Error::Http(response) = error else {
            panic!("expected HTTP handshake denial");
        };
        assert_eq!(response.status(), status);
    }
    server.abort();
}

#[tokio::test]
async fn shutdown_closes_authenticated_connections_before_the_service_exits() {
    let (signing_key, public_key) = identity_keys();
    let policy = HandshakePolicy::new(
        [ORIGIN.parse().unwrap()],
        HashMap::from([(KEY_ID.into(), public_key)]),
        ISSUER,
    )
    .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (stop, stopping) = oneshot::channel();
    let server = tokio::spawn(Application::websocket(policy).serve(listener, async {
        stopping.await.unwrap();
    }));

    let token = access_token(&signing_key, AUDIENCE, get_current_timestamp() + 60);
    let mut request = format!("ws://{address}/ws").into_client_request().unwrap();
    request
        .headers_mut()
        .insert(header::ORIGIN, ORIGIN.parse().unwrap());
    request.headers_mut().insert(
        header::COOKIE,
        format!("access_token={token}").parse().unwrap(),
    );
    let (mut socket, response) = connect_async(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::SWITCHING_PROTOCOLS);
    assert!(response.headers().contains_key("x-request-id"));
    stop.send(()).unwrap();
    let message = timeout(Duration::from_secs(2), socket.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let Message::Close(Some(close)) = message else {
        panic!("expected a service shutdown close frame");
    };
    assert_eq!(u16::from(close.code), 1012);
    assert_eq!(close.reason, "transport.shutdown");
    timeout(Duration::from_secs(2), server)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

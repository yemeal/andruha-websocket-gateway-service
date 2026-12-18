use std::{
    env, fs,
    net::SocketAddr,
    path::{Path, PathBuf},
    process::{Child, Command},
    time::Duration,
};

use axum::{
    Json, Router,
    http::{StatusCode, header},
    routing::{get, post},
};
use futures_util::{SinkExt, StreamExt};
use jsonwebtoken::{Algorithm, EncodingKey, Header, encode, get_current_timestamp};
use rsa::{
    PrivateKey,
    pkcs8::{EncodePrivateKey, EncodePublicKey, LineEnding},
};
use serde_json::{Value, json};
use tokio::{net::TcpListener, time::timeout};
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream, connect_async,
    tungstenite::{Message, client::IntoClientRequest},
};
use uuid::Uuid;

const ORIGIN: &str = "https://messenger.test";
const DEADLINE: Duration = Duration::from_secs(12);
type Client = WebSocketStream<MaybeTlsStream<tokio::net::TcpStream>>;

#[tokio::test]
#[ignore = "requires an isolated Valkey in WS_TEST_VALKEY_URL"]
async fn direct_presence_follows_the_last_socket_across_gateways() {
    let url = env::var("WS_TEST_VALKEY_URL").unwrap();
    let actor = Uuid::now_v7();
    let peer = Uuid::now_v7();
    let dialog = Uuid::now_v7();
    let identity = PrivateKey::new(&mut rand::rngs::SysRng, 2048).unwrap();
    let pem_path = env::temp_dir().join(format!("andruha-presence-{dialog}.pem"));
    let _pem = Pem(pem_path);
    fs::write(
        &_pem.0,
        identity
            .to_public_key()
            .to_public_key_pem(LineEnding::LF)
            .unwrap(),
    )
    .unwrap();
    let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let upstream_url = format!("http://{}", upstream.local_addr().unwrap());
    let fixtures = Router::new()
        .route(
            &format!("/api/v1/dialogues/{dialog}"),
            get(move || async move {
                Json(json!({"dialogId": dialog, "kind": "DIRECT", "participantIds": [actor, peer]}))
            }),
        )
        .route(
            "/internal/v1/presence",
            post(move || async move { Json(json!([{"user_id": peer, "last_seen_at": null}])) })
                .put(|| async { StatusCode::NO_CONTENT }),
        );
    let server = tokio::spawn(async move { axum::serve(upstream, fixtures).await.unwrap() });
    let (_first, first) = gateway(&url, &upstream_url, &_pem.0).await;
    let (_second, second) = gateway(&url, &upstream_url, &_pem.0).await;

    let mut observer = connect(first, actor, &identity).await;
    let ready = next_frame(&mut observer).await;
    assert_eq!(ready["payload"]["presenceAvailable"], true);
    let request_id = Uuid::now_v7();
    observer.send(Message::Text(json!({
        "type": "presence.watch.v1", "requestId": request_id, "payload": {"dialogId": dialog}
    }).to_string().into())).await.unwrap();
    let snapshot = next_frame(&mut observer).await;
    assert_eq!(snapshot["type"], "presence.snapshot.v1");
    assert_eq!(snapshot["requestId"], request_id.to_string());
    assert_eq!(snapshot["payload"]["items"][0]["userId"], peer.to_string());
    assert_eq!(snapshot["payload"]["items"][0]["online"], false);

    let mut desktop = connect(second, peer, &identity).await;
    assert_eq!(
        next_frame(&mut desktop).await["type"],
        "connection.ready.v1"
    );
    assert_eq!(next_frame(&mut observer).await["payload"]["online"], true);
    let mut phone = connect(first, peer, &identity).await;
    assert_eq!(next_frame(&mut phone).await["type"], "connection.ready.v1");
    desktop.close(None).await.unwrap();
    assert!(
        timeout(Duration::from_millis(250), observer.next())
            .await
            .is_err()
    );
    phone.close(None).await.unwrap();
    let offline = next_frame(&mut observer).await;
    assert_eq!(offline["type"], "presence.changed.v1");
    assert_eq!(offline["payload"]["online"], false);
    assert!(offline["payload"]["lastSeenAt"].is_u64());
    observer.close(None).await.unwrap();
    server.abort();
}

struct Pem(PathBuf);

impl Drop for Pem {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
    }
}

struct Gateway(Child);

impl Drop for Gateway {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

async fn gateway(valkey: &str, upstream: &str, pem: &Path) -> (Gateway, SocketAddr) {
    let port = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = port.local_addr().unwrap();
    drop(port);
    let child = Gateway(
        Command::new(env!("CARGO_BIN_EXE_andruha-websocket-gateway"))
            .env_clear()
            .env("HOST", "127.0.0.1")
            .env("PORT", address.port().to_string())
            .env("WS_ALLOWED_ORIGINS", ORIGIN)
            .env("JWT_PUBLIC_KEYS", json!({"test": pem}).to_string())
            .env("WS_VALKEY_URL", valkey)
            .env("WS_MESSAGES_BASE_URL", upstream)
            .env("WS_PROFILE_BASE_URL", upstream)
            .env("WS_PROFILE_PRESENCE_TOKEN", "test-presence-token")
            .spawn()
            .unwrap(),
    );
    timeout(DEADLINE, async {
        while tokio::net::TcpStream::connect(address).await.is_err() {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap();
    (child, address)
}

async fn connect(address: SocketAddr, actor: Uuid, identity: &PrivateKey) -> Client {
    let mut jwt = Header::new(Algorithm::RS256);
    jwt.kid = Some("test".into());
    jwt.typ = Some("at+jwt".into());
    let token = encode(
        &jwt,
        &json!({"iss": "andruha-identity-service", "sub": actor,
            "aud": ["andruha-websocket-gateway-service"], "exp": get_current_timestamp() + 120}),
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

async fn next_frame(socket: &mut Client) -> Value {
    let msg = timeout(DEADLINE, socket.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    serde_json::from_str(msg.to_text().unwrap()).unwrap()
}

#[tokio::test]
#[ignore = "requires an isolated Valkey in WS_TEST_VALKEY_URL"]
async fn socket_reads_the_authenticated_journal_after_the_supplied_cursor() {
    let url = env::var("WS_TEST_VALKEY_URL").unwrap();
    let actor = Uuid::now_v7();
    let identity = PrivateKey::new(&mut rand::rngs::SysRng, 2048).unwrap();
    let pem = Pem(env::temp_dir().join(format!("andruha-sync-{actor}.pem")));
    fs::write(
        &pem.0,
        identity
            .to_public_key()
            .to_public_key_pem(LineEnding::LF)
            .unwrap(),
    )
    .unwrap();
    let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let upstream_url = format!("http://{}", upstream.local_addr().unwrap());
    let event = Uuid::now_v7();
    let journal = Router::new().route(
        "/api/v1/dialogues/sync",
        get(
            move |headers: axum::http::HeaderMap, uri: axum::http::Uri| async move {
                let query = uri.query().unwrap_or_default();
                if !headers[header::AUTHORIZATION]
                    .to_str()
                    .unwrap()
                    .starts_with("Bearer ")
                    || ![
                        "cursor=last_A-B",
                        "messageView=tombstones-v1",
                        "view=groups-v1",
                        "receiptView=watermarks-v1",
                        "sendView=confirmations-v1",
                    ]
                    .iter()
                    .all(|param| query.split('&').any(|value| value == *param))
                {
                    return Err(StatusCode::BAD_REQUEST);
                }
                Ok(Json(json!({
                    "items": [{"eventId": event, "type": "message.created.v1"}],
                    "cursor": "next", "hasMore": true
                })))
            },
        ),
    );
    let server = tokio::spawn(async move { axum::serve(upstream, journal).await.unwrap() });
    let (_gateway, address) = gateway(&url, &upstream_url, &pem.0).await;
    let mut socket = connect(address, actor, &identity).await;
    assert_eq!(
        next_frame(&mut socket).await["payload"]["syncAvailable"],
        true
    );
    let request_id = Uuid::now_v7();
    socket
        .send(Message::text(
            json!({
                "type": "sync.request.v1", "requestId": request_id,
                "payload": {"cursor": "last_A-B"}
            })
            .to_string(),
        ))
        .await
        .unwrap();
    let page = next_frame(&mut socket).await;
    assert_eq!(page["type"], "sync.page.v1");
    assert_eq!(page["requestId"], request_id.to_string());
    assert_eq!(page["payload"]["items"][0]["eventId"], event.to_string());
    assert_eq!(page["payload"]["cursor"], "next");
    assert_eq!(page["payload"]["hasMore"], true);
    socket.close(None).await.unwrap();
    server.abort();
}

#[tokio::test]
#[ignore = "requires an isolated Valkey in WS_TEST_VALKEY_URL"]
async fn expired_checkpoint_can_be_restarted_on_the_same_socket() {
    let url = env::var("WS_TEST_VALKEY_URL").unwrap();
    let actor = Uuid::now_v7();
    let identity = PrivateKey::new(&mut rand::rngs::SysRng, 2048).unwrap();
    let pem = Pem(env::temp_dir().join(format!("andruha-replay-{actor}.pem")));
    fs::write(
        &pem.0,
        identity
            .to_public_key()
            .to_public_key_pem(LineEnding::LF)
            .unwrap(),
    )
    .unwrap();
    let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let upstream_url = format!("http://{}", upstream.local_addr().unwrap());
    let journal = Router::new().route(
        "/api/v1/dialogues/sync",
        get(|uri: axum::http::Uri| async move {
            if uri.query().unwrap_or_default().contains("cursor=") {
                return Err(StatusCode::GONE);
            }
            Ok(Json(
                json!({"items": [], "cursor": "new", "hasMore": false}),
            ))
        }),
    );
    let server = tokio::spawn(async move { axum::serve(upstream, journal).await.unwrap() });
    let (_gateway, address) = gateway(&url, &upstream_url, &pem.0).await;
    let mut socket = connect(address, actor, &identity).await;
    let _ready = next_frame(&mut socket).await;
    for cursor in [Some("expired"), None] {
        let request_id = Uuid::now_v7();
        socket
            .send(Message::text(
                json!({
                    "type": "sync.request.v1", "requestId": request_id,
                    "payload": {"cursor": cursor}
                })
                .to_string(),
            ))
            .await
            .unwrap();
        let reply = next_frame(&mut socket).await;
        assert_eq!(reply["requestId"], request_id.to_string());
        if cursor.is_some() {
            assert_eq!(reply["type"], "error.v1");
            assert_eq!(reply["payload"]["code"], "full_resync_required");
            assert_eq!(reply["payload"]["retryable"], false);
        } else {
            assert_eq!(reply["type"], "sync.page.v1");
            assert_eq!(reply["payload"]["cursor"], "new");
        }
    }
    socket.close(None).await.unwrap();
    server.abort();
}

#[tokio::test]
#[ignore = "requires an isolated Valkey in WS_TEST_VALKEY_URL"]
async fn typing_reaches_an_opted_in_chat_list_across_gateways() {
    let url = env::var("WS_TEST_VALKEY_URL").unwrap();
    let actor = Uuid::now_v7();
    let peer = Uuid::now_v7();
    let dialog = Uuid::now_v7();
    let identity = PrivateKey::new(&mut rand::rngs::SysRng, 2048).unwrap();
    let pem = Pem(env::temp_dir().join(format!("andruha-typing-list-{dialog}.pem")));
    fs::write(
        &pem.0,
        identity
            .to_public_key()
            .to_public_key_pem(LineEnding::LF)
            .unwrap(),
    )
    .unwrap();
    let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let upstream_url = format!("http://{}", upstream.local_addr().unwrap());
    let fixtures = Router::new().route(
        &format!("/api/v1/dialogues/{dialog}"),
        get(move || async move {
            Json(json!({"dialogId": dialog, "kind": "DIRECT", "participantIds": [actor, peer]}))
        }),
    );
    let server = tokio::spawn(async move { axum::serve(upstream, fixtures).await.unwrap() });
    let (_first, first) = gateway(&url, &upstream_url, &pem.0).await;
    let (_second, second) = gateway(&url, &upstream_url, &pem.0).await;

    let mut composer = connect(first, actor, &identity).await;
    let mut list = connect(second, peer, &identity).await;
    let mut legacy = connect(second, peer, &identity).await;
    let mut outsider = connect(second, Uuid::now_v7(), &identity).await;
    for socket in [&mut composer, &mut list, &mut legacy, &mut outsider] {
        let ready = next_frame(socket).await;
        assert_eq!(ready["payload"]["typingListAvailable"], true);
    }

    let watch =
        json!({"type": "typing.watch.v1", "payload": {"dialogId": null, "includeList": true}});
    for socket in [&mut list, &mut outsider] {
        socket
            .send(Message::Text(watch.to_string().into()))
            .await
            .unwrap();
        let reply = next_frame(socket).await;
        assert_eq!(reply["type"], "typing.watched.v1");
        assert!(reply["payload"]["dialogId"].is_null());
    }

    for frame_type in ["typing.watch.v1", "typing.started.v1"] {
        composer
            .send(Message::Text(
                json!({"type": frame_type, "payload": {"dialogId": dialog}})
                    .to_string()
                    .into(),
            ))
            .await
            .unwrap();
        if frame_type == "typing.watch.v1" {
            assert_eq!(
                next_frame(&mut composer).await["payload"]["dialogId"],
                dialog.to_string()
            );
        }
    }
    let change = next_frame(&mut list).await;
    assert_eq!(change["type"], "typing.changed.v1");
    assert_eq!(change["payload"]["dialogId"], dialog.to_string());
    assert_eq!(change["payload"]["userId"], actor.to_string());
    assert_eq!(change["payload"]["state"], "STARTED");
    let wait = Duration::from_millis(250);
    let (legacy_frame, outsider_frame) =
        tokio::join!(timeout(wait, legacy.next()), timeout(wait, outsider.next()),);
    assert!(legacy_frame.is_err());
    assert!(outsider_frame.is_err());
    server.abort();
}

#[tokio::test]
#[ignore = "requires an isolated Valkey in WS_TEST_VALKEY_URL"]
async fn typing_reaches_only_sockets_watching_the_group() {
    let url = env::var("WS_TEST_VALKEY_URL").unwrap();
    let author = Uuid::now_v7();
    let peer = Uuid::now_v7();
    let dialog = Uuid::now_v7();
    let identity = PrivateKey::new(&mut rand::rngs::SysRng, 2048).unwrap();
    let pem = Pem(env::temp_dir().join(format!("andruha-group-typing-{dialog}.pem")));
    fs::write(
        &pem.0,
        identity
            .to_public_key()
            .to_public_key_pem(LineEnding::LF)
            .unwrap(),
    )
    .unwrap();
    let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let upstream_url = format!("http://{}", upstream.local_addr().unwrap());
    let fixtures = Router::new().route(
        &format!("/api/v1/dialogues/{dialog}"),
        get(move || async move {
            Json(json!({
                "dialogId": dialog,
                "kind": "GROUP",
                "participantIds": [author, peer],
                "group": {"revision": 1},
            }))
        }),
    );
    let server = tokio::spawn(async move { axum::serve(upstream, fixtures).await.unwrap() });
    let (_first, first) = gateway(&url, &upstream_url, &pem.0).await;
    let (_second, second) = gateway(&url, &upstream_url, &pem.0).await;

    let mut composer = connect(first, author, &identity).await;
    let mut viewer = connect(second, peer, &identity).await;
    let mut sidebar = connect(second, peer, &identity).await;
    let mut outsider = connect(second, Uuid::now_v7(), &identity).await;
    for socket in [&mut composer, &mut viewer, &mut sidebar, &mut outsider] {
        assert_eq!(
            next_frame(socket).await["payload"]["typingGroupAvailable"],
            true
        );
    }
    let watch = |dialog_id: Option<Uuid>| {
        Message::Text(
            json!({
                "type": "typing.watch.v1",
                "payload": {"dialogId": dialog_id, "includeList": true},
            })
            .to_string()
            .into(),
        )
    };
    for socket in [&mut composer, &mut viewer] {
        socket.send(watch(Some(dialog))).await.unwrap();
        assert_eq!(
            next_frame(socket).await["payload"]["dialogId"],
            dialog.to_string()
        );
    }
    sidebar.send(watch(None)).await.unwrap();
    outsider.send(watch(Some(dialog))).await.unwrap();
    for socket in [&mut sidebar, &mut outsider] {
        assert!(next_frame(socket).await["payload"]["dialogId"].is_null());
    }
    composer
        .send(Message::Text(
            json!({
                "type": "typing.started.v1", "payload": {"dialogId": dialog},
            })
            .to_string()
            .into(),
        ))
        .await
        .unwrap();
    let change = next_frame(&mut viewer).await;
    assert_eq!(change["type"], "typing.changed.v1");
    assert_eq!(change["payload"]["userId"], author.to_string());
    let wait = Duration::from_millis(250);
    let (sidebar_frame, outsider_frame, own_frame) = tokio::join!(
        timeout(wait, sidebar.next()),
        timeout(wait, outsider.next()),
        timeout(wait, composer.next()),
    );
    assert!(sidebar_frame.is_err());
    assert!(outsider_frame.is_err());
    assert!(own_frame.is_err());
    server.abort();
}

#[tokio::test]
#[ignore = "requires an isolated Valkey in WS_TEST_VALKEY_URL"]
async fn sidebar_presence_observes_authorized_directs_without_opening_them() {
    let url = env::var("WS_TEST_VALKEY_URL").unwrap();
    let actor = Uuid::now_v7();
    let peer = Uuid::now_v7();
    let dialog = Uuid::now_v7();
    let identity = PrivateKey::new(&mut rand::rngs::SysRng, 2048).unwrap();
    let pem = Pem(env::temp_dir().join(format!("andruha-sidebar-presence-{dialog}.pem")));
    fs::write(
        &pem.0,
        identity
            .to_public_key()
            .to_public_key_pem(LineEnding::LF)
            .unwrap(),
    )
    .unwrap();
    let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let upstream_url = format!("http://{}", upstream.local_addr().unwrap());
    let fixtures = Router::new().route(
        "/api/v1/dialogues/",
        get(move || async move {
            Json(json!({"items": [{"dialogId": dialog, "kind": "DIRECT", "participantIds": [actor, peer]}], "nextCursor": null}))
        }),
    ).route("/internal/v1/presence", post(|| async { StatusCode::SERVICE_UNAVAILABLE })
        .put(|| async { StatusCode::NO_CONTENT }));
    let server = tokio::spawn(async move { axum::serve(upstream, fixtures).await.unwrap() });
    let (_first, first) = gateway(&url, &upstream_url, &pem.0).await;
    let (_second, second) = gateway(&url, &upstream_url, &pem.0).await;
    let mut observer = connect(first, actor, &identity).await;
    let mut outsider = connect(first, Uuid::now_v7(), &identity).await;
    for socket in [&mut observer, &mut outsider] {
        assert_eq!(
            next_frame(socket).await["payload"]["presenceListAvailable"],
            true
        );
    }
    let request_id = Uuid::now_v7();
    let watch = json!({
        "type": "presence.list.watch.v1", "requestId": request_id,
        "payload": {"dialogIds": [dialog, Uuid::now_v7()]},
    });
    for socket in [&mut observer, &mut outsider] {
        socket
            .send(Message::Text(watch.to_string().into()))
            .await
            .unwrap();
    }
    let snapshot = next_frame(&mut observer).await;
    assert_eq!(snapshot["type"], "presence.list.snapshot.v1");
    assert_eq!(
        snapshot["payload"]["items"],
        json!([{"userId": peer, "online": false}])
    );
    assert_eq!(
        next_frame(&mut outsider).await["payload"]["items"],
        json!([])
    );

    let mut desktop = connect(second, peer, &identity).await;
    assert_eq!(
        next_frame(&mut desktop).await["type"],
        "connection.ready.v1"
    );
    let online = next_frame(&mut observer).await;
    assert_eq!(online["type"], "presence.list.changed.v1");
    assert_eq!(online["requestId"], request_id.to_string());
    assert_eq!(
        online["payload"]["items"],
        json!([{"userId": peer, "online": true}])
    );
    desktop.close(None).await.unwrap();
    assert_eq!(
        next_frame(&mut observer).await["payload"]["items"],
        json!([{"userId": peer, "online": false}])
    );
    assert!(
        timeout(Duration::from_millis(250), outsider.next())
            .await
            .is_err()
    );
    server.abort();
}

use std::{future, net::SocketAddr, pin::Pin, sync::Arc, time::Duration};

use axum::http::header::{COOKIE, ORIGIN};
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::{Notify, mpsc},
    time::timeout,
};
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream, connect_async,
    tungstenite::{Message, client::IntoClientRequest},
};
use uuid::Uuid;

use super::{Handshake, router};
use crate::{
    application::{
        SubmitCommand,
        ports::{CommandPublisher, PublishError, VerifyAccessToken},
        realtime::{Delivery, Lease, Notice, Realtime, Route, RouteOperation, RouteRegistry},
    },
    core::lifecycle::Lifecycle,
    domain::{Command, Session},
};

const LOCAL_ORIGIN: &str = "https://messenger.test";
const IO_DEADLINE: Duration = Duration::from_secs(5);
type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;

#[tokio::test]
async fn publication_stall_and_outbound_overflow_close_only_the_stalled_socket() {
    let (removed, mut route_removals) = mpsc::unbounded_channel();
    let realtime = Arc::new(Realtime::new(Arc::new(ObservedRegistry(removed))));
    realtime.online();
    let publisher = Arc::new(WaitingPublisher(Notify::new()));
    let author = Uuid::now_v7();
    let handshake = Handshake::new(
        [LOCAL_ORIGIN.parse().unwrap()],
        Arc::new(AuthorSession(author)),
    )
    .unwrap();
    let routes = router(
        handshake,
        Some(SubmitCommand::new(publisher.clone(), None, false)),
        Some(realtime.clone()),
        Arc::new(Lifecycle::default()),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, routes).await.unwrap() });

    let mut stalled = connect(address).await;
    let mut active = connect(address).await;
    let stalled_id = ready_connection(&mut stalled).await;
    let active_id = ready_connection(&mut active).await;
    assert_ne!(stalled_id, active_id);

    let command = json!({
        "type": "message.send.v1",
        "requestId": Uuid::now_v7(),
        "payload": {
            "dialogId": Uuid::now_v7(), "clientMessageId": Uuid::now_v7(),
            "text": "waiting for the publisher", "attachmentIds": [],
        },
    });
    timeout(
        IO_DEADLINE,
        stalled.send(Message::text(command.to_string())),
    )
    .await
    .unwrap()
    .unwrap();
    timeout(IO_DEADLINE, publisher.0.notified()).await.unwrap();

    // Drain every notice on the active socket before sending the next one.
    for _ in 0..=256 {
        deliver_and_receive(&realtime, author, &mut active).await;
    }

    let Message::Close(Some(close)) = next_frame(&mut stalled).await else {
        panic!("the full queue must close the stalled connection");
    };
    assert_eq!(u16::from(close.code), 1013);
    assert_eq!(close.reason.as_str(), "transport.slow_client");
    let removed = timeout(IO_DEADLINE, route_removals.recv()).await.unwrap();
    assert_eq!(removed, Some(stalled_id));

    deliver_and_receive(&realtime, author, &mut active).await;
    assert!(route_removals.try_recv().is_err());
    server.abort();
}

async fn connect(address: SocketAddr) -> Socket {
    let mut request = format!("ws://{address}/ws").into_client_request().unwrap();
    request
        .headers_mut()
        .insert(ORIGIN, LOCAL_ORIGIN.parse().unwrap());
    request
        .headers_mut()
        .insert(COOKIE, "access_token=test-session".parse().unwrap());
    timeout(IO_DEADLINE, connect_async(request))
        .await
        .unwrap()
        .unwrap()
        .0
}

async fn next_frame(socket: &mut Socket) -> Message {
    timeout(IO_DEADLINE, socket.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
}

async fn ready_connection(socket: &mut Socket) -> Uuid {
    let frame = next_frame(socket).await;
    let ready: Value = serde_json::from_str(frame.to_text().unwrap()).unwrap();
    assert_eq!(ready["type"], "connection.ready.v1");
    ready["payload"]["connectionId"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap()
}

async fn deliver_and_receive(realtime: &Realtime, author: Uuid, socket: &mut Socket) {
    let event_id = Uuid::now_v7();
    realtime.deliver(Delivery {
        target_user: author,
        notice: Notice::SyncRequired { event_id },
    });
    let frame = next_frame(socket).await;
    let notice: Value = serde_json::from_str(frame.to_text().unwrap()).unwrap();
    assert_eq!(
        notice,
        json!({"type": "sync.required.v1", "eventId": event_id})
    );
}

struct AuthorSession(Uuid);

impl VerifyAccessToken for AuthorSession {
    fn verify(&self, token: &str) -> Option<Session> {
        (token == "test-session").then(|| Session {
            actor_id: self.0,
            expires_at: std::time::Instant::now() + Duration::from_secs(120),
        })
    }
}

struct ObservedRegistry(mpsc::UnboundedSender<Uuid>);

impl RouteRegistry for ObservedRegistry {
    fn update(&self, route: Route, lease: Lease) -> RouteOperation<'_, ()> {
        Box::pin(async move {
            if matches!(lease, Lease::Remove) {
                self.0.send(route.connection).unwrap();
            }
            Ok(())
        })
    }
}

struct WaitingPublisher(Notify);

impl CommandPublisher for WaitingPublisher {
    fn publish(
        &self,
        _command: Command,
    ) -> Pin<Box<dyn future::Future<Output = Result<(), PublishError>> + Send + '_>> {
        Box::pin(async {
            self.0.notify_one();
            future::pending().await
        })
    }
}

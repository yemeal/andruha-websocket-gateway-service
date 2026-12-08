use std::time::Duration;

use axum::{
    body::{Body, to_bytes},
    http::{Request, StatusCode, Uri, header, uri::Authority},
};
use hyper::client::conn::http1;
use hyper_util::rt::TokioIo;
use serde::Deserialize;
use tokio::{net::TcpStream, time::timeout};
use tokio_util::task::AbortOnDropHandle;
use uuid::Uuid;

use crate::{
    ServiceError,
    application::ports::{DirectPeerLookup, TypingOperation, TypingUnavailable},
};

const LOOKUP_TIMEOUT: Duration = Duration::from_millis(500);
const MAX_DIALOG_BYTES: usize = 128 * 1024;

pub(crate) struct Messages {
    authority: Authority,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Dialog {
    dialog_id: Uuid,
    kind: String,
    participant_ids: Vec<Uuid>,
}

impl Messages {
    pub fn new(base_url: &str) -> Result<Self, ServiceError> {
        let url: Uri = base_url.parse()?;
        let authority = url
            .authority()
            .filter(|authority| !authority.as_str().contains('@'))
            .filter(|_| {
                url.scheme_str() == Some("http") && url.path() == "/" && url.query().is_none()
            })
            .ok_or("WS_MESSAGES_BASE_URL must be an HTTP origin")?;
        Ok(Self {
            authority: authority.clone(),
        })
    }

    async fn read_dialog(
        &self,
        dialog_id: Uuid,
        access_token: &str,
    ) -> Result<Option<Dialog>, TypingUnavailable> {
        let stream = TcpStream::connect((
            self.authority.host(),
            self.authority.port_u16().unwrap_or(80),
        ))
        .await
        .map_err(|_| TypingUnavailable)?;
        let (mut client, connection) = http1::handshake(TokioIo::new(stream))
            .await
            .map_err(|_| TypingUnavailable)?;
        let request = Request::get(format!("/api/v1/dialogues/{dialog_id}"))
            .header(header::HOST, self.authority.as_str())
            .header(header::AUTHORIZATION, format!("Bearer {access_token}"))
            .header(header::CONNECTION, "close")
            .body(Body::empty())
            .map_err(|_| TypingUnavailable)?;

        // Keep polling the connection until the response body has been consumed.
        let _connection = AbortOnDropHandle::new(tokio::spawn(connection));
        let response = client
            .send_request(request)
            .await
            .map_err(|_| TypingUnavailable)?;
        match response.status() {
            StatusCode::OK => {
                let body = to_bytes(Body::new(response.into_body()), MAX_DIALOG_BYTES)
                    .await
                    .map_err(|_| TypingUnavailable)?;
                serde_json::from_slice(&body)
                    .map(Some)
                    .map_err(|_| TypingUnavailable)
            }
            StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN | StatusCode::NOT_FOUND => Ok(None),
            _ => Err(TypingUnavailable),
        }
    }
}

impl DirectPeerLookup for Messages {
    fn find<'a>(
        &'a self,
        dialog_id: Uuid,
        actor_id: Uuid,
        access_token: &'a str,
    ) -> TypingOperation<'a, Option<Uuid>> {
        Box::pin(async move {
            let dialog = timeout(LOOKUP_TIMEOUT, self.read_dialog(dialog_id, access_token))
                .await
                .map_err(|_| TypingUnavailable)??;
            Ok(dialog.and_then(|dialog| {
                if dialog.dialog_id != dialog_id || dialog.kind != "DIRECT" {
                    return None;
                }
                match dialog.participant_ids.as_slice() {
                    [first, second] if first != second && *first == actor_id => Some(*second),
                    [first, second] if first != second && *second == actor_id => Some(*first),
                    _ => None,
                }
            }))
        })
    }
}

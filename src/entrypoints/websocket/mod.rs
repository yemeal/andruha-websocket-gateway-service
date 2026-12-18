mod presence;
mod protocol;
mod session;
mod sync;
#[cfg(test)]
mod tests;
mod typing;

use std::{collections::HashSet, sync::Arc};

use crate::{
    application::{SubmitCommand, ports::VerifyAccessToken, realtime::Realtime},
    core::lifecycle::Lifecycle,
    domain::Session,
};
use axum::{
    Router,
    extract::{State, ws::WebSocketUpgrade},
    http::{
        HeaderMap, HeaderValue, StatusCode,
        header::{COOKIE, ORIGIN},
        uri::Authority,
    },
    response::{IntoResponse, Response},
    routing::get,
};

// JSON surrogate pairs can take 12 bytes for one of the 4096 allowed characters.
const MAX_FRAME_BYTES: usize = 64 * 1024;
const MAX_WRITE_BYTES: usize = 2 * 1024 * 1024 + MAX_FRAME_BYTES;

pub(crate) struct Handshake {
    origins: HashSet<HeaderValue>,
    tokens: Arc<dyn VerifyAccessToken>,
}

impl Handshake {
    pub fn new(
        origins: impl IntoIterator<Item = HeaderValue>,
        tokens: Arc<dyn VerifyAccessToken>,
    ) -> Result<Self, &'static str> {
        let origins: HashSet<_> = origins.into_iter().collect();
        if origins.is_empty() || !origins.iter().all(is_http_origin) {
            return Err("WS_ALLOWED_ORIGINS must contain exact HTTP(S) origins");
        }
        Ok(Self { origins, tokens })
    }

    fn authorize(&self, headers: &HeaderMap) -> Result<Session, StatusCode> {
        let mut origins = headers.get_all(ORIGIN).iter();
        let origin_allowed = origins
            .next()
            .is_some_and(|origin| self.origins.contains(origin));
        if !origin_allowed || origins.next().is_some() {
            return Err(StatusCode::FORBIDDEN);
        }
        access_cookie(headers)
            .and_then(|token| self.tokens.verify(token))
            .ok_or(StatusCode::UNAUTHORIZED)
    }
}

fn is_http_origin(value: &HeaderValue) -> bool {
    let Some((scheme, authority)) = value.to_str().ok().and_then(|raw| raw.split_once("://"))
    else {
        return false;
    };
    matches!(scheme, "http" | "https")
        && !authority.contains(['@', '*'])
        && authority.parse::<Authority>().is_ok()
}

fn access_cookie(headers: &HeaderMap) -> Option<&str> {
    let mut token = None;
    for header in headers.get_all(COOKIE) {
        for cookie in header.to_str().ok()?.split(';') {
            let Some(("access_token", value)) = cookie.trim().split_once('=') else {
                continue;
            };
            if value.is_empty() || token.replace(value).is_some() {
                return None;
            }
        }
    }
    token
}

struct Endpoint {
    handshake: Handshake,
    commands: Option<SubmitCommand>,
    realtime: Option<Arc<Realtime>>,
    lifecycle: Arc<Lifecycle>,
}

pub(crate) fn router(
    handshake: Handshake,
    commands: Option<SubmitCommand>,
    realtime: Option<Arc<Realtime>>,
    lifecycle: Arc<Lifecycle>,
) -> Router {
    Router::new()
        .route("/ws", get(upgrade))
        .with_state(Arc::new(Endpoint {
            handshake,
            commands,
            realtime,
            lifecycle,
        }))
}

async fn upgrade(
    State(endpoint): State<Arc<Endpoint>>,
    headers: HeaderMap,
    upgrade: WebSocketUpgrade,
) -> Response {
    if endpoint.lifecycle.stopping.is_cancelled() {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    let session = match endpoint.handshake.authorize(&headers) {
        Ok(session) => session,
        Err(status) => return status.into_response(),
    };
    let access_token = endpoint
        .realtime
        .as_ref()
        .filter(|realtime| realtime.typing().is_some() || realtime.journal().is_some())
        .and_then(|_| access_cookie(&headers).map(str::to_owned));
    let task = endpoint.lifecycle.sessions.token();
    let connection = match &endpoint.realtime {
        Some(realtime) => realtime.register(session.actor_id).await.map(Some),
        None => Ok(None),
    };
    upgrade
        .max_frame_size(MAX_FRAME_BYTES)
        .max_message_size(MAX_FRAME_BYTES)
        .write_buffer_size(0)
        .max_write_buffer_size(MAX_WRITE_BYTES)
        .on_upgrade(move |socket| async move {
            let _task = task;
            match connection {
                Ok(connection) => {
                    session::maintain(
                        socket,
                        session,
                        &endpoint,
                        connection,
                        access_token.as_deref(),
                    )
                    .await;
                }
                Err(_) => session::reject_unavailable(socket).await,
            }
        })
}

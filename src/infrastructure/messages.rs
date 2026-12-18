use std::{collections::HashMap, time::Duration};

use axum::{
    body::Body,
    http::{Request, StatusCode, header},
};
use serde::Deserialize;
use uuid::Uuid;

use crate::{
    ServiceError,
    application::{
        ports::{
            Journal, JournalRead, PresenceAudience, PresenceOperation, PresenceUnavailable,
            TypingAudienceLookup, TypingOperation, TypingUnavailable,
        },
        presence::{Audience, DirectPage},
        sync::{Page, ReadError},
        typing::{GroupTyping, TypingAudience},
    },
};

use super::internal_http::InternalHttp;

const LOOKUP_TIMEOUT: Duration = Duration::from_millis(500);
const MAX_DIALOG_BYTES: usize = 128 * 1024;
const MAX_GROUP_DIALOG_BYTES: usize = 2 * 1024 * 1024;
const JOURNAL_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_JOURNAL_BYTES: usize = 2 * 1024 * 1024;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct JournalPage {
    items: Vec<Box<serde_json::value::RawValue>>,
    cursor: String,
    has_more: bool,
}

impl Journal for Messages {
    fn read<'a>(&'a self, token: &'a str, cursor: Option<&'a str>) -> JournalRead<'a> {
        Box::pin(async move {
            let mut path = String::from(concat!(
                "/api/v1/dialogues/sync?limit=25&view=groups-v1",
                "&messageView=tombstones-v1&receiptView=watermarks-v1&sendView=confirmations-v1"
            ));
            if let Some(cursor) = cursor {
                if cursor.is_empty()
                    || cursor.len() > 2048
                    || !cursor
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
                {
                    return Err(ReadError::InvalidCursor);
                }
                path.push_str("&cursor=");
                path.push_str(cursor);
            }
            let request = Request::get(path)
                .header(header::AUTHORIZATION, format!("Bearer {token}"))
                .body(Body::empty())
                .map_err(|_| ReadError::Unavailable)?;
            let (status, body) = self
                .http
                .send(request, MAX_JOURNAL_BYTES, JOURNAL_TIMEOUT)
                .await
                .map_err(|_| ReadError::Unavailable)?;
            match status {
                StatusCode::OK => {}
                StatusCode::BAD_REQUEST => return Err(ReadError::InvalidCursor),
                StatusCode::GONE => return Err(ReadError::ExpiredCursor),
                _ => return Err(ReadError::Unavailable),
            }
            let page: JournalPage =
                serde_json::from_slice(&body).map_err(|_| ReadError::Unavailable)?;
            Ok(Page {
                items: page.items,
                cursor: page.cursor,
                has_more: page.has_more,
            })
        })
    }
}

pub(crate) struct Messages {
    http: InternalHttp,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Dialog {
    dialog_id: Uuid,
    kind: String,
    participant_ids: Vec<Uuid>,
    group: Option<GroupRevision>,
}

#[derive(Deserialize)]
struct GroupRevision {
    #[serde(rename = "version", alias = "revision")]
    revision: u64,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct DialogPage {
    items: Vec<Dialog>,
    next_cursor: Option<String>,
}

impl Messages {
    pub fn new(base_url: &str) -> Result<Self, ServiceError> {
        let http = InternalHttp::from_origin(base_url)
            .ok_or("WS_MESSAGES_BASE_URL must be an HTTP origin")?;
        Ok(Self { http })
    }

    async fn read_dialog(
        &self,
        dialog_id: Uuid,
        access_token: &str,
        with_group_revision: bool,
    ) -> Result<Option<Dialog>, TypingUnavailable> {
        let (view, limit) = if with_group_revision {
            (
                "?view=groups-v1&includeProfiles=false",
                MAX_GROUP_DIALOG_BYTES,
            )
        } else {
            ("", MAX_DIALOG_BYTES)
        };
        let request = Request::get(format!("/api/v1/dialogues/{dialog_id}{view}"))
            .header(header::AUTHORIZATION, format!("Bearer {access_token}"))
            .body(Body::empty())
            .map_err(|_| TypingUnavailable)?;
        let (status, body) = self
            .http
            .send(request, limit, LOOKUP_TIMEOUT)
            .await
            .map_err(|_| TypingUnavailable)?;
        match status {
            StatusCode::OK => serde_json::from_slice(&body)
                .map(Some)
                .map_err(|_| TypingUnavailable),
            StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN | StatusCode::NOT_FOUND => Ok(None),
            _ => Err(TypingUnavailable),
        }
    }
}

impl Dialog {
    fn direct_peer(&self, actor_id: Uuid) -> Option<Uuid> {
        if self.kind != "DIRECT" {
            return None;
        }
        match self.participant_ids.as_slice() {
            [first, second] if first != second && *first == actor_id => Some(*second),
            [first, second] if first != second && *second == actor_id => Some(*first),
            _ => None,
        }
    }
}

impl TypingAudienceLookup for Messages {
    fn find<'a>(
        &'a self,
        dialog_id: Uuid,
        actor_id: Uuid,
        access_token: &'a str,
    ) -> TypingOperation<'a, Option<TypingAudience>> {
        Box::pin(async move {
            let dialog = self.read_dialog(dialog_id, access_token, true).await?;
            Ok(dialog
                .filter(|dialog| dialog.dialog_id == dialog_id)
                .and_then(|dialog| {
                    if dialog.kind == "GROUP" && dialog.participant_ids.contains(&actor_id) {
                        dialog
                            .group
                            .filter(|group| group.revision > 0)
                            .map(|group| {
                                TypingAudience::Group(GroupTyping {
                                    dialog_id,
                                    revision: group.revision,
                                })
                            })
                    } else {
                        dialog.direct_peer(actor_id).map(TypingAudience::Direct)
                    }
                }))
        })
    }
}

impl PresenceAudience for Messages {
    fn audience<'a>(
        &'a self,
        dialog_id: Uuid,
        actor_id: Uuid,
        access_token: &'a str,
    ) -> PresenceOperation<'a, Option<Audience>> {
        Box::pin(async move {
            let dialog = self
                .read_dialog(dialog_id, access_token, false)
                .await
                .map_err(|_| PresenceUnavailable)?;
            Ok(dialog
                .filter(|dialog| dialog.dialog_id == dialog_id)
                .and_then(|dialog| {
                    if dialog.kind == "GROUP" && dialog.participant_ids.contains(&actor_id) {
                        Some(Audience::Group(dialog.participant_ids))
                    } else {
                        dialog.direct_peer(actor_id).map(Audience::Direct)
                    }
                }))
        })
    }

    fn direct_page<'a>(
        &'a self,
        actor_id: Uuid,
        token: &'a str,
        cursor: Option<&'a str>,
    ) -> PresenceOperation<'a, DirectPage> {
        Box::pin(async move {
            let mut path = String::from("/api/v1/dialogues/?limit=100");
            if let Some(cursor) = cursor {
                if cursor.len() > 2_048
                    || !cursor.bytes().all(|byte| {
                        byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'=')
                    })
                {
                    return Err(PresenceUnavailable);
                }
                path.push_str("&cursor=");
                path.push_str(cursor);
            }
            let request = Request::get(path)
                .header(header::AUTHORIZATION, format!("Bearer {token}"))
                .body(Body::empty())
                .map_err(|_| PresenceUnavailable)?;
            let (status, body) = self
                .http
                .send(request, MAX_GROUP_DIALOG_BYTES, LOOKUP_TIMEOUT)
                .await
                .map_err(|_| PresenceUnavailable)?;
            if status != StatusCode::OK {
                return Err(PresenceUnavailable);
            }
            let page: DialogPage =
                serde_json::from_slice(&body).map_err(|_| PresenceUnavailable)?;
            if page
                .next_cursor
                .as_deref()
                .is_some_and(|next| Some(next) == cursor)
            {
                return Err(PresenceUnavailable);
            }
            Ok(DirectPage {
                peers: page
                    .items
                    .iter()
                    .filter_map(|dialog| {
                        dialog
                            .direct_peer(actor_id)
                            .map(|peer| (dialog.dialog_id, peer))
                    })
                    .collect::<HashMap<_, _>>(),
                next: page.next_cursor,
            })
        })
    }
}

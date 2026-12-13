use std::{future::pending, time::Duration};

use futures_util::{FutureExt, future::BoxFuture};
use serde::Serialize;
use tokio::time::{Instant, sleep_until};
use uuid::Uuid;

use super::protocol::error;
use crate::application::sync::{Query, ReadError, ReadJournal};

const READ_SPACING: Duration = Duration::from_millis(100);

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Reply<'a> {
    #[serde(rename = "type")]
    kind: &'static str,
    request_id: Uuid,
    payload: Payload<'a>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Payload<'a> {
    items: &'a [Box<serde_json::value::RawValue>],
    cursor: &'a str,
    has_more: bool,
}

// Одно чтение на сокет. Пока Messages отвечает, сессия продолжает
// обрабатывать команды, уведомления и heartbeat. Закрытие отменяет чтение.
pub(super) struct JournalSession<'a> {
    reader: &'a ReadJournal,
    token: &'a str,
    next: Instant,
    response: Option<BoxFuture<'a, String>>,
}

impl<'a> JournalSession<'a> {
    pub fn new(reader: &'a ReadJournal, token: &'a str) -> Self {
        Self {
            reader,
            token,
            next: Instant::now(),
            response: None,
        }
    }

    pub fn start(&mut self, request_id: Uuid, cursor: Option<String>) -> bool {
        if self.response.is_some() {
            return false;
        }
        let (reader, token, next) = (self.reader, self.token, self.next);
        self.next = Instant::now().max(next) + READ_SPACING;
        self.response = Some(
            async move {
                sleep_until(next).await;
                let query = Query {
                    token,
                    cursor: cursor.as_deref(),
                };
                let unavailable =
                    || error(Some(request_id), "transport.unavailable", true).to_string();
                match reader.execute(query).await {
                    Ok(page) => serde_json::to_string(&Reply {
                        kind: "sync.page.v1",
                        request_id,
                        payload: Payload {
                            items: &page.items,
                            cursor: &page.cursor,
                            has_more: page.has_more,
                        },
                    })
                    .unwrap_or_else(|_| unavailable()),
                    Err(ReadError::InvalidCursor) => {
                        error(Some(request_id), "invalid_cursor", false).to_string()
                    }
                    Err(ReadError::ExpiredCursor) => {
                        error(Some(request_id), "full_resync_required", false).to_string()
                    }
                    Err(ReadError::Unavailable) => unavailable(),
                }
            }
            .boxed(),
        );
        true
    }
}

pub(super) async fn receive(journal: Option<&mut JournalSession<'_>>) -> String {
    let Some(journal) = journal else {
        return pending().await;
    };
    let Some(response) = journal.response.as_mut() else {
        return pending().await;
    };
    let reply = response.await;
    journal.response = None;
    reply
}

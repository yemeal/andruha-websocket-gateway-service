use serde::Deserialize;
use serde_json::{Value, json};
use uuid::Uuid;

use crate::{
    application::{CommandAccepted, SubmitCommand, SubmitCommandError, ports::PublishError},
    domain::{CommandPayload, ReceiptKind, Session},
};

#[derive(Deserialize)]
#[serde(tag = "type", rename_all_fields = "camelCase", deny_unknown_fields)]
pub(super) enum Frame {
    #[serde(rename = "sync.request.v1")]
    Sync {
        request_id: Uuid,
        payload: SyncPayload,
    },
    #[serde(rename = "message.send.v1")]
    Send {
        request_id: Uuid,
        payload: SendPayload,
    },
    #[serde(rename = "receipt.advance.v1")]
    Receipt {
        request_id: Uuid,
        payload: ReceiptPayload,
    },
    #[serde(rename = "typing.watch.v1")]
    TypingWatch { payload: WatchPayload },
    #[serde(rename = "typing.started.v1")]
    TypingStarted { payload: TypingPayload },
    #[serde(rename = "typing.stopped.v1")]
    TypingStopped { payload: TypingPayload },
    #[serde(rename = "presence.watch.v1")]
    PresenceWatch {
        request_id: Uuid,
        payload: PresencePayload,
    },
    #[serde(rename = "presence.list.watch.v1")]
    PresenceListWatch {
        request_id: Uuid,
        payload: PresenceListPayload,
    },
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct SyncPayload {
    pub cursor: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct SendPayload {
    dialog_id: Uuid,
    client_message_id: Uuid,
    text: Option<String>,
    attachment_ids: Vec<Uuid>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct ReceiptPayload {
    dialog_id: Uuid,
    kind: WireReceiptKind,
    through_message_id: Uuid,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct WatchPayload {
    dialog_id: Option<Uuid>,
    include_list: Option<bool>,
    group_revision: Option<u64>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct TypingPayload {
    dialog_id: Uuid,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct PresencePayload {
    pub dialog_id: Option<Uuid>,
    pub member_ids: Option<Vec<Uuid>>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct PresenceListPayload {
    pub dialog_ids: Vec<Uuid>,
}

pub(super) enum TypingRequest {
    Watch {
        dialog_id: Option<Uuid>,
        include_list: Option<bool>,
        group_revision: Option<u64>,
    },
    Update {
        dialog_id: Uuid,
        started: bool,
    },
}

impl Frame {
    pub fn parse(text: &str) -> Option<Self> {
        serde_json::from_str(text).ok()
    }

    pub fn into_typing(self) -> Result<TypingRequest, Self> {
        Ok(match self {
            Self::TypingWatch { payload } => TypingRequest::Watch {
                dialog_id: payload.dialog_id,
                include_list: payload.include_list,
                group_revision: payload.group_revision,
            },
            Self::TypingStarted { payload } => TypingRequest::Update {
                dialog_id: payload.dialog_id,
                started: true,
            },
            Self::TypingStopped { payload } => TypingRequest::Update {
                dialog_id: payload.dialog_id,
                started: false,
            },
            command => return Err(command),
        })
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "UPPERCASE")]
enum WireReceiptKind {
    Delivered,
    Read,
}

pub(super) async fn submit(
    use_case: &SubmitCommand,
    session: &Session,
    connection: Option<Uuid>,
    frame: Option<Frame>,
) -> Value {
    let Some(frame) = frame else {
        return error(None, "command.invalid", false);
    };
    let (request_id, dialog_id, payload) = match frame {
        Frame::Send {
            request_id,
            payload,
        } => {
            let Some(data) = CommandPayload::send(
                payload.client_message_id,
                payload.text,
                payload.attachment_ids,
            ) else {
                return error(Some(request_id), "command.invalid", false);
            };
            (request_id, payload.dialog_id, data)
        }
        Frame::Receipt {
            request_id,
            payload,
        } => {
            let kind = match payload.kind {
                WireReceiptKind::Delivered => ReceiptKind::Delivered,
                WireReceiptKind::Read => ReceiptKind::Read,
            };
            let data = CommandPayload::Receipt {
                kind,
                through_message_id: payload.through_message_id,
            };
            (request_id, payload.dialog_id, data)
        }
        _ => return error(None, "command.invalid", false),
    };
    match use_case
        .execute(session, connection, request_id, dialog_id, payload)
        .await
    {
        Ok(acceptance) => accepted(acceptance),
        Err(SubmitCommandError::ReceiptsDisabled) => {
            error(Some(request_id), "command.receipts_disabled", false)
        }
        Err(SubmitCommandError::AttachmentsDisabled) => {
            error(Some(request_id), "command.attachments_disabled", false)
        }
        Err(SubmitCommandError::Publish(PublishError::Busy)) => {
            error(Some(request_id), "transport.busy", true)
        }
        Err(SubmitCommandError::Publish(PublishError::Unavailable)) => {
            error(Some(request_id), "transport.unavailable", true)
        }
        Err(SubmitCommandError::Publish(PublishError::RateLimited(retry_after_ms))) => json!({
            "type": "error.v1",
            "requestId": request_id,
            "payload": {"code": "rate_limited", "retryable": true, "retryAfterMs": retry_after_ms},
        }),
    }
}

fn accepted(acceptance: CommandAccepted) -> Value {
    let mut payload = json!({
        "commandId": acceptance.command_id,
        "commandType": acceptance.command_type,
    });
    if let Some(client_message_id) = acceptance.client_message_id {
        payload["clientMessageId"] = json!(client_message_id);
    }
    json!({"type": "command.accepted.v1", "requestId": acceptance.request_id, "payload": payload})
}

pub(super) fn error(request_id: Option<Uuid>, code: &'static str, retryable: bool) -> Value {
    json!({
        "type": "error.v1",
        "requestId": request_id,
        "payload": {"code": code, "retryable": retryable},
    })
}

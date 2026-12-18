use std::num::NonZeroU64;

use chrono::DateTime;
use serde::{Deserialize, Deserializer};
use serde_json::value::RawValue;
use uuid::Uuid;

use crate::application::{
    realtime::{Notice, Persisted, Rejected, RejectionCode},
    typing::GroupTyping,
};
use crate::domain::MAX_MESSAGE_ATTACHMENTS;

#[cfg(test)]
#[path = "../../application/dispatch_event/tests.rs"]
mod tests;

#[cfg(test)]
mod group_lifecycle_tests;

#[cfg(test)]
mod contract_tests;

const MESSAGES_PRODUCER: &str = "andruha-messages-dialogues-service";
const MAX_SNAPSHOT_TEXT_LENGTH: usize = 4096;
const MAX_ATTACHMENT_BYTES: u64 = 25 * 1024 * 1024;

#[derive(Clone, Copy, Debug)]
pub(crate) struct InvalidEvent {
    pub code: &'static str,
    pub stage: &'static str,
}

const INVALID_PAYLOAD: InvalidEvent = InvalidEvent {
    code: "event.invalid_payload",
    stage: "CONTRACT_VALIDATION",
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Envelope<'a> {
    event_id: Uuid,
    event_type: String,
    schema_version: u32,
    occurred_at: String,
    producer: String,
    correlation_id: Uuid,
    #[serde(default, rename = "causationId", deserialize_with = "non_null_uuid")]
    _causation_id: Option<Uuid>,
    #[serde(borrow)]
    payload: &'a RawValue,
}

fn non_null_uuid<'de, D: Deserializer<'de>>(input: D) -> Result<Option<Uuid>, D::Error> {
    Uuid::deserialize(input).map(Some)
}

fn required_nullable<'de, D, T>(input: D) -> Result<Option<T>, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de>,
{
    Option::deserialize(input)
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Address {
    target_user_id: Uuid,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct MessageSnapshot {
    message_id: Uuid,
    sender_id: Uuid,
    #[serde(rename = "dialogId")]
    _dialog_id: Uuid,
    sent_at: String,
    #[serde(deserialize_with = "required_nullable")]
    text: Option<String>,
    attachments: Vec<AttachmentSnapshot>,
}

impl MessageSnapshot {
    fn validate(&self) -> Result<(), InvalidEvent> {
        let length = self.text.as_ref().map_or(0, |text| text.chars().count());
        if DateTime::parse_from_rfc3339(&self.sent_at).is_err()
            || length > MAX_SNAPSHOT_TEXT_LENGTH
            || self.attachments.len() > MAX_MESSAGE_ATTACHMENTS
            || (length == 0 && self.attachments.is_empty())
            || self
                .attachments
                .iter()
                .any(|attachment| !attachment.valid())
        {
            return Err(INVALID_PAYLOAD);
        }
        Ok(())
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct AttachmentSnapshot {
    #[serde(rename = "objectId")]
    _object_id: Uuid,
    media_type: String,
    size_bytes: NonZeroU64,
    sha256_base64: String,
}

impl AttachmentSnapshot {
    fn valid(&self) -> bool {
        !self.media_type.is_empty()
            && self.media_type.chars().count() <= 255
            && self.size_bytes.get() <= MAX_ATTACHMENT_BYTES
            && self
                .sha256_base64
                .as_bytes()
                .strip_suffix(b"=")
                .is_some_and(|digest| {
                    digest.len() == 43
                        && digest.iter().all(|byte| {
                            byte.is_ascii_alphanumeric() || matches!(*byte, b'+' | b'/')
                        })
                })
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct MessageCreated {
    #[serde(rename = "targetUserId")]
    _target_user: Uuid,
    message: MessageSnapshot,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct MessagePersisted {
    #[serde(rename = "targetUserId")]
    _target_user: Uuid,
    client_message_id: Uuid,
    message: MessageSnapshot,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct MessageRejected {
    #[serde(rename = "targetUserId")]
    _target_user: Uuid,
    #[serde(rename = "dialogId")]
    _dialog_id: Uuid,
    client_message_id: Uuid,
    retryable: bool,
    code: RejectionCode,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct MessageChange {
    #[serde(rename = "targetUserId")]
    _target_user: Uuid,
    #[serde(rename = "dialogId")]
    _dialog_id: Uuid,
    #[serde(rename = "messageId")]
    _message_id: Uuid,
    #[serde(rename = "position")]
    _position: NonZeroU64,
    version: u64,
    is_deleted: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct DirectReceipt {
    #[serde(rename = "targetUserId")]
    _target_user: Uuid,
    #[serde(rename = "dialogId")]
    _dialog_id: Uuid,
    #[serde(rename = "throughMessageId")]
    _through_message_id: Uuid,
    #[serde(rename = "statusVersion")]
    _status_version: NonZeroU64,
    #[serde(rename = "kind")]
    _kind: ReceiptKind,
    through_message_time: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
enum ReceiptKind {
    Delivered,
    Read,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct GroupReceipt {
    #[serde(rename = "targetUserId")]
    _target_user: Uuid,
    #[serde(rename = "dialogId")]
    _dialog_id: Uuid,
    #[serde(rename = "readerId")]
    _reader_id: Uuid,
    #[serde(rename = "deliveredThrough")]
    _delivered_through: ReceiptCheckpoint,
    #[serde(rename = "readThrough", deserialize_with = "required_nullable")]
    _read_through: Option<ReceiptCheckpoint>,
    status_version: u64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ReceiptCheckpoint {
    #[serde(rename = "messageId")]
    _message_id: Uuid,
    #[serde(rename = "position")]
    _position: NonZeroU64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct GroupLifecycle {
    #[serde(rename = "targetUserId")]
    target_user: Uuid,
    #[serde(rename = "dialogId")]
    dialog_id: Uuid,
    #[serde(rename = "groupVersion")]
    group_version: NonZeroU64,
    #[serde(rename = "changeType")]
    _change_type: GroupChange,
}

#[derive(Deserialize)]
enum GroupChange {
    #[serde(rename = "group.created")]
    Created,
    #[serde(rename = "group.members_changed")]
    MembersChanged,
    #[serde(rename = "group.member_removed")]
    MemberRemoved,
    #[serde(rename = "group.member_left")]
    MemberLeft,
    #[serde(rename = "group.renamed")]
    Renamed,
    #[serde(rename = "group.ownership_transferred")]
    OwnershipTransferred,
}

#[derive(Debug)]
pub(crate) struct EventRoute {
    pub target_user: Uuid,
    pub notice: Notice,
    pub group_revision: Option<GroupTyping>,
}

pub(crate) fn for_delivery(key: Option<&[u8]>, raw: &[u8]) -> Result<EventRoute, InvalidEvent> {
    let event: Envelope<'_> = serde_json::from_slice(raw).map_err(|error| {
        if error.is_data() {
            InvalidEvent {
                code: "event.invalid_envelope",
                stage: "ENVELOPE_VALIDATION",
            }
        } else {
            InvalidEvent {
                code: "event.invalid_json",
                stage: "DECODE",
            }
        }
    })?;
    if event.producer != MESSAGES_PRODUCER
        || DateTime::parse_from_rfc3339(&event.occurred_at).is_err()
    {
        return Err(InvalidEvent {
            code: "event.invalid_origin",
            stage: "ENVELOPE_VALIDATION",
        });
    }
    let target_user = decode_payload::<Address>(event.payload)?.target_user_id;
    if key != Some(target_user.to_string().as_bytes()) {
        return Err(InvalidEvent {
            code: "event.invalid_key",
            stage: "CONTRACT_VALIDATION",
        });
    }

    let event_id = event.event_id;
    let request_id = event.correlation_id;
    let payload = event.payload;
    let mut group_revision = None;
    let notice = match (event.event_type.as_str(), event.schema_version) {
        ("message.created.v1", 1) => {
            decode_payload::<MessageCreated>(payload)?
                .message
                .validate()?;
            Notice::SyncRequired { event_id }
        }
        ("message.persisted.v1", 1) => {
            let result = decode_payload::<MessagePersisted>(payload)?;
            result.message.validate()?;
            if result.message.sender_id != target_user
                || result.client_message_id.get_version_num() != 7
            {
                return Err(INVALID_PAYLOAD);
            }
            Notice::Persisted {
                event_id,
                request_id,
                payload: Persisted {
                    client_message_id: result.client_message_id,
                    message_id: result.message.message_id,
                },
            }
        }
        ("message.rejected.v1", 1) => {
            let result = decode_payload::<MessageRejected>(payload)?;
            if result.retryable {
                return Err(INVALID_PAYLOAD);
            }
            Notice::Rejected {
                event_id,
                request_id,
                payload: Rejected {
                    client_message_id: result.client_message_id,
                    code: result.code,
                    retryable: false,
                },
            }
        }
        ("message.edited.v1" | "message.deleted.v1", 1) => {
            let result = decode_payload::<MessageChange>(payload)?;
            if result.version < 2 || result.is_deleted != (event.event_type == "message.deleted.v1")
            {
                return Err(INVALID_PAYLOAD);
            }
            Notice::SyncRequired { event_id }
        }
        ("group.lifecycle.v1", 1) => {
            let group = decode_payload::<GroupLifecycle>(payload)?;
            if group.target_user != target_user {
                return Err(INVALID_PAYLOAD);
            }
            group_revision = Some(GroupTyping {
                dialog_id: group.dialog_id,
                revision: group.group_version.get(),
            });
            Notice::SyncRequired { event_id }
        }
        ("receipt.watermark_advanced.v1", 1) => {
            let result = decode_payload::<DirectReceipt>(payload)?;
            if DateTime::parse_from_rfc3339(&result.through_message_time).is_err() {
                return Err(INVALID_PAYLOAD);
            }
            Notice::SyncRequired { event_id }
        }
        ("receipt.watermark_advanced.v2", 2) => {
            if decode_payload::<GroupReceipt>(payload)?.status_version < 2 {
                return Err(INVALID_PAYLOAD);
            }
            Notice::SyncRequired { event_id }
        }
        _ => {
            return Err(InvalidEvent {
                code: "event.unsupported_version",
                stage: "UNSUPPORTED_VERSION",
            });
        }
    };
    Ok(EventRoute {
        target_user,
        notice,
        group_revision,
    })
}

fn decode_payload<'a, T: Deserialize<'a>>(payload: &'a RawValue) -> Result<T, InvalidEvent> {
    serde_json::from_str(payload.get()).map_err(|_| INVALID_PAYLOAD)
}

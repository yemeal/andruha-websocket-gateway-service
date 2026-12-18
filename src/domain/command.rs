use std::time::SystemTime;

use unicode_normalization::UnicodeNormalization;
use uuid::{Uuid, Variant};

#[cfg(test)]
mod tests;

const MAX_MESSAGE_TEXT_LENGTH: usize = 4096;
pub(crate) const MAX_MESSAGE_ATTACHMENTS: usize = 10;

pub(crate) struct Command {
    pub id: Uuid,
    pub request_id: Uuid,
    pub actor_id: Uuid,
    pub dialog_id: Uuid,
    pub issued_at: SystemTime,
    pub payload: CommandPayload,
}

pub(crate) enum CommandPayload {
    Send {
        client_message_id: Uuid,
        content: MessageContent,
    },
    Receipt {
        kind: ReceiptKind,
        through_message_id: Uuid,
    },
}

impl CommandPayload {
    pub fn send(
        client_message_id: Uuid,
        text: Option<String>,
        attachment_ids: Vec<Uuid>,
    ) -> Option<Self> {
        if client_message_id.get_version_num() != 7
            || client_message_id.get_variant() != Variant::RFC4122
        {
            return None;
        }
        Some(Self::Send {
            client_message_id,
            content: MessageContent::new(text, attachment_ids)?,
        })
    }

    pub fn client_message_id(&self) -> Option<Uuid> {
        match self {
            Self::Send {
                client_message_id, ..
            } => Some(*client_message_id),
            Self::Receipt { .. } => None,
        }
    }
}

pub(crate) enum ReceiptKind {
    Delivered,
    Read,
}

#[derive(Debug)]
pub(crate) struct MessageContent {
    text: Option<String>,
    attachment_ids: Vec<Uuid>,
}

impl MessageContent {
    fn new(text: Option<String>, attachment_ids: Vec<Uuid>) -> Option<Self> {
        if attachment_ids.len() > MAX_MESSAGE_ATTACHMENTS {
            return None;
        }
        let text = text.map(|value| {
            value
                .nfc()
                .collect::<String>()
                .replace("\r\n", "\n")
                .replace('\r', "\n")
                .trim()
                .to_owned()
        });
        if text.is_none() && attachment_ids.is_empty()
            || text.as_ref().is_some_and(|text| {
                text.is_empty() || text.chars().count() > MAX_MESSAGE_TEXT_LENGTH
            })
            || attachment_ids
                .iter()
                .enumerate()
                .any(|(index, id)| attachment_ids[..index].contains(id))
        {
            return None;
        }
        Some(Self {
            text,
            attachment_ids,
        })
    }

    pub fn text(&self) -> Option<&str> {
        self.text.as_deref()
    }

    pub fn attachment_ids(&self) -> &[Uuid] {
        &self.attachment_ids
    }
}

use std::{sync::Arc, time::SystemTime};

use uuid::Uuid;

use super::ports::{CommandLimiter, CommandPublisher, PublishError};
use crate::domain::{Command, CommandPayload, Session};

#[cfg(test)]
mod tests;

pub(crate) struct SubmitCommand {
    publisher: Arc<dyn CommandPublisher>,
    limiter: Option<Arc<dyn CommandLimiter>>,
    receipts_enabled: bool,
    attachments_enabled: bool,
}

pub(crate) enum SubmitCommandError {
    ReceiptsDisabled,
    AttachmentsDisabled,
    Publish(PublishError),
}

pub(crate) struct CommandAccepted {
    pub request_id: Uuid,
    pub command_id: Uuid,
    pub command_type: &'static str,
    pub client_message_id: Option<Uuid>,
}

impl SubmitCommand {
    pub fn new(
        publisher: Arc<dyn CommandPublisher>,
        limiter: Option<Arc<dyn CommandLimiter>>,
        receipts_enabled: bool,
    ) -> Self {
        Self {
            publisher,
            limiter,
            receipts_enabled,
            attachments_enabled: false,
        }
    }

    pub fn with_attachments(mut self, enabled: bool) -> Self {
        self.attachments_enabled = enabled;
        self
    }

    pub fn receipts_available(&self) -> bool {
        self.receipts_enabled
    }

    pub async fn execute(
        &self,
        session: &Session,
        connection: Option<Uuid>,
        request_id: Uuid,
        dialog_id: Uuid,
        payload: CommandPayload,
    ) -> Result<CommandAccepted, SubmitCommandError> {
        match &payload {
            CommandPayload::Send { content, .. }
                if !self.attachments_enabled && !content.attachment_ids().is_empty() =>
            {
                return Err(SubmitCommandError::AttachmentsDisabled);
            }
            CommandPayload::Receipt { .. } if !self.receipts_enabled => {
                return Err(SubmitCommandError::ReceiptsDisabled);
            }
            _ => {}
        }
        let command = Command {
            id: Uuid::now_v7(),
            request_id,
            actor_id: session.actor_id,
            dialog_id,
            issued_at: SystemTime::now(),
            payload,
        };
        if let Some(limiter) = &self.limiter {
            let connection =
                connection.ok_or(SubmitCommandError::Publish(PublishError::Unavailable))?;
            limiter
                .reserve(session.actor_id, connection, command.id)
                .await
                .map_err(SubmitCommandError::Publish)?;
        }
        let accepted = CommandAccepted {
            request_id,
            command_id: command.id,
            command_type: super::command_type(&command.payload),
            client_message_id: command.payload.client_message_id(),
        };
        self.publisher
            .publish(command)
            .await
            .map_err(SubmitCommandError::Publish)?;
        Ok(accepted)
    }
}

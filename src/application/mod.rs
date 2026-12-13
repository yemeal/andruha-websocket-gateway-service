pub(crate) mod ports;
pub(crate) mod presence;
pub(crate) mod realtime;
mod submit_command;
pub(crate) mod sync;
pub(crate) mod typing;

pub(crate) use submit_command::{CommandAccepted, SubmitCommand, SubmitCommandError};

pub(crate) fn command_type(payload: &crate::domain::CommandPayload) -> &'static str {
    use crate::domain::CommandPayload;
    match payload {
        CommandPayload::Send { .. } => "message.send.v1",
        CommandPayload::Receipt { .. } => "receipt.advance.v1",
    }
}

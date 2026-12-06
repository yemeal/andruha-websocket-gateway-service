use std::{
    future::Future,
    pin::Pin,
    sync::{Arc, Mutex},
    task::Poll,
    time::{Duration, Instant},
};

use tokio::sync::Notify;
use uuid::{Uuid, uuid};

use super::{
    Command, CommandLimiter, CommandPayload, CommandPublisher, PublishError, Session,
    SubmitCommand, SubmitCommandError,
};
use crate::domain::ReceiptKind;

const ACTOR: Uuid = Uuid::from_u128(1);
const CONNECTION: Uuid = Uuid::from_u128(2);
const REQUEST: Uuid = Uuid::from_u128(3);
const DIALOG: Uuid = Uuid::from_u128(4);
const THROUGH_MESSAGE: Uuid = Uuid::from_u128(5);
const CLIENT_MESSAGE_ID: Uuid = uuid!("019dc70a-409f-726f-88e8-76b51837d39c");

struct Publisher {
    sent: Mutex<Vec<Command>>,
    result: Result<(), PublishError>,
    ack: Option<Notify>,
}

impl Publisher {
    fn new(result: Result<(), PublishError>) -> Self {
        Self {
            sent: Mutex::default(),
            result,
            ack: None,
        }
    }
}

impl CommandPublisher for Publisher {
    fn publish(
        &self,
        command: Command,
    ) -> Pin<Box<dyn Future<Output = Result<(), PublishError>> + Send + '_>> {
        Box::pin(async move {
            self.sent.lock().unwrap().push(command);
            if let Some(ack) = &self.ack {
                ack.notified().await;
            }
            self.result
        })
    }
}

struct Limiter {
    reservations: Mutex<Vec<(Uuid, Uuid, Uuid)>>,
    result: Result<(), PublishError>,
}

impl Limiter {
    fn new(result: Result<(), PublishError>) -> Self {
        Self {
            reservations: Mutex::default(),
            result,
        }
    }
}

impl CommandLimiter for Limiter {
    fn reserve(
        &self,
        user: Uuid,
        connection: Uuid,
        command: Uuid,
    ) -> Pin<Box<dyn Future<Output = Result<(), PublishError>> + Send + '_>> {
        Box::pin(async move {
            self.reservations
                .lock()
                .unwrap()
                .push((user, connection, command));
            self.result
        })
    }
}

fn authenticated_session() -> Session {
    Session {
        actor_id: ACTOR,
        expires_at: Instant::now() + Duration::from_secs(60),
    }
}

fn text_send() -> CommandPayload {
    CommandPayload::send(CLIENT_MESSAGE_ID, Some("message".to_owned()), Vec::new())
        .expect("valid send payload")
}

fn read_receipt() -> CommandPayload {
    CommandPayload::Receipt {
        kind: ReceiptKind::Read,
        through_message_id: THROUGH_MESSAGE,
    }
}

#[tokio::test]
async fn disabled_commands_do_not_reserve_quota_or_publish() {
    let publisher = Arc::new(Publisher::new(Ok(())));
    let limiter = Arc::new(Limiter::new(Ok(())));
    let submit = SubmitCommand::new(publisher.clone(), Some(limiter.clone()), false);
    let session = authenticated_session();
    let with_attachment =
        CommandPayload::send(CLIENT_MESSAGE_ID, None, vec![Uuid::from_u128(6)]).unwrap();

    let result = submit
        .execute(&session, Some(CONNECTION), REQUEST, DIALOG, read_receipt())
        .await;
    assert!(matches!(result, Err(SubmitCommandError::ReceiptsDisabled)));

    let result = submit
        .execute(&session, Some(CONNECTION), REQUEST, DIALOG, with_attachment)
        .await;
    assert!(matches!(
        result,
        Err(SubmitCommandError::AttachmentsDisabled)
    ));
    assert!(limiter.reservations.lock().unwrap().is_empty());
    assert!(publisher.sent.lock().unwrap().is_empty());
}

#[tokio::test]
async fn quota_denial_preserves_the_retry_delay_and_prevents_publication() {
    let publisher = Arc::new(Publisher::new(Ok(())));
    let limiter = Arc::new(Limiter::new(Err(PublishError::RateLimited(4200))));
    let submit = SubmitCommand::new(publisher.clone(), Some(limiter), true);

    let result = submit
        .execute(
            &authenticated_session(),
            Some(CONNECTION),
            REQUEST,
            DIALOG,
            text_send(),
        )
        .await;

    assert!(matches!(
        result,
        Err(SubmitCommandError::Publish(PublishError::RateLimited(4200)))
    ));
    assert!(publisher.sent.lock().unwrap().is_empty());
}

#[tokio::test]
async fn distributed_quota_requires_a_registered_connection_before_publishing() {
    let publisher = Arc::new(Publisher::new(Ok(())));
    let limiter = Arc::new(Limiter::new(Ok(())));
    let submit = SubmitCommand::new(publisher.clone(), Some(limiter.clone()), true);

    let result = submit
        .execute(&authenticated_session(), None, REQUEST, DIALOG, text_send())
        .await;

    assert!(matches!(
        result,
        Err(SubmitCommandError::Publish(PublishError::Unavailable))
    ));
    assert!(limiter.reservations.lock().unwrap().is_empty());
    assert!(publisher.sent.lock().unwrap().is_empty());
}

#[tokio::test]
async fn send_returns_acceptance_only_after_ack_with_the_published_command_id() {
    let publisher = Arc::new(Publisher {
        ack: Some(Notify::new()),
        ..Publisher::new(Ok(()))
    });
    let limiter = Arc::new(Limiter::new(Ok(())));
    let submit = SubmitCommand::new(publisher.clone(), Some(limiter.clone()), true);
    let session = authenticated_session();
    let submission = submit.execute(&session, Some(CONNECTION), REQUEST, DIALOG, text_send());
    tokio::pin!(submission);

    assert!(futures_util::poll!(&mut submission).is_pending());
    let command_id = {
        let sent = publisher.sent.lock().unwrap();
        let [command] = sent.as_slice() else {
            panic!("expected one command awaiting broker acknowledgement");
        };
        assert_eq!(command.actor_id, ACTOR);
        assert_eq!(command.dialog_id, DIALOG);
        assert_eq!(command.request_id, REQUEST);
        assert_eq!(command.payload.client_message_id(), Some(CLIENT_MESSAGE_ID));
        command.id
    };
    assert_eq!(
        limiter.reservations.lock().unwrap().as_slice(),
        &[(ACTOR, CONNECTION, command_id)]
    );

    publisher.ack.as_ref().unwrap().notify_one();
    let Poll::Ready(Ok(accepted)) = futures_util::poll!(&mut submission) else {
        panic!("broker acknowledgement should complete the submission");
    };
    assert_eq!(accepted.command_id, command_id);
    assert_eq!(accepted.request_id, REQUEST);
    assert_eq!(accepted.command_type, "message.send.v1");
    assert_eq!(accepted.client_message_id, Some(CLIENT_MESSAGE_ID));
}

#[tokio::test]
async fn enabled_receipt_preserves_its_target_without_a_send_id() {
    let publisher = Arc::new(Publisher::new(Ok(())));
    let submit = SubmitCommand::new(publisher.clone(), None, true);

    let Ok(accepted) = submit
        .execute(
            &authenticated_session(),
            None,
            REQUEST,
            DIALOG,
            read_receipt(),
        )
        .await
    else {
        panic!("expected the enabled receipt to be accepted");
    };
    let sent = publisher.sent.lock().unwrap();
    let [command] = sent.as_slice() else {
        panic!("expected one published receipt");
    };
    assert!(matches!(
        &command.payload,
        CommandPayload::Receipt { kind: ReceiptKind::Read, through_message_id }
            if *through_message_id == THROUGH_MESSAGE
    ));
    assert_eq!(accepted.command_id, command.id);
    assert_eq!(accepted.command_type, "receipt.advance.v1");
    assert_eq!(accepted.client_message_id, None);
}

#[tokio::test]
async fn publisher_failures_never_produce_acceptance() {
    for failure in [PublishError::Busy, PublishError::Unavailable] {
        let publisher = Arc::new(Publisher::new(Err(failure)));
        let submit = SubmitCommand::new(publisher.clone(), None, true);

        let result = submit
            .execute(&authenticated_session(), None, REQUEST, DIALOG, text_send())
            .await;

        assert!(matches!(result, Err(SubmitCommandError::Publish(error)) if error == failure));
        assert_eq!(publisher.sent.lock().unwrap().len(), 1);
    }
}

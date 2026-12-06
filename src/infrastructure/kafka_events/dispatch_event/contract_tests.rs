use serde_json::json;
use uuid::Uuid;

use super::for_delivery;

#[test]
fn kafka_message_events_require_attachment_descriptors() {
    let user = Uuid::from_u128(1);
    let envelope = json!({
        "eventId": Uuid::from_u128(2),
        "eventType": "message.created.v1",
        "schemaVersion": 1,
        "occurredAt": "2026-12-01T10:00:00Z",
        "producer": "andruha-messages-dialogues-service",
        "correlationId": Uuid::from_u128(3),
        "payload": {
            "targetUserId": user,
            "message": {
                "messageId": Uuid::from_u128(4),
                "dialogId": Uuid::from_u128(5),
                "senderId": Uuid::from_u128(6),
                "sentAt": "2026-12-01T10:00:00Z",
                "text": "Test message",
                "attachments": [Uuid::from_u128(7)],
            }
        },
    });
    let outcome = for_delivery(
        Some(user.to_string().as_bytes()),
        envelope.to_string().as_bytes(),
    );
    assert!(matches!(outcome, Err(error) if error.stage == "CONTRACT_VALIDATION"));
}

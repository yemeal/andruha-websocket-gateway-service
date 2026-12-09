use serde_json::json;
use uuid::Uuid;

use super::{Notice, for_delivery};

#[test]
fn group_lifecycle_event_only_requests_an_authorized_sync() {
    let user = Uuid::from_u128(1);
    let event_id = Uuid::from_u128(2);
    let event = json!({
        "eventId": event_id,
        "eventType": "group.lifecycle.v1",
        "schemaVersion": 1,
        "occurredAt": "2026-12-01T10:00:00Z",
        "producer": "andruha-messages-dialogues-service",
        "correlationId": Uuid::from_u128(3),
        "payload": {
            "targetUserId": user,
            "dialogId": Uuid::from_u128(4),
            "groupVersion": 2,
            "changeType": "group.member_removed",
        },
    });
    let delivery = for_delivery(
        Some(user.to_string().as_bytes()),
        event.to_string().as_bytes(),
    )
    .expect("a supported group lifecycle event");
    assert_eq!(delivery.target_user, user);
    assert!(matches!(delivery.notice, Notice::SyncRequired { event_id: id } if id == event_id));
}

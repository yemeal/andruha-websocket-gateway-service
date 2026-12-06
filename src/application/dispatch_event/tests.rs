use serde_json::{Value, json};

use super::for_delivery;

const ACTOR: &str = "d1863208-e21b-49af-854c-6cb2ac3dbe01";
const PEER: &str = "7ae9a53b-f0e1-4d7b-b95e-f79ebcc70d76";
const EVENT: &str = "019225c2-dc01-7c05-8de0-619dd65645d0";
const MESSAGE: &str = "019225c2-dc02-7e00-89ae-f181da656163";
const CLIENT_MESSAGE: &str = "019225c2-dc03-758e-827a-f29800668dc2";
const DIALOG: &str = "998fbac8-d45c-4483-86f3-ee89bf1798f7";
const REQUEST: &str = "4281bf8e-1ae6-4448-8ded-b95414385a37";
const OCCURRED_AT: &str = "2026-12-01T10:00:00Z";

fn event(event_type: &str, version: u32, payload: Value) -> Value {
    json!({
        "eventId": EVENT,
        "eventType": event_type,
        "schemaVersion": version,
        "occurredAt": OCCURRED_AT,
        "producer": "andruha-messages-dialogues-service",
        "correlationId": REQUEST,
        "payload": payload,
    })
}

fn message(sender: &str) -> Value {
    json!({
        "messageId": MESSAGE,
        "dialogId": DIALOG,
        "senderId": sender,
        "sentAt": OCCURRED_AT,
        "text": "Содержимое только для авторизованного чтения",
        "attachments": [],
    })
}

fn persisted(sender: &str) -> Value {
    event(
        "message.persisted.v1",
        1,
        json!({
            "targetUserId": ACTOR,
            "clientMessageId": CLIENT_MESSAGE,
            "message": message(sender),
        }),
    )
}

fn assert_hint(source: Value) {
    let delivery = for_delivery(Some(ACTOR.as_bytes()), &source.to_string().into_bytes()).unwrap();
    assert_eq!(delivery.target_user.to_string(), ACTOR);
    assert_eq!(
        serde_json::to_value(delivery.notice).unwrap(),
        json!({"type": "sync.required.v1", "eventId": EVENT}),
    );
}

#[test]
fn message_create_edit_and_delete_notify_the_recipient_without_the_snapshot() {
    assert_hint(event(
        "message.created.v1",
        1,
        json!({"targetUserId": ACTOR, "message": message(PEER)}),
    ));
    for (event_type, deleted) in [("message.edited.v1", false), ("message.deleted.v1", true)] {
        assert_hint(event(
            event_type,
            1,
            json!({
                "targetUserId": ACTOR, "dialogId": DIALOG, "messageId": MESSAGE,
                "position": 3, "version": 2, "isDeleted": deleted,
            }),
        ));
    }
}

#[test]
fn both_supported_receipt_versions_notify_the_original_author() {
    assert_hint(event(
        "receipt.watermark_advanced.v1",
        1,
        json!({
            "targetUserId": ACTOR, "dialogId": DIALOG, "throughMessageId": MESSAGE,
            "throughMessageTime": OCCURRED_AT, "kind": "READ", "statusVersion": 1,
        }),
    ));
    for read in [Value::Null, json!({"messageId": MESSAGE, "position": 4})] {
        assert_hint(event(
            "receipt.watermark_advanced.v2",
            2,
            json!({
                "targetUserId": ACTOR, "dialogId": DIALOG, "readerId": PEER,
                "statusVersion": 3, "deliveredThrough": {"messageId": MESSAGE, "position": 4},
                "readThrough": read,
            }),
        ));
    }
}

#[test]
fn persisted_result_contains_only_the_ids_needed_by_the_original_sender() {
    let source = persisted(ACTOR).to_string();
    let delivery = for_delivery(Some(ACTOR.as_bytes()), source.as_bytes()).unwrap();
    assert_eq!(delivery.target_user.to_string(), ACTOR);
    assert_eq!(
        serde_json::to_value(delivery.notice).unwrap(),
        json!({
            "type": "message.persisted.v1", "eventId": EVENT, "requestId": REQUEST,
            "payload": {"clientMessageId": CLIENT_MESSAGE, "messageId": MESSAGE},
        }),
    );
}

#[test]
fn persisted_result_for_a_different_sender_is_rejected() {
    let source = persisted(PEER).to_string();
    let error = for_delivery(Some(ACTOR.as_bytes()), source.as_bytes()).unwrap_err();
    assert_eq!(
        (error.code, error.stage),
        ("event.invalid_payload", "CONTRACT_VALIDATION")
    );
}

#[test]
fn permanent_rejection_preserves_the_request_and_publishes_only_safe_fields() {
    let source = event(
        "message.rejected.v1",
        1,
        json!({
            "targetUserId": ACTOR, "clientMessageId": CLIENT_MESSAGE, "dialogId": DIALOG,
            "code": "message.send_conflict", "retryable": false,
        }),
    )
    .to_string();
    let delivery = for_delivery(Some(ACTOR.as_bytes()), source.as_bytes()).unwrap();
    assert_eq!(
        serde_json::to_value(delivery.notice).unwrap(),
        json!({
            "type": "message.rejected.v1", "eventId": EVENT, "requestId": REQUEST,
            "payload": {"clientMessageId": CLIENT_MESSAGE, "code": "message.send_conflict", "retryable": false},
        }),
    );
}

#[test]
fn maps_envelope_and_addressing_failures_to_stable_dlq_reasons() {
    let mut origin = persisted(ACTOR);
    origin["producer"] = json!("andruha-user-profile-service");
    let mut version = persisted(ACTOR);
    version["schemaVersion"] = json!(99);
    for (raw, key, code, stage) in [
        ("{".to_owned(), Some(ACTOR), "event.invalid_json", "DECODE"),
        (
            "{}".to_owned(),
            Some(ACTOR),
            "event.invalid_envelope",
            "ENVELOPE_VALIDATION",
        ),
        (
            origin.to_string(),
            Some(ACTOR),
            "event.invalid_origin",
            "ENVELOPE_VALIDATION",
        ),
        (
            persisted(ACTOR).to_string(),
            Some(PEER),
            "event.invalid_key",
            "CONTRACT_VALIDATION",
        ),
        (
            persisted(ACTOR).to_string(),
            None,
            "event.invalid_key",
            "CONTRACT_VALIDATION",
        ),
        (
            version.to_string(),
            Some(ACTOR),
            "event.unsupported_version",
            "UNSUPPORTED_VERSION",
        ),
    ] {
        let error = for_delivery(key.map(str::as_bytes), raw.as_bytes()).unwrap_err();
        assert_eq!((error.code, error.stage), (code, stage));
    }
}

#[test]
fn rejects_inconsistent_changes_or_missing_receipt_checkpoints() {
    let mut receipt = event(
        "receipt.watermark_advanced.v2",
        2,
        json!({
            "targetUserId": ACTOR, "dialogId": DIALOG, "readerId": PEER,
            "statusVersion": 2, "deliveredThrough": {"messageId": MESSAGE, "position": 1},
        }),
    );
    let missing_read = receipt.clone();
    receipt["payload"]["readThrough"] = json!({"messageId": MESSAGE, "position": 0});
    let inconsistent_delete = event(
        "message.deleted.v1",
        1,
        json!({
            "targetUserId": ACTOR, "dialogId": DIALOG, "messageId": MESSAGE,
            "position": 1, "version": 2, "isDeleted": false,
        }),
    );
    for source in [missing_read, receipt, inconsistent_delete] {
        let error =
            for_delivery(Some(ACTOR.as_bytes()), source.to_string().as_bytes()).unwrap_err();
        assert_eq!(
            (error.code, error.stage),
            ("event.invalid_payload", "CONTRACT_VALIDATION")
        );
    }
}

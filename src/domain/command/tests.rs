use uuid::{Uuid, uuid};

use super::CommandPayload;

const CLIENT_MESSAGE_ID: Uuid = uuid!("019dc70a-409f-726f-88e8-76b51837d39c");

#[test]
fn send_preserves_the_client_message_id_and_normalizes_text() {
    let payload = CommandPayload::send(
        CLIENT_MESSAGE_ID,
        Some(" \tCafe\u{301}\r\nВторая\rТретья\t ".to_owned()),
        Vec::new(),
    )
    .expect("nonempty text should be accepted");

    assert_eq!(payload.client_message_id(), Some(CLIENT_MESSAGE_ID));
    let CommandPayload::Send { content, .. } = payload else {
        panic!("expected a send payload");
    };
    assert_eq!(content.text(), Some("Café\nВторая\nТретья"));
    assert!(content.attachment_ids().is_empty());
}

#[test]
fn send_applies_the_4096_character_limit_after_unicode_normalization() {
    let input = "e\u{301}".repeat(4096);
    let Some(CommandPayload::Send { content, .. }) =
        CommandPayload::send(CLIENT_MESSAGE_ID, Some(input.clone()), Vec::new())
    else {
        panic!("4096 normalized characters should be accepted");
    };
    let expected = "é".repeat(4096);
    assert_eq!(content.text(), Some(expected.as_str()));

    let over_limit = input + "é";
    assert!(CommandPayload::send(CLIENT_MESSAGE_ID, Some(over_limit), Vec::new()).is_none());
}

#[test]
fn send_rejects_non_rfc_uuid7_message_ids() {
    // Both UUID version and variant are part of the idempotency key contract.
    let wrong_version = uuid!("019dc70a-409f-426f-88e8-76b51837d39c");
    let wrong_variant = uuid!("019dc70a-409f-726f-08e8-76b51837d39c");
    for id in [wrong_version, wrong_variant] {
        assert!(CommandPayload::send(id, Some("message".to_owned()), Vec::new()).is_none());
    }
}

#[test]
fn send_rejects_empty_content_and_whitespace_without_attachments() {
    assert!(CommandPayload::send(CLIENT_MESSAGE_ID, None, Vec::new()).is_none());
    assert!(
        CommandPayload::send(
            CLIENT_MESSAGE_ID,
            Some(" \r\n\u{2003}\t".to_owned()),
            Vec::new()
        )
        .is_none()
    );
}

#[test]
fn attachment_only_send_preserves_the_order_of_four_distinct_ids() {
    let ids = [
        Uuid::from_u128(4),
        Uuid::from_u128(1),
        Uuid::from_u128(3),
        Uuid::from_u128(2),
    ];
    let Some(CommandPayload::Send { content, .. }) =
        CommandPayload::send(CLIENT_MESSAGE_ID, None, ids.to_vec())
    else {
        panic!("four ordered attachments should be accepted by the domain");
    };
    assert_eq!(content.text(), None);
    assert_eq!(content.attachment_ids(), &ids);
}

#[test]
fn send_accepts_ten_attachments_but_rejects_duplicates_and_an_eleventh() {
    let repeated = vec![Uuid::from_u128(1), Uuid::from_u128(2), Uuid::from_u128(1)];
    assert!(CommandPayload::send(CLIENT_MESSAGE_ID, None, repeated).is_none());

    let ten = (1..=10).map(Uuid::from_u128).collect();
    assert!(CommandPayload::send(CLIENT_MESSAGE_ID, None, ten).is_some());

    let eleven = (1..=11).map(Uuid::from_u128).collect();
    assert!(CommandPayload::send(CLIENT_MESSAGE_ID, None, eleven).is_none());
}

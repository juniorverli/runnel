use super::test_descriptor::{FEED, feed_body, feed_descriptor};
use super::{Carry, MessageSchema, ProtobufFailure};
use serde_json::{Value, json};

fn feed() -> MessageSchema {
    MessageSchema::new(&feed_descriptor(), FEED).expect("the message is in the descriptor")
}

fn carry() -> Carry {
    Carry {
        from: vec!["header".into(), "timestamp".into()],
        into: vec!["entity".into()],
        name: "snapshot_time".into(),
    }
}

#[test]
fn a_message_becomes_json_with_proto_names_and_numeric_64_bit_integers() {
    let body = feed_body(json!({
        "header": {"timestamp": 1_700_000_000_u64, "version": "2.0"},
        "entity": [{"id": "a", "value": -5}, {"id": "b", "value": 9_007_199_254_740_993_i64}]
    }));
    let value = feed().decode(&body).unwrap();
    assert_eq!(value["header"]["timestamp"], json!(1_700_000_000_u64));
    assert_eq!(value["header"]["version"], "2.0");
    assert_eq!(value["entity"][0], json!({"id": "a", "value": -5}));
    assert_eq!(
        value["entity"][1]["value"],
        json!(9_007_199_254_740_993_i64)
    );
}

#[test]
fn the_message_name_is_kept() {
    assert_eq!(feed().message_name(), FEED);
}

#[test]
fn an_empty_descriptor_is_a_descriptor_failure() {
    assert_eq!(
        MessageSchema::new(b"", FEED).err(),
        Some(ProtobufFailure::Descriptor)
    );
}

#[test]
fn bytes_that_are_not_a_descriptor_set_are_a_descriptor_failure() {
    assert_eq!(
        MessageSchema::new(b"\xff\xff\xff not a descriptor", FEED).err(),
        Some(ProtobufFailure::Descriptor)
    );
}

#[test]
fn a_message_the_descriptor_does_not_define_is_a_message_failure() {
    assert_eq!(
        MessageSchema::new(&feed_descriptor(), "feed.v1.Missing").err(),
        Some(ProtobufFailure::Message)
    );
    // The package is part of the name.
    assert_eq!(
        MessageSchema::new(&feed_descriptor(), "Feed").err(),
        Some(ProtobufFailure::Message)
    );
}

#[test]
fn a_body_that_is_not_the_message_is_a_body_failure() {
    // Field 1 of the feed is a message; a varint on that field is the wrong wire type.
    assert_eq!(
        feed().decode(&[0x08, 0x01]).err(),
        Some(ProtobufFailure::Body)
    );
    // A length that runs past the end of the body.
    assert_eq!(
        feed().decode(&[0x12, 0x7f, 0x01]).err(),
        Some(ProtobufFailure::Body)
    );
}

#[test]
fn an_empty_body_is_a_message_with_no_fields_set() {
    let value = feed().decode(b"").unwrap();
    assert!(
        value["entity"]
            .as_array()
            .is_none_or(|items| items.is_empty())
    );
}

#[test]
fn carry_copies_the_header_value_into_every_entity() {
    let mut value = json!({
        "header": {"timestamp": 42},
        "entity": [{"id": "a"}, {"id": "b"}]
    });
    assert!(carry().apply(&mut value));
    assert_eq!(value["entity"][0]["snapshot_time"], 42);
    assert_eq!(value["entity"][1]["snapshot_time"], 42);
    assert_eq!(value["header"], json!({"timestamp": 42}));
}

#[test]
fn carry_of_a_missing_source_or_target_copies_nothing() {
    let mut no_source = json!({"header": {}, "entity": [{"id": "a"}]});
    assert!(carry().apply(&mut no_source));
    assert_eq!(no_source["entity"][0], json!({"id": "a"}));

    let mut no_target = json!({"header": {"timestamp": 1}});
    assert!(carry().apply(&mut no_target));
    assert_eq!(no_target, json!({"header": {"timestamp": 1}}));

    let mut not_an_array = json!({"header": {"timestamp": 1}, "entity": {"id": "a"}});
    assert!(carry().apply(&mut not_an_array));
    assert_eq!(not_an_array["entity"], json!({"id": "a"}));
}

#[test]
fn carry_never_writes_over_a_field_the_entity_has() {
    let mut value = json!({
        "header": {"timestamp": 42},
        "entity": [{"id": "a", "snapshot_time": 7}]
    });
    assert!(!carry().apply(&mut value));
    assert_eq!(value["entity"][0]["snapshot_time"], 7);
}

#[test]
fn carry_skips_an_element_that_is_not_an_object() {
    let mut value: Value = json!({"header": {"timestamp": 1}, "entity": [1, {"id": "a"}]});
    assert!(carry().apply(&mut value));
    assert_eq!(value["entity"][0], 1);
    assert_eq!(value["entity"][1]["snapshot_time"], 1);
}

//! The `protobuf` decoder: one body is one message, read whole, and every failure is its own
//! diagnostic.
use super::Decoder;
use crate::execution::ExecutionError;
use base64::Engine as _;
use serde_json::{Value, json};

#[cfg(feature = "protobuf")]
use crate::protobuf::test_descriptor::{FEED, feed_body, feed_descriptor};

/// The decoder object wrapped as the stream spec the plan reads it from.
fn json_decoder(decoder: &Value) -> super::Result<Decoder> {
    super::json_decoder(&json!({ "decoder": decoder }))
}

fn decoder_json(descriptor: &[u8], message: &str) -> Value {
    json!({
        "type": "ProtobufDecoder",
        "descriptor": base64::engine::general_purpose::STANDARD.encode(descriptor),
        "message": message,
        "carry": [{"from": ["header", "timestamp"], "into": ["entity"], "as": "snapshot_time"}]
    })
}

/// What building the decoder from `spec` fails with.
fn refusal(spec: &Value) -> ExecutionError {
    json_decoder(spec).err().expect("the decoder is refused")
}

fn decode(decoder: &Decoder, body: &[u8], max_bytes: usize) -> super::Result<Value> {
    decoder.decode(body, 10, max_bytes, &mut 0)
}

#[cfg(feature = "protobuf")]
mod with_feature {
    use super::*;

    fn feed() -> Decoder {
        json_decoder(&decoder_json(&feed_descriptor(), FEED)).unwrap()
    }

    #[test]
    fn a_body_is_decoded_to_json_with_the_header_value_carried_into_each_entity() {
        let body = feed_body(json!({
            "header": {"timestamp": 100},
            "entity": [{"id": "a", "value": 1}, {"id": "b", "value": 2}]
        }));
        let value = decode(&feed(), &body, 1 << 20).unwrap();
        assert_eq!(
            value["entity"][0],
            json!({"id": "a", "value": 1, "snapshot_time": 100})
        );
        assert_eq!(
            value["entity"][1],
            json!({"id": "b", "value": 2, "snapshot_time": 100})
        );
        assert_eq!(value["header"]["timestamp"], 100);
    }

    #[test]
    fn a_decoder_without_carry_adds_nothing() {
        let mut spec = decoder_json(&feed_descriptor(), FEED);
        spec.as_object_mut().unwrap().remove("carry");
        let decoder = json_decoder(&spec).unwrap();
        let body = feed_body(json!({"header": {"timestamp": 1}, "entity": [{"id": "a"}]}));
        let value = decode(&decoder, &body, 1 << 20).unwrap();
        assert_eq!(value["entity"][0], json!({"id": "a"}));
    }

    #[test]
    fn a_body_over_the_response_limit_is_refused_before_it_is_read() {
        let body = feed_body(json!({"header": {"timestamp": 1}, "entity": [{"id": "a"}]}));
        let error = decode(&feed(), &body, body.len() - 1).unwrap_err();
        assert!(matches!(error, ExecutionError::ProtobufBodyTooLarge));
        assert!(decode(&feed(), &body, body.len()).is_ok());
    }

    #[test]
    fn a_body_that_is_not_the_message_is_a_body_failure() {
        let error = decode(&feed(), &[0x12, 0x7f, 0x01], 1 << 20).unwrap_err();
        assert!(matches!(error, ExecutionError::ProtobufBody));
    }

    #[test]
    fn a_message_missing_from_the_descriptor_fails_when_the_plan_is_built() {
        let error = refusal(&decoder_json(&feed_descriptor(), "feed.v1.Missing"));
        assert!(matches!(error, ExecutionError::ProtobufMessage));
    }

    #[test]
    fn a_descriptor_that_is_not_a_descriptor_set_fails_when_the_plan_is_built() {
        let error = refusal(&decoder_json(b"\xff\xff not a set", FEED));
        assert!(matches!(error, ExecutionError::ProtobufDescriptor));
        let error = refusal(&decoder_json(b"", FEED));
        assert!(matches!(error, ExecutionError::ProtobufDescriptor));
    }

    #[test]
    fn a_descriptor_that_is_not_base64_fails_when_the_plan_is_built() {
        let mut spec = decoder_json(&feed_descriptor(), FEED);
        spec["descriptor"] = json!("***");
        let error = refusal(&spec);
        assert!(matches!(error, ExecutionError::ProtobufDescriptor));
    }

    #[test]
    fn an_entity_that_already_has_the_carried_field_is_a_collision() {
        // `id` is a field of the entity, so carrying into it would write over a field.
        let mut spec = decoder_json(&feed_descriptor(), FEED);
        spec["carry"] = json!([{"from": ["header", "timestamp"], "into": ["entity"], "as": "id"}]);
        let decoder = json_decoder(&spec).unwrap();
        let body = feed_body(json!({"header": {"timestamp": 1}, "entity": [{"id": "a"}]}));
        let error = decode(&decoder, &body, 1 << 20).unwrap_err();
        assert!(matches!(error, ExecutionError::Collision));
    }

    #[test]
    fn the_decoder_is_buffered_and_not_incremental() {
        let decoder = feed();
        assert!(!decoder.streaming());
        assert!(!decoder.incremental());
        assert!(!decoder.selects());
    }
}

#[cfg(not(feature = "protobuf"))]
#[test]
fn without_the_feature_the_plan_builds_and_a_read_is_unsupported() {
    let decoder = json_decoder(&decoder_json(b"any non-empty bytes", "feed.v1.Feed")).unwrap();
    let error = decode(&decoder, b"\x0a\x00", 1 << 20).unwrap_err();
    assert!(matches!(error, ExecutionError::Unsupported));
}

#[test]
fn a_decoder_without_a_message_is_a_configuration_failure() {
    let mut spec = decoder_json(b"bytes", "x");
    spec.as_object_mut().unwrap().remove("message");
    assert!(matches!(refusal(&spec), ExecutionError::Configuration));
}

#[test]
fn a_decoder_with_an_unknown_field_is_refused() {
    let mut spec = decoder_json(b"bytes", "x");
    spec["unknown"] = json!(1);
    assert!(json_decoder(&spec).is_err());
}

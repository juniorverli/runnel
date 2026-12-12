use super::*;
use serde_json::json;

fn cursor() -> Value {
    json!({"updated_at":"2026-09-27T12:30:00Z"})
}

fn stream_message(name: &str, stream_state: Value) -> Value {
    json!({"type":"STREAM","stream":{"stream_descriptor":{"name":name},"stream_state":stream_state}})
}

fn input(name: &str, cursor_state: Value) -> StreamStateInput {
    StreamStateInput {
        namespace: None,
        name: name.into(),
        cursor_state: cursor_state.as_object().unwrap().clone(),
    }
}

#[test]
fn a_protocol_stream_message_reads_its_stream_name_and_cursor_object() {
    assert_eq!(
        parse_stream_states(
            &stream_message("items", cursor()),
            Envelope::Protocol,
            false
        ),
        Ok(vec![input("items", cursor())])
    );
}

#[test]
fn protocol_messages_keep_message_order_and_namespace() {
    let state = json!([
        {"type":"STREAM","stream":{"stream_descriptor":{"name":"b","namespace":"ns"},"stream_state":{"x":1}}},
        stream_message("a", json!({"x":2}))
    ]);
    assert_eq!(
        parse_stream_states(&state, Envelope::Protocol, true),
        Ok(vec![
            StreamStateInput {
                namespace: Some("ns".into()),
                name: "b".into(),
                cursor_state: json!({"x":1}).as_object().unwrap().clone(),
            },
            input("a", json!({"x":2})),
        ])
    );
}

#[test]
fn a_missing_type_or_a_global_state_type_is_unsupported() {
    let no_type = json!({"stream":{"stream_descriptor":{"name":"items"},"stream_state":cursor()}});
    let global = json!({"state_type":"GLOBAL","global":{"shared_state":{}}});
    for state in [no_type, global] {
        assert_eq!(
            parse_stream_states(&state, Envelope::Protocol, false),
            Err(ExecutionError::Unsupported)
        );
    }
}

#[test]
fn a_state_type_takes_precedence_over_type() {
    let state = json!({
        "state_type":"STREAM","type":"GLOBAL",
        "stream":{"stream_descriptor":{"name":"items"},"stream_state":cursor()}
    });
    assert_eq!(
        parse_stream_states(&state, Envelope::Protocol, false),
        Ok(vec![input("items", cursor())])
    );
}

#[test]
fn a_missing_stream_or_descriptor_is_configuration() {
    let no_stream = json!({"type":"STREAM"});
    let no_descriptor = json!({"type":"STREAM","stream":{"stream_state":cursor()}});
    for state in [no_stream, no_descriptor] {
        assert_eq!(
            parse_stream_states(&state, Envelope::Protocol, false),
            Err(ExecutionError::Configuration)
        );
    }
}

#[test]
fn a_non_string_namespace_or_name_is_configuration() {
    let bad_namespace = json!({"type":"STREAM","stream":{"stream_descriptor":{"name":"items","namespace":5},"stream_state":cursor()}});
    let bad_name =
        json!({"type":"STREAM","stream":{"stream_descriptor":{"name":5},"stream_state":cursor()}});
    for state in [bad_namespace, bad_name] {
        assert_eq!(
            parse_stream_states(&state, Envelope::Protocol, false),
            Err(ExecutionError::Configuration)
        );
    }
}

#[test]
fn a_stream_state_that_is_not_an_object_is_configuration() {
    assert_eq!(
        parse_stream_states(
            &stream_message("items", json!([cursor()])),
            Envelope::Protocol,
            false
        ),
        Err(ExecutionError::Configuration)
    );
}

#[test]
fn an_empty_array_is_configuration_unless_partial_is_allowed() {
    assert_eq!(
        parse_stream_states(&json!([]), Envelope::Protocol, false),
        Err(ExecutionError::Configuration)
    );
    assert_eq!(
        parse_stream_states(&json!([]), Envelope::Protocol, true),
        Ok(vec![])
    );
}

#[test]
fn a_family_shaped_message_is_unsupported_in_the_protocol_envelope() {
    let state = json!({"stream_state":cursor(),"stream":{"stream_descriptor":{"name":"items"}}});
    assert_eq!(
        parse_stream_states(&state, Envelope::Protocol, false),
        Err(ExecutionError::Unsupported)
    );
}

#[test]
fn the_family_envelope_reads_a_top_level_stream_state() {
    let state = json!({"stream_state":cursor(),"stream":{"stream_descriptor":{"name":"items"}}});
    assert_eq!(
        parse_stream_states(&state, Envelope::Family, false),
        Ok(vec![input("items", cursor())])
    );
}

#[test]
fn the_family_envelope_rejects_an_empty_array_even_when_partial() {
    assert_eq!(
        parse_stream_states(&json!([]), Envelope::Family, true),
        Err(ExecutionError::Configuration)
    );
}

#[test]
fn a_protocol_stream_message_has_no_top_level_stream_state_in_the_family_envelope() {
    assert_eq!(
        parse_stream_states(&stream_message("items", cursor()), Envelope::Family, false),
        Err(ExecutionError::Configuration)
    );
}

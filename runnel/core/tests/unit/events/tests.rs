use super::message::{
    FIXED_ATTRIBUTES, MAX_ATTRIBUTES, MAX_MESSAGE_ATTRIBUTES, TRACE_CONTEXT_ATTRIBUTES,
};
use super::*;
use crate::Diagnostic;
use serde_json::{Value, json};
use std::collections::BTreeMap;

/// The source the fixtures state: a URN that names the connection, as an operator would write it.
const SOURCE: &str = "urn:runnel:example-org:connections:example-connection";

fn destination(events: Value) -> Value {
    json!({
        "type": "gcs",
        "bucket": "example-bucket",
        "format": "parquet",
        "write_mode": "append",
        "schema": {
            "type": "object",
            "properties": {"id": {"type": "integer"}, "direction": {"type": "string"}}
        },
        "events": events
    })
}

fn valid_events() -> Value {
    json!({
        "topic": "projects/example-project/topics/call-events",
        "source": SOURCE,
        "condition": "{{ record['direction'] == 'inbound' }}",
        "key": "{{ record['id'] }}",
        "attributes": {"direction": "{{ record['direction'] }}"}
    })
}

fn codes(errors: &[Diagnostic]) -> Vec<&'static str> {
    errors.iter().map(|error| error.code).collect()
}

fn refused(events: Value) -> Vec<Diagnostic> {
    EventSpec::from_destination(&destination(events)).expect_err("the block is refused")
}

#[test]
fn a_valid_block_is_accepted_and_names_its_topic() {
    let spec = EventSpec::from_destination(&destination(valid_events()))
        .expect("valid")
        .expect("a block is declared");
    assert_eq!(spec.topic(), "projects/example-project/topics/call-events");
}

#[test]
fn a_destination_without_the_block_has_no_events() {
    let mut document = destination(valid_events());
    document.as_object_mut().unwrap().remove("events");
    let parsed = EventSpec::from_destination(&document).expect("no block is valid");
    assert!(parsed.is_none());
}

#[test]
fn a_block_that_is_not_an_object_is_refused_at_events() {
    let errors = refused(json!("projects/p/topics/t"));
    assert_eq!(codes(&errors), vec!["RNL-DESTINATION-EVENTS-INVALID"]);
    assert_eq!(errors[0].path, "/events");
}

#[test]
fn an_unknown_field_is_refused_at_its_pointer() {
    let mut events = valid_events();
    events["retry_forever"] = json!(true);
    events["a/b~c"] = json!(1);
    let errors = refused(events);
    assert_eq!(
        codes(&errors),
        vec![
            "RNL-DESTINATION-EVENTS-FIELD-UNKNOWN",
            "RNL-DESTINATION-EVENTS-FIELD-UNKNOWN"
        ]
    );
    let paths: Vec<&str> = errors.iter().map(|error| error.path.as_str()).collect();
    assert!(paths.contains(&"/events/retry_forever"));
    assert!(paths.contains(&"/events/a~1b~0c"));
}

#[test]
fn an_empty_or_malformed_topic_is_refused() {
    for topic in [
        json!(""),
        json!("has space"),
        json!("tab\tname"),
        json!(7),
        json!(null),
    ] {
        let mut events = valid_events();
        events["topic"] = topic.clone();
        let errors = refused(events);
        assert_eq!(
            codes(&errors),
            vec!["RNL-DESTINATION-EVENTS-TOPIC-INVALID"],
            "{topic}"
        );
    }
    let mut events = valid_events();
    events.as_object_mut().unwrap().remove("topic");
    assert_eq!(
        codes(&refused(events)),
        vec!["RNL-DESTINATION-EVENTS-TOPIC-INVALID"]
    );
}

#[test]
fn a_missing_key_is_refused() {
    let mut events = valid_events();
    events.as_object_mut().unwrap().remove("key");
    assert_eq!(
        codes(&refused(events)),
        vec!["RNL-DESTINATION-EVENTS-KEY-REQUIRED"]
    );
}

#[test]
fn a_key_that_reads_config_or_the_clock_is_refused() {
    for key in [
        "{{ config['row_key'] }}",
        "{{ today_utc() }}",
        "not a template [",
        "fixed-text-key",
        "{{ 'fixed' }}",
    ] {
        let mut events = valid_events();
        events["key"] = json!(key);
        assert_eq!(
            codes(&refused(events)),
            vec!["RNL-DESTINATION-EVENTS-KEY-INVALID"],
            "{key}"
        );
    }
    let mut events = valid_events();
    events["key"] = json!(42);
    assert_eq!(
        codes(&refused(events)),
        vec!["RNL-DESTINATION-EVENTS-KEY-INVALID"]
    );
}

#[test]
fn a_condition_that_is_empty_or_reads_config_is_refused() {
    for condition in ["", "   ", "{{ config['direction'] == 'inbound' }}"] {
        let mut events = valid_events();
        events["condition"] = json!(condition);
        assert_eq!(
            codes(&refused(events)),
            vec!["RNL-DESTINATION-EVENTS-CONDITION-INVALID"],
            "{condition:?}"
        );
    }
}

#[test]
fn attributes_refuse_the_reserved_names_non_templates_and_too_many() {
    for name in [
        "traceparent",
        "tracestate",
        "TraceParent",
        "TraceState",
        "ce-id",
        "ce-specversion",
        "ce-source",
        "ce-type",
        "ce-anything",
        "CE-Source",
        "Ce-Id",
        "content-type",
        "Content-Type",
    ] {
        let mut reserved = valid_events();
        reserved["attributes"] = json!({name: "{{ record['id'] }}"});
        assert_eq!(
            codes(&refused(reserved)),
            vec!["RNL-DESTINATION-EVENTS-ATTRIBUTES-INVALID"],
            "{name}"
        );
    }
    let mut literal_number = valid_events();
    literal_number["attributes"] = json!({"count": 3});
    assert_eq!(
        codes(&refused(literal_number)),
        vec!["RNL-DESTINATION-EVENTS-ATTRIBUTES-INVALID"]
    );
    let names = |count: usize| -> Value {
        let names: serde_json::Map<String, Value> = (0..count)
            .map(|index| (format!("a{index}"), json!("{{ record['id'] }}")))
            .collect();
        Value::Object(names)
    };
    let mut many = valid_events();
    many["attributes"] = names(MAX_ATTRIBUTES + 1);
    assert_eq!(
        codes(&refused(many)),
        vec!["RNL-DESTINATION-EVENTS-ATTRIBUTES-INVALID"]
    );
    let mut at_the_limit = valid_events();
    at_the_limit["attributes"] = names(MAX_ATTRIBUTES);
    assert!(EventSpec::from_destination(&destination(at_the_limit)).is_ok());
}

#[test]
fn the_event_id_name_is_no_longer_reserved_because_no_event_writes_it() {
    // `event_id` was the identity attribute before binary mode. It is now an ordinary configured name.
    let mut events = valid_events();
    events["attributes"] = json!({"event_id": "{{ record['id'] }}"});
    let spec = EventSpec::from_destination(&destination(events))
        .expect("the name is free")
        .expect("declared");
    let message = spec
        .message("surveys", &row(json!(42), "inbound"))
        .expect("the row is valid")
        .expect("the condition holds");
    assert_eq!(message.attributes.len(), 6, "one configured and five fixed");
    assert_eq!(message.attributes["event_id"], "42");
    assert_eq!(
        message.attributes[EVENT_ID_ATTRIBUTE],
        event_id("surveys", "42", "raw-1")
    );
}

#[test]
fn the_attribute_budget_is_the_message_limit_less_the_fixed_attributes() {
    assert_eq!(
        MAX_MESSAGE_ATTRIBUTES, 100,
        "a message service takes 100 per message"
    );
    assert_eq!(FIXED_ATTRIBUTES.len(), 5);
    assert_eq!(MAX_ATTRIBUTES, 93);
    assert_eq!(
        MAX_MESSAGE_ATTRIBUTES - FIXED_ATTRIBUTES.len() - TRACE_CONTEXT_ATTRIBUTES.len(),
        MAX_ATTRIBUTES
    );
    let mut full = valid_events();
    let names: serde_json::Map<String, Value> = (0..MAX_ATTRIBUTES)
        .map(|index| (format!("a{index}"), json!("{{ record['id'] }}")))
        .collect();
    full["attributes"] = Value::Object(names);
    let spec = EventSpec::from_destination(&destination(full))
        .expect("93 configured attributes are accepted")
        .expect("declared");
    let message = spec
        .message("surveys", &row(json!(42), "inbound"))
        .expect("the row is valid")
        .expect("the condition holds");
    assert_eq!(
        message.attributes.len(),
        MAX_MESSAGE_ATTRIBUTES - TRACE_CONTEXT_ATTRIBUTES.len(),
        "93 configured plus 5 fixed leaves two trace context slots"
    );
}

#[test]
fn a_source_is_required_and_checked_offline() {
    let mut missing = valid_events();
    missing.as_object_mut().unwrap().remove("source");
    assert_eq!(
        codes(&refused(missing)),
        vec!["RNL-DESTINATION-EVENTS-SOURCE-REQUIRED"]
    );
    for source in [
        json!(""),
        json!(null),
        json!(7),
        json!("x".repeat(1025)),
        json!("has space"),
        json!("tab\tname"),
        json!("a%zz"),
        json!("[not-a-host"),
        json!("https://user:secret@example.org/runnel"),
        json!("https://user@example.org/runnel"),
        json!("projects/example-project/secrets/token"),
        json!("projects/example-project/secrets/token/versions/3"),
    ] {
        let mut events = valid_events();
        events["source"] = source.clone();
        let errors = refused(events);
        assert_eq!(
            codes(&errors),
            vec!["RNL-DESTINATION-EVENTS-SOURCE-INVALID"],
            "{source}"
        );
        assert_eq!(errors[0].path, "/events/source");
        if let Some(text) = source.as_str().filter(|text| text.len() > 2) {
            assert!(!errors[0].message.contains(text), "the value is not echoed");
        }
    }
    for source in [
        "urn:runnel:example-org:connections:example-connection",
        "https://example.org/runnel/connections/example-connection",
        "/runnel/connections/example-connection",
        "x".repeat(1024).as_str(),
    ] {
        let mut events = valid_events();
        events["source"] = json!(source);
        let spec = EventSpec::from_destination(&destination(events))
            .unwrap_or_else(|errors| panic!("{source}: {errors:?}"))
            .expect("declared");
        assert_eq!(spec.source(), source);
    }
}

#[test]
fn the_event_identity_reads_the_control_columns_every_connection_writes() {
    let spec = EventSpec::from_destination(&destination(valid_events()))
        .unwrap()
        .expect("declared");
    assert_eq!(spec.raw_id_column, "_runnel_raw_id");
    assert_eq!(spec.extracted_at_column, "_runnel_extracted_at");
}

#[test]
fn every_refusal_of_the_block_is_reported_together() {
    let mut events = valid_events();
    events["topic"] = json!("");
    events.as_object_mut().unwrap().remove("key");
    events["extra"] = json!(true);
    assert_eq!(
        codes(&refused(events)),
        vec![
            "RNL-DESTINATION-EVENTS-FIELD-UNKNOWN",
            "RNL-DESTINATION-EVENTS-TOPIC-INVALID",
            "RNL-DESTINATION-EVENTS-KEY-REQUIRED"
        ]
    );
}

fn spec() -> EventSpec {
    EventSpec::from_destination(&destination(valid_events()))
        .expect("valid")
        .expect("declared")
}

fn row(id: Value, direction: &str) -> Value {
    json!({
        "id": id,
        "direction": direction,
        "_runnel_raw_id": "raw-1",
        "_runnel_extracted_at": "2026-11-16T10:00:00Z"
    })
}

#[test]
fn templates_only_the_engine_reads_run_on_the_row_alone() {
    let mut events = valid_events();
    events["key"] = json!("{{ '{}-{}'.format(record['direction'], record['id']) }}");
    events["condition"] = json!("{% set d = record['direction'] %}{{ d | upper == 'INBOUND' }}");
    events["attributes"] = json!({
        "padded": "{{ record['id'] | string | list | join('') + '!' }}",
        "where": "{% if record['id'] > 40 %}high{% else %}low{% endif %}"
    });
    let spec = EventSpec::from_destination(&destination(events))
        .expect("the engine reads these over the row")
        .expect("declared");
    let message = spec
        .message("surveys", &row(json!(42), "inbound"))
        .expect("the row is valid")
        .expect("the condition holds");
    assert_eq!(message.attributes["padded"], "42!");
    assert_eq!(message.attributes["where"], "high");
    let payload: Value = serde_json::from_slice(&message.payload).unwrap();
    assert_eq!(payload["key"], "inbound-42");
    assert!(
        spec.message("surveys", &row(json!(42), "outbound"))
            .expect("the row is valid")
            .is_none()
    );
}

#[test]
fn a_clock_or_random_macro_is_refused_in_every_event_template_even_one_the_engine_reads() {
    for template in [
        "{{ now_utc().strftime('%Y') ~ record['id'] }}",
        "{% set t = today_utc() %}{{ record['id'] }}",
        "{{ record['id'] ~ generate_uuid() }}",
        "{{ record['id'] ~ day_delta(1) }}",
        "{{ (now_utc() - duration('P1D')).isoformat() }}{{ record['id'] }}",
    ] {
        let mut key = valid_events();
        key["key"] = json!(template);
        assert_eq!(
            codes(&refused(key)),
            vec!["RNL-DESTINATION-EVENTS-KEY-INVALID"],
            "{template}"
        );
        let mut attribute = valid_events();
        attribute["attributes"] = json!({"when": template});
        assert_eq!(
            codes(&refused(attribute)),
            vec!["RNL-DESTINATION-EVENTS-ATTRIBUTES-INVALID"],
            "{template}"
        );
        let mut condition = valid_events();
        condition["condition"] = json!(template);
        assert_eq!(
            codes(&refused(condition)),
            vec!["RNL-DESTINATION-EVENTS-CONDITION-INVALID"],
            "{template}"
        );
    }
}

#[test]
fn ordering_true_is_refused_because_order_needs_a_regional_endpoint() {
    let mut on = valid_events();
    on["ordering"] = json!(true);
    let errors = refused(on);
    assert_eq!(
        codes(&errors),
        vec!["RNL-DESTINATION-EVENTS-ORDERING-UNSUPPORTED"]
    );
    assert_eq!(errors[0].path, "/events/ordering");
}

#[test]
fn ordering_must_be_a_boolean_and_false_is_accepted() {
    let mut off = valid_events();
    off["ordering"] = json!(false);
    assert!(EventSpec::from_destination(&destination(off)).is_ok());

    let mut text = valid_events();
    text["ordering"] = json!("yes");
    assert_eq!(
        codes(&refused(text)),
        vec!["RNL-DESTINATION-EVENTS-ORDERING-INVALID"]
    );
}

#[test]
fn an_ordering_key_is_the_row_key_only_when_the_spec_asks_for_one() {
    // The parsed block never asks for one in this release; the message path stays tested by
    // setting the flag directly.
    let mut spec = spec();
    assert_eq!(
        spec.message("surveys", &row(json!(42), "inbound"))
            .expect("the row reads")
            .expect("the condition holds")
            .ordering_key,
        None
    );
    spec.ordering = true;
    let message = spec
        .message("surveys", &row(json!(42), "inbound"))
        .expect("the row reads")
        .expect("the condition holds");
    assert_eq!(message.ordering_key.as_deref(), Some("42"));
}

#[test]
fn a_row_that_passes_the_condition_becomes_an_event_with_its_identity() {
    let message = spec()
        .message("surveys", &row(json!(42), "inbound"))
        .expect("the row reads")
        .expect("the condition holds");
    assert_eq!(message.ordering_key, None, "ordering is opt-in");
    assert_eq!(
        message.attributes.get("direction").map(String::as_str),
        Some("inbound")
    );
    assert_eq!(
        message
            .attributes
            .get(EVENT_ID_ATTRIBUTE)
            .map(String::as_str),
        Some(event_id("surveys", "42", "raw-1").as_str())
    );
    let payload: Value = serde_json::from_slice(&message.payload).expect("json payload");
    assert_eq!(
        payload,
        json!({
            "event_type": EVENT_TYPE,
            "table": "surveys",
            "key": "42",
            "version": "raw-1",
            "extracted_at": "2026-11-16T10:00:00Z"
        })
    );
}

#[test]
fn one_message_carries_the_exact_cloudevents_attributes_and_the_unchanged_body() {
    let message = spec()
        .message("surveys", &row(json!(42), "inbound"))
        .expect("the row reads")
        .expect("the condition holds");
    let expected: BTreeMap<String, String> = [
        ("ce-specversion", "1.0"),
        (
            "ce-id",
            "58720555b7514c73c63e37419b51508c944a27a86f3c7c58410b32cfe23d7aa6",
        ),
        ("ce-source", SOURCE),
        ("ce-type", "runnel.row_written"),
        ("content-type", "application/json"),
        ("direction", "inbound"),
    ]
    .into_iter()
    .map(|(name, value)| (name.to_owned(), value.to_owned()))
    .collect();
    assert_eq!(message.attributes, expected);
    // The body is the five-field document of earlier builds, byte for byte. serde_json writes object
    // keys in sorted order here, so `extracted_at` comes before `key`.
    assert_eq!(
        message.payload,
        br#"{"event_type":"runnel.row_written","extracted_at":"2026-11-16T10:00:00Z","key":"42","table":"surveys","version":"raw-1"}"#
    );
}

#[test]
fn the_event_identity_is_the_pinned_derivation_of_the_row() {
    // SHA-256 of "runnel-event-v1" and the length-prefixed table, key and version. The same value the
    // identity had as `event_id` before binary mode, computed independently of this code.
    assert_eq!(
        event_id("surveys", "42", "raw-1"),
        "58720555b7514c73c63e37419b51508c944a27a86f3c7c58410b32cfe23d7aa6"
    );
    let message = spec()
        .message("surveys", &row(json!(42), "inbound"))
        .expect("the row reads")
        .expect("the condition holds");
    assert_eq!(
        message.attributes[EVENT_ID_ATTRIBUTE],
        "58720555b7514c73c63e37419b51508c944a27a86f3c7c58410b32cfe23d7aa6"
    );
}

#[test]
fn a_row_the_condition_leaves_out_has_no_event() {
    assert_eq!(
        spec().message("surveys", &row(json!(42), "outbound")),
        Ok(None)
    );
}

#[test]
fn a_row_is_built_the_same_way_every_time() {
    let first = spec().message("surveys", &row(json!(7), "inbound"));
    let second = spec().message("surveys", &row(json!(7), "inbound"));
    assert_eq!(first, second);
}

#[test]
fn a_condition_that_cannot_be_evaluated_on_a_row_has_its_own_reason() {
    let mut events = valid_events();
    events["condition"] = json!("{{ record['id'] > 1 }}");
    let spec = EventSpec::from_destination(&destination(events))
        .expect("valid")
        .expect("declared");
    // An ordering comparison of a string with a number cannot be evaluated.
    let refused = spec.message("surveys", &row(json!("two"), "inbound"));
    assert!(
        matches!(refused, Err(error) if error.code() == "RNL-EVENTS-CONDITION-INVALID"),
        "{refused:?}"
    );
}

#[test]
fn a_row_without_a_version_is_an_error_the_publication_skips() {
    let mut without = row(json!(1), "inbound");
    without.as_object_mut().unwrap().remove("_runnel_raw_id");
    assert_eq!(
        spec().message("surveys", &without),
        Err(EventError::RowInvalid)
    );
}

#[test]
fn an_empty_or_non_scalar_key_is_refused() {
    let mut events = valid_events();
    events["key"] = json!("{{ record['id'] }}");
    let spec = EventSpec::from_destination(&destination(events))
        .expect("valid")
        .expect("declared");
    assert_eq!(
        spec.message("surveys", &row(json!(""), "inbound")),
        Err(EventError::KeyInvalid)
    );
    assert_eq!(
        spec.message("surveys", &row(json!({"nested": 1}), "inbound")),
        Err(EventError::KeyInvalid)
    );
    let long = "k".repeat(MAX_KEY_BYTES + 1);
    assert_eq!(
        spec.message("surveys", &row(json!(long), "inbound")),
        Err(EventError::KeyInvalid)
    );
}

#[test]
fn an_attribute_that_is_not_a_short_scalar_is_refused() {
    let mut events = valid_events();
    events["key"] = json!("{{ record['direction'] }}");
    events["attributes"] = json!({"direction": "{{ record['id'] }}"});
    let spec = EventSpec::from_destination(&destination(events))
        .expect("valid")
        .expect("declared");
    let too_long = "x".repeat(MAX_ATTRIBUTE_VALUE_BYTES + 1);
    assert_eq!(
        spec.message("surveys", &row(json!(too_long), "inbound")),
        Err(EventError::AttributeInvalid)
    );
    assert_eq!(
        spec.message("surveys", &row(json!({"a": 1}), "inbound")),
        Err(EventError::AttributeInvalid)
    );
}

#[test]
fn a_non_text_extraction_time_is_refused() {
    let mut bad = row(json!(1), "inbound");
    bad["_runnel_extracted_at"] = json!(12);
    assert_eq!(spec().message("surveys", &bad), Err(EventError::RowInvalid));
}

#[test]
fn the_event_identity_is_deterministic_and_framed() {
    let identity = event_id("surveys", "42", "raw-1");
    assert_eq!(identity.len(), 64);
    assert!(identity.bytes().all(|byte| byte.is_ascii_hexdigit()));
    assert_eq!(identity, event_id("surveys", "42", "raw-1"));
    assert_ne!(identity, event_id("surveys", "42", "raw-2"));
    assert_ne!(identity, event_id("surveys", "43", "raw-1"));
    assert_ne!(identity, event_id("calls2", "42", "raw-1"));
    assert_ne!(event_id("ab", "c", "d"), event_id("a", "bc", "d"));
}

#[test]
fn every_error_has_a_distinct_registered_looking_code() {
    let errors = [
        EventError::RowInvalid,
        EventError::ConditionInvalid,
        EventError::KeyInvalid,
        EventError::AttributeInvalid,
        EventError::DecodeFailed,
        EventError::ReadFailed,
        EventError::CursorInvalid,
        EventError::CursorConflict,
        EventError::CursorUnavailable,
        EventError::MessageTooLarge,
        EventError::Publish(PublishFailure::Unavailable),
        EventError::Publish(PublishFailure::Rejected),
        EventError::Publish(PublishFailure::Credentials),
        EventError::Publish(PublishFailure::Transport),
        EventError::Publish(PublishFailure::InvalidResponse),
    ];
    let mut seen = std::collections::BTreeSet::new();
    for error in errors {
        let code = error.code();
        assert!(code.starts_with("RNL-EVENTS-"), "{code}");
        assert!(seen.insert(code), "{code} is used twice");
    }
}

#[test]
fn the_connection_schema_reserves_trace_attributes_and_keeps_two_slots() {
    // `events` is a connection-owned field under `output`; the destination block refuses it.
    let schemas = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../schemas");
    let read = |name: &str| -> Value {
        serde_json::from_slice(&std::fs::read(schemas.join(name)).unwrap()).unwrap()
    };
    let schema = read("runnel-connection.schema.json");
    let destination = &schema["properties"]["destination"]["properties"]["config"];
    assert!(
        destination["propertyNames"]["not"]["enum"]
            .as_array()
            .unwrap()
            .contains(&json!("events")),
        "the destination block refuses an events value"
    );
    let attributes =
        &schema["properties"]["output"]["properties"]["events"]["properties"]["attributes"];
    assert!(
        attributes.is_object(),
        "output.events.attributes is declared"
    );
    let validator = jsonschema::validator_for(attributes).unwrap();
    assert_eq!(attributes["maxProperties"], MAX_ATTRIBUTES);
    for name in [
        "traceparent",
        "tracestate",
        "TraceParent",
        "TraceState",
        "ce-id",
        "content-type",
    ] {
        assert!(
            !validator.is_valid(&json!({name:"{{ record['id'] }}"})),
            "{name} is reserved by both core and schema"
        );
    }
    assert!(validator.is_valid(&json!({"direction":"{{ record['direction'] }}"})));
}

#[test]
fn a_domain_message_carries_the_fixed_attributes_the_blocks_source_and_the_data_as_payload() {
    let spec = EventSpec::from_destination(&destination(valid_events()))
        .expect("valid")
        .expect("a block is declared");
    let data = json!({"name": "growth-topic", "version": 4});

    let message = spec
        .domain_message("taxonomy.proposed", "id-1", &data)
        .expect("a message");

    assert_eq!(
        message.attributes,
        BTreeMap::from([
            ("ce-specversion".to_owned(), "1.0".to_owned()),
            ("ce-id".to_owned(), "id-1".to_owned()),
            ("ce-source".to_owned(), SOURCE.to_owned()),
            ("ce-type".to_owned(), "taxonomy.proposed".to_owned()),
            ("content-type".to_owned(), "application/json".to_owned()),
        ]),
        "the block's row attributes play no part"
    );
    assert_eq!(
        serde_json::from_slice::<Value>(&message.payload).expect("json"),
        data
    );
    assert_eq!(message.ordering_key, None);
}

#[test]
fn commit_notifications_must_be_boolean() {
    for value in [json!(true), json!(false)] {
        let mut events = valid_events();
        events["commit_notifications"] = value;
        assert!(EventSpec::from_destination(&destination(events)).is_ok());
    }
    let mut events = valid_events();
    events["commit_notifications"] = json!("true");
    let errors = refused(events);
    assert_eq!(errors[0].path, "/events/commit_notifications");
    assert_eq!(errors[0].code, "RNL-DESTINATION-EVENTS-INVALID");
}

//! The `streaming` block: its defaults, its ranges and what it refuses.
use crate::execution::ExecutionError;
use crate::streaming::{Form, OnClose, PositionSource, SendAs, StreamingSettings};
use serde_json::{Value, json};
use std::time::Duration;

fn parse(block: Value) -> Result<StreamingSettings, ExecutionError> {
    StreamingSettings::parse(&block)
}

fn minimal() -> Value {
    json!({
        "form": "event_stream",
        "position": {"event_id": true, "send_as": "header", "name": "Last-Event-ID"}
    })
}

#[test]
fn a_minimal_block_takes_the_documented_defaults() {
    let settings = parse(minimal()).unwrap();
    assert_eq!(settings.form, Form::EventStream);
    assert_eq!(settings.position, PositionSource::EventId);
    assert_eq!(settings.send_as, SendAs::Header);
    assert_eq!(settings.on_close, OnClose::Reconnect);
    assert_eq!(settings.batch.max_records, 1_000);
    assert_eq!(settings.batch.window, Duration::from_secs(5));
    assert_eq!(settings.batch.max_bytes, 4 * 1024 * 1024);
    assert_eq!(settings.max_event_bytes, 1024 * 1024);
    assert_eq!(settings.idle_timeout, Duration::from_secs(60));
    assert_eq!(settings.session.max_duration, Duration::from_secs(3_600));
    assert_eq!(settings.session.reconnect.initial, Duration::from_secs(1));
    assert_eq!(settings.session.reconnect.max, Duration::from_secs(60));
    assert_eq!(settings.session.reconnect.attempts, 5);
}

#[test]
fn every_value_outside_its_range_is_refused_and_never_clamped() {
    for (path, value) in [
        ("batch.max_records", json!(0)),
        ("batch.max_records", json!(100_001)),
        ("batch.window_seconds", json!(0)),
        ("batch.window_seconds", json!(301)),
        ("batch.max_bytes", json!(100)),
        ("max_event_bytes", json!(100)),
        ("max_event_bytes", json!(16 * 1024 * 1024 + 1)),
        ("idle_timeout_seconds", json!(1)),
        ("max_duration_seconds", json!(0)),
        ("max_duration_seconds", json!(86_401)),
        ("reconnect.initial_delay_ms", json!(1)),
        ("reconnect.max_delay_seconds", json!(3_601)),
        ("reconnect.max_attempts", json!(0)),
        ("reconnect.max_attempts", json!(101)),
    ] {
        let mut block = minimal();
        let mut cursor = &mut block;
        let parts: Vec<&str> = path.split('.').collect();
        for part in &parts[..parts.len() - 1] {
            cursor = cursor
                .as_object_mut()
                .unwrap()
                .entry(*part)
                .or_insert_with(|| json!({}));
        }
        cursor[parts[parts.len() - 1]] = value.clone();
        assert!(parse(block).is_err(), "{path} = {value} must be refused");
    }
}

#[test]
fn the_batch_byte_bound_must_leave_room_for_one_event() {
    let mut block = minimal();
    block["max_event_bytes"] = json!(2 * 1024 * 1024);
    block["batch"] = json!({"max_bytes": 1024 * 1024});
    assert!(parse(block).is_err());
}

#[test]
fn the_position_names_one_source_and_an_event_id_exists_only_in_an_event_stream() {
    let mut block = minimal();
    block["form"] = json!("ndjson");
    assert!(
        parse(block).is_err(),
        "newline-delimited JSON has no event id"
    );

    let ndjson = json!({
        "form": "ndjson",
        "position": {"field": ["seq"], "send_as": "request_parameter", "name": "after"}
    });
    let settings = parse(ndjson).unwrap();
    assert_eq!(settings.position, PositionSource::Field(vec!["seq".into()]));
    assert_eq!(settings.send_as, SendAs::RequestParameter);

    let mut both = minimal();
    both["position"]["field"] = json!(["seq"]);
    assert!(parse(both).is_err());
    let mut neither = minimal();
    neither["position"] = json!({"send_as": "header", "name": "x"});
    assert!(parse(neither).is_err());
}

#[test]
fn an_unknown_field_or_form_is_refused() {
    let mut block = minimal();
    block["surprise"] = json!(true);
    assert!(parse(block).is_err());
    let mut block = minimal();
    block["form"] = json!("carrier_pigeon");
    assert!(parse(block).is_err());
    let ws = json!({
        "form": "websocket",
        "position": {"field": ["seq"], "send_as": "header", "name": "X-Seq"}
    });
    assert_eq!(parse(ws).unwrap().form, Form::WebSocket);
    let mut ws_event_id = minimal();
    ws_event_id["form"] = json!("websocket");
    assert!(parse(ws_event_id).is_err());
    let mut block = minimal();
    block["batch"] = json!({"max_rows": 5});
    assert!(parse(block).is_err());
}

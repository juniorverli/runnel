use super::*;
use crate::bigquery_planner::tests::*;
use crate::bigquery_planner::*;
use serde_json::{Value, json};

const ITEMS: &str = "[null,\"items\"]";

fn instant(text: &str) -> DateTime<chrono::Utc> {
    DateTime::parse_from_rfc3339(text).unwrap().to_utc()
}

/// The row a run writes for the single declared column `id`, under the test context with `edit`.
fn row_under(
    edit: impl FnOnce(&mut runnel_core::mapping::RecordContext),
    ordinal: usize,
) -> Result<Value, RecordError> {
    let schema = json!({"type":"object","properties":{"id":{"type":"integer"}}});
    let mut context = crate::tests::test_context("run-1", ITEMS, instant("2026-09-29T12:00:00Z"));
    edit(&mut context);
    let metadata = OutputMetadata::from_context(&context, ITEMS, ordinal)?;
    map_output_record(&schema, &json!({"id":1}), &metadata, &[])
}

#[test]
fn output_rows_are_retry_stable() {
    let first = row_under(|_| {}, 7).unwrap();
    let retry = row_under(|context| context.attempt_id = "attempt-2".into(), 7).unwrap();
    assert_eq!(first, retry);
    assert!(
        first["_runnel_raw_id"]
            .as_str()
            .unwrap()
            .parse::<uuid::Uuid>()
            .is_ok()
    );
    assert_eq!(first["_runnel_generation_id"], "1");
    assert_eq!(
        first["_runnel_metadata_json"],
        json!({"field_changes": [], "origin_type": "run", "run_id": "run-1"})
    );
    // Another position or another run is another row.
    assert_ne!(
        first["_runnel_raw_id"],
        row_under(|_| {}, 8).unwrap()["_runnel_raw_id"]
    );
    assert_ne!(
        first["_runnel_raw_id"],
        row_under(|context| context.run_id = "run-2".into(), 7).unwrap()["_runnel_raw_id"]
    );
    assert_eq!(
        row_under(|context| context.run_id = String::new(), 7)
            .unwrap_err()
            .path,
        "/metadata"
    );
}

#[test]
fn numeric_values_round_to_bigquery_numeric_scale_and_must_fit_its_precision() {
    // As `CAST(.. AS NUMERIC)`: the fraction rounds half away from zero to 9 digits.
    for (value, expected) in [
        (
            "99999999999999999999999999999.999999999",
            "99999999999999999999999999999.999999999",
        ),
        ("-12.5", "-12.5"),
        ("1.0000000000", "1"),
        ("0.000000001", "0.000000001"),
        ("0.1234567891", "0.123456789"),
        ("0.1234567895", "0.12345679"),
        ("-0.0000000005", "-0.000000001"),
        ("0.0000000001", "0"),
        ("-0.0000000001", "0"),
        ("1e-10", "0"),
        ("1.5e3", "1500"),
        ("2E-3", "0.002"),
        ("0.9999999995", "1"),
    ] {
        assert_eq!(
            bigquery_numeric(value).as_deref(),
            Some(expected),
            "{value}"
        );
    }
    for value in [
        "100000000000000000000000000000",
        "1e29",
        "99999999999999999999999999999.9999999995",
        "1e400",
        "abc",
    ] {
        assert_eq!(bigquery_numeric(value), None, "{value}");
    }
    let schema = json!({"type":"object","properties":{"amount":{"type":"number"}}});
    assert_eq!(
        map_record(&schema, &json!({"amount":12.5})).unwrap()["amount"],
        "12.5"
    );
    let precise: Value = serde_json::from_str(r#"{"amount":0.1234567891}"#).unwrap();
    assert_eq!(
        map_record(&schema, &precise).unwrap()["amount"],
        "0.123456789"
    );
    let too_large: Value = serde_json::from_str(r#"{"amount":1e30}"#).unwrap();
    assert_eq!(map_record(&schema, &too_large).unwrap_err().path, "/amount");
}

#[test]
fn configured_bigquery_record_mapper_keeps_nested_json_native_and_adds_metadata() {
    let config = DestinationConfig::parse(&destination_config("append")).unwrap();
    let metadata =
        crate::tests::output_metadata("run-1", ITEMS, 0, instant("2026-09-29T12:00:00Z")).unwrap();
    let row = config
        .map_configured_record(&json!({"id":7,"payload":{"nested":true}}), &metadata, &[])
        .unwrap();
    assert_eq!(row["payload"], json!({"nested":true}));
    assert!(
        row["_runnel_raw_id"]
            .as_str()
            .unwrap()
            .parse::<uuid::Uuid>()
            .is_ok()
    );
    assert_eq!(row["_runnel_extracted_at"], "2026-09-29 12:00:00");
}

#[test]
fn maps_rest_row_values_to_bigquery_native_representations() {
    let schema = json!({
        "type":"object",
        "required":["id","created_at","date","clock","nested","items"],
        "properties": {
            "id":{"type":"integer"},
            "amount":{"type":"number"},
            "active":{"type":"boolean"},
            "created_at":{"type":"string","format":"date-time"},
            "date":{"type":"string","format":"date"},
            "clock":{"type":"string","format":"time"},
            "local_datetime":{"type":"string","format":"datetime"},
            "nested":{"type":"object"},
            "items":{"type":"array"},
            "maybe":{"type":["null","string"]}
        }
    });
    let source = json!({
        "id":42,
        "amount":12.5,
        "active":true,
        "created_at":"2024-01-01T03:00:00+03:00",
        "date":"2024-01-02",
        "clock":"09:10:11.123",
        "local_datetime":"2024-01-02T09:10:11",
        "nested":{"key":1},
        "items":["a",{"b":2}],
        "maybe":null
    });
    let row = map_record(&schema, &source).unwrap();
    assert_eq!(row["id"], "42");
    assert_eq!(row["amount"], "12.5");
    assert_eq!(row["active"], true);
    assert_eq!(row["created_at"], "2024-01-01 00:00:00");
    assert_eq!(row["date"], "2024-01-02");
    assert_eq!(row["clock"], "09:10:11.123");
    assert_eq!(row["local_datetime"], "2024-01-02 09:10:11");
    assert_eq!(row["nested"], json!({"key":1}));
    assert_eq!(row["items"], json!(["a",{"b":2}]));
    assert!(row["maybe"].is_null());
    assert!(map_record(&schema, &json!({"unknown":1})).is_err());
    assert!(map_record(&schema, &json!({"id":1})).is_err());
}

#[test]
fn maps_the_contract_columns_with_their_bigquery_types() {
    let direct = row_under(
        |context| {
            context.generation_id = 7;
            context.extracted_at = instant("2024-01-01T03:00:00+03:00");
        },
        0,
    )
    .unwrap();
    assert_eq!(direct["_runnel_generation_id"], "7");
    assert_eq!(direct["_runnel_extracted_at"], "2024-01-01 00:00:00");
    // The metadata is a native JSON object with exactly the contract's keys.
    runnel_core::output_contract::conformance::check_meta_shape(&direct["_runnel_metadata_json"])
        .unwrap();
    // The payload is text, so a number past a double survives.
    assert_eq!(
        serde_json::from_str::<Value>(direct["_runnel_record_json"].as_str().unwrap()).unwrap(),
        json!({"id":1})
    );
}

#[test]
fn an_output_record_preserves_undeclared_fields_and_nulls_values_its_columns_cannot_hold() {
    let schema = json!({
        "type":"object",
        "required":["id"],
        "properties":{"id":{"type":"integer"},"amount":{"type":"number"}}
    });
    let values =
        crate::tests::output_metadata("run-1", ITEMS, 0, instant("2024-01-01T00:00:00Z")).unwrap();
    // A field the API added after the schema was written, and a value of the wrong type.
    let row = map_output_record(
        &schema,
        &json!({"id":1,"amount":"n/a","added_later":true}),
        &values,
        &["id"],
    )
    .unwrap();
    assert_eq!(row["id"], "1");
    assert!(row.get("amount").is_none());
    assert!(row.get("added_later").is_none());
    assert_eq!(
        serde_json::from_str::<Value>(row["_runnel_record_json"].as_str().unwrap()).unwrap(),
        json!({"id":1,"amount":"n/a","added_later":true})
    );
    assert_eq!(
        row["_runnel_metadata_json"],
        json!({"field_changes":[{"change_type":"nulled","field_name":"amount","reason_type":"type_mismatch"}],"origin_type":"run","run_id":"run-1"})
    );
    // A required column, or a key field (here the cursor that ranks dedup winners), still
    // fails the record, and the strict mapper keeps refusing an undeclared field.
    assert!(map_output_record(&schema, &json!({"id":"x"}), &values, &["id"]).is_err());
    assert!(
        map_output_record(
            &schema,
            &json!({"id":1,"amount":"n/a"}),
            &values,
            &["id", "amount"]
        )
        .is_err()
    );
    assert!(map_record(&schema, &json!({"id":1,"added_later":true})).is_err());
    // An undeclared field named like a metadata column is refused, not left out.
    assert!(
        map_output_record(
            &schema,
            &json!({"id":1,"_runnel_metadata_json":{}}),
            &values,
            &["id"]
        )
        .is_err()
    );
}

#[test]
fn durable_context_keeps_extraction_and_raw_identity_when_a_new_attempt_writes_later() {
    let extracted = instant("2026-10-01T03:04:05+03:00");
    let edit = |attempt: &'static str| {
        move |context: &mut runnel_core::mapping::RecordContext| {
            context.generation_id = 7;
            context.extracted_at = extracted;
            context.loaded_at = extracted;
            context.attempt_id = attempt.into();
        }
    };
    let first = row_under(edit("attempt-1"), 9).unwrap();
    let replay = row_under(edit("attempt-2"), 9).unwrap();
    assert_eq!(first["_runnel_generation_id"], "7");
    assert_eq!(first, replay);
    assert_eq!(replay["_runnel_extracted_at"], "2026-10-01 00:04:05");
}

#[test]
fn the_metadata_object_has_the_contract_keys_and_records_a_nulled_value() {
    let metadata =
        crate::tests::output_metadata("run", ITEMS, 0, instant("2026-10-01T00:00:00Z")).unwrap();
    let schema = json!({"type":"object","properties":{"amount":{"type":"number"}}});
    let row = map_output_record(
        &schema,
        &json!({"amount":"bad","undeclared":{"n":1}}),
        &metadata,
        &[],
    )
    .unwrap();
    let meta = &row["_runnel_metadata_json"];
    runnel_core::output_contract::conformance::check_meta_shape(meta).unwrap();
    assert_eq!(meta["run_id"], "run");
    assert_eq!(
        meta["field_changes"],
        json!([{"change_type":"nulled","field_name":"amount","reason_type":"type_mismatch"}])
    );
    assert_eq!(
        serde_json::from_str::<Value>(row["_runnel_record_json"].as_str().unwrap()).unwrap(),
        json!({"amount":"bad","undeclared":{"n":1}})
    );
    // A source field named like a contract column is refused, not left out.
    assert_eq!(
        map_output_record(
            &json!({"type":"object","properties":{"id":{"type":"integer"}}}),
            &json!({"id":1,"_runnel_record_json":{}}),
            &metadata,
            &[]
        )
        .unwrap_err()
        .path,
        "/_runnel_record_json"
    );
}

#[test]
fn durable_record_ids_are_scoped_to_pipeline_and_stable_stream_identity() {
    let raw_id = |edit: &dyn Fn(&mut runnel_core::mapping::RecordContext)| {
        let mut context = crate::tests::test_context(
            "same-explicit-invocation",
            "stream-a",
            instant("2026-10-01T00:00:00Z"),
        );
        edit(&mut context);
        let stream = context.stream_key.clone();
        let metadata = OutputMetadata::from_context(&context, &stream, 0).unwrap();
        map_output_record(
            &json!({"type":"object","properties":{"id":{"type":"integer"}}}),
            &json!({"id":1}),
            &metadata,
            &[],
        )
        .unwrap()["_runnel_raw_id"]
            .clone()
    };
    let first = raw_id(&|_| {});
    assert_ne!(first, raw_id(&|context| context.record_offset = 1));
    assert_ne!(
        first,
        raw_id(&|context| context.pipeline_id = "pipeline-b".into())
    );
    assert_ne!(
        first,
        raw_id(&|context| context.stream_key = "stream-b".into())
    );
    let context = crate::tests::test_context("run", "stream-a", instant("2026-10-01T00:00:00Z"));
    assert_eq!(
        OutputMetadata::from_context(&context, "wrong-stream", 0)
            .unwrap_err()
            .path,
        "/metadata/identity"
    );
}

#[test]
fn complete_payload_keeps_numbers_outside_the_native_bigquery_json_domain() {
    let source: Value = serde_json::from_str(
        r#"{"amount":99999999999999999999999999999.123456789,"unknown":922337203685477580701}"#,
    )
    .unwrap();
    let schema = json!({"type":"object","properties":{"amount":{"type":"number"}}});
    let metadata =
        crate::tests::output_metadata("run", ITEMS, 0, instant("2026-10-01T00:00:00Z")).unwrap();
    let row = map_output_record(&schema, &source, &metadata, &[]).unwrap();
    assert_eq!(row["amount"], "99999999999999999999999999999.123456789");
    let payload = row["_runnel_record_json"].as_str().unwrap();
    assert!(payload.contains("99999999999999999999999999999.123456789"));
    assert!(payload.contains("922337203685477580701"));
    assert_eq!(serde_json::from_str::<Value>(payload).unwrap(), source);
}

#[test]
fn metadata_timestamps_respect_bigquery_bounds_after_utc_normalization() {
    use chrono::TimeZone;
    for timestamp in [
        "0000-12-31T23:59:59Z",
        "+10000-01-01T00:00:00Z",
        "0001-01-01T00:30:00+01:00",
        "9999-12-31T23:30:00-01:00",
    ] {
        assert_eq!(normalize_timestamp(timestamp), None, "{timestamp}");
    }
    // An instant outside BigQuery's range refuses the row, whatever the zone it came in.
    for out_of_range in [
        chrono::Utc.with_ymd_and_hms(0, 12, 31, 23, 59, 59).unwrap(),
        chrono::Utc.with_ymd_and_hms(10000, 1, 1, 0, 0, 0).unwrap(),
    ] {
        let error = row_under(
            |context| {
                context.extracted_at = out_of_range;
                context.loaded_at = out_of_range;
            },
            0,
        )
        .unwrap_err();
        assert!(
            error.path.ends_with("extracted_at"),
            "{out_of_range}: {error}"
        );
    }
    for (timestamp, expected) in [
        ("0001-01-01T00:00:00Z", "0001-01-01 00:00:00"),
        ("9999-12-31T23:59:59.999999Z", "9999-12-31 23:59:59.999999"),
        ("0000-12-31T23:30:00-01:00", "0001-01-01 00:30:00"),
    ] {
        assert_eq!(
            normalize_timestamp(timestamp),
            Some(json!(expected)),
            "{timestamp}"
        );
    }
}

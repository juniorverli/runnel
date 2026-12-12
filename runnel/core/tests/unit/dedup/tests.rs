use super::*;
use serde_json::json;

const PARITY_FIXTURE: &str = include_str!("../../fixtures/dedup/winner-parity.json");

#[test]
fn a_primary_key_is_missing_when_absent_or_null() {
    let keys = vec![
        vec!["id".to_owned()],
        vec!["tenant".to_owned(), "id".to_owned()],
    ];
    let present = json!({"id": 1, "tenant": {"id": "a"}});
    assert_eq!(missing_primary_key_path(&present, &keys), None);
    // The first missing path is reported, whether absent, null, or under a non-object.
    assert_eq!(
        missing_primary_key_path(&json!({"tenant": {"id": "a"}}), &keys),
        Some(&["id".to_owned()][..])
    );
    assert_eq!(
        missing_primary_key_path(&json!({"id": null, "tenant": {"id": "a"}}), &keys),
        Some(&["id".to_owned()][..])
    );
    assert_eq!(
        missing_primary_key_path(&json!({"id": 1, "tenant": "flat"}), &keys),
        Some(&["tenant".to_owned(), "id".to_owned()][..])
    );
    // Falsy values are keys; a stream with no declared key has nothing to miss.
    assert_eq!(
        missing_primary_key_path(&json!({"id": 0, "tenant": {"id": ""}}), &keys),
        None
    );
    assert_eq!(missing_primary_key_path(&json!({}), &[]), None);
}

#[test]
fn the_missing_key_diagnostic_names_the_stream_and_path_not_the_value() {
    let error = primary_key_missing_error(2, 7, &["a/b".to_owned(), "id".to_owned()]);
    assert_eq!(error.code(), PRIMARY_KEY_MISSING_CODE);
    assert_eq!((error.stream_index(), error.record_index()), (2, 7));
    assert_eq!(error.path(), "/a~1b/id");
}

fn date_time_cursor() -> CursorColumn {
    CursorColumn {
        field: "updated_at".into(),
        kind: CursorType::DateTime,
    }
}

/// The rule applied as a plain reference: keep each key's greatest rank.
fn reference_winners(
    candidates: &[(Value, bool)],
    cursor: Option<&CursorColumn>,
) -> Result<Vec<String>, ExecutionError> {
    let mut winners = BTreeMap::<i64, (WinnerRank, String)>::new();
    for (position, (row, current_run)) in candidates.iter().enumerate() {
        let rank = WinnerRank::of(row, cursor, *current_run, position)?;
        let id = row["id"].as_i64().unwrap();
        if winners.get(&id).is_none_or(|(winner, _)| rank > *winner) {
            winners.insert(id, (rank, row["name"].as_str().unwrap().to_owned()));
        }
    }
    Ok(winners.into_values().map(|(_, name)| name).collect())
}

/// Kind of a fixture case's cursor column.
fn fixture_kind(kind: &str) -> CursorType {
    match kind {
        "integer" => CursorType::Integer,
        "date" => CursorType::Date,
        "date-time" => CursorType::DateTime,
        other => panic!("unknown fixture cursor kind {other}"),
    }
}

#[test]
fn shared_parity_fixture_winners_follow_the_core_rule() {
    let fixture: Value = serde_json::from_str(PARITY_FIXTURE).unwrap();
    for case in fixture["cases"].as_array().unwrap() {
        let rows = |key: &str, current_run: bool| {
            case[key]
                .as_array()
                .unwrap()
                .iter()
                .map(|row| (row.clone(), current_run))
                .collect::<Vec<_>>()
        };
        let current = rows("current_run", true);
        let mut merged = rows("committed", false);
        merged.extend(current.clone());
        let cursor = CursorColumn {
            field: case["cursor"]["field"].as_str().unwrap().into(),
            kind: fixture_kind(case["cursor"]["kind"].as_str().unwrap()),
        };
        for (mode, candidates) in [("append_deduped", &merged), ("overwrite_deduped", &current)] {
            for (variant, cursor) in [("with_cursor", Some(&cursor)), ("without_cursor", None)] {
                let expected = case["winners"][mode][variant]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|name| name.as_str().unwrap().to_owned())
                    .collect::<Vec<_>>();
                assert_eq!(
                    reference_winners(candidates, cursor).unwrap(),
                    expected,
                    "{} {mode} {variant}",
                    case["name"]
                );
            }
        }
    }
}

#[test]
fn winner_rank_orders_cursor_then_current_run_then_position() {
    assert_eq!(
        winner_order(true, true),
        vec![
            WinnerCriterion::CursorDescendingNullsLast,
            WinnerCriterion::CurrentRunFirst,
            WinnerCriterion::ExtractionPositionDescending,
        ]
    );
    assert_eq!(
        winner_order(false, true),
        vec![
            WinnerCriterion::CurrentRunFirst,
            WinnerCriterion::ExtractionPositionDescending,
        ]
    );
    assert_eq!(
        winner_order(true, false),
        vec![
            WinnerCriterion::CursorDescendingNullsLast,
            WinnerCriterion::ExtractionPositionDescending,
        ]
    );

    let cursor = date_time_cursor();
    let rank = |updated_at: Value, current_run, position| {
        WinnerRank::of(
            &json!({"id": 1, "updated_at": updated_at}),
            Some(&cursor),
            current_run,
            position,
        )
        .unwrap()
    };
    let newer = json!("2024-01-02T00:00:00Z");
    let older = json!("2024-01-01T00:00:00Z");
    // Newest-first API: the later row has the older cursor and loses.
    assert!(rank(newer.clone(), true, 0) > rank(older.clone(), true, 1));
    // A committed row with a higher cursor beats a current-run row.
    assert!(rank(newer.clone(), false, 0) > rank(older.clone(), true, 9));
    // Cursor tie: the current-run row beats the committed row.
    assert!(rank(older.clone(), true, 0) > rank(older.clone(), false, 5));
    // Same cursor, same origin: the later extraction position wins.
    assert!(rank(older.clone(), true, 3) > rank(older.clone(), true, 2));
    // A null or missing cursor ranks below any present value.
    assert!(rank(older.clone(), false, 0) > rank(Value::Null, true, 9));
    let missing = WinnerRank::of(&json!({"id": 1}), Some(&cursor), true, 9).unwrap();
    assert!(rank(older, false, 0) > missing);
    assert_eq!(missing, rank(Value::Null, true, 9));

    // Without a cursor the rule starts at current run, then position.
    let plain = |current_run, position| {
        WinnerRank::of(&json!({"updated_at": "x"}), None, current_run, position).unwrap()
    };
    assert!(plain(true, 0) > plain(false, 7));
    assert!(plain(true, 2) > plain(true, 1));
}

#[test]
fn cursor_values_compare_as_typed_values_never_as_raw_strings() {
    let value = |kind, value: Value| cursor_value(kind, Some(&value)).unwrap().unwrap();
    // 10 > 9 numerically, although "10" < "9" as text.
    assert!(value(CursorType::Integer, json!(10)) > value(CursorType::Integer, json!(9)));
    assert!(value(CursorType::Integer, json!(-1)) < value(CursorType::Integer, json!(0)));
    assert!(
        value(CursorType::Date, json!("2024-10-01")) > value(CursorType::Date, json!("2024-09-30"))
    );
    // Instants: an offset is normalized before comparison.
    assert!(
        value(CursorType::DateTime, json!("2024-06-01T09:00:00Z"))
            > value(CursorType::DateTime, json!("2024-06-01T10:00:00+02:00"))
    );
    assert_eq!(
        value(CursorType::DateTime, json!("2024-06-01T10:00:00+02:00")),
        value(CursorType::DateTime, json!("2024-06-01T08:00:00.000000Z"))
    );
    // Microsecond precision, as both destinations store.
    assert!(
        value(CursorType::DateTime, json!("2024-06-01T08:00:00.000002Z"))
            > value(CursorType::DateTime, json!("2024-06-01T08:00:00.000001Z"))
    );

    for kind in [CursorType::Integer, CursorType::Date, CursorType::DateTime] {
        assert_eq!(cursor_value(kind, None), Ok(None));
        assert_eq!(cursor_value(kind, Some(&Value::Null)), Ok(None));
    }
    for (kind, invalid) in [
        (CursorType::Integer, json!("10")),
        (CursorType::Integer, json!(1.5)),
        (CursorType::Date, json!("2024-13-01")),
        (CursorType::Date, json!(20240101)),
        (CursorType::DateTime, json!("not a datetime")),
        (CursorType::DateTime, json!("2024-06-01 09:00:00")),
        (CursorType::DateTime, json!(1_717_232_400)),
    ] {
        assert_eq!(
            cursor_value(kind, Some(&invalid)),
            Err(ExecutionError::Response),
            "{kind:?} {invalid}"
        );
    }
    // An unparseable cursor fails ranking, so the run fails before publication.
    assert_eq!(
        WinnerRank::of(
            &json!({"updated_at": "yesterday"}),
            Some(&date_time_cursor()),
            true,
            0
        ),
        Err(ExecutionError::Response)
    );
}

#[test]
fn only_integer_date_and_date_time_columns_are_typed_cursors() {
    let schema = json!({
        "type": "object",
        "$defs": {"stamp": {"type": "string", "format": "date-time"}},
        "properties": {
            "count": {"type": "integer"},
            "day": {"type": "string", "format": "date"},
            "at": {"type": "string", "format": "date-time"},
            "ref_at": {"$ref": "#/$defs/stamp"},
            "marked_at": {"type": "string", "format": "date-time", "nullable": true},
            "nullable_at": {"type": ["null", "string"], "format": "date-time"},
            "plain": {"type": "string"},
            "clock": {"type": "string", "format": "time"},
            "amount": {"type": "number"},
            "flag": {"type": "boolean"},
            "union": {"oneOf": [{"type": "integer"}, {"type": "string"}]},
            "multi": {"type": ["integer", "string"]},
            "single_member": {"type": ["string"], "format": "date-time"},
            "remote": {"$ref": "https://example.invalid/stamp"}
        }
    });
    let declared = |field| declared_cursor(&schema, field);
    assert_eq!(declared("count"), Some(CursorType::Integer));
    assert_eq!(declared("day"), Some(CursorType::Date));
    assert_eq!(declared("at"), Some(CursorType::DateTime));
    assert_eq!(declared("ref_at"), Some(CursorType::DateTime));
    assert_eq!(declared("marked_at"), Some(CursorType::DateTime));
    assert_eq!(declared("nullable_at"), Some(CursorType::DateTime));
    // One kind in a `type` array is that kind, as the mapper writes it.
    assert_eq!(declared("single_member"), Some(CursorType::DateTime));
    for untyped in [
        "plain", "clock", "amount", "flag", "union", "multi", "remote", "absent",
    ] {
        assert_eq!(declared(untyped), None, "{untyped}");
    }
    assert_eq!(declared_cursor(&json!({"type": "object"}), "at"), None);
}

#[test]
fn source_cursor_typing_requires_a_typed_column_fed_by_matching_formats() {
    let cursor = |formats: &[&str]| SourceCursor {
        field: "at".into(),
        input_formats: formats.iter().map(|format| (*format).to_owned()).collect(),
        path: "/streams/3/incremental_sync/cursor_field".into(),
    };
    for (kind, format) in [
        (CursorType::Integer, "%s"),
        (CursorType::Date, "%Y-%m-%d"),
        (CursorType::DateTime, "%Y-%m-%dT%H:%M:%SZ"),
        (CursorType::DateTime, "%Y-%m-%dT%H:%M:%S.%fZ"),
        (CursorType::DateTime, "%Y-%m-%dT%H:%M:%S%z"),
        (CursorType::DateTime, "%Y-%m-%dT%H:%M:%S.%f%z"),
        (CursorType::DateTime, "%Y-%m-%dT%H:%M:%S.%_ms%z"),
        (CursorType::DateTime, "%Y-%m-%dT%H:%M:%S+00:00"),
    ] {
        assert!(cursor(&[format]).typing_diagnostic(Some(kind)).is_none());
        assert!(
            cursor(&[format, format])
                .typing_diagnostic(Some(kind))
                .is_none()
        );
    }
    for (kind, formats) in [
        (CursorType::Integer, &["%Y-%m-%d"][..]),
        (CursorType::Date, &["%Y-%m-%dT%H:%M:%SZ"][..]),
        (CursorType::DateTime, &["%Y-%m-%d"][..]),
        (CursorType::DateTime, &["%s"][..]),
        (CursorType::DateTime, &["%ms"][..]),
        (CursorType::DateTime, &["%Y-%m-%dT%H:%M:%S"][..]),
        (CursorType::DateTime, &["%Y-%m-%dT%H:%M:%S.%f"][..]),
        (
            CursorType::DateTime,
            &["%Y-%m-%dT%H:%M:%S.%f%z", "%Y-%m-%d"][..],
        ),
        (CursorType::Date, &["%Y-%m-%d", "%s"][..]),
    ] {
        let error = cursor(formats).typing_diagnostic(Some(kind)).unwrap();
        assert_eq!(error.code, CURSOR_FORMAT_CODE, "{kind:?} {formats:?}");
        assert_eq!(error.document, "source");
        assert_eq!(error.path, "/streams/3/incremental_sync/cursor_field");
    }
    let error = cursor(&["%s"]).typing_diagnostic(None).unwrap();
    assert_eq!(error.code, CURSOR_UNTYPED_CODE);
    assert_eq!(error.path, "/streams/3/incremental_sync/cursor_field");
}

fn cursor_source(format: &str) -> Value {
    json!({"streams": [{
        "name": "items",
        "primary_key": "id",
        "incremental_sync": {
            "type": "DatetimeBasedCursor", "cursor_field": "updated_at", "datetime_format": format
        },
        "schema_loader": {"schema": {"type": "object", "properties": {
            "id": {"type": "integer"},
            "updated_at": {"type": "string"}
        }}}
    }]})
}

fn gcs_destination(write_mode: &str, properties: Value) -> Value {
    json!({
        "type": "gcs", "bucket": "example", "format": "avro", "write_mode": write_mode,
        "schema": {"type": "object", "properties": properties}
    })
}

const CURSOR_PATH: &str = "/streams/0/incremental_sync/cursor_field";

fn has(errors: &[Diagnostic], code: &str) -> bool {
    errors
        .iter()
        .any(|error| error.code == code && error.path == CURSOR_PATH && error.document == "source")
}

#[test]
fn gcs_dedup_requires_the_cursor_as_a_typed_destination_column() {
    let connection =
        |mode| json!({"id": "sample", "streams": [{"name": "items", "sync_mode": mode}]});
    for (sync_mode, write_mode) in [
        ("incremental", "append_deduped"),
        ("full_refresh", "overwrite_deduped"),
    ] {
        let connection = connection(sync_mode);
        for (format, typed) in [
            (
                "%Y-%m-%dT%H:%M:%SZ",
                json!({"type": "string", "format": "date-time"}),
            ),
            // `nullable` is not JSON Schema; the mapper still stores a typed timestamp.
            (
                "%Y-%m-%dT%H:%M:%SZ",
                json!({"type": "string", "format": "date-time", "nullable": true}),
            ),
            ("%Y-%m-%d", json!({"type": "string", "format": "date"})),
            ("%s", json!({"type": "integer"})),
        ] {
            let destination = gcs_destination(
                write_mode,
                json!({"id": {"type": "integer"}, "updated_at": typed}),
            );
            let errors = crate::validate_configs(&cursor_source(format), &connection, &destination);
            assert!(errors.is_empty(), "{write_mode} {typed}: {errors:?}");
        }
        let source = cursor_source("%Y-%m-%dT%H:%M:%SZ");
        for invalid in [
            json!({"id": {"type": "integer"}}),
            json!({"id": {"type": "integer"}, "updated_at": {"type": "string"}}),
        ] {
            let destination = gcs_destination(write_mode, invalid.clone());
            let errors = crate::validate_configs(&source, &connection, &destination);
            assert!(
                has(&errors, CURSOR_UNTYPED_CODE),
                "{write_mode} {invalid}: {errors:?}"
            );
        }
        // An optional `[null, T]` column, as Airbyte catalogs write one, is a nullable
        // typed column on GCS, so it ranks like `T`.
        let union = gcs_destination(
            write_mode,
            json!({"id": {"type": "integer"}, "updated_at": {"type": ["null", "string"], "format": "date-time"}}),
        );
        let errors = crate::validate_configs(&source, &connection, &union);
        assert!(errors.is_empty(), "{write_mode}: {errors:?}");
        // A union of two kinds is still JSON text, so it cannot rank.
        let union = gcs_destination(
            write_mode,
            json!({"id": {"type": "integer"}, "updated_at": {"type": ["integer", "string"]}}),
        );
        let errors = crate::validate_configs(&source, &connection, &union);
        assert!(has(&errors, CURSOR_UNTYPED_CODE), "{errors:?}");
        // A day-formatted cursor cannot fill a date-time or integer column.
        for column in [
            json!({"type": "string", "format": "date-time"}),
            json!({"type": "integer"}),
        ] {
            let destination = gcs_destination(
                write_mode,
                json!({"id": {"type": "integer"}, "updated_at": column}),
            );
            let errors =
                crate::validate_configs(&cursor_source("%Y-%m-%d"), &connection, &destination);
            assert!(has(&errors, CURSOR_FORMAT_CODE), "{column}: {errors:?}");
        }
    }

    // Non-dedup modes keep their existing behavior for untyped cursors.
    let source = cursor_source("%Y-%m-%dT%H:%M:%SZ");
    for (sync_mode, write_mode) in [
        ("incremental", "append"),
        ("full_refresh", "append"),
        ("full_refresh", "overwrite"),
    ] {
        let destination = gcs_destination(write_mode, json!({"id": {"type": "integer"}}));
        let errors = crate::validate_configs(&source, &connection(sync_mode), &destination);
        assert!(errors.is_empty(), "{write_mode}: {errors:?}");
    }

    // A stream without a cursor falls back to current run, then position.
    let mut no_cursor = source.clone();
    no_cursor["streams"][0]
        .as_object_mut()
        .unwrap()
        .remove("incremental_sync");
    let destination = gcs_destination("overwrite_deduped", json!({"id": {"type": "integer"}}));
    let errors = crate::validate_configs(&no_cursor, &connection("full_refresh"), &destination);
    assert!(errors.is_empty(), "{errors:?}");

    // A cursor declared through a local reference is still found.
    let mut referenced = source.clone();
    let cursor = referenced["streams"][0]["incremental_sync"].take();
    referenced["definitions"] = json!({"cursor": cursor});
    referenced["streams"][0]["incremental_sync"] = json!({"$ref": "#/definitions/cursor"});
    let destination = gcs_destination("append_deduped", json!({"id": {"type": "integer"}}));
    let errors = crate::validate_configs(&referenced, &connection("incremental"), &destination);
    assert!(has(&errors, CURSOR_UNTYPED_CODE), "{errors:?}");
}

#[test]
fn dedup_cursors_must_be_static_fields_of_the_source_schema() {
    let connection =
        json!({"id": "sample", "streams": [{"name": "items", "sync_mode": "incremental"}]});
    let destination = gcs_destination(
        "append_deduped",
        json!({"id": {"type": "integer"}, "updated_at": {"type": "string", "format": "date-time"}}),
    );
    let mut missing = cursor_source("%Y-%m-%dT%H:%M:%SZ");
    missing["streams"][0]["schema_loader"]["schema"]["properties"]
        .as_object_mut()
        .unwrap()
        .remove("updated_at");
    let errors = crate::validate_configs(&missing, &connection, &destination);
    assert!(has(&errors, CURSOR_SCHEMA_CODE), "{errors:?}");
    assert!(!has(&errors, CURSOR_UNTYPED_CODE), "{errors:?}");

    let mut templated = cursor_source("%Y-%m-%dT%H:%M:%SZ");
    templated["streams"][0]["incremental_sync"]["cursor_field"] = json!("{{ config['cursor'] }}");
    let errors = crate::validate_configs(&templated, &connection, &destination);
    assert!(has(&errors, CURSOR_TEMPLATED_CODE), "{errors:?}");
    assert!(!has(&errors, CURSOR_UNTYPED_CODE), "{errors:?}");

    // Outside dedup modes the source cursor is not parsed here.
    let mut append = destination.clone();
    append["write_mode"] = json!("append");
    assert!(crate::validate_configs(&missing, &connection, &append).is_empty());
}

#[test]
fn deduplication_keys_carry_typed_cursors_and_fail_closed_when_json_encoded() {
    let stream = |source_index, cursor_field: Option<&str>| SelectedStreamDescriptor {
        source_index,
        stream_key: format!("stream-{source_index}"),
        source_mode: crate::commit::SourceSyncMode::Incremental,
        primary_key_paths: vec![vec!["id".into()]],
        cursor_field: cursor_field.map(str::to_owned),
    };
    // The run reads the writer's format schema the mapper compiles.
    let mapper = crate::mapping::Mapper::compile(
        &json!({"type": "object", "properties": {
            "id": {"type": "integer"},
            "updated_at": {"type": "string", "format": "date-time"},
            "marked_at": {"type": "string", "format": "date-time", "nullable": true},
            "label": {"type": "string"},
            "optional": {"type": ["null", "string"], "format": "date-time"},
            "encoded": {"type": ["integer", "string"]}
        }}),
        "avro",
    )
    .unwrap();
    let schema = mapper.format_schema();
    let keys = |streams: &[SelectedStreamDescriptor]| {
        deduplication_keys(streams, |_| (schema, Some(&mapper)))
    };
    let (primary_keys, cursors) = keys(&[stream(0, Some("updated_at")), stream(3, None)]).unwrap();
    assert_eq!(primary_keys.keys().copied().collect::<Vec<_>>(), [0, 3]);
    assert_eq!(cursors.len(), 1);
    assert_eq!(cursors[&0], date_time_cursor());
    let (_, cursors) = keys(&[stream(0, Some("marked_at"))]).unwrap();
    assert_eq!(cursors[&0].kind, CursorType::DateTime);
    // An optional `[null, T]` column is stored typed, so it ranks like `T`.
    let (_, cursors) = keys(&[stream(0, Some("optional"))]).unwrap();
    assert_eq!(cursors[&0].kind, CursorType::DateTime);
    for untyped in ["label", "encoded", "absent"] {
        assert_eq!(
            keys(&[stream(0, Some(untyped))]).err(),
            Some(ExecutionError::Configuration),
            "{untyped}"
        );
    }
    assert_eq!(
        deduplication_keys(&[stream(0, Some("updated_at"))], |_| (schema, None)).err(),
        Some(ExecutionError::Configuration)
    );
}

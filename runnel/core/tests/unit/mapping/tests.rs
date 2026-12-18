use super::*;
use serde_json::json;

#[test]
fn numeric_json_is_lossless_in_complex_and_payload_columns() {
    let record: Value = serde_json::from_str(r#"{"nested":{"z":[9007199254740993,-9007199254740993,18446744073709551615,18446744073709551616,-9223372036854775809,1.234567890123456789]},"extra":{"b":9007199254740993,"a":9007199254740992}}"#).unwrap();
    for format in ["avro", "parquet"] {
        let mapper = Mapper::compile_with_metadata(
            &json!({"type":"object","properties":{"nested":{"type":"object"}}}),
            format,
        )
        .unwrap();
        let mapped = mapper
            .map_record_with_metadata(
                0,
                0,
                &record,
                chrono::DateTime::parse_from_rfc3339("2026-10-27T00:00:00Z")
                    .unwrap()
                    .with_timezone(&chrono::Utc),
                &[],
            )
            .unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(mapped["nested"].as_str().unwrap()).unwrap(),
            record["nested"]
        );
        // The payload keeps the whole record, declared fields included, number tokens exact.
        assert_eq!(
            mapped["_runnel_data_json"],
            r#"{"extra":{"a":9007199254740992,"b":9007199254740993},"nested":{"z":[9007199254740993,-9007199254740993,18446744073709551615,18446744073709551616,-9223372036854775809,1.234567890123456789]}}"#
        );
        let mut adjacent = record.clone();
        adjacent["extra"]["b"] = json!(9007199254740992_u64);
        let adjacent = mapper
            .map_record_with_metadata(
                0,
                0,
                &adjacent,
                chrono::DateTime::parse_from_rfc3339("2026-10-27T00:00:00Z")
                    .unwrap()
                    .with_timezone(&chrono::Utc),
                &[],
            )
            .unwrap();
        assert_ne!(mapped["_runnel_raw_id"], adjacent["_runnel_raw_id"]);
    }
    let ordered: Value = serde_json::from_str(r#"{"\ue000":1,"😀":2,"a":{"z":1,"b":2}}"#).unwrap();
    assert_eq!(
        lossless_json(&ordered).unwrap(),
        "{\"a\":{\"b\":2,\"z\":1},\"😀\":2,\"\u{e000}\":1}"
    );
}

#[test]
fn lossless_policy_separates_new_numeric_identities_and_preserves_legacy_hashes() {
    let schema: Value = serde_json::from_str(
        r#"{"type":"object","properties":{"id":{"type":"integer","minimum":9007199254740993}}}"#,
    )
    .unwrap();
    let current = Mapper::compile(&schema, "avro").unwrap();
    let mut adjacent = schema.clone();
    adjacent["properties"]["id"]["minimum"] = json!(9007199254740992_u64);
    assert_ne!(
        current.identity(),
        Mapper::compile(&adjacent, "avro").unwrap().identity()
    );
    let mut legacy = current.identity_document().clone();
    legacy["mapping_policy"] = json!(
        "runnel-output-mapping-v6:declared-complex-properties-rfc8785-json-strings;nullable-scalar-unions-typed;declared-date-time-properties-use-logical-types;nullable-generation-id;metadata-timestamps-use-logical-types;direct-mixed-metadata-column-names;unmapped-top-level-properties-rfc8785-json-in-_runnel_data_json"
    );
    let legacy_bytes = serde_json_canonicalizer::to_vec(&legacy).unwrap();
    let legacy_identity = OutputIdentity {
        schema: sha256_hex(&legacy_bytes),
        format: current.identity().format,
    };
    assert_eq!(schema_document_bytes(&legacy).unwrap(), legacy_bytes);
    assert_eq!(
        schema_document_identity(&legacy),
        Some(legacy_identity.schema.clone())
    );
    assert!(!current.append_compatible_with(&legacy_identity));
    assert!(!additive_schema_change(
        &legacy,
        current.identity_document()
    ));
}

#[test]
fn maps_declared_fields_and_preserves_unmapped_fields_as_canonical_payload() {
    let mapper = Mapper::compile(
        &json!({
            "type": "object",
            "required": ["id", "active"],
            "properties": {
                "id": {"type": "integer"},
                "active": {"type": "boolean"}
            }
        }),
        "avro",
    )
    .unwrap();
    let mapped = mapper
        .map_record(
            3,
            7,
            &json!({
                "id": 42,
                "active": true,
                "extra": {"z": 1, "a": "kept"}
            }),
        )
        .unwrap();
    assert_eq!(mapped["id"], 42);
    assert_eq!(mapped["active"], true);
    assert_eq!(
        mapped["_runnel_data_json"],
        r#"{"extra":{"a":"kept","z":1}}"#
    );
}

#[test]
fn omitted_properties_maps_the_entire_source_record_to_payload() {
    let mapper = Mapper::compile(&json!({"type":"object"}), "avro").unwrap();
    let mapped = mapper.map_record(0, 0, &json!({"id":1})).unwrap();
    assert_eq!(mapped, json!({"_runnel_data_json":"{\"id\":1}"}));
}

#[test]
fn nested_and_union_fields_are_projected_as_canonical_json_strings() {
    let schema = json!({
        "type":"object",
        "properties":{
            "nested":{"type":"object","properties":{"b":{"type":"integer"}}},
            "items":{"type":"array","items":{"type":"string"}},
            "choice":{"oneOf":[{"type":"integer"},{"type":"string"}]},
            "optional_nested":{"type":["object","null"]}
        }
    });
    let mapper = Mapper::compile(&schema, "avro").unwrap();
    assert_eq!(
        mapper.format_schema()["properties"]["nested"]["type"],
        "string"
    );
    assert_eq!(
        mapper.format_schema()["properties"]["items"]["type"],
        "string"
    );
    assert_eq!(
        mapper.format_schema()["properties"]["choice"]["type"],
        "string"
    );
    assert_eq!(
        mapper.format_schema()["properties"]["optional_nested"]["nullable"],
        true
    );
    let mapped = mapper
        .map_record(
            0,
            0,
            &json!({"nested":{"b":1},"items":["x","y"],"choice":7,"optional_nested":null}),
        )
        .unwrap();
    assert_eq!(mapped["nested"], r#"{"b":1}"#);
    assert_eq!(mapped["items"], r#"["x","y"]"#);
    assert_eq!(mapped["choice"], "7");
    assert_eq!(mapped["optional_nested"], Value::Null);
}

#[test]
fn an_optional_scalar_written_as_a_null_union_keeps_its_type() {
    // An optional column is written as `[null, T]`.
    let schema = json!({
        "type":"object",
        "required":["name"],
        "properties":{
            "name":{"type":["null","string"]},
            "count":{"type":["integer","null"]},
            "created_at":{"type":["null","string"],"format":"date-time"},
            "either":{"type":["integer","string"]}
        }
    });
    let mapper = Mapper::compile(&schema, "parquet").unwrap();
    let properties = mapper.format_schema()["properties"].as_object().unwrap();
    assert_eq!(properties["name"], json!({"type":"string","nullable":true}));
    assert_eq!(
        properties["count"],
        json!({"type":"integer","nullable":true})
    );
    assert_eq!(
        properties["created_at"],
        json!({"type":"string","format":"date-time","nullable":true})
    );
    assert_eq!(properties["either"], json!({"type":"string"}));
    let mapped = mapper
        .map_record(
            0,
            0,
            &json!({"name":"abc","count":42,"created_at":"2026-09-29T10:00:00Z","either":7}),
        )
        .unwrap();
    assert_eq!(mapped["name"], "abc");
    assert_eq!(mapped["count"], 42);
    assert_eq!(mapped["created_at"], "2026-09-29T10:00:00Z");
    assert_eq!(mapped["either"], "7");
    let mapped = mapper
        .map_record(0, 1, &json!({"name":null,"count":null,"created_at":null}))
        .unwrap();
    assert_eq!(mapped["name"], Value::Null);
    assert_eq!(mapped["count"], Value::Null);
    assert_eq!(mapped["created_at"], Value::Null);
}

#[test]
fn a_nullable_flag_and_a_null_union_give_the_same_column_and_the_same_records() {
    // `{"type": ["integer","null"]}` and `{"type": "integer", "nullable": true}` say the same
    // thing. Both must give the same column type and nullability, also for a required column,
    // and both must accept a null value.
    let union_form = json!({
        "type":"object",
        "required":["id","count","created_at"],
        "properties":{
            "id":{"type":"integer"},
            "count":{"type":["integer","null"]},
            "created_at":{"type":["string","null"],"format":"date-time"},
            "name":{"type":["null","string"]}
        }
    });
    let flag_form = json!({
        "type":"object",
        "required":["id","count","created_at"],
        "properties":{
            "id":{"type":"integer"},
            "count":{"type":"integer","nullable":true},
            "created_at":{"type":"string","format":"date-time","nullable":true},
            "name":{"type":"string","nullable":true}
        }
    });
    let union_mapper = Mapper::compile(&union_form, "parquet").unwrap();
    let flag_mapper = Mapper::compile(&flag_form, "parquet").unwrap();
    assert_eq!(
        flag_mapper.format_schema(),
        union_mapper.format_schema(),
        "the same columns, types and nullability"
    );
    assert_eq!(
        flag_mapper.format_schema()["properties"]["count"],
        json!({"type":"integer","nullable":true})
    );
    let record = json!({"id":1,"count":null,"created_at":null,"name":null});
    for mapper in [&union_mapper, &flag_mapper] {
        let mapped = mapper.map_record(0, 0, &record).unwrap();
        assert_eq!(mapped["count"], Value::Null);
        assert_eq!(mapped["name"], Value::Null);
    }
    // The cursor check reads the declared schema directly.
    for schema in [&union_form, &flag_form] {
        assert!(crate::dedup::cursor_allows_null(schema, "count"));
        assert!(!crate::dedup::cursor_allows_null(schema, "id"));
    }
}

#[test]
fn a_required_column_that_may_be_null_and_is_left_out_holds_null() {
    // The stages that hand rows over write a null cell as no key.
    for count in [
        json!({"type":["integer","null"]}),
        json!({"type":"integer","nullable":true}),
    ] {
        let schema = json!({
            "type":"object",
            "required":["id","count"],
            "properties":{"id":{"type":"integer"},"count":count}
        });
        let mapper = Mapper::compile(&schema, "parquet").unwrap();
        let mapped = mapper.map_record(0, 0, &json!({"id":1})).unwrap();
        assert_eq!(mapped["count"], Value::Null);
        // A column that may not be null is still required, and the error names it.
        let error = mapper.map_record(0, 0, &json!({"count":2})).unwrap_err();
        assert_eq!(error.code(), "RNL-MAPPING-REQUIRED");
        assert_eq!(error.path(), "/id");
    }
}

#[test]
fn a_record_that_fails_the_schema_names_the_column_and_never_the_value() {
    let schema = json!({
        "type":"object",
        "properties":{"count":{"type":"integer"}}
    });
    let mapper = Mapper::compile(&schema, "parquet").unwrap();
    let error = mapper
        .map_record(0, 0, &json!({"count":"secret-value"}))
        .unwrap_err();
    assert_eq!(error.code(), "RNL-MAPPING-INCOMPATIBLE");
    assert_eq!(error.path(), "/count");
    assert!(!error.to_string().contains("secret-value"));
}

#[test]
fn typing_a_nullable_scalar_union_is_a_new_mapping_policy() {
    // History written when `[null, T]` was JSON text must not be appended to: the policy
    // is part of every output schema identity.
    assert!(MAPPING_POLICY.starts_with("runnel-output-mapping-v9:"));
    assert!(MAPPING_POLICY.contains(";nullable-scalar-unions-typed;"));
}

#[test]
fn date_and_time_formats_are_retained_for_typed_destination_writers() {
    let schema = json!({
        "type":"object",
        "properties":{
            "day":{"type":"string","format":"date"},
            "clock":{"type":"string","format":"time"},
            "created_at":{"type":"string","format":"date-time"}
        }
    });
    let mapper = Mapper::compile(&schema, "parquet").unwrap();
    let format_properties = mapper.format_schema()["properties"].as_object().unwrap();
    assert_eq!(format_properties["day"]["format"], "date");
    assert_eq!(format_properties["clock"]["format"], "time");
    assert_eq!(format_properties["created_at"]["format"], "date-time");
    let record = json!({
        "day":"2026-09-29",
        "clock":"12:30:00+02:00",
        "created_at":"2026-09-29T10:00:00+02:00"
    });
    assert_eq!(
        mapper.map_record(0, 0, &record).unwrap()["created_at"],
        record["created_at"]
    );
}

#[test]
fn output_schema_constraints_and_json_pointer_paths_are_preserved() {
    let mapper = Mapper::compile(
        &json!({
            "type":"object",
            "required":["a/b"],
            "properties":{"a/b":{"type":"integer"}},
            "minProperties":3
        }),
        "parquet",
    )
    .unwrap();
    let required = mapper.map_record(0, 0, &json!({})).unwrap_err();
    assert_eq!(required.path(), "/a~1b");
    let incompatible = mapper.map_record(0, 1, &json!({"a/b":1})).unwrap_err();
    assert_eq!(incompatible.code(), "RNL-MAPPING-INCOMPATIBLE");
    assert_eq!(incompatible.path(), "/");
}

#[test]
fn local_refs_keep_root_context_and_resolve_format_types() {
    let schema = json!({
        "type":"object",
        "$defs":{"non_negative_integer":{"type":"integer","minimum":0}},
        "properties":{"id":{"$ref":"#/$defs/non_negative_integer"}}
    });
    let mapper = Mapper::compile(&schema, "parquet").unwrap();
    assert_eq!(
        mapper.format_schema()["properties"]["id"]["type"],
        "integer"
    );
    assert_eq!(mapper.map_record(0, 0, &json!({"id":1})).unwrap()["id"], 1);
    let error = mapper.map_record(0, 1, &json!({"id":-1})).unwrap_err();
    assert_eq!(error.code(), "RNL-MAPPING-INCOMPATIBLE");
    assert_eq!(error.path(), "/id");
}

#[test]
fn primary_key_schema_paths_resolve_nested_local_refs_and_nullable_branches() {
    let schema = json!({
        "type":"object",
        "$defs":{"tenant":{"type":"object","properties":{"id":{"type":"string"}}}},
        "properties":{
            "tenant":{"$ref":"#/$defs/tenant"},
            "metadata":{"anyOf":[
                {"type":"null"},
                {"type":"object","properties":{"code":{"type":"string"}}}
            ]}
        }
    });
    assert!(primary_key_paths_exist(
        &schema,
        &[
            vec!["tenant".into(), "id".into()],
            vec!["metadata".into(), "code".into()]
        ]
    ));
    assert!(!primary_key_paths_exist(
        &schema,
        &[vec!["tenant".into(), "missing".into()]]
    ));
    assert!(!primary_key_paths_exist(
        &schema,
        &[vec!["metadata".into(), "missing".into()]]
    ));
    assert!(!primary_key_paths_exist(&schema, &[vec!["outside".into()]]));
}

#[test]
fn empty_primary_key_forms_mean_no_declared_key() {
    for empty in [json!(""), json!([])] {
        assert_eq!(
            parse_primary_key(&empty).unwrap(),
            Vec::<Vec<String>>::new()
        );
    }
    for invalid in [json!([""]), json!([[]]), json!([[""]]), json!(["id", "id"])] {
        assert_eq!(
            parse_primary_key(&invalid).unwrap_err().code(),
            "RNL-PRIMARY-KEY-INVALID"
        );
    }
}

#[test]
fn mapping_failures_are_safe_and_located() {
    let mapper = Mapper::compile(
        &json!({
            "type": "object",
            "required": ["id"],
            "properties": {"id": {"type": "integer"}}
        }),
        "parquet",
    )
    .unwrap();
    for (record, code, path) in [
        (
            json!({"extra": "secret-canary"}),
            "RNL-MAPPING-REQUIRED",
            "/id",
        ),
        (
            json!({"id": "secret-canary"}),
            "RNL-MAPPING-INCOMPATIBLE",
            "/id",
        ),
        (
            json!({"id": 1, "_runnel_data_json": "secret-canary"}),
            "RNL-MAPPING-PAYLOAD-COLLISION",
            "/_runnel_data_json",
        ),
    ] {
        let error = mapper.map_record(2, 4, &record).unwrap_err();
        assert_eq!(error.code(), code);
        assert_eq!(error.path(), path);
        assert_eq!(error.stream_index(), 2);
        assert_eq!(error.record_index(), 4);
        assert!(!error.to_string().contains("secret-canary"));
        // A run records the refusal under its own code, never the generic one.
        assert_eq!(error.run_code(), Some(code));
        assert!(is_run_code(code));
    }
    let slash_field = Mapper::compile(
        &json!({
            "type":"object",
            "properties":{"a/b":{"type":"integer"}}
        }),
        "parquet",
    )
    .unwrap();
    let error = slash_field
        .map_record(2, 5, &json!({"a/b":"bad"}))
        .unwrap_err();
    assert_eq!(error.path(), "/a~1b");
}

#[test]
fn append_requires_byte_identical_schema_and_format_identities() {
    let schema = json!({"type":"object","properties":{"id":{"type":"integer"}}});
    let avro = Mapper::compile(&schema, "avro").unwrap();
    let same = Mapper::compile(&schema, "avro").unwrap();
    let parquet = Mapper::compile(&schema, "parquet").unwrap();
    let changed = Mapper::compile(
        &json!({"type":"object","properties":{"id":{"type":"string"}}}),
        "avro",
    )
    .unwrap();
    assert!(avro.append_compatible_with(&same.identity()));
    assert!(!avro.append_compatible_with(&parquet.identity()));
    assert!(!avro.append_compatible_with(&changed.identity()));
}

#[test]
fn metadata_columns_change_the_output_schema_and_append_identity() {
    let schema = json!({
        "type":"object",
        "properties":{"id":{"type":"integer"}},
        "required":["id"]
    });
    let plain = Mapper::compile(&schema, "parquet").unwrap();
    let runnel = Mapper::compile_with_metadata(&schema, "parquet").unwrap();

    let runnel_properties = runnel.format_schema()["properties"].as_object().unwrap();
    assert!(runnel_properties.contains_key("_runnel_raw_id"));
    assert!(runnel_properties.contains_key("_runnel_generation_id"));
    assert_eq!(runnel_properties["_runnel_generation_id"]["nullable"], true);
    assert!(runnel_properties.contains_key("_runnel_extracted_at"));
    assert_eq!(
        runnel_properties["_runnel_extracted_at"]["format"],
        "date-time"
    );
    assert!(runnel_properties.contains_key("_runnel_metadata_json"));
    assert_ne!(plain.identity(), runnel.identity());

    let at = chrono::DateTime::parse_from_rfc3339("2026-09-29T10:00:00Z")
        .unwrap()
        .with_timezone(&chrono::Utc);
    let mapped = runnel
        .map_record_with_metadata(0, 3, &json!({"id":1,"extra":true}), at, &[])
        .unwrap();
    assert_eq!(mapped["_runnel_generation_id"], Value::Null);
    assert_eq!(mapped["_runnel_extracted_at"], "2026-09-29T10:00:00+00:00");
    assert!(
        mapped["_runnel_raw_id"]
            .as_str()
            .unwrap()
            .parse::<uuid::Uuid>()
            .is_ok()
    );
    assert_eq!(
        mapped["_runnel_metadata_json"],
        r#"{"field_changes":[],"origin_type":"run","run_id":null}"#
    );

    let missing = runnel.map_record(0, 0, &json!({"id":1})).unwrap_err();
    assert_eq!(missing.code(), "RNL-MAPPING-INCOMPATIBLE");
    let generated = [
        ("_runnel_raw_id", json!("record-1")),
        ("_runnel_generation_id", json!(1)),
        ("_runnel_extracted_at", json!("2026-09-29T10:00:00Z")),
        ("_runnel_loaded_at", json!("2026-09-29T10:00:00Z")),
        ("_runnel_metadata_json", json!("{}")),
    ]
    .into_iter()
    .map(|(name, value)| (name.to_owned(), value))
    .collect();
    let mapped = runnel
        .map_record_with_generated(0, 0, &json!({"id":1}), generated)
        .unwrap();
    assert_eq!(mapped["_runnel_raw_id"], "record-1");
}

#[test]
fn metadata_column_names_cannot_collide_with_source_properties() {
    let schema = json!({
        "type":"object",
        "properties":{"_runnel_raw_id":{"type":"string"}}
    });
    let result = Mapper::compile_with_metadata(&schema, "avro");
    let error = match result {
        Ok(_) => panic!("metadata collision must be rejected"),
        Err(error) => error,
    };
    assert_eq!(error.code(), "RNL-DESTINATION-METADATA-COLLISION");
}

#[test]
fn a_declared_column_name_must_be_an_avro_name_in_avro_only() {
    for name in ["Content-Type", "@odata.type", "1st", "with space"] {
        let schema = json!({
            "type":"object",
            "properties":{ name: {"type":"string"} }
        });
        let error = match Mapper::compile_with_metadata(&schema, "avro") {
            Ok(_) => panic!("{name:?} is not an Avro name and avro must refuse it"),
            Err(error) => error,
        };
        assert_eq!(
            error.code(),
            "RNL-DESTINATION-MAPPING-UNSUPPORTED",
            "{name:?}"
        );
        for format in ["parquet", "csv", "orc"] {
            assert!(
                Mapper::compile_with_metadata(&schema, format).is_ok(),
                "{name:?} is a column of {format}"
            );
        }
    }
    let schema = json!({
        "type":"object",
        "properties":{"_a1":{"type":"string"}, "Camel_Case9":{"type":"integer"}}
    });
    assert!(Mapper::compile_with_metadata(&schema, "avro").is_ok());
}

#[test]
fn a_value_an_optional_column_cannot_hold_is_nulled_and_recorded_in_the_meta() {
    let schema = json!({
        "type": "object",
        "required": ["id"],
        "properties": {
            "id": {"type": "integer"},
            "amount": {"type": "number"},
            "updated": {"type": "integer"},
            "status": {"type": "string", "enum": ["open", "closed"]},
            "tags": {"type": "array", "items": {"type": "string"}}
        }
    });
    let mapper = Mapper::compile_with_metadata(&schema, "avro").unwrap();
    let at = chrono::Utc::now();
    let mapped = mapper
        .map_record_with_metadata(
            0,
            0,
            &json!({"id": 1, "amount": "n/a"}),
            at,
            &["id", "updated"],
        )
        .unwrap();
    assert_eq!(mapped["id"], 1);
    assert!(mapped.get("amount").is_none());
    let meta: Value =
        serde_json::from_str(mapped["_runnel_metadata_json"].as_str().unwrap()).unwrap();
    assert_eq!(
        meta,
        json!({"field_changes": [
            {"change_type": "nulled", "field_name": "amount", "reason_type": "type_mismatch"}
        ], "origin_type": "run", "run_id": null})
    );
    // A clean record keeps an empty change list.
    let clean = mapper
        .map_record_with_metadata(0, 1, &json!({"id": 2, "amount": 1.5}), at, &["id"])
        .unwrap();
    assert_eq!(
        clean["_runnel_metadata_json"],
        "{\"field_changes\":[],\"origin_type\":\"run\",\"run_id\":null}"
    );
    // A required column, a key column (the cursor), a constraint (enum) and a nested value
    // are not type mismatches of a whole optional column: the record fails as before.
    for (record, path) in [
        (json!({"id": "x"}), "/id"),
        (json!({"id": 3, "updated": "soon"}), "/updated"),
        (json!({"id": 3, "status": "pending"}), "/status"),
        (json!({"id": 3, "tags": ["a", 2]}), "/tags/1"),
    ] {
        let error = mapper
            .map_record_with_metadata(0, 2, &record, at, &["id", "updated"])
            .unwrap_err();
        assert_eq!(error.code(), "RNL-MAPPING-INCOMPATIBLE");
        assert_eq!(error.path(), path);
    }
    // Without a meta column the change could not be recorded: the record fails.
    let plain = Mapper::compile(&schema, "avro").unwrap();
    let error = plain
        .map_record(0, 3, &json!({"id": 3, "amount": "n/a"}))
        .unwrap_err();
    assert_eq!(error.code(), "RNL-MAPPING-INCOMPATIBLE");
}

#[test]
fn the_counted_mapping_names_the_fields_it_wrote_as_null_and_never_a_value() {
    let schema = json!({
        "type": "object",
        "required": ["id"],
        "properties": {
            "id": {"type": "integer"},
            "amount": {"type": "number"},
            "note": {"type": "integer"}
        }
    });
    let mapper = Mapper::compile_with_metadata(&schema, "avro").unwrap();
    let at = chrono::Utc::now();
    let (mapped, nulled) = mapper
        .map_record_with_metadata_counted(
            0,
            0,
            &json!({"id": 1, "amount": "12.50", "note": "x"}),
            at,
            &["id"],
        )
        .unwrap();
    assert_eq!(nulled, ["amount".to_owned(), "note".to_owned()]);
    assert!(mapped.get("amount").is_none() && mapped.get("note").is_none());
    // The plain mapping of the same record is the same row: counting changes nothing else.
    let plain = mapper
        .map_record_with_metadata(
            0,
            0,
            &json!({"id": 1, "amount": "12.50", "note": "x"}),
            at,
            &["id"],
        )
        .unwrap();
    assert_eq!(plain, mapped);
    // A clean record reports nothing nulled; a key column is never nulled, so its record fails.
    let (_, clean) = mapper
        .map_record_with_metadata_counted(0, 1, &json!({"id": 2, "amount": 1.5}), at, &["id"])
        .unwrap();
    assert!(clean.is_empty());
    let error = mapper
        .map_record_with_metadata_counted(0, 2, &json!({"id": 3, "note": "x"}), at, &["id", "note"])
        .unwrap_err();
    assert_eq!(error.code(), "RNL-MAPPING-INCOMPATIBLE");
}

#[test]
fn a_content_identity_mapper_gives_a_row_one_raw_id_in_every_run_and_position() {
    let mut mapper = Mapper::compile_with_metadata(
        &json!({"type":"object","properties":{"id":{"type":"integer"},"name":{"type":"string"}}}),
        "parquet",
    )
    .unwrap();
    let context = |run: &str| RecordContext {
        pipeline_id: "pipeline".into(),
        stream_key: "items".into(),
        record_offset: 0,
        generation_id: 1,
        run_id: run.into(),
        attempt_id: "attempt".into(),
        extracted_at: chrono::Utc::now(),
        loaded_at: chrono::Utc::now(),
    };
    let raw_id = |mapper: &Mapper, run: &str, position: usize, record: Value| {
        mapper
            .map_record_with_context(0, position, &record, &context(run), &[])
            .unwrap()["_runnel_raw_id"]
            .clone()
    };
    let row = json!({"id": 1, "name": "a"});
    // By default the raw ID follows the run and the position.
    assert_ne!(
        raw_id(&mapper, "run-1", 0, row.clone()),
        raw_id(&mapper, "run-2", 0, row.clone())
    );
    let identity = mapper.identity();
    mapper.set_content_identity();
    assert_eq!(
        mapper.identity(),
        identity,
        "the schema identity does not change"
    );
    assert_eq!(
        raw_id(&mapper, "run-1", 0, row.clone()),
        raw_id(&mapper, "run-2", 7, row.clone())
    );
    assert_ne!(
        raw_id(&mapper, "run-1", 0, row),
        raw_id(&mapper, "run-1", 0, json!({"id": 1, "name": "b"}))
    );
}

#[test]
fn a_nulled_value_is_added_to_the_field_changes_the_meta_already_lists() {
    let mapper = Mapper::compile_with_metadata(
        &json!({"type":"object","properties":{"amount":{"type":"number"}}}),
        "avro",
    )
    .unwrap();
    let mut mapped = json!({
        "amount": "n/a",
        "_runnel_metadata_json": "{\"field_changes\":[{\"change_type\":\"nulled\",\"field_name\":\"x\",\"reason_type\":\"type_mismatch\"}]}"
    });
    mapper.null_mistyped_values(&mut mapped, &[]);
    let meta: Value =
        serde_json::from_str(mapped["_runnel_metadata_json"].as_str().unwrap()).unwrap();
    assert_eq!(meta["field_changes"].as_array().unwrap().len(), 2);
    assert_eq!(meta["field_changes"][1]["field_name"], "amount");
}

#[test]
fn only_the_mapping_codes_are_recorded_as_a_run_outcome() {
    let error = MappingError::new("RNL-PARTITION-DATE-INVALID", 0, 0, "/at");
    assert_eq!(error.run_code(), None);
    let error = MappingError::new("RNL-DEDUP-PRIMARY-KEY-MISSING", 0, 0, "/id");
    assert_eq!(error.run_code(), None);
    assert_eq!(RUN_CODES.len(), 7);
    assert!(
        RUN_CODES
            .iter()
            .all(|code| code.starts_with("RNL-MAPPING-"))
    );
}

#[test]
fn undeclared_fields_are_the_top_level_names_no_column_holds() {
    let mapper = Mapper::compile(
        &json!({"type":"object","properties":{"id":{"type":"integer"},"name":{"type":"string"}}}),
        "parquet",
    )
    .unwrap();
    let record = json!({"id": 1, "name": "a", "region": "eu", "nested": {"id": 2}});
    let mut undeclared = mapper.undeclared_fields(&record).collect::<Vec<_>>();
    undeclared.sort_unstable();
    assert_eq!(undeclared, ["nested", "region"]);
    assert_eq!(mapper.undeclared_fields(&json!({"id": 1})).count(), 0);
    assert_eq!(mapper.undeclared_fields(&json!([1, 2])).count(), 0);
}

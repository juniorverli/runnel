use super::*;

#[test]
fn page_and_offset_header_tokens_fetch_two_complete_pages() {
    for (kind, first) in [("PageIncrement", "1"), ("OffsetIncrement", "0")] {
        let (mut source, pipeline) = documents();
        let mut pagination = paginator(kind);
        pagination["page_token_option"] =
            json!({"type":"RequestOption","inject_into":"header","field_name":"X-Page"});
        source["streams"][0]["retriever"]["paginator"] = pagination;
        let plan = compile(&source, &pipeline).unwrap();
        let mut http = Http::new(vec![
            (200, json!({"items":[{"id":1},{"id":2}]})),
            (200, json!({"items":[{"id":3}]})),
        ]);
        let (result, sink) = run(&plan, &mut http, Mode::Extract, &Limits::default());
        let report = result.unwrap().report;
        assert_eq!((report.requests, report.pages, report.records), (2, 2, 3));
        assert_eq!(
            sink.pages
                .iter()
                .map(|(_, rows)| rows.len())
                .collect::<Vec<_>>(),
            [2, 1]
        );
        assert_eq!(http.requests[0].headers["x-page"], first);
        assert_eq!(http.requests[1].headers["x-page"], "2");
        assert!(
            http.requests
                .iter()
                .all(|request| !request.url.contains("page="))
        );
    }
}

#[test]
fn increment_header_tokens_refuse_case_insensitive_collisions_before_http() {
    for kind in ["PageIncrement", "OffsetIncrement"] {
        for other in ["static", "auth", "size"] {
            let (mut source, mut pipeline) = documents();
            let mut pagination = paginator(kind);
            pagination["page_token_option"] =
                json!({"type":"RequestOption","inject_into":"header","field_name":"X-Page"});
            let requester = &mut source["streams"][0]["retriever"]["requester"];
            match other {
                "static" => requester["request_headers"] = json!({"x-PAGE":"value"}),
                "auth" => {
                    pipeline["secrets"] =
                        json!({"api_key":"projects/test/secrets/key/versions/latest"});
                    requester["authenticator"] = json!({"type":"ApiKeyAuthenticator","api_token":"{{ config['api_key'] }}","inject_into":{"type":"RequestOption","inject_into":"header","field_name":"x-PAGE"}})
                }
                _ => {
                    pagination["page_size_option"] =
                        json!({"type":"RequestOption","inject_into":"header","field_name":"x-PAGE"})
                }
            }
            source["streams"][0]["retriever"]["paginator"] = pagination;
            assert!(
                matches!(compile(&source, &pipeline), Err(ExecutionError::Collision)),
                "{kind}: {other}"
            );
        }
    }
}

#[test]
fn source_schema_counts_observe_normalized_rows_without_dropping_mismatches() {
    let (mut source, pipeline) = documents();
    source["streams"][0]["retriever"]["record_selector"]["schema_normalization"] = json!("Default");
    let plan = compile(&source, &pipeline).unwrap();
    let mut http = Http::new(vec![(200, json!({"items":[{"id":"7"},{"id":"wrong"}]}))]);
    let (result, sink) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    let report = result.unwrap().report;
    assert_eq!(
        report.source_schema_observations[&0],
        SourceSchemaObservation {
            examined: 2,
            matching: 1,
            mismatching: 1
        }
    );
    assert_eq!(report.schemas_validated, 1);
    assert_eq!(sink.pages[0].1, [json!({"id":7}), json!({"id":"wrong"})]);
}

#[test]
fn streams_without_usable_validators_are_unobserved() {
    for schema in [None, Some(json!({"type":"invalid-type"}))] {
        let (mut source, pipeline) = documents();
        match schema {
            None => {
                source["streams"][0]
                    .as_object_mut()
                    .unwrap()
                    .remove("schema_loader");
            }
            Some(schema) => source["streams"][0]["schema_loader"]["schema"] = schema,
        }
        let plan = compile(&source, &pipeline).unwrap();
        let mut http = Http::new(vec![(200, json!({"items":[{"id":"wrong"}]}))]);
        let (result, sink) = run(&plan, &mut http, Mode::Extract, &Limits::default());
        let report = result.unwrap().report;
        assert_eq!(report.records, 1);
        assert!(report.source_schema_observations.is_empty());
        assert_eq!(report.schemas_validated, 0);
        assert_eq!(sink.pages[0].1.len(), 1);
    }
}

fn run_with_metadata_mapper(rows: Value) -> (ExecutionPlan, ExecutionOutcome) {
    let (source, pipeline) = documents();
    let schema = json!({
        "type": "object",
        "required": ["id"],
        "properties": {"id": {"type": "integer"}, "amount": {"type": "number"}}
    });
    let mapper = crate::mapping::Mapper::compile_with_metadata(&schema, "avro").unwrap();
    let plan = compile_with_mapper(&source, &pipeline, Some(mapper), None).unwrap();
    let mut http = Http::new(vec![(200, json!({"items": rows}))]);
    let (result, _sink) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    (plan, result.unwrap())
}

#[test]
fn values_the_mapper_writes_as_null_are_counted_by_field_in_the_report_and_the_plan() {
    let (plan, outcome) = run_with_metadata_mapper(json!([
        {"id": 1, "amount": "12.50"},
        {"id": 2, "amount": 3},
        {"id": 3, "amount": "n/a"}
    ]));
    let nulled = &outcome.report.nulled_values[&0];
    assert_eq!(nulled.rows, 2);
    assert_eq!(
        nulled.by_field,
        BTreeMap::from([("amount".to_owned(), 2_usize)])
    );
    let validation = &outcome.report.schema_validations()[&0];
    assert_eq!(validation.examined, 3);
    assert_eq!(validation.rows_with_nulled_values, 2);
    assert_eq!(validation.nulled_values(), 2);
    assert!(validation.found_problems());
    // The plan keeps the numbers of its latest run for the run's result, event and metrics.
    assert_eq!(plan.schema_validation().last()[&0], *validation);
    assert_eq!(plan.schema_validations_by_stream().len(), 1);
}

#[test]
fn a_clean_run_counts_no_nulled_value_and_a_new_run_forgets_the_last_one() {
    let (plan, outcome) = run_with_metadata_mapper(json!([{"id": 1, "amount": 1.5}]));
    assert!(outcome.report.nulled_values.is_empty());
    let validation = &plan.schema_validation().last()[&0];
    assert_eq!((validation.examined, validation.matching), (1, 1));
    assert!(!validation.found_problems());
    let mut http = Http::new(vec![(200, json!({"items": [{"id": 2, "amount": "x"}]}))]);
    let (result, _sink) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    result.unwrap();
    let validation = &plan.schema_validation().last()[&0];
    assert_eq!(
        (validation.examined, validation.rows_with_nulled_values),
        (1, 1),
        "the second run's numbers replace the first run's, they do not add to them"
    );
}

/// A run of a stream whose records carry a field the mapper has no column for.
fn undeclared_run(
    policy: crate::schema_drift::UndeclaredPolicy,
) -> (
    Result<ExecutionOutcome>,
    Vec<crate::schema_drift::DriftDiagnostic>,
) {
    use crate::schema_drift::{DriftPolicies, DriftPolicy};
    let (mut source, pipeline) = documents();
    source["streams"][0]
        .as_object_mut()
        .unwrap()
        .remove("schema_loader");
    let mapper = crate::mapping::Mapper::compile(
        &json!({"type":"object","properties":{"id":{"type":"integer"}}}),
        "avro",
    )
    .unwrap();
    let mut plan = compile_with_mapper(&source, &pipeline, Some(mapper), None).unwrap();
    plan.set_schema_drift(DriftPolicies {
        pipeline: DriftPolicy {
            undeclared: policy,
            ..DriftPolicy::default()
        },
        ..DriftPolicies::default()
    });
    let mut http = Http::new(vec![(
        200,
        json!({"items":[{"id":1,"region":"secret-canary"},{"id":2}]}),
    )]);
    let _ = crate::schema_drift::take_undeclared();
    let _ = crate::schema_drift::take_refused();
    let (result, _) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    (result, crate::schema_drift::take_undeclared())
}

#[test]
fn undeclared_fields_are_reported_by_name_under_warn_and_the_run_goes_on() {
    use crate::schema_drift::UndeclaredPolicy;
    let (result, noted) = undeclared_run(UndeclaredPolicy::Warn);
    assert_eq!(result.unwrap().report.records, 2);
    assert_eq!(noted.len(), 1);
    assert_eq!(noted[0].code, "RNL-SCHEMA-DRIFT-UNDECLARED");
    assert_eq!(noted[0].outcome, "reported");
    assert_eq!(noted[0].field, "region");
    assert!(!noted[0].message.contains("secret-canary"));
    let (result, noted) = undeclared_run(UndeclaredPolicy::Ignore);
    assert!(result.is_ok());
    assert!(noted.is_empty());
}

#[test]
fn undeclared_fields_end_the_run_under_refuse_naming_the_record_and_field_never_the_value() {
    let (result, noted) = undeclared_run(crate::schema_drift::UndeclaredPolicy::Refuse);
    let error = match result {
        Err(error) => error,
        Ok(_) => panic!("the unit must not be committed"),
    };
    assert!(matches!(
        error,
        ExecutionError::Mapping(ref mapping)
            if mapping.code() == "RNL-SCHEMA-DRIFT-UNDECLARED"
                && mapping.record_index() == 0
                && mapping.path() == "/region"
    ));
    assert_eq!(error.code(), "RNL-SCHEMA-DRIFT-UNDECLARED");
    assert!(!error.to_string().contains("secret-canary"));
    assert_eq!(noted.len(), 1);
    assert_eq!(noted[0].outcome, "refused");
}

#[test]
fn the_raw_payload_keeps_the_record_as_the_source_sent_it_after_normalization() {
    let (mut source, pipeline) = documents();
    source["streams"][0]["retriever"]["record_selector"]["schema_normalization"] = json!("Default");
    let mapper = crate::mapping::Mapper::compile_with_metadata(
        &json!({"type":"object","properties":{"id":{"type":"integer"}}}),
        "avro",
    )
    .unwrap();
    let plan = compile_with_mapper(&source, &pipeline, Some(mapper), None).unwrap();
    let mut http = Http::new(vec![(
        200,
        json!({"items":[{"id":"007","extra":"x"},{"id":8,"extra":"y"}]}),
    )]);
    let _ = crate::schema_drift::take_coerced();
    let (result, sink) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    let report = result.unwrap().report;
    let rows = &sink.pages[0].1;
    // The typed column holds the converted value; the payload holds the text as sent.
    assert_eq!(rows[0]["id"], json!(7));
    assert_eq!(rows[0]["_runnel_data_json"], r#"{"extra":"x","id":"007"}"#);
    // A record nothing converted keeps its own payload, and no record carries the carrier field.
    assert_eq!(rows[1]["_runnel_data_json"], r#"{"extra":"y","id":8}"#);
    assert!(rows.iter().all(|row| row.get("__runnel_as_sent").is_none()));
    // The conversion is counted, per stream, and noted for the event.
    assert_eq!(report.coerced_values[&0], 1);
    let coerced = crate::schema_drift::take_coerced();
    assert_eq!(coerced.len(), 1);
    assert_eq!(coerced[0].1, 1);
}

#[test]
fn text_becomes_a_number_only_when_a_binary64_holds_it_exactly() {
    let schema = json!({"type":"object","properties":{"amount":{"type":"number"}}});
    for (text, converted) in [
        ("12.50", true),
        ("0.1", true),
        ("1e3", true),
        ("-0.5", true),
        ("0.1234567890123456789", false),
        ("123456789012345678", false),
        ("inf", false),
        ("1e-400", false),
        ("abc", false),
    ] {
        let mut record = json!({"amount": text});
        let count = crate::execution::transform::normalize_record(&mut record, &schema);
        assert_eq!(count, usize::from(converted), "{text}");
        assert_eq!(record["amount"].is_number(), converted, "{text}");
        if !converted {
            assert_eq!(record["amount"], json!(text), "stays as the source sent it");
        }
    }
}

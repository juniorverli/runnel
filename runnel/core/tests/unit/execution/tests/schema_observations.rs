use super::*;

#[test]
fn page_and_offset_header_tokens_fetch_two_complete_pages() {
    for (kind, first) in [("PageIncrement", "1"), ("OffsetIncrement", "0")] {
        let (mut source, connection) = documents();
        let mut pagination = paginator(kind);
        pagination["page_token_option"] =
            json!({"type":"RequestOption","inject_into":"header","field_name":"X-Page"});
        source["streams"][0]["retriever"]["paginator"] = pagination;
        let plan = compile(&source, &connection).unwrap();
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
            let (mut source, mut connection) = documents();
            let mut pagination = paginator(kind);
            pagination["page_token_option"] =
                json!({"type":"RequestOption","inject_into":"header","field_name":"X-Page"});
            let requester = &mut source["streams"][0]["retriever"]["requester"];
            match other {
                "static" => requester["request_headers"] = json!({"x-PAGE":"value"}),
                "auth" => {
                    connection["secrets"] =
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
                matches!(
                    compile(&source, &connection),
                    Err(ExecutionError::Collision)
                ),
                "{kind}: {other}"
            );
        }
    }
}

#[test]
fn source_schema_counts_observe_normalized_rows_without_dropping_mismatches() {
    let (mut source, connection) = documents();
    source["streams"][0]["retriever"]["record_selector"]["schema_normalization"] = json!("Default");
    let plan = compile(&source, &connection).unwrap();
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
        let (mut source, connection) = documents();
        match schema {
            None => {
                source["streams"][0]
                    .as_object_mut()
                    .unwrap()
                    .remove("schema_loader");
            }
            Some(schema) => source["streams"][0]["schema_loader"]["schema"] = schema,
        }
        let plan = compile(&source, &connection).unwrap();
        let mut http = Http::new(vec![(200, json!({"items":[{"id":"wrong"}]}))]);
        let (result, sink) = run(&plan, &mut http, Mode::Extract, &Limits::default());
        let report = result.unwrap().report;
        assert_eq!(report.records, 1);
        assert!(report.source_schema_observations.is_empty());
        assert_eq!(report.schemas_validated, 0);
        assert_eq!(sink.pages[0].1.len(), 1);
    }
}

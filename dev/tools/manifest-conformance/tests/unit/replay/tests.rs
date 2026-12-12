use super::*;
#[test]
fn independent_requests_records_and_state_replay() {
    let report = run();
    assert!(
        report.passed,
        "{}",
        serde_json::to_string_pretty(&report).unwrap()
    );
    assert_eq!(report.cases.len(), 7);
}

#[test]
#[ignore = "FINDING: the native manifest has no connect_timeout, read_timeout or tcp keepalive field, so the importer cannot carry these requester options and the replay cannot run them"]
fn requester_transport_options_are_captured_and_matched_as_metadata() {
    let mut suite: Suite = serde_json::from_slice(FIXTURE).unwrap();
    let case = &mut suite.cases[0];
    let requester = &mut case.source["streams"][0]["retriever"]["requester"];
    requester["connect_timeout_in_seconds"] = json!(1.5);
    requester["read_timeout_in_seconds"] = json!(3);
    requester["use_tcp_keepalive"] = json!(false);
    // These values are authored independently of the source and the actual request.
    for exchange in &mut case.runs[0].exchanges {
        exchange.request.transport = ExpectedTransport {
            connect_timeout: Some(Duration::from_millis(1500)),
            read_timeout: Some(Duration::from_secs(3)),
            tcp_keepalive: Some(false),
        };
    }
    let mut evidence = Vec::new();
    run_case(case, &mut evidence).expect("literal requester options reach the replay");
    assert_eq!(evidence[0].requests, case.runs[0].exchanges.len());
    // The digest includes non-default observed options; changing only the expected metadata
    // must fail even when the method, URL, headers, body and response are otherwise identical.
    let expected_requests = case.runs[0]
        .exchanges
        .iter()
        .map(|exchange| {
            let mut request = exchange.request.clone();
            request.query.sort();
            request.headers = normalized_headers(&request.headers).unwrap();
            request
        })
        .collect::<Vec<_>>();
    assert_eq!(evidence[0].requests_sha256, digest(&expected_requests));
    case.runs[0].exchanges[0].request.transport.tcp_keepalive = Some(true);
    let mut wrong_evidence = Vec::new();
    let failure = run_case(case, &mut wrong_evidence).unwrap_err();
    assert!(failure.contains("transport options"), "{failure}");
    assert_ne!(wrong_evidence[0].requests, 0);

    // Old replay files omit transport metadata; their serialized request and evidence digest
    // remain unchanged, and omission means that all options were unspecified.
    let old: Suite = serde_json::from_slice(FIXTURE).unwrap();
    let request = &old.cases[0].runs[0].exchanges[0].request;
    assert!(request.transport.is_default());
    assert!(
        serde_json::to_value(request)
            .unwrap()
            .get("transport")
            .is_none()
    );
    #[derive(Serialize)]
    struct PreviousRequest<'a> {
        method: &'a str,
        path: &'a str,
        query: &'a Vec<[String; 2]>,
        headers: &'a BTreeMap<String, String>,
        body_json: &'a Option<Value>,
        body_form: &'a Option<Vec<[String; 2]>>,
    }
    let previous = PreviousRequest {
        method: &request.method,
        path: &request.path,
        query: &request.query,
        headers: &request.headers,
        body_json: &request.body_json,
        body_form: &request.body_form,
    };
    assert_eq!(
        serde_json::to_vec(request).unwrap(),
        serde_json::to_vec(&previous).unwrap()
    );
}
#[test]
fn matcher_rejects_missing_reordered_extra_and_wrong_query_body_calls() {
    let suite: Suite = serde_json::from_slice(FIXTURE).unwrap();
    for (case_index, kind) in [
        (0, "missing"),
        (0, "reorder"),
        (0, "extra"),
        (0, "query"),
        (1, "body"),
        (2, "state"),
        (2, "records"),
        (3, "checkpoint"),
        (4, "missing_header"),
        (4, "wrong_header"),
    ] {
        let mut suite: Suite = serde_json::from_slice(FIXTURE).unwrap();
        let case = &mut suite.cases[case_index];
        match kind {
            "missing" => {
                case.runs[0].exchanges.pop();
            }
            "extra" => {
                case.runs[0].exchanges.push(Exchange {
                    request: ExpectedRequest {
                        method: "GET".into(),
                        path: "/never".into(),
                        query: vec![],
                        headers: BTreeMap::new(),
                        body_json: None,
                        body_form: None,
                        transport: ExpectedTransport::default(),
                    },
                    response: json!({}),
                    status: None,
                });
            }
            "reorder" => case.runs[0].exchanges.swap(0, 1),
            "query" => case.runs[0].exchanges[0]
                .request
                .query
                .push(["unexpected".into(), "value".into()]),
            "body" => {
                case.runs[0].exchanges[0]
                    .request
                    .body_json
                    .as_mut()
                    .unwrap()["region"] = json!("wrong")
            }
            "state" => case.runs[0].state = Some(json!("2026-09-29")),
            "records" => {
                case.runs[0].records.reverse();
            }
            "checkpoint" => case.runs[0].checkpoints.push(json!("2026-09-02")),
            "missing_header" => {
                case.runs[0].exchanges[0].request.headers.remove("X-Tenant");
            }
            "wrong_header" => {
                case.runs[0].exchanges[0]
                    .request
                    .headers
                    .insert("X-Tenant".into(), "east".into());
            }
            _ => unreachable!(),
        }
        assert!(run_case(case, &mut Vec::new()).is_err(), "{kind}");
    }
    assert!(!suite.references.is_empty());
}

#[test]
fn query_and_form_order_are_normalized_without_losing_repeated_values() {
    let exchange = Exchange {
        request: ExpectedRequest {
            method: "POST".into(),
            path: "/search".into(),
            query: vec![["tag".into(), "a".into()], ["tag".into(), "b".into()]],
            body_json: None,
            body_form: Some(vec![
                ["region".into(), "west".into()],
                ["page".into(), "1".into()],
            ]),
            headers: BTreeMap::from([(
                "content-type".into(),
                "application/x-www-form-urlencoded".into(),
            )]),
            transport: ExpectedTransport::default(),
        },
        response: json!({"items": []}),
        status: None,
    };
    let request = HttpRequest {
        url: "https://api.example.invalid/search?tag=b&tag=a".into(),
        method: runnel_core::execution::HttpMethod::Post,
        headers: BTreeMap::from([(
            "Content-Type".into(),
            "application/x-www-form-urlencoded".into(),
        )]),
        body: Some(b"page=1&region=west".to_vec()),
        json_rpc_id: None,
        transport: Default::default(),
    };
    let mut replay = Replay {
        exchanges: std::slice::from_ref(&exchange),
        observed: Vec::new(),
        mismatch: None,
    };
    assert!(replay.send(&request, 1024, Duration::from_secs(1)).is_ok());
    let mut wrong = request;
    wrong.url = "https://api.example.invalid/search?tag=a".into();
    let mut replay = Replay {
        exchanges: std::slice::from_ref(&exchange),
        observed: Vec::new(),
        mismatch: None,
    };
    assert!(replay.send(&wrong, 1024, Duration::from_secs(1)).is_err());
}

#[test]
fn header_names_ignore_case_but_missing_wrong_extra_and_ambiguous_values_fail() {
    let suite: Suite = serde_json::from_slice(FIXTURE).unwrap();
    let exchange = &suite.cases[4].runs[0].exchanges[1];
    let valid = BTreeMap::from([
        ("X-STATIC".into(), "Keep-CASE".into()),
        ("x-tenant".into(), "East".into()),
        ("X-PAGE".into(), "East-2".into()),
    ]);
    let check = |headers, expected| {
        let request = HttpRequest {
            url: "https://api.example.invalid/items".into(),
            method: runnel_core::execution::HttpMethod::Get,
            headers,
            body: None,
            json_rpc_id: None,
            transport: Default::default(),
        };
        let mut replay = Replay {
            exchanges: std::slice::from_ref(exchange),
            observed: Vec::new(),
            mismatch: None,
        };
        assert_eq!(
            replay.send(&request, 1024, Duration::from_secs(1)).is_ok(),
            expected
        );
    };
    check(valid.clone(), true);
    let mut missing = valid.clone();
    missing.remove("x-tenant");
    check(missing, false);
    let mut wrong_value = valid.clone();
    wrong_value.insert("x-tenant".into(), "east".into());
    check(wrong_value, false);
    let mut extra = valid.clone();
    extra.insert("x-unexpected".into(), "value".into());
    check(extra, false);
    let mut duplicate_case = valid;
    duplicate_case.insert("X-Tenant".into(), "East".into());
    check(duplicate_case, false);
    // Mutating only expected-name casing must also keep the entire source replay valid.
    let mut suite: Suite = serde_json::from_slice(FIXTURE).unwrap();
    for exchange in &mut suite.cases[4].runs[0].exchanges {
        exchange.request.headers = std::mem::take(&mut exchange.request.headers)
            .into_iter()
            .map(|(name, value)| (name.to_ascii_uppercase(), value))
            .collect();
    }
    assert!(run_case(&suite.cases[4], &mut Vec::new()).is_ok());
}

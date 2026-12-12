//! A credentialed asynchronous download goes only to the configured download origin or one the
//! connection names; a signed URL download with no credential keeps going anywhere safe.
use super::*;

fn authenticated_download() -> (Value, Value) {
    let (mut source, mut connection) = async_documents();
    source["streams"][0]["retriever"]["download_requester"]["authenticator"] =
        json!({"type":"BearerAuthenticator","api_token":"{{ config['api_key'] }}"});
    connection["secrets"] = json!({"api_key":"projects/test/secrets/key/versions/7"});
    (source, connection)
}

fn header_credential() -> (Value, Value) {
    let (mut source, connection) = async_documents();
    source["streams"][0]["retriever"]["download_requester"]["request_headers"] =
        json!({"Authorization":"Bearer literal-secret"});
    (source, connection)
}

fn replies(target: &str) -> Vec<(u16, Vec<u8>)> {
    vec![
        (200, br#"{"id":"job-1"}"#.to_vec()),
        (
            200,
            format!(r#"{{"status":"DONE","download_url":"{target}"}}"#).into_bytes(),
        ),
        (200, br#"{"records":[{"id":9}]}"#.to_vec()),
    ]
}

fn run(
    plan: &ExecutionPlan,
    replies: Vec<(u16, Vec<u8>)>,
    control: &mut AsyncControl,
) -> (Result<ExecutionOutcome>, AsyncHttp, Sink) {
    let mut http = AsyncHttp::new(replies);
    let mut sink = Sink::default();
    let outcome = execute_async_fixture(
        plan,
        &mut http,
        &mut Time::default(),
        &mut sink,
        control,
        &Limits::default(),
    );
    (outcome, http, sink)
}

fn control(run_id: &str) -> AsyncControl {
    AsyncControl {
        run_id: run_id.into(),
        ..Default::default()
    }
}

#[test]
fn an_authenticated_download_to_an_unapproved_origin_sends_nothing() {
    // Both an authenticator and a direct credential header count as a credential.
    for (name, (mut source, connection)) in [
        ("authenticator", authenticated_download()),
        ("header", header_credential()),
    ] {
        // The configured download origin the manifest names.
        source["streams"][0]["retriever"]["download_requester"]["url"] =
            json!("https://downloads.example.invalid/{{ download_target }}");
        let plan = compile(&source, &connection).unwrap_or_else(|e| panic!("{name}: {e:?}"));
        for target in [
            "https://evil.example.net/job-1.json",
            // Another port and another scheme of the same host are other origins.
            "https://downloads.example.invalid:8443/job-1.json",
            "http://downloads.example.invalid/job-1.json",
            "https://downloads.example.invalid.evil.net/job-1.json",
        ] {
            let mut control = control(&format!("refused-{name}"));
            let (outcome, http, sink) = run(&plan, replies(target), &mut control);
            let error = outcome.err().unwrap_or_else(|| panic!("{name} {target}"));
            assert_eq!(
                error,
                ExecutionError::DownloadOriginRefused,
                "{name} {target}"
            );
            // Creation and polling only; no request to the target or anywhere else.
            assert_eq!(http.requests.len(), 2, "{name} {target}");
            assert!(
                http.requests
                    .iter()
                    .all(|(url, ..)| url.starts_with("https://api.example.invalid/"))
            );
            assert!(sink.pages.iter().all(|(_, rows)| rows.is_empty()));
            let rendered = format!("{error}");
            assert!(
                !rendered.contains("evil") && !rendered.contains("downloads"),
                "{rendered}"
            );
        }
    }
}

#[test]
fn an_authenticated_download_to_the_configured_origin_carries_its_credential() {
    let (mut source, connection) = authenticated_download();
    source["streams"][0]["retriever"]["download_requester"]["url"] =
        json!("https://downloads.example.invalid/{{ download_target }}");
    let plan = compile(&source, &connection).unwrap();
    let mut control = control("configured-origin");
    let (outcome, http, sink) = run(
        &plan,
        replies("https://downloads.example.invalid:443/a/job-1.json?part=2"),
        &mut control,
    );
    outcome.unwrap();
    let (url, _, headers, _) = http.requests.last().unwrap();
    assert_eq!(url, "https://downloads.example.invalid/a/job-1.json?part=2");
    assert_eq!(
        headers.get("authorization").map(String::as_str),
        Some("Bearer SECRET-canary")
    );
    assert_eq!(sink.pages[0].1, vec![json!({"id":9})]);
}

#[test]
fn a_connection_may_name_extra_origins_for_a_credentialed_download() {
    let (mut source, mut connection) = authenticated_download();
    // The manifest's download URL is the whole target: no origin of its own.
    source["streams"][0]["retriever"]["download_requester"]
        .as_object_mut()
        .unwrap()
        .remove("url");
    source["streams"][0]["retriever"]["download_requester"]["url_base"] =
        json!("{{ download_target }}");
    // Nothing trusted: it compiles, and every target is refused before any request.
    let plan = compile(&source, &connection).unwrap();
    let (outcome, http, _) = run(
        &plan,
        replies("https://files.example.invalid/job-1.json"),
        &mut control("no-origin"),
    );
    assert_eq!(outcome.err(), Some(ExecutionError::DownloadOriginRefused));
    assert_eq!(http.requests.len(), 2);
    connection["async_download_origins"] = json!(["https://files.example.invalid"]);
    let plan = compile(&source, &connection).unwrap();
    let mut control = control("extra-origin");
    let (outcome, http, _) = run(
        &plan,
        replies("https://files.example.invalid/job-1.json"),
        &mut control,
    );
    outcome.unwrap();
    assert_eq!(
        http.requests.last().map(|request| request.0.as_str()),
        Some("https://files.example.invalid/job-1.json")
    );
    let (outcome, http, _) = run(
        &plan,
        replies("https://files.example.invalid:8443/job-1.json"),
        &mut self::control("extra-origin-port"),
    );
    assert_eq!(outcome.err(), Some(ExecutionError::DownloadOriginRefused));
    assert_eq!(http.requests.len(), 2);
    // A bad entry is refused with the connection.
    for entry in [
        json!("http://files.example.invalid"),
        json!("https://a.example/x"),
        json!(7),
    ] {
        connection["async_download_origins"] = json!([entry]);
        assert!(compile(&source, &connection).is_err());
    }
}

#[test]
fn a_signed_download_without_credentials_may_cross_origins() {
    // The shared fixture: no authenticator, only a mode header, a download URL elsewhere.
    let (source, connection) = async_documents();
    let plan = compile(&source, &connection).unwrap();
    let (outcome, http, sink) = run(
        &plan,
        replies("https://signed.example.invalid:8443/job-1.json?sig=abc"),
        &mut control("signed"),
    );
    outcome.unwrap();
    let (url, _, headers, _) = http.requests.last().unwrap();
    assert_eq!(
        url,
        "https://signed.example.invalid:8443/job-1.json?sig=abc"
    );
    assert_eq!(
        headers.get("x-download-mode").map(String::as_str),
        Some("export-file")
    );
    assert!(!headers.keys().any(|name| name.contains("auth")));
    assert_eq!(sink.pages[0].1, vec![json!({"id":9})]);
}

#[test]
fn a_recovered_download_target_is_checked_again_before_any_request() {
    let (mut source, mut connection) = authenticated_download();
    source["streams"][0]["retriever"]["download_requester"]["url"] =
        json!("https://downloads.example.invalid/{{ download_target }}");
    connection["async_download_origins"] = json!(["https://files.example.invalid"]);
    let allowed = compile(&source, &connection).unwrap();
    // The first run stores the target, then the download fails (a non-retryable status).
    let mut control = control("recovered");
    let mut first = replies("https://files.example.invalid/job-1.json");
    first[2] = (400, br#"{}"#.to_vec());
    let (outcome, http, _) = run(&allowed, first, &mut control);
    assert!(outcome.is_err());
    assert_eq!(http.requests.len(), 3);
    let stored = SourceJobRecord::decode(&control.records.values().next().unwrap().1).unwrap();
    assert_eq!(stored.status, SourceJobStatus::Completed);
    assert!(stored.download_target.is_some());
    // The next run no longer trusts that origin: the stored target is refused before the request.
    connection["async_download_origins"] = json!([]);
    source["streams"][0]["retriever"]["download_requester"]["url"] =
        json!("https://downloads.example.invalid/{{ download_target }}");
    let narrowed = compile(&source, &connection).unwrap();
    let (outcome, http, _) = run(&narrowed, Vec::new(), &mut control);
    assert_eq!(outcome.err(), Some(ExecutionError::DownloadOriginRefused));
    assert!(http.requests.is_empty(), "{:?}", http.requests);
    // Restoring the origin resumes the same job without creating another.
    let (outcome, http, sink) = run(
        &allowed,
        vec![(200, br#"{"records":[{"id":9}]}"#.to_vec())],
        &mut control,
    );
    outcome.unwrap();
    assert_eq!(http.requests.len(), 1);
    assert_eq!(sink.pages[0].1, vec![json!({"id":9})]);
}

#[test]
fn a_separate_target_requester_answer_is_checked_the_same_way() {
    let (mut source, connection) = header_credential();
    source["streams"][0]["retriever"]["download_requester"]["url"] =
        json!("https://downloads.example.invalid/{{ download_target }}");
    source["streams"][0]["retriever"]["download_target_requester"] = json!({
        "type":"HttpRequester","url":"https://api.example.invalid/exports/target"
    });
    let plan = compile(&source, &connection).unwrap();
    let (outcome, http, _) = run(
        &plan,
        vec![
            (200, br#"{"id":"job-1"}"#.to_vec()),
            (200, br#"{"status":"DONE"}"#.to_vec()),
            (
                200,
                br#"{"download_url":"https://evil.example.net/job-1.json"}"#.to_vec(),
            ),
        ],
        &mut control("target-requester"),
    );
    assert_eq!(outcome.err(), Some(ExecutionError::DownloadOriginRefused));
    assert_eq!(http.requests.len(), 3);
    assert!(http.requests.iter().all(|(url, ..)| !url.contains("evil")));
}

#[test]
fn a_token_authenticated_download_never_sends_its_token_to_an_unapproved_origin() {
    let (mut source, mut connection) = async_documents();
    connection["secrets"] = json!({
        "client_id":"projects/test/secrets/key/versions/7",
        "client_secret":"projects/test/secrets/key/versions/7",
        "refresh_token":"projects/test/secrets/key/versions/7"
    });
    let download = &mut source["streams"][0]["retriever"]["download_requester"];
    download["url"] = json!("https://downloads.example.invalid/{{ download_target }}");
    download["authenticator"] = json!({
        "type":"OAuthAuthenticator","client_id":"{{ config['client_id'] }}",
        "client_secret":"{{ config['client_secret'] }}","refresh_token":"{{ config['refresh_token'] }}",
        "grant_type":"refresh_token","token_refresh_endpoint":"https://auth.example.invalid/token"
    });
    let plan = compile(&source, &connection).unwrap();
    let mut replies = vec![(
        200,
        br#"{"access_token":"TOKEN","expires_in":3600}"#.to_vec(),
    )];
    replies.extend(self::replies("https://evil.example.net/job-1.json"));
    let (outcome, http, _) = run(&plan, replies, &mut control("token"));
    assert_eq!(outcome.err(), Some(ExecutionError::DownloadOriginRefused));
    assert!(http.requests.iter().all(|(url, ..)| !url.contains("evil")));
    assert_eq!(
        http.requests
            .iter()
            .filter(|(_, _, headers, _)| headers.contains_key("authorization"))
            .count(),
        0
    );
}

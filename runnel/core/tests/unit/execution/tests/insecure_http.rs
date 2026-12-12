//! Plain `http://` is an explicit opt-in per host (`insecure_http_hosts`). These tests drive the
//! core through the scripted ports: a listed host is reached over HTTP, an unlisted one is
//! refused before any request exists, and a URL that only takes shape at request time (an
//! asynchronous download target, an OAuth endpoint) is checked when it is sent.
use super::*;

fn http_documents(url_base: &str, hosts: Option<Value>) -> (Value, Value) {
    let (mut source, mut connection) = documents();
    source["streams"][0]["retriever"]["requester"]["url_base"] = json!(url_base);
    if let Some(hosts) = hosts {
        connection["network"]["insecure_http_hosts"] = hosts;
    }
    (source, connection)
}

fn page() -> Vec<(u16, Value)> {
    vec![(200, json!({"items":[{"id":1}]}))]
}

#[test]
fn an_http_stream_url_is_refused_at_compile_without_the_list() {
    let (source, connection) = http_documents("http://assets.example.internal/api/v1/", None);
    assert_eq!(
        compile(&source, &connection).err(),
        Some(ExecutionError::InsecureHttpRefused)
    );
    // Another host in the list does not help, and neither does the port of a different entry.
    for hosts in [
        json!(["other.internal"]),
        json!(["assets.example.internal:8080"]),
    ] {
        let (source, connection) =
            http_documents("http://assets.example.internal/api/v1/", Some(hosts));
        assert_eq!(
            compile(&source, &connection).err(),
            Some(ExecutionError::InsecureHttpRefused)
        );
    }
}

#[test]
fn an_http_stream_url_for_a_listed_host_runs_through_the_scripted_port() {
    let (source, connection) = http_documents(
        "http://assets.example.internal:8080/api/v1/",
        Some(json!(["assets.example.internal:8080"])),
    );
    let plan = compile(&source, &connection).expect("a listed host compiles");
    assert_eq!(
        plan.insecure_http_hosts().entries(),
        ["assets.example.internal:8080"]
    );
    let mut http = Http::new(page());
    let (result, sink) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    result.expect("the run succeeds");
    assert_eq!(http.requests.len(), 1);
    assert_eq!(
        http.requests[0].url,
        "http://assets.example.internal:8080/api/v1/items"
    );
    assert_eq!(sink.pages[0].1, vec![json!({"id":1})]);
}

#[test]
fn the_credentials_of_the_authenticator_travel_to_a_listed_host_and_no_error_shows_them() {
    let authenticated = |hosts: Option<Value>| {
        let (mut source, mut connection) =
            http_documents("http://assets.example.internal/api/v1/", hosts);
        source["streams"][0]["retriever"]["requester"]["authenticator"] =
            json!({"type":"BearerAuthenticator","api_token":"{{ config['api_key'] }}"});
        connection["secrets"] = json!({"api_key":"projects/test/secrets/key/versions/7"});
        (source, connection)
    };
    let (source, connection) = authenticated(Some(json!(["assets.example.internal"])));
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(page());
    let (result, _) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    result.expect("the run succeeds");
    let bearer = http.requests[0]
        .headers
        .iter()
        .find(|(name, _)| name.eq_ignore_ascii_case("authorization"))
        .map(|(_, value)| value.as_str());
    assert_eq!(bearer, Some("Bearer SECRET-canary"));

    // Without the list nothing is sent, and the refusal names neither the secret nor the host.
    let (source, connection) = authenticated(None);
    let error = compile(&source, &connection).err().expect("refused");
    let text = format!("{error:?} {error}");
    assert!(
        !text.contains("SECRET-canary") && !text.contains("assets.example.internal"),
        "{text}"
    );
}

#[test]
fn a_download_target_that_changes_scheme_or_host_at_request_time_is_refused() {
    let replies = |target: &str| {
        vec![
            (200, br#"{"id":"job-1"}"#.to_vec()),
            (
                200,
                format!(r#"{{"status":"DONE","download_url":"{target}"}}"#).into_bytes(),
            ),
            (200, br#"{"records":[{"id":9}]}"#.to_vec()),
        ]
    };
    let run_with = |hosts: Option<Value>, target: &str| {
        let (source, mut connection) = async_documents();
        if let Some(hosts) = hosts {
            connection["network"]["insecure_http_hosts"] = hosts;
        }
        let plan = compile(&source, &connection).unwrap();
        let mut http = AsyncHttp::new(replies(target));
        let mut sink = Sink::default();
        let mut control = AsyncControl {
            run_id: "insecure-run".into(),
            ..Default::default()
        };
        let outcome = execute_async_fixture(
            &plan,
            &mut http,
            &mut Time::default(),
            &mut sink,
            &mut control,
            &Limits::default(),
        );
        (outcome, http, sink)
    };

    // The job's own requests are HTTPS. Its download target, chosen by the provider's answer,
    // is plain HTTP: refused before it is sent, so the run makes two requests and no more.
    for (hosts, target) in [
        (None, "http://files.example.invalid/job-1.json"),
        (
            Some(json!(["api.example.invalid"])),
            "http://files.example.invalid/job-1.json",
        ),
        (
            Some(json!(["files.example.invalid:8080"])),
            "http://files.example.invalid/job-1.json",
        ),
    ] {
        let (outcome, http, sink) = run_with(hosts.clone(), target);
        assert_eq!(
            outcome.err(),
            Some(ExecutionError::InsecureHttpRefused),
            "{hosts:?} {target}"
        );
        assert_eq!(http.requests.len(), 2, "{hosts:?} {target}");
        assert!(sink.pages.is_empty());
    }

    // A scheme that is neither HTTP nor HTTPS never reaches the transport either.
    let (outcome, http, _) = run_with(
        Some(json!(["files.example.invalid"])),
        "ftp://files.example.invalid/job-1.json",
    );
    assert_eq!(outcome.err(), Some(ExecutionError::Response));
    assert_eq!(http.requests.len(), 2);

    // The same target for a listed host is sent, and over HTTP.
    let (outcome, http, sink) = run_with(
        Some(json!(["files.example.invalid"])),
        "http://files.example.invalid/job-1.json",
    );
    outcome.expect("a listed host may be reached over HTTP");
    assert_eq!(
        http.requests[2].0,
        "http://files.example.invalid/job-1.json"
    );
    assert_eq!(sink.pages, vec![(0, vec![json!({"id":9})])]);

    // An HTTPS target never needs the list.
    let (outcome, http, _) = run_with(None, "https://files.example.invalid/job-1.json");
    outcome.expect("HTTPS stays the default");
    assert_eq!(
        http.requests[2].0,
        "https://files.example.invalid/job-1.json"
    );
}

#[test]
fn an_oauth_token_request_over_http_is_sent_only_to_a_listed_host() {
    let documents = |hosts: Option<Value>| {
        let (mut source, mut connection) = async_documents();
        let oauth = json!({
            "type":"OAuthAuthenticator",
            "client_id":"{{ config['client_id'] }}",
            "client_secret":"{{ config['client_secret'] }}",
            "refresh_token":"{{ config['refresh_token'] }}",
            "grant_type":"refresh_token",
            "token_refresh_endpoint":"http://auth.internal/token"
        });
        let retriever = &mut source["streams"][0]["retriever"];
        retriever["creation_requester"]["authenticator"] = oauth.clone();
        retriever["polling_requester"]["authenticator"] = oauth;
        connection["secrets"] = json!({
            "client_id":"projects/test/secrets/key/versions/7",
            "client_secret":"projects/test/secrets/key/versions/7",
            "refresh_token":"projects/test/secrets/key/versions/7"
        });
        if let Some(hosts) = hosts {
            connection["network"]["insecure_http_hosts"] = hosts;
        }
        (source, connection)
    };
    let execute = |hosts: Option<Value>| {
        let (source, connection) = documents(hosts);
        let plan = compile(&source, &connection).expect("compiles: the run checks the URL");
        let mut http = AsyncHttp::new(vec![
            (
                200,
                br#"{"access_token":"TOKEN-A","expires_in":3600}"#.to_vec(),
            ),
            (200, br#"{"id":"job-1"}"#.to_vec()),
            (
                200,
                br#"{"status":"DONE","download_url":"https://files.example.invalid/j.json"}"#
                    .to_vec(),
            ),
            (200, br#"{"records":[{"id":1}]}"#.to_vec()),
        ]);
        let mut control = AsyncControl {
            run_id: "oauth-run".into(),
            ..Default::default()
        };
        let outcome = execute_async_fixture(
            &plan,
            &mut http,
            &mut Time::default(),
            &mut Sink::default(),
            &mut control,
            &Limits::default(),
        );
        (outcome, http)
    };

    let (outcome, http) = execute(None);
    let error = outcome.err().expect("the token request is refused");
    assert_eq!(error, ExecutionError::InsecureHttpRefused);
    assert!(
        http.requests.is_empty(),
        "nothing is sent, no credential leaves"
    );
    let text = format!("{error:?} {error}");
    assert!(
        !text.contains("SECRET-canary") && !text.contains("auth.internal"),
        "{text}"
    );

    let (outcome, http) = execute(Some(json!(["auth.internal"])));
    outcome.expect("a listed token host is reached over HTTP");
    assert_eq!(http.requests[0].0, "http://auth.internal/token");
}

#[test]
fn a_cleanup_request_to_an_unlisted_http_host_is_refused_by_the_core_guard() {
    let cleanup = || super::runner::AsyncCleanupRequest {
        #[cfg(feature = "otel")]
        stream: "items".into(),
        memory: MemoryBudget::new(64 * 1024 * 1024),
        request: HttpRequest {
            url: "http://files.example.invalid/delete".into(),
            method: HttpMethod::Post,
            headers: BTreeMap::new(),
            body: None,
            json_rpc_id: None,
            transport: Default::default(),
        },
        rules: vec![super::retry::default_mapping_rule(
            vec![super::retry::Strategy::Constant(Duration::ZERO)],
            1,
        )],
    };
    let run_cleanup = |hosts: &crate::insecure_http::InsecureHttpHosts| {
        // The fake transport accepts any URL, so only the core guard can refuse this one.
        let mut http = Http::new(vec![(204, json!({}))]);
        let mut report = ExecutionReport::default();
        let mut retry_delay = Duration::ZERO;
        super::runner::run_async_cleanups(
            vec![cleanup()],
            &mut http,
            hosts,
            &mut Time::default(),
            &Limits::default(),
            Duration::ZERO,
            0,
            0,
            &mut retry_delay,
            None,
            None,
            Some(&mut report),
        );
        (http, report)
    };

    // Unlisted: the delete never reaches the transport, and it counts as a failed cleanup.
    let (http, report) = run_cleanup(&crate::insecure_http::InsecureHttpHosts::none());
    assert_eq!(http.requests.len(), 0);
    assert_eq!(
        (report.async_jobs_deleted, report.async_job_delete_failures),
        (0, 1)
    );

    // Listed: the same delete is sent over HTTP.
    let listed = crate::insecure_http::InsecureHttpHosts::parse(["files.example.invalid"]).unwrap();
    let (http, report) = run_cleanup(&listed);
    assert_eq!(http.requests.len(), 1);
    assert_eq!(http.requests[0].url, "http://files.example.invalid/delete");
    assert_eq!(report.async_jobs_deleted, 1);
}

#[test]
fn an_http_next_page_from_a_body_or_a_link_header_is_refused_on_an_https_base() {
    // The base is HTTPS and the connection lists some other host: a next-page URL may not
    // downgrade the scheme, whether the provider writes it in the body or in a `Link` header.
    let sources = [
        (
            "{{ response.next }}",
            json!({"items":[{"id":1}],"next":"http://example.invalid/items?page=2"}),
            vec![],
        ),
        (
            "{{ headers.link.next.url }}",
            json!({"items":[{"id":1}]}),
            vec![(
                "link",
                "<http://example.invalid/items?page=2>; rel=\"next\"",
            )],
        ),
    ];
    for (cursor, body, headers) in sources {
        let (source, mut connection) = cursor_documents(cursor, json!({"type":"RequestPath"}));
        connection["network"]["insecure_http_hosts"] = json!(["assets.example.internal"]);
        let plan = compile(&source, &connection).unwrap();
        let mut http = http_with_headers(vec![(body, &headers)]);
        let (result, _) = run(&plan, &mut http, Mode::Extract, &Limits::default());
        assert_eq!(
            result.err(),
            Some(ExecutionError::NextPageUrlRejected),
            "{cursor}"
        );
        assert_eq!(http.requests.len(), 1, "{cursor}");
    }
}

#[test]
fn a_session_login_over_http_to_an_unlisted_host_is_refused_before_it_is_sent() {
    let (mut source, mut connection) = http_documents("https://example.invalid/", None);
    source["streams"][0]["retriever"]["requester"]["authenticator"] = json!({
        "type":"SessionTokenAuthenticator",
        "login_requester":{"type":"HttpRequester","url":"http://auth.internal/login",
            "http_method":"POST","request_body_json":{"user":"{{ config['username'] }}"}},
        "session_token_path":["token"],"expiration_duration":"PT2M",
        "request_authentication":{"type":"Bearer"}
    });
    connection["secrets"] = json!({"username":"projects/test/secrets/key/versions/7"});
    // Unlisted: refused at compile, or at the latest when the login would be sent.
    let sent = match compile(&source, &connection) {
        Err(error) => {
            assert_eq!(error, ExecutionError::InsecureHttpRefused);
            0
        }
        Ok(plan) => {
            let mut http = Http::new(vec![
                (200, json!({"token":"t"})),
                (200, page()[0].1.clone()),
            ]);
            let (result, _) = run(&plan, &mut http, Mode::Extract, &Limits::default());
            assert_eq!(result.err(), Some(ExecutionError::InsecureHttpRefused));
            http.requests.len()
        }
    };
    assert_eq!(sent, 0, "nothing is sent to an unlisted login host");
    // Listed: the login goes out over HTTP.
    connection["network"]["insecure_http_hosts"] = json!(["auth.internal"]);
    let plan = compile(&source, &connection).expect("a listed login host compiles");
    let mut http = Http::new(vec![
        (200, json!({"token":"t"})),
        (200, page()[0].1.clone()),
    ]);
    let (result, _) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    result.expect("the login is sent to the listed host");
    assert_eq!(http.requests[0].url, "http://auth.internal/login");
}

use super::*;

fn oauth() -> Value {
    json!({"type":"OAuthAuthenticator","client_id":"{{ config['client_id'] }}","client_secret":"{{ config['client_secret'] }}","refresh_token":"{{ config['refresh_token'] }}","token_refresh_endpoint":"https://auth.example.invalid/token"})
}
fn credentials(connection: &mut Value, keys: &[&str]) {
    for key in keys {
        connection["secrets"][key] = json!("projects/test/secrets/key/versions/7");
    }
}
fn reply(value: Value) -> (u16, Vec<u8>) {
    (200, serde_json::to_vec(&value).unwrap())
}
fn page_reply() -> (u16, Vec<u8>) {
    reply(json!({"items":[{"id":1}]}))
}
fn select_other(connection: &mut Value) {
    connection["streams"]
        .as_array_mut()
        .unwrap()
        .push(json!({"name":"other","sync_mode":"full_refresh"}));
}

#[test]
fn auxiliary_and_outer_oauth_share_only_matching_provider_declarations() {
    for difference in ["same", "origin", "scope"] {
        let (mut source, mut connection) = async_documents();
        credentials(
            &mut connection,
            &["client_id", "client_secret", "refresh_token"],
        );
        let shared = oauth();
        source["streams"][0]["retriever"]["creation_requester"]["authenticator"] = shared.clone();
        source["streams"][0]["retriever"]["polling_requester"]["authenticator"] = shared.clone();
        let mut outer = stream("other");
        let mut outer_auth = shared;
        if difference == "origin" {
            outer_auth["token_refresh_endpoint"] =
                json!("https://other-auth.example.invalid/token");
        }
        if difference == "scope" {
            outer_auth["scopes"] = json!(["other-scope"]);
        }
        outer["retriever"]["requester"]["authenticator"] = outer_auth;
        source["streams"].as_array_mut().unwrap().push(outer);
        select_other(&mut connection);
        let plan = compile(&source, &connection).unwrap();
        let mut replies = vec![
            reply(json!({"access_token":"AUX-TOKEN","expires_in":3600})),
            reply(json!({"id":"job-1"})),
            reply(json!({"status":"DONE","download_url":"https://files.example.invalid/report"})),
            reply(json!({"records":[{"id":1}]})),
        ];
        if difference != "same" {
            replies.push(reply(
                json!({"access_token":"OUTER-TOKEN","expires_in":3600}),
            ));
        }
        replies.push(page_reply());
        let mut http = AsyncHttp::new(replies);
        let mut control = AsyncControl {
            run_id: difference.into(),
            ..Default::default()
        };
        let outcome = execute_async_fixture(
            &plan,
            &mut http,
            &mut Time::default(),
            &mut Sink::default(),
            &mut control,
            &Limits::default(),
        )
        .unwrap_or_else(|error| {
            panic!(
                "case={difference}: {error:?}; urls={:?}",
                http.requests.iter().map(|r| &r.0).collect::<Vec<_>>()
            )
        });
        assert_eq!(
            outcome.report.requests,
            if difference == "same" { 5 } else { 6 }
        );
        for index in [1, 2] {
            assert_eq!(
                http.requests[index]
                    .2
                    .get("authorization")
                    .map(String::as_str),
                Some("Bearer AUX-TOKEN")
            );
        }
        assert_eq!(
            http.requests
                .last()
                .unwrap()
                .2
                .get("authorization")
                .map(String::as_str),
            Some(if difference == "same" {
                "Bearer AUX-TOKEN"
            } else {
                "Bearer OUTER-TOKEN"
            })
        );
        assert_eq!(
            http.requests
                .iter()
                .filter(|request| request.0.ends_with("/token"))
                .count(),
            if difference == "same" { 1 } else { 2 }
        );
        if difference == "origin" {
            assert_eq!(
                http.requests[4].0,
                "https://other-auth.example.invalid/token"
            );
        }
        if difference == "scope" {
            assert!(
                String::from_utf8_lossy(http.requests[4].3.as_ref().unwrap())
                    .contains("scopes=other-scope")
            );
        }
    }
}

fn legacy() -> Value {
    json!({"type":"LegacySessionTokenAuthenticator","header":"X-Session","login_url":"session","validate_session_url":"user/current","session_token_response_key":"id","username":"{{ config['username'] }}","password":"{{ config['password'] }}"})
}
fn legacy_stream(name: &str, base: &str) -> Value {
    let mut stream = stream(name);
    stream["retriever"]["requester"]["url_base"] = json!(base);
    stream["retriever"]["requester"]["authenticator"] = legacy();
    stream
}

#[test]
fn legacy_relative_endpoints_are_isolated_across_outer_and_delegate_bases() {
    for delegated in [false, true] {
        let (mut source, mut connection) = documents();
        credentials(&mut connection, &["username", "password"]);
        let mut first = legacy_stream("items", "https://first.example.invalid/v1/");
        if delegated {
            first["incremental_sync"] = json!({"type":"DatetimeBasedCursor","cursor_field":"date","datetime_format":"%Y-%m-%d","start_datetime":"2026-09-01"});
            let mut full = first.clone();
            full["retriever"]["requester"]["authenticator"] = json!({"type":"NoAuth"});
            source["streams"][0] = json!({"type":"StateDelegatingStream","name":"items","full_refresh_stream":full,"incremental_stream":first});
            connection["streams"][0]["sync_mode"] = json!("incremental");
        } else {
            source["streams"][0] = first;
        }
        source["streams"]
            .as_array_mut()
            .unwrap()
            .push(legacy_stream("other", "https://second.example.invalid/v2/"));
        select_other(&mut connection);
        let plan = compile(&source, &connection).unwrap();
        let mut http = Http::new(vec![
            (200, json!({"id":"FIRST-SESSION"})),
            (200, json!({"items":[{"id":1}]})),
            (200, json!({"id":"SECOND-SESSION"})),
            (200, json!({"items":[{"id":2}]})),
        ]);
        plan.execute_with_cursor_state(
            &mut http,
            &mut Secrets::default(),
            &mut Time::default(),
            &mut Sink::default(),
            &Limits::default(),
            Mode::Read,
            &BTreeMap::new(),
            if delegated {
                BTreeMap::from([(0, json!("2026-09-20"))])
            } else {
                BTreeMap::new()
            },
            true,
            None,
            None,
        )
        .unwrap();
        assert_eq!(http.requests.len(), 4);
        assert_eq!(
            http.requests[0].url,
            "https://first.example.invalid/v1/session"
        );
        assert_eq!(
            http.requests[2].url,
            "https://second.example.invalid/v2/session"
        );
        assert_eq!(
            http.requests[1]
                .headers
                .get("x-session")
                .map(String::as_str),
            Some("FIRST-SESSION")
        );
        assert_eq!(
            http.requests[3]
                .headers
                .get("x-session")
                .map(String::as_str),
            Some("SECOND-SESSION")
        );
    }
}

#[test]
fn legacy_auxiliary_and_outer_bases_each_acquire_their_own_session() {
    let (mut source, mut connection) = async_documents();
    credentials(&mut connection, &["username", "password"]);
    source["streams"][0]["retriever"]["creation_requester"] = json!({"type":"HttpRequester","url_base":"https://create.example.invalid/v1/","path":"exports","http_method":"POST","authenticator":legacy()});
    source["streams"][0]["retriever"]["polling_requester"] = json!({"type":"HttpRequester","url_base":"https://poll.example.invalid/v2/","path":"exports/{{ creation_response.id }}","authenticator":legacy()});
    source["streams"]
        .as_array_mut()
        .unwrap()
        .push(legacy_stream("other", "https://outer.example.invalid/v3/"));
    select_other(&mut connection);
    let plan = compile(&source, &connection).unwrap();
    let mut http = AsyncHttp::new(vec![
        reply(json!({"id":"CREATE-SESSION"})),
        reply(json!({"id":"POLL-SESSION"})),
        reply(json!({"id":"job-1"})),
        reply(json!({"status":"DONE","download_url":"https://files.example.invalid/report"})),
        reply(json!({"records":[{"id":1}]})),
        reply(json!({"id":"OUTER-SESSION"})),
        page_reply(),
    ]);
    let mut control = AsyncControl {
        run_id: "legacy-bases".into(),
        ..Default::default()
    };
    execute_async_fixture(
        &plan,
        &mut http,
        &mut Time::default(),
        &mut Sink::default(),
        &mut control,
        &Limits::default(),
    )
    .unwrap();
    for (index, url) in [
        (0, "https://create.example.invalid/v1/session"),
        (1, "https://poll.example.invalid/v2/session"),
        (5, "https://outer.example.invalid/v3/session"),
    ] {
        assert_eq!(http.requests[index].0, url);
    }
    for (index, token) in [
        (2, "CREATE-SESSION"),
        (3, "POLL-SESSION"),
        (6, "OUTER-SESSION"),
    ] {
        assert_eq!(
            http.requests[index].2.get("x-session").map(String::as_str),
            Some(token)
        );
    }
    assert_eq!(http.requests.len(), 7);
}

/// metabase takes the whole API address from one config option (`instance_api_url`) and builds
/// its login and validation URLs on it. The host in that value must be a bare host (letters,
/// digits, dots and hyphens, with an optional port), whatever follows must be a plain path, and
/// anything else is refused with its own registered code. The egress policy still refuses a
/// non-public host when a request is sent.
#[test]
fn a_legacy_session_address_from_config_must_hold_a_bare_host() {
    let accepted = [
        "https://metabase.example.invalid/api/",
        "https://metabase.example.invalid:3000/api/",
        "https://a-b.example.invalid/",
        "https://metabase.example.invalid/api/v1/",
        "https://[2001:db8::1]:8443/api/",
    ];
    let refused = [
        "https://metabase.example.invalid/api/?next=x",
        "https://user@metabase.example.invalid/api/",
        "https://metabase.example.invalid@evil.invalid/api/",
        "https://metabase.example.invalid#/api/",
        "https://metabase.example.invalid\\@evil.invalid/api/",
        "ftp://metabase.example.invalid/api/",
        "https://metabase.example.invalid/../api/",
        "https://metabase.example.invalid//api/",
        "https://metab ase.example.invalid/api/",
        "https://-metabase.example.invalid/api/",
        "https://metabase.example.invalid:99999/api/",
        "https://metabase.example.invalid:/api/",
        "metabase.example.invalid/api/",
        "https:///api/",
    ];
    for (value, expected) in accepted
        .iter()
        .map(|value| (*value, true))
        .chain(refused.iter().map(|value| (*value, false)))
    {
        let (mut source, mut connection) = documents();
        credentials(&mut connection, &["username", "password"]);
        connection["config"] = json!({"instance_api_url": value});
        source["streams"][0] = legacy_stream("items", "{{ config['instance_api_url'] }}");
        let secrets: std::collections::BTreeSet<String> =
            ["username", "password"].map(str::to_owned).into();
        let config = connection["config"].as_object().unwrap().clone();
        let mut errors = Vec::new();
        crate::components::validate_component_semantics(
            &source,
            "",
            &secrets,
            &config,
            &mut errors,
        );
        let compiled = compile(&source, &connection);
        if expected {
            assert!(errors.is_empty(), "{value}: {errors:?}");
            compiled.unwrap_or_else(|error| panic!("{value}: {error:?}"));
        } else {
            let codes: Vec<&str> = errors.iter().map(|error| error.code).collect();
            assert!(
                codes.contains(&"RNL-AUTH-SESSION-HOST-INVALID"),
                "{value}: {codes:?}"
            );
            assert!(compiled.is_err(), "{value}");
        }
    }
}

#[test]
fn legacy_predefined_sessions_validate_each_resolved_provider_endpoint() {
    let (mut source, mut connection) = documents();
    credentials(&mut connection, &["session_token"]);
    let auth = json!({"type":"LegacySessionTokenAuthenticator","header":"X-Session","login_url":"session","validate_session_url":"user/current","session_token_response_key":"id","session_token":"{{ config['session_token'] }}"});
    source["streams"] = json!([
        legacy_stream("items", "https://same.example.invalid/first/"),
        legacy_stream("other", "https://same.example.invalid/second/")
    ]);
    for stream in source["streams"].as_array_mut().unwrap() {
        stream["retriever"]["requester"]["authenticator"] = auth.clone();
    }
    select_other(&mut connection);
    let plan = compile(&source, &connection).unwrap();
    let mut http = Http::new(vec![
        (200, json!({})),
        (200, json!({"items":[{"id":1}]})),
        (200, json!({})),
        (200, json!({"items":[{"id":2}]})),
    ]);
    plan.execute_with_cursor_state(
        &mut http,
        &mut Secrets::default(),
        &mut Time::default(),
        &mut Sink::default(),
        &Limits::default(),
        Mode::Read,
        &BTreeMap::new(),
        BTreeMap::new(),
        true,
        None,
        None,
    )
    .unwrap();
    assert_eq!(http.requests.len(), 4);
    assert_eq!(
        http.requests[0].url,
        "https://same.example.invalid/first/user/current"
    );
    assert_eq!(
        http.requests[2].url,
        "https://same.example.invalid/second/user/current"
    );
    assert!(http.requests.iter().all(
        |request| request.headers.get("x-session").map(String::as_str) == Some("SECRET-canary")
    ));
}

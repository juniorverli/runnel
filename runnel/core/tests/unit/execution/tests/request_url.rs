use super::*;

fn ignore_url(url: &str) -> Value {
    json!({
        "type":"DefaultErrorHandler", "max_retries":0,
        "response_filters":[{
            "type":"HttpResponseFilter", "action":"IGNORE",
            "predicate":format!("{{{{ request_url == '{url}' }}}}"),
            "error_message":"inert CANARY-message {{ request_url }}"
        }]
    })
}

#[test]
fn pagination_predicate_uses_the_sent_path_without_auth_query_or_diagnostics() {
    for matches in [true, false] {
        let (mut source, mut connection) =
            cursor_documents("{{ response.next }}", json!({"type":"RequestPath"}));
        connection["secrets"] = json!({"api_key":"projects/test/secrets/key/versions/latest"});
        let requester = &mut source["streams"][0]["retriever"]["requester"];
        requester["authenticator"] = json!({
            "type":"ApiKeyAuthenticator", "api_token":"{{ config['api_key'] }}",
            "inject_into":{"type":"RequestOption","inject_into":"request_parameter","field_name":"api_key"}
        });
        requester["error_handler"] = ignore_url(if matches {
            "https://example.invalid/second"
        } else {
            "https://example.invalid/other"
        });
        let plan = compile(&source, &connection).unwrap();
        let mut http = Http::new(vec![
            (200, json!({"items":[{"id":1}],"next":"/second?page=2"})),
            (400, json!({"error":"CANARY-response"})),
        ]);
        let (result, sink) = run(&plan, &mut http, Mode::Extract, &Limits::default());
        assert_eq!(http.requests.len(), 2);
        assert!(
            http.requests[1]
                .url
                .starts_with("https://example.invalid/second?")
        );
        assert!(http.requests[1].url.contains("SECRET-canary"));
        assert_eq!(sink.pages[0].1, vec![json!({"id":1})]);
        // A matching IGNORE on a later page leaves the read incomplete; a rule that does not
        // match leaves the 400 to fail the read on its own terms.
        assert_eq!(
            result.as_ref().err() == Some(&ExecutionError::IncompletePagination),
            matches
        );
        if let Err(error) = result {
            let diagnostic = format!("{error:?} {error}");
            for secret in [
                "SECRET-canary",
                "CANARY-response",
                "CANARY-message",
                "/second",
            ] {
                assert!(!diagnostic.contains(secret), "{diagnostic}");
            }
        }
    }
}

#[test]
fn async_predicates_use_the_url_of_each_actual_request() {
    for (phase, url) in [
        ("creation_requester", "https://api.example.invalid/exports"),
        (
            "polling_requester",
            "https://api.example.invalid/exports/job-phase",
        ),
        (
            "download_target_requester",
            "https://api.example.invalid/exports/target",
        ),
        (
            "download_requester",
            "https://files.example.invalid/job.json",
        ),
    ] {
        for matches in [true, false] {
            let (mut source, connection) = async_documents();
            let requester = async_http_phase_requester(&mut source, phase);
            requester["error_handler"] = ignore_url(if matches {
                url
            } else {
                "https://other.invalid/"
            });
            let plan = compile(&source, &connection).unwrap();
            let mut replies = async_http_phase_prefix(phase);
            replies.push((400, br#"{"error":"CANARY-response"}"#.to_vec()));
            let expected_requests = replies.len();
            let mut http = AsyncHttp::new(replies);
            let mut control = AsyncControl {
                run_id: format!("url-{phase}-{matches}"),
                ..Default::default()
            };
            let mut sink = Sink::default();
            let result = execute_async_fixture(
                &plan,
                &mut http,
                &mut Time::default(),
                &mut sink,
                &mut control,
                &Limits::default(),
            );
            assert_eq!(http.requests.len(), expected_requests, "{phase}");
            assert_eq!(http.requests.last().unwrap().0, url, "{phase}");
            assert_eq!(result.is_ok(), matches, "{phase}");
            assert!(sink.pages.iter().all(|(_, records)| records.is_empty()));
            if let Err(error) = result {
                let diagnostic = format!("{error:?} {error}");
                assert!(!diagnostic.contains("CANARY"), "{phase}: {diagnostic}");
                assert!(!diagnostic.contains(url), "{phase}: {diagnostic}");
            }
        }
    }
}

#[test]
fn cleanup_retry_predicate_uses_the_delete_url() {
    for matches in [true, false] {
        let (mut source, connection) = async_documents();
        let expected = "https://api.example.invalid/exports/job-phase/delete";
        let predicate_url = if matches {
            expected
        } else {
            "https://other.invalid/"
        };
        source["streams"][0]["retriever"]["delete_requester"] = json!({
            "type":"HttpRequester", "url":"https://api.example.invalid/exports/{{ creation_response.id }}/delete",
            "error_handler":{
                "type":"DefaultErrorHandler", "max_retries":1,
                "response_filters":[{"type":"HttpResponseFilter", "action":"RETRY",
                    "predicate":format!("{{{{ request_url == '{predicate_url}' and response.get('retry') == true }}}}")}],
                "backoff_strategies":[{"type":"ConstantBackoffStrategy", "backoff_time_in_seconds":1}]
            }
        });
        let plan = compile(&source, &connection).unwrap();
        let mut replies = async_http_phase_prefix("download_requester");
        replies.extend([
            (200, br#"{"records":[{"id":1}]}"#.to_vec()),
            (400, br#"{"error":"CANARY-response","retry":true}"#.to_vec()),
            (204, Vec::new()),
        ]);
        let mut http = AsyncHttp::new(replies);
        let mut clock = Time::default();
        let mut control = AsyncControl {
            run_id: format!("cleanup-url-{matches}"),
            ..Default::default()
        };
        let mut outcome = execute_async_fixture(
            &plan,
            &mut http,
            &mut clock,
            &mut Sink::default(),
            &mut control,
            &Limits::default(),
        )
        .unwrap();
        super::super::runner::run_async_cleanups(
            std::mem::take(&mut outcome.async_cleanup_requests),
            &mut http,
            &crate::insecure_http::InsecureHttpHosts::none(),
            &mut clock,
            &Limits::default(),
            Duration::ZERO,
            outcome.report.requests,
            outcome.report.response_bytes,
            &mut outcome.async_cleanup_retry_delay,
            None,
            outcome.async_cleanup_budget_state.as_mut(),
            Some(&mut outcome.report),
        );
        assert_eq!(http.requests[3].0, expected);
        assert_eq!(http.requests.len(), if matches { 5 } else { 4 });
        assert_eq!(outcome.report.async_jobs_deleted, usize::from(matches));
        assert_eq!(
            outcome.report.async_job_delete_failures,
            usize::from(!matches)
        );
        assert!(!format!("{:?}", outcome.report).contains("CANARY"));
    }
}

#[test]
fn source_retry_predicate_matches_the_sent_request_url() {
    for matches in [true, false] {
        let (mut source, connection) = documents();
        let requester = &mut source["streams"][0]["retriever"]["requester"];
        requester["request_parameters"] = json!({"page":"1"});
        let expected_url = if matches {
            "https://example.invalid/items"
        } else {
            "https://example.invalid/other"
        };
        requester["error_handler"] = json!({
            "type":"DefaultErrorHandler", "max_retries":1,
            "response_filters":[{"type":"HttpResponseFilter", "action":"RETRY",
                "predicate":format!("{{{{ request_url == '{expected_url}' and response.get('retry') == true }}}}")}],
            "backoff_strategies":[{"type":"ConstantBackoffStrategy", "backoff_time_in_seconds":0}]
        });
        let plan = compile(&source, &connection).unwrap();
        let mut http = Http::new(vec![
            (400, json!({"retry":true,"error":"CANARY-response"})),
            (200, json!({"items":[{"id":1}]})),
        ]);
        let (result, sink) = run(&plan, &mut http, Mode::Extract, &Limits::default());
        assert_eq!(result.is_ok(), matches);
        assert_eq!(http.requests.len(), if matches { 2 } else { 1 });
        assert_eq!(http.requests[0].url, "https://example.invalid/items?page=1");
        if matches {
            assert_eq!(http.requests[1].url, http.requests[0].url);
            assert_eq!(sink.pages[0].1, vec![json!({"id":1})]);
        } else {
            assert!(!format!("{:?}", result.err().unwrap()).contains("CANARY"));
        }
    }
}

#[test]
fn refresh_predicate_matches_source_url_and_retries_it_once() {
    for (matches, second_rejection) in [(true, false), (true, true), (false, false)] {
        let (mut source, mut connection) = documents();
        let requester = &mut source["streams"][0]["retriever"]["requester"];
        requester["request_parameters"] = json!({"page":"1"});
        requester["authenticator"] = json!({
            "type":"OAuthAuthenticator", "client_id":"{{ config['client_id'] }}",
            "client_secret":"{{ config['client_secret'] }}", "refresh_token":"{{ config['refresh_token'] }}",
            "token_refresh_endpoint":"https://auth.example.invalid/token"
        });
        connection["secrets"] = json!({
            "client_id":"projects/test/secrets/key/versions/7",
            "client_secret":"projects/test/secrets/key/versions/7",
            "refresh_token":"projects/test/secrets/key/versions/7"
        });
        let predicate_url = if matches {
            "https://example.invalid/items"
        } else {
            "https://auth.example.invalid/token"
        };
        requester["error_handler"] = json!({
            "type":"DefaultErrorHandler", "max_retries":2,
            "response_filters":[{"type":"HttpResponseFilter", "action":"REFRESH_TOKEN_THEN_RETRY",
                "predicate":format!("{{{{ request_url == '{predicate_url}' and response.get('retry') == true }}}}")}]
        });
        let plan = compile(&source, &connection).unwrap();
        let mut http = Http::new(vec![
            (
                200,
                json!({"access_token":"CANARY-token-1","expires_in":3600}),
            ),
            (401, json!({"retry":true,"error":"CANARY-response"})),
            (
                200,
                json!({"access_token":"CANARY-token-2","expires_in":3600}),
            ),
            if second_rejection {
                (401, json!({"retry":true}))
            } else {
                (200, json!({"items":[{"id":1}]}))
            },
        ]);
        let (result, sink) = run(&plan, &mut http, Mode::Extract, &Limits::default());
        assert_eq!(result.is_ok(), matches && !second_rejection);
        assert_eq!(http.requests.len(), if matches { 4 } else { 2 });
        assert_eq!(http.requests[0].url, "https://auth.example.invalid/token");
        assert_eq!(http.requests[1].url, "https://example.invalid/items?page=1");
        if matches {
            assert_eq!(http.requests[2].url, "https://auth.example.invalid/token");
            assert_eq!(http.requests[3].url, http.requests[1].url);
            let authorization = |index: usize| {
                http.requests[index]
                    .headers
                    .iter()
                    .find(|(name, _)| name.eq_ignore_ascii_case("authorization"))
                    .map(|(_, value)| value.as_str())
            };
            assert_eq!(authorization(1), Some("Bearer CANARY-token-1"));
            assert_eq!(authorization(3), Some("Bearer CANARY-token-2"));
        }
        if let Err(error) = result {
            let diagnostic = format!("{error:?} {error}");
            assert!(!diagnostic.contains("CANARY"), "{diagnostic}");
            assert!(!diagnostic.contains("example.invalid"), "{diagnostic}");
        } else {
            assert_eq!(sink.pages[0].1, vec![json!({"id":1})]);
        }
    }
}

use super::*;

fn oauth() -> Value {
    json!({"type":"OAuth2Auth","client_id":"{{ config['client_id'] }}","client_secret":"{{ config['client_secret'] }}","refresh_token":"{{ config['refresh_token'] }}","token_refresh_endpoint":"https://auth.example.invalid/token"})
}
fn credentials(pipeline: &mut Value, keys: &[&str]) {
    for key in keys {
        pipeline["secrets"][key] = json!("projects/test/secrets/key/versions/7");
    }
}
fn reply(value: Value) -> (u16, Vec<u8>) {
    (200, serde_json::to_vec(&value).unwrap())
}
fn page_reply() -> (u16, Vec<u8>) {
    reply(json!({"items":[{"id":1}]}))
}
fn select_other(pipeline: &mut Value) {
    pipeline["streams"]
        .as_array_mut()
        .unwrap()
        .push(json!({"name":"other","sync_mode":"full_refresh"}));
}

#[test]
fn auxiliary_and_outer_oauth_share_only_matching_provider_declarations() {
    for difference in ["same", "origin", "scope"] {
        let (mut source, mut pipeline) = async_documents();
        credentials(
            &mut pipeline,
            &["client_id", "client_secret", "refresh_token"],
        );
        let shared = oauth();
        source["streams"][0]["reader"]["creation_request"]["request_auth"] = shared.clone();
        source["streams"][0]["reader"]["polling_request"]["request_auth"] = shared.clone();
        let mut outer = stream("other");
        let mut outer_auth = shared;
        if difference == "origin" {
            outer_auth["token_refresh_endpoint"] =
                json!("https://other-auth.example.invalid/token");
        }
        if difference == "scope" {
            outer_auth["scopes"] = json!(["other-scope"]);
        }
        outer["reader"]["request"]["request_auth"] = outer_auth;
        source["streams"].as_array_mut().unwrap().push(outer);
        select_other(&mut pipeline);
        let plan = compile(&source, &pipeline).unwrap();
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

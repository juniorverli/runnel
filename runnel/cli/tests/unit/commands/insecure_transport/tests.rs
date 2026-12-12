use super::*;

fn hosts() -> Vec<String> {
    vec![
        "10.0.0.5".to_owned(),
        "assets.example.internal:8080".to_owned(),
    ]
}

#[test]
fn the_run_event_names_the_hosts_and_the_meaning_and_nothing_else() {
    let event = run_event("run-1", "assets", &hosts());
    assert_eq!(event["severity"], "WARNING");
    assert_eq!(event["message"], "runnel_insecure_transport");
    assert_eq!(event["run_id"], "run-1");
    assert_eq!(event["connection_id"], "assets");
    assert_eq!(
        event["insecure_http_hosts"],
        serde_json::json!(["10.0.0.5", "assets.example.internal:8080"])
    );
    let text = event["insecure_transport_warning"].as_str().unwrap();
    for part in [
        "credentials and data travel unencrypted",
        "identity of the server is not verified",
        "anyone on the network path can read or change them",
        "production should use HTTPS",
    ] {
        assert!(text.contains(part), "{part}: {text}");
    }
    // No URL, path, query or secret: the event has exactly these fields.
    let mut keys: Vec<&str> = event
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect();
    keys.sort_unstable();
    assert_eq!(
        keys,
        [
            "connection_id",
            "insecure_http_hosts",
            "insecure_transport_warning",
            "message",
            "run_id",
            "severity"
        ]
    );
}

#[test]
fn the_validate_block_names_each_host_and_what_it_means() {
    let lines = warning_lines(&hosts());
    assert!(lines[0].starts_with("Warning: plain HTTP is enabled (insecure_http_hosts)."));
    assert!(lines[0].contains("Production should use HTTPS."));
    assert_eq!(lines[1], "  Insecure host: 10.0.0.5");
    assert_eq!(lines[2], "  Insecure host: assets.example.internal:8080");
    let rest = lines[3..].join("\n");
    for part in [
        "including the credentials of the authenticator, travel unencrypted",
        "identity of the server is not verified",
        "read or change the requests and the responses",
        "Every other host still requires HTTPS, and redirects are never followed",
    ] {
        assert!(rest.contains(part), "{part}: {rest}");
    }
}

#[test]
fn the_result_flag_is_set_only_for_a_run_that_used_the_opt_in() {
    let mut result = serde_json::json!({"run_id": "run-1", "status": "succeeded"});
    mark_result(&mut result, false);
    assert!(result.get("insecure_transport").is_none());
    mark_result(&mut result, true);
    assert_eq!(result["insecure_transport"], true);
    assert_eq!(
        report(&hosts())["insecure_http_hosts"][1],
        "assets.example.internal:8080"
    );
}

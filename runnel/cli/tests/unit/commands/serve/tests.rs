use super::*;
use crate::commands::run::logical_run_id;
use std::sync::atomic::AtomicU64;

pub(super) fn test_serve_args() -> ServeArgs {
    ServeArgs {
        serve_project: None,
        pipeline: Some("pipeline.yaml".into()),
        bind: Some("127.0.0.1".into()),
        port: 8080,
        max_active_runs: 1,
        resources: ResourceArgs::default(),
        webhook: Default::default(),
    }
}

fn service_response(
    request: &str,
    runner: impl Fn(&str, &ServeArgs) -> (u16, Vec<u8>) + Send + Sync + 'static,
) -> String {
    service_response_with_slots(request, &Arc::new(RunSlots::new(1)), runner)
}

/// A listener on a free loopback port, and its address.
fn test_listener() -> (std::net::TcpListener, std::net::SocketAddr) {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    (listener, address)
}

/// `request` sent to a fresh server in 7-byte pieces, and its whole answer.
fn service_response_with_slots(
    request: &str,
    slots: &Arc<RunSlots>,
    runner: impl Fn(&str, &ServeArgs) -> (u16, Vec<u8>) + Send + Sync + 'static,
) -> String {
    use std::io::Write;
    let (listener, address) = test_listener();
    let stop = Arc::new(AtomicBool::new(false));
    let stopping = Arc::clone(&stop);
    let slots = Arc::clone(slots);
    let server = thread::spawn(move || {
        let service = routes::Service::new(
            Arc::new(test_serve_args()),
            Arc::new(runner),
            stopping,
            test_readiness(),
            ServerLimits::default(),
        )
        .with_slots(slots);
        server::run_server(
            listener,
            Arc::new(service),
            &Children::default(),
            SHUTDOWN_GRACE,
        )
        .unwrap();
    });
    let mut client = std::net::TcpStream::connect(address).unwrap();
    for chunk in request.as_bytes().chunks(7) {
        client.write_all(chunk).unwrap();
        client.flush().unwrap();
    }
    let response = read_http_response(client);
    stop.store(true, Ordering::SeqCst);
    server.join().unwrap();
    response
}

const RUN_REQUEST: &str = "POST /run HTTP/1.1\r\nHost: localhost\r\nx-runnel-idempotency-key: second\r\nContent-Length: 0\r\n\r\n";

fn http_request(address: std::net::SocketAddr, key: &str) -> String {
    use std::io::Write;
    let mut client = std::net::TcpStream::connect(address).unwrap();
    write!(client, "POST /run HTTP/1.1\r\nHost: localhost\r\nx-runnel-idempotency-key: {key}\r\nContent-Length: 0\r\n\r\n").unwrap();
    read_http_response(client)
}

fn read_http_response(client: std::net::TcpStream) -> String {
    read_response(&mut std::io::BufReader::new(client))
}

/// One answer from a connection that stays open, read by its `Content-Length`.
fn read_response(reader: &mut std::io::BufReader<std::net::TcpStream>) -> String {
    use std::io::{BufRead, Read};
    let mut response = String::new();
    let mut line = String::new();
    reader.read_line(&mut line).unwrap();
    response.push_str(&line);
    let mut content_length = 0usize;
    loop {
        line.clear();
        reader.read_line(&mut line).unwrap();
        response.push_str(&line);
        if line == "\r\n" || line.is_empty() {
            break;
        }
        if let Some((name, value)) = line.split_once(':')
            && name.eq_ignore_ascii_case("content-length")
        {
            content_length = value.trim().parse().unwrap();
        }
    }
    let mut body = vec![0; content_length];
    reader.read_exact(&mut body).unwrap();
    response.push_str(&String::from_utf8_lossy(&body));
    response
}

#[test]
fn service_http_trigger_forwards_explicit_key_and_uses_parameterized_config() {
    let response = service_response(
        "POST /run HTTP/1.1\r\nHost: localhost\r\nx-runnel-idempotency-key: retry-17\r\nContent-Length: 0\r\n\r\n",
        |key, args| {
            assert_eq!(key, "retry-17");
            assert_eq!(args.pipeline, Some(PathBuf::from("pipeline.yaml")));
            (200, br#"{"run_id":"run-1","status":"succeeded"}"#.to_vec())
        },
    );
    assert!(response.starts_with("HTTP/1.1 200 OK"));
    assert!(response.contains("\"run_id\":\"run-1\""));
}

#[test]
fn service_rejects_invalid_key_without_starting_execution() {
    let response = service_response(
        "POST /run HTTP/1.1\r\nHost: localhost\r\nx-runnel-idempotency-key: bad key\r\n\r\n",
        |_, _| panic!("invalid request must not run"),
    );
    assert!(response.starts_with("HTTP/1.1 400 Bad Request"));
    assert!(response.contains("idempotency_key_invalid"));
}

#[test]
fn scheduler_occurrences_are_stable_and_timezone_normalized() {
    let first = scheduled_idempotency_key("2026-09-28T12:00:00Z").unwrap();
    assert_eq!(
        first,
        scheduled_idempotency_key("2026-09-28T13:00:00+01:00").unwrap()
    );
    assert_ne!(
        first,
        scheduled_idempotency_key("2026-09-28T12:15:00Z").unwrap()
    );
    assert_eq!(
        logical_run_id("pipeline-a", &first),
        logical_run_id(
            "pipeline-a",
            &scheduled_idempotency_key("2026-09-28T12:00:00Z").unwrap()
        )
    );
    assert!(scheduled_idempotency_key("not-a-timestamp").is_none());
}

#[test]
fn packaged_pipeline_digest_must_match_the_schedule_source() {
    let digest = "a".repeat(64);
    assert!(pipeline_digest_matches(&digest, None));
    assert!(pipeline_digest_matches(&digest, Some(&digest)));
    assert!(!pipeline_digest_matches(&digest, Some(&"b".repeat(64))));
    assert!(!pipeline_digest_matches(&digest, Some("not-a-digest")));
}

#[test]
fn service_uses_scheduler_occurrence_and_rejects_missing_occurrence_time() {
    let expected = scheduled_idempotency_key("2026-09-28T12:00:00Z").unwrap();
    for _ in 0..2 {
        let expected = expected.clone();
        let response = service_response(
            "POST /run HTTP/1.1\r\nHost: localhost\r\nX-CloudScheduler: true\r\nX-CloudScheduler-ScheduleTime: 2026-09-28T12:00:00Z\r\nContent-Length: 0\r\n\r\n",
            move |key, _| {
                assert_eq!(key, expected);
                (200, br#"{"status":"succeeded"}"#.to_vec())
            },
        );
        assert!(response.starts_with("HTTP/1.1 200 OK"));
    }

    let response = service_response(
        "POST /run HTTP/1.1\r\nHost: localhost\r\nX-CloudScheduler: true\r\nContent-Length: 0\r\n\r\n",
        |_, _| panic!("invalid scheduler occurrence must not run"),
    );
    assert!(response.starts_with("HTTP/1.1 400 Bad Request"));
    assert!(response.contains("scheduler_occurrence_invalid"));

    let response = service_response(
        "POST /run HTTP/1.1\r\nHost: localhost\r\nX-CloudScheduler: true\r\nX-CloudScheduler-ScheduleTime: invalid\r\nContent-Length: 0\r\n\r\n",
        |_, _| panic!("malformed scheduler occurrence must not run"),
    );
    assert!(response.starts_with("HTTP/1.1 400 Bad Request"));
    assert!(response.contains("scheduler_occurrence_invalid"));

    let response = service_response(
        "POST /run HTTP/1.1\r\nHost: localhost\r\nX-CloudScheduler: true\r\nX-CloudScheduler-ScheduleTime: 2026-09-28T12:00:00Z\r\nx-runnel-idempotency-key: manual:override\r\nContent-Length: 0\r\n\r\n",
        |_, _| panic!("conflicting idempotency keys must not run"),
    );
    assert!(response.starts_with("HTTP/1.1 400 Bad Request"));
    assert!(response.contains("idempotency_key_conflict"));
}

#[test]
fn service_accepts_partial_headers_and_runs_admitted_requests_concurrently() {
    let (server, address) = test_listener();
    let active = Arc::new(AtomicU64::new(0));
    let peak = Arc::new(AtomicU64::new(0));
    let active_runner = Arc::clone(&active);
    let peak_runner = Arc::clone(&peak);
    let runner: Arc<RunRunner> = Arc::new(move |key, _| {
        let current = active_runner.fetch_add(1, Ordering::SeqCst) + 1;
        peak_runner.fetch_max(current, Ordering::SeqCst);
        thread::sleep(Duration::from_millis(100));
        active_runner.fetch_sub(1, Ordering::SeqCst);
        (
            200,
            serde_json::to_vec(&serde_json::json!({"run_id":key,"status":"succeeded"})).unwrap(),
        )
    });
    let stop = Arc::new(AtomicBool::new(false));
    let stop_server = Arc::clone(&stop);
    let server_thread = thread::spawn(move || {
        serve_requests(
            server,
            Arc::new(ServeArgs {
                max_active_runs: 2,
                ..test_serve_args()
            }),
            stop_server,
            runner,
            &Children::default(),
            SHUTDOWN_GRACE,
            MAX_IN_FLIGHT_REQUESTS,
        );
    });
    let client_a = thread::spawn(move || http_request(address, "parallel-a"));
    let client_b = thread::spawn(move || http_request(address, "parallel-b"));
    assert!(client_a.join().unwrap().starts_with("HTTP/1.1 200 OK"));
    assert!(client_b.join().unwrap().starts_with("HTTP/1.1 200 OK"));
    stop.store(true, Ordering::SeqCst);
    server_thread.join().unwrap();
    assert!(peak.load(Ordering::SeqCst) >= 2);
}

#[test]
fn service_nonzero_result_is_safe_and_does_not_echo_config_or_credential_data() {
    let raw = br#"{"code":"source_failed","run_id":"run-1","diagnostics":{"url":"https://private.invalid/?token=secret","authorization":"Bearer secret"}}"#;
    let (status, body) = project_service_output(false, raw, b"");
    let body = String::from_utf8(body).unwrap();
    assert_eq!(status, 502);
    assert!(body.contains("source_failed"));
    assert!(!body.contains("private.invalid"));
    assert!(!body.contains("secret"));

    let (status, body) = project_service_output(false, b"panic: secret config contents", b"");
    assert_eq!(status, 502);
    assert_eq!(body, br#"{"code":"execution_failed"}"#);
}

#[cfg(unix)]
#[test]
fn service_child_forwards_lifecycle_logs_and_keeps_response_separate() {
    let events = Arc::new(std::sync::Mutex::new(Vec::new()));
    let observed = Arc::clone(&events);
    let mut command = ProcessCommand::new("sh");
    command.args(["-c", r#"printf '%s\n' '{"message":"runnel_run_lifecycle","run_id":"r1","phase":"run","state":"failed","diagnostics":"secret-canary"}' 'panic: secret-canary' >&2; printf '%s' '{"code":"execution_failed","run_id":"r1"}'; exit 2"#]);
    let output = service_child_output(&mut command, &Children::default(), move |event| {
        observed.lock().unwrap().push(event);
    })
    .unwrap();
    assert!(!output.status.success());
    let events = events.lock().unwrap();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0]["run_id"], "r1");
    assert!(!events[0].to_string().contains("secret-canary"));
    let (status, body) = project_service_output(false, &output.stdout, &output.stderr);
    assert_eq!(status, 502);
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&body).unwrap()["code"],
        "execution_failed"
    );
    assert!(!String::from_utf8(body).unwrap().contains("secret-canary"));
}

#[cfg(unix)]
#[test]
fn service_forwards_partition_retry_counts_with_their_run_scope() {
    let events = Arc::new(std::sync::Mutex::new(Vec::new()));
    let observed = Arc::clone(&events);
    let line = r#"{"severity":"INFO","message":"runnel_partition_retries","run_id":"r1","pipeline_id":"survey_memos","stream_sha256":"ab12","partition_retries":{"retried":2,"landed_late":1,"pending":1,"owed":"canary","partition":"canary","dropped":{"retention":1,"overflow":2,"canary":3}},"url":"canary"}"#;
    let mut command = ProcessCommand::new("sh");
    command.args(["-c", "printf '%s\\n' \"$1\" >&2", "retry-event", line]);
    service_child_output(&mut command, &Children::default(), move |event| {
        observed.lock().unwrap().push(event);
    })
    .unwrap();
    let events = events.lock().unwrap();
    assert_eq!(events.len(), 1, "the service must forward the retry event");
    let event = &events[0];
    assert_eq!(event["run_id"], "r1");
    assert_eq!(event["pipeline_id"], "survey_memos");
    assert_eq!(event["stream_sha256"], "ab12");
    assert_eq!(
        event["partition_retries"],
        serde_json::json!({
            "retried": 2, "landed_late": 1, "pending": 1,
            "dropped": {"retention": 1, "overflow": 2}
        })
    );
    assert!(!event.to_string().contains("canary"));
}

/// A failed run's lifecycle line reaches the service log with its HTTP classification and error
/// kind. Fields the child never sends in those objects, and any canary placed in them, are dropped.
#[cfg(unix)]
#[test]
fn service_forwards_http_error_and_error_kind_without_url_body_or_message() {
    let events = Arc::new(std::sync::Mutex::new(Vec::new()));
    let observed = Arc::clone(&events);
    let line = concat!(
        r#"{"severity":"ERROR","message":"runnel_run_lifecycle","run_id":"r1","pipeline_id":"orders","#,
        r#""stream_sha256":"ab12","phase":"run","state":"failed","error_code":"execution_failed","#,
        r#""http_error":{"status":401,"category":"config_error","action":"FAIL","attempts":1,"#,
        r#""retry_exhausted":false,"url":"https://api.invalid/items?token=canary-query","body":"canary-body"},"#,
        r#""error":{"kind":"auth","message":"canary-message"},"stream":"orders"}"#
    );
    let mut command = ProcessCommand::new("sh");
    command.args(["-c", &format!("printf '%s\\n' '{line}' >&2")]);
    service_child_output(&mut command, &Children::default(), move |event| {
        observed.lock().unwrap().push(event);
    })
    .unwrap();
    let events = events.lock().unwrap();
    assert_eq!(events.len(), 1);
    let event = &events[0];
    assert_eq!(event["run_id"], "r1");
    assert_eq!(
        event["http_error"],
        serde_json::json!({
            "status": 401, "category": "config_error", "action": "FAIL",
            "attempts": 1, "retry_exhausted": false
        })
    );
    assert_eq!(event["error"], serde_json::json!({"kind": "auth"}));
    // The stream names the failed stream on every forwarded event, not only on progress.
    assert_eq!(event["stream"], "orders");
    let serialized = event.to_string();
    assert!(!serialized.contains("canary"), "{serialized}");
    assert!(!serialized.contains("api.invalid"), "{serialized}");
}

/// A failed run's lifecycle line forwards its component, step and diagnostic code when they are
/// closed tokens, and drops any field holding spaces, URLs or free text.
#[cfg(unix)]
#[test]
fn service_forwards_component_step_and_diagnostic_without_values() {
    let events = Arc::new(std::sync::Mutex::new(Vec::new()));
    let observed = Arc::clone(&events);
    let safe = concat!(
        r#"{"severity":"ERROR","message":"runnel_run_lifecycle","run_id":"r1","pipeline_id":"orders","#,
        r#""stream_sha256":"ab12","phase":"run","state":"failed","error_code":"execution_failed","#,
        r#""error":{"kind":"other"},"component":"api","step":"file_land","#,
        r#""diagnostic":"RNL-RUN-BUDGET"}"#
    );
    let unsafe_line = concat!(
        r#"{"severity":"ERROR","message":"runnel_run_lifecycle","run_id":"r2","pipeline_id":"orders","#,
        r#""stream_sha256":"ab12","phase":"run","state":"failed","error_code":"execution_failed","#,
        r#""error":{"kind":"other"},"component":"bad component","step":"https://canary.invalid/step","#,
        r#""diagnostic":"secret canary value"}"#
    );
    let mut command = ProcessCommand::new("sh");
    command.args([
        "-c",
        &format!("printf '%s\\n%s\\n' '{safe}' '{unsafe_line}' >&2"),
    ]);
    service_child_output(&mut command, &Children::default(), move |event| {
        observed.lock().unwrap().push(event);
    })
    .unwrap();
    let events = events.lock().unwrap();
    assert_eq!(events.len(), 2);
    assert_eq!(events[0]["component"], "api");
    assert_eq!(events[0]["step"], "file_land");
    assert_eq!(events[0]["diagnostic"], "RNL-RUN-BUDGET");
    assert!(events[1].get("component").is_none());
    assert!(events[1].get("step").is_none());
    assert!(events[1].get("diagnostic").is_none());
    assert!(!events[1].to_string().contains("canary"));
}

#[cfg(unix)]
#[test]
fn service_forwards_runnel_run_terminal_and_strips_unsafe_fields() {
    let events = Arc::new(std::sync::Mutex::new(Vec::new()));
    let observed = Arc::clone(&events);
    let line = concat!(
        r#"{"severity":"ERROR","message":"runnel_run_terminal","run_id":"r1","pipeline_id":"orders","#,
        r#""state":"failed","error_code":"execution_failed","component":"http","step":"fetch","#,
        r#""diagnostic":"RNL-SOURCE-HTTP","transport_kind":"rate_limited","streams_selected":2,"#,
        r#""records":0,"output_objects":0,"duration_ms":350,"secret_payload":"canary-value"}"#
    );
    let mut command = ProcessCommand::new("sh");
    command.args(["-c", &format!("printf '%s\\n' '{line}' >&2")]);
    service_child_output(&mut command, &Children::default(), move |event| {
        observed.lock().unwrap().push(event);
    })
    .unwrap();
    let events = events.lock().unwrap();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0]["message"], "runnel_run_terminal");
    assert_eq!(events[0]["transport_kind"], "rate_limited");
    assert_eq!(events[0]["streams_selected"], 2);
    assert_eq!(events[0]["duration_ms"], 350);
    assert!(events[0].get("secret_payload").is_none());
    assert!(!events[0].to_string().contains("canary-value"));
}

/// A failed landing's terminal line forwards its closed `reason` and the `file_key` of its object.
/// A key that is not 1 to 256 bytes of printable ASCII is dropped, and so is a reason that is not a
/// closed token; the rest of the line stays.
#[cfg(unix)]
#[test]
fn service_forwards_the_reason_and_file_key_of_a_failed_landing_and_drops_unsafe_ones() {
    let terminal = |reason: &str, key: &str| {
        format!(
            concat!(
                r#"{{"severity":"ERROR","message":"runnel_run_terminal","run_id":"r1","#,
                r#""pipeline_id":"orders","state":"failed","error_code":"execution_failed","#,
                r#""component":"sink","step":"file_land","diagnostic":"RNL-FILES-WRITE-FAILED","#,
                r#""transport_kind":"sink","reason":{reason},"file_key":{key},"#,
                r#""streams_selected":1,"records":0,"output_objects":0,"duration_ms":31000}}"#
            ),
            reason = reason,
            key = key,
        )
    };
    let long = format!("\"{}\"", "a".repeat(257));
    let at_limit = format!("\"{}\"", "a".repeat(256));
    let lines = [
        terminal(r#""sink_deadline""#, r#""c1/r1.opus""#),
        terminal(r#""sink_storage""#, r#""c1/bad\u0007key.opus""#),
        terminal(r#""sink_storage""#, r#""c1/m\u00e9mo.opus""#),
        terminal(r#""sink_storage""#, &long),
        terminal(r#""sink_storage""#, &at_limit),
        terminal(r#""sink_storage""#, "5"),
        terminal(r#""sink_storage""#, r#""""#),
        terminal(
            r#""provider said quota exceeded at https://canary.invalid""#,
            r#""c1/r1.opus""#,
        ),
    ];
    let events = Arc::new(std::sync::Mutex::new(Vec::new()));
    let observed = Arc::clone(&events);
    let arguments = lines
        .iter()
        .map(|line| format!("'{line}'"))
        .collect::<Vec<_>>()
        .join(" ");
    let mut command = ProcessCommand::new("sh");
    command.args([
        "-c",
        &format!("printf '{}' {arguments} >&2", "%s\\n".repeat(lines.len())),
    ]);
    service_child_output(&mut command, &Children::default(), move |event| {
        observed.lock().unwrap().push(event);
    })
    .unwrap();
    let events = events.lock().unwrap();
    assert_eq!(events.len(), lines.len());
    assert_eq!(events[0]["reason"], "sink_deadline");
    assert_eq!(events[0]["file_key"], "c1/r1.opus");
    assert_eq!(events[0]["diagnostic"], "RNL-FILES-WRITE-FAILED");
    for dropped in [1, 2, 3, 5, 6] {
        assert!(
            events[dropped].get("file_key").is_none(),
            "{}",
            events[dropped]
        );
        assert_eq!(events[dropped]["reason"], "sink_storage");
        assert_eq!(events[dropped]["step"], "file_land", "the rest stays");
    }
    assert_eq!(events[4]["file_key"], "a".repeat(256).as_str());
    assert!(events[7].get("reason").is_none(), "{}", events[7]);
    assert_eq!(events[7]["file_key"], "c1/r1.opus");
    assert!(!events[7].to_string().contains("canary"));
}

/// A child's panic line reaches the service log with its location and text, and with the run and
/// pipeline it names. Any other field the line carries is dropped.
#[cfg(unix)]
#[test]
fn service_forwards_a_child_panic_with_its_location_and_text_only() {
    let events = Arc::new(std::sync::Mutex::new(Vec::new()));
    let observed = Arc::clone(&events);
    let line = concat!(
        r#"{"pipeline_id":"orders","location":"runnel/cli/src/commands/run.rs:10","#,
        r#""message":"runnel_panic","panic_message":"index out of bounds","#,
        r#""panic_payload":"static","run_id":"r9","severity":"ERROR","#,
        r#""backtrace":"canary-backtrace"}"#
    );
    let mut command = ProcessCommand::new("sh");
    command.args(["-c", &format!("printf '%s\\n' '{line}' >&2")]);
    service_child_output(&mut command, &Children::default(), move |event| {
        observed.lock().unwrap().push(event);
    })
    .unwrap();
    let events = events.lock().unwrap();
    assert_eq!(events.len(), 1);
    let event = &events[0];
    assert_eq!(event["message"], "runnel_panic");
    assert_eq!(event["severity"], "ERROR");
    assert_eq!(event["panic_message"], "index out of bounds");
    assert_eq!(event["panic_payload"], "static");
    assert_eq!(event["location"], "runnel/cli/src/commands/run.rs:10");
    assert_eq!(event["run_id"], "r9");
    assert_eq!(event["pipeline_id"], "orders");
    assert!(event.get("backtrace").is_none());
    assert!(!event.to_string().contains("canary"));
}

#[test]
fn service_success_projection_keeps_only_duckdb_output_fields() {
    let raw = br#"{"run_id":"run-1","status":"succeeded","duckdb_outputs":[{"stream":"users","table":"runnel_users","records":3,"diagnostics":"private"}]}"#;
    let (status, body) = project_service_output(true, raw, b"");
    let value: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(status, 200);
    let output = &value["duckdb_outputs"][0];
    assert!(output.get("diagnostics").is_none());
    assert_eq!(output["stream"], "users");
    assert_eq!(output["table"], "runnel_users");
    assert_eq!(output["records"], 3);
}

#[test]
fn service_success_projection_removes_unrecognized_fields() {
    let raw = br#"{"run_id":"run-1","status":"succeeded","internal":"private","outputs":[{"stream":"users","uri":"gs://bucket/users","bytes":12,"diagnostics":"private"}]}"#;
    let (status, body) = project_service_output(true, raw, b"");
    let value: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(status, 200);
    assert!(value.get("internal").is_none());
    assert!(value["outputs"][0].get("diagnostics").is_none());
    assert_eq!(value["outputs"][0]["stream"], "users");
}

#[test]
fn service_projects_partition_eviction_count_with_a_fixed_warning() {
    for count in [
        serde_json::json!(23),
        serde_json::json!(0),
        serde_json::json!("secret-canary"),
        serde_json::json!(-1),
    ] {
        let raw = serde_json::to_vec(&serde_json::json!({
            "run_id":"run-1", "status":"succeeded", "partition_states_evicted":count,
            "partition_state_warning":"secret-canary"
        }))
        .unwrap();
        let (status, body) = project_service_output(true, &raw, b"");
        let value: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(status, 200);
        assert!(!value.to_string().contains("secret-canary"));
        if count == 23 {
            assert_eq!(value["partition_states_evicted"], 23);
            assert_eq!(
                value["partition_state_warning"],
                runnel_core::execution::PARTITION_STATE_EVICTION_WARNING
            );
        } else {
            assert!(value.get("partition_states_evicted").is_none());
            assert!(value.get("partition_state_warning").is_none());
        }
    }
}

#[cfg(unix)]
#[test]
fn service_forwards_partition_eviction_warning_without_child_free_text() {
    let events = Arc::new(std::sync::Mutex::new(Vec::new()));
    let observed = Arc::clone(&events);
    let mut command = ProcessCommand::new("sh");
    command.args(["-c", r#"printf '%s\n' '{"message":"runnel_run_progress","severity":"WARNING","run_id":"r1","partition_states_evicted":23,"warning":"secret-canary"}' >&2"#]);
    assert!(
        service_child_output(&mut command, &Children::default(), move |event| {
            observed.lock().unwrap().push(event);
        })
        .unwrap()
        .status
        .success()
    );
    let events = events.lock().unwrap();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0]["partition_states_evicted"], 23);
    assert_eq!(
        events[0]["warning"],
        runnel_core::execution::PARTITION_STATE_EVICTION_WARNING
    );
    assert!(!events[0].to_string().contains("secret-canary"));
}

#[cfg(unix)]
#[test]
fn service_forwards_the_events_outcome_and_the_iceberg_listing_with_their_fields() {
    let events = Arc::new(std::sync::Mutex::new(Vec::new()));
    let observed = Arc::clone(&events);
    let mut command = ProcessCommand::new("sh");
    command.args(["-c", r#"printf '%s\n' '{"severity":"WARNING","message":"runnel_events_publication","run_id":"r1","published":3,"skipped":2,"skip_reason":"RNL-EVENTS-KEY-INVALID","pending_rows":0,"pending_runs":0,"cursor_run_id":"r1","resumed_from":{"run_id":"r1","object":2,"row":120},"diagnostics":"secret-canary"}' '{"severity":"WARNING","message":"runnel_iceberg_full_listing","run_id":"r1","table":"lake.surveys","reason":"view_rewritten","diagnostics":"secret-canary"}' >&2"#]);
    assert!(
        service_child_output(&mut command, &Children::default(), move |event| {
            observed.lock().unwrap().push(event);
        })
        .unwrap()
        .status
        .success()
    );
    let events = events.lock().unwrap();
    assert_eq!(
        events.len(),
        2,
        "both structured events reach the service log"
    );
    let outcome = &events[0];
    assert_eq!(outcome["message"], "runnel_events_publication");
    assert_eq!(outcome["published"], 3);
    assert_eq!(outcome["skipped"], 2);
    assert_eq!(outcome["skip_reason"], "RNL-EVENTS-KEY-INVALID");
    assert_eq!(outcome["cursor_run_id"], "r1");
    assert_eq!(outcome["resumed_from"]["object"], 2);
    assert_eq!(outcome["resumed_from"]["row"], 120);
    let listing = &events[1];
    assert_eq!(listing["message"], "runnel_iceberg_full_listing");
    assert_eq!(listing["table"], "lake.surveys");
    assert_eq!(listing["reason"], "view_rewritten");
    assert!(
        !events
            .iter()
            .any(|event| event.to_string().contains("secret-canary"))
    );
}

#[cfg(unix)]
#[test]
fn service_forwards_the_insecure_transport_event_with_the_hosts_and_nothing_else() {
    let events = Arc::new(std::sync::Mutex::new(Vec::new()));
    let observed = Arc::clone(&events);
    let mut command = ProcessCommand::new("sh");
    command.args(["-c", r#"printf '%s\n' '{"severity":"WARNING","message":"runnel_insecure_transport","run_id":"r1","pipeline_id":"assets","insecure_http_hosts":["assets.example.internal:8080"],"insecure_transport_warning":"Plain HTTP is enabled","url":"http://assets.example.internal:8080/api?token=secret-canary","diagnostics":"secret-canary"}' >&2"#]);
    assert!(
        service_child_output(&mut command, &Children::default(), move |event| {
            observed.lock().unwrap().push(event);
        })
        .unwrap()
        .status
        .success()
    );
    let events = events.lock().unwrap();
    assert_eq!(events.len(), 1, "the event reaches the service log");
    assert_eq!(events[0]["message"], "runnel_insecure_transport");
    assert_eq!(events[0]["run_id"], "r1");
    assert_eq!(
        events[0]["insecure_http_hosts"],
        serde_json::json!(["assets.example.internal:8080"])
    );
    assert_eq!(
        events[0]["insecure_transport_warning"],
        "Plain HTTP is enabled"
    );
    assert!(!events[0].to_string().contains("secret-canary"));
    assert!(events[0].get("url").is_none());
}

#[cfg(unix)]
#[test]
fn service_forwards_the_iceberg_pending_event_and_the_events_pending_event() {
    let events = Arc::new(std::sync::Mutex::new(Vec::new()));
    let observed = Arc::clone(&events);
    let mut command = ProcessCommand::new("sh");
    command.args(["-c", r#"printf '%s\n' '{"severity":"WARNING","message":"runnel_iceberg_publication_pending","run_id":"r1","table":"lake.surveys","reason":"catalog_unavailable","diagnostics":"secret-canary"}' '{"severity":"WARNING","message":"runnel_events_publication","run_id":"r1","pending":true,"reason":"catalog_unavailable","diagnostics":"secret-canary"}' >&2"#]);
    assert!(
        service_child_output(&mut command, &Children::default(), move |event| {
            observed.lock().unwrap().push(event);
        })
        .unwrap()
        .status
        .success()
    );
    let events = events.lock().unwrap();
    assert_eq!(events.len(), 2, "both pending events reach the service log");
    assert_eq!(events[0]["message"], "runnel_iceberg_publication_pending");
    assert_eq!(events[0]["table"], "lake.surveys");
    assert_eq!(events[0]["reason"], "catalog_unavailable");
    assert_eq!(events[1]["message"], "runnel_events_publication");
    assert_eq!(events[1]["pending"], true);
    assert!(
        !events
            .iter()
            .any(|event| event.to_string().contains("secret-canary"))
    );
}

#[test]
fn status_requests_accept_only_one_canonical_run_id() {
    let id = "00000000-0000-5000-8000-000000000000";
    assert_eq!(
        status_run_id(&format!("/status?run_id={id}")),
        Some(id.into())
    );
    assert_eq!(
        status_run_id("/status?run_id=00000000-0000-5000-8000-00000000000A"),
        Some("00000000-0000-5000-8000-00000000000a".into())
    );
    for url in [
        "/status",
        "/status?",
        "/status?run_id=",
        "/status?run_id=not-a-uuid",
        "/status?run_id=00000000-0000-5000-8000-000000000000&x=1",
        "/status?other=00000000-0000-5000-8000-000000000000",
    ] {
        assert_eq!(status_run_id(url), None, "{url}");
    }
}

#[test]
fn status_without_a_run_id_lists_the_newest_runs_and_reads_one_optional_limit() {
    assert_eq!(status_list_limit("/status"), Some(None));
    assert_eq!(status_list_limit("/status?limit=25"), Some(Some(25)));
    for url in [
        "/status?",
        "/status?limit=",
        "/status?limit=ten",
        "/status?limit=-1",
        "/status?limit=5&x=1",
        "/status?run_id=00000000-0000-5000-8000-000000000000",
        "/statuses",
    ] {
        assert_eq!(status_list_limit(url), None, "{url}");
    }
    // One run and the list never share a request.
    assert_eq!(status_run_id("/status"), None);
}

#[test]
fn an_invalid_status_request_is_rejected_without_running_anything() {
    let response = service_response(
        "GET /status?run_id=nope HTTP/1.1\r\nHost: localhost\r\n\r\n",
        |_, _| panic!("a status lookup must not start a run"),
    );
    assert!(
        response.starts_with("HTTP/1.1 400 Bad Request"),
        "{response}"
    );
    assert!(response.contains("run_id_invalid"));
}

#[test]
fn status_output_maps_to_http_without_echoing_unknown_content() {
    let (status, body) = project_status_output(Some(0), br#"{"run_id":"r","state":"pending"}"#);
    assert_eq!(status, 200);
    assert!(String::from_utf8_lossy(&body).contains("\"state\":\"pending\""));
    assert_eq!(project_status_output(Some(1), b"{}").0, 404);
    let (status, body) = project_status_output(Some(2), b"secret-config-contents");
    assert_eq!(status, 502);
    assert!(!String::from_utf8_lossy(&body).contains("secret"));
    assert_eq!(project_status_output(Some(0), b"not json").0, 502);
    assert_eq!(project_status_output(None, b"{}").0, 502);
}

#[test]
fn a_path_that_only_starts_with_status_is_not_found() {
    let response = service_response(
        "GET /statusx?run_id=00000000-0000-5000-8000-000000000000 HTTP/1.1\r\nHost: localhost\r\n\r\n",
        |_, _| panic!("a lookalike path must not run anything"),
    );
    assert!(response.starts_with("HTTP/1.1 404 Not Found"), "{response}");
}

#[test]
fn a_stopping_service_waits_for_the_run_in_flight() {
    let (server, address) = test_listener();
    let (started, started_rx) = std::sync::mpsc::channel();
    let finished = Arc::new(AtomicBool::new(false));
    let finished_runner = Arc::clone(&finished);
    let runner: Arc<RunRunner> = Arc::new(move |key, _| {
        started.send(()).unwrap();
        thread::sleep(Duration::from_millis(300));
        finished_runner.store(true, Ordering::SeqCst);
        (
            200,
            serde_json::to_vec(&serde_json::json!({"run_id":key,"status":"cancelled"})).unwrap(),
        )
    });
    let stop = Arc::new(AtomicBool::new(false));
    let stop_server = Arc::clone(&stop);
    let server_thread = thread::spawn(move || {
        serve_requests(
            server,
            Arc::new(test_serve_args()),
            stop_server,
            runner,
            &Children::default(),
            SHUTDOWN_GRACE,
            MAX_IN_FLIGHT_REQUESTS,
        );
    });
    let client = thread::spawn(move || http_request(address, "in-flight"));
    started_rx.recv().unwrap();
    stop.store(true, Ordering::SeqCst);
    server_thread.join().unwrap();
    assert!(
        finished.load(Ordering::SeqCst),
        "the service returned before its run did"
    );
    assert!(client.join().unwrap().starts_with("HTTP/1.1 200 OK"));
}

/// A child that writes its pid to a file and exits 7 on SIGTERM, as `runnel run` stops on one.
#[cfg(unix)]
fn trapping_child() -> (ProcessCommand, std::path::PathBuf) {
    let pid_file = std::env::temp_dir().join(format!("runnel-serve-child-{}", Uuid::new_v4()));
    let script = format!(
        "trap 'exit 7' TERM; printf '%s' $$ > '{}'; while :; do sleep 0.05; done",
        pid_file.display()
    );
    let mut command = ProcessCommand::new("sh");
    command.args(["-c", &script]);
    (command, pid_file)
}

#[cfg(unix)]
fn child_pid(pid_file: &std::path::Path) -> u32 {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if let Ok(text) = std::fs::read_to_string(pid_file)
            && let Ok(pid) = text.trim().parse()
        {
            let _ = std::fs::remove_file(pid_file);
            return pid;
        }
        assert!(Instant::now() < deadline, "the child never started");
        thread::sleep(Duration::from_millis(20));
    }
}

#[cfg(unix)]
#[test]
fn a_child_gets_the_sigterm_and_leaves_the_registry_when_it_ends() {
    let children = Arc::new(Children::default());
    let (mut command, pid_file) = trapping_child();
    let child_children = Arc::clone(&children);
    let child =
        thread::spawn(move || service_child_output(&mut command, &child_children, |_| {}).unwrap());
    let pid = child_pid(&pid_file);
    assert!(children.pids.lock().unwrap().contains(&pid));
    children.terminate_all();
    let output = child.join().unwrap();
    assert_eq!(output.status.code(), Some(7));
    assert!(children.pids.lock().unwrap().is_empty());
}

#[cfg(unix)]
#[test]
fn a_child_started_after_shutdown_began_is_told_to_stop_at_once() {
    let children = Arc::new(Children::default());
    children.terminate_all();
    let (mut command, pid_file) = trapping_child();
    let child_children = Arc::clone(&children);
    let child =
        thread::spawn(move || service_child_output(&mut command, &child_children, |_| {}).unwrap());
    let output = child.join().unwrap();
    let _ = std::fs::remove_file(&pid_file);
    // Signalled before or after its trap was set: either way it ended without being asked twice.
    assert!(!output.status.success());
}

#[test]
fn a_stopping_service_gives_up_on_a_run_after_its_grace() {
    let (server, address) = test_listener();
    let (started, started_rx) = std::sync::mpsc::channel();
    let runner: Arc<RunRunner> = Arc::new(move |key, _| {
        started.send(()).unwrap();
        thread::sleep(Duration::from_secs(3));
        (200, format!(r#"{{"run_id":"{key}"}}"#).into_bytes())
    });
    let stop = Arc::new(AtomicBool::new(false));
    let stop_server = Arc::clone(&stop);
    let server_thread = thread::spawn(move || {
        let began = Instant::now();
        serve_requests(
            server,
            Arc::new(test_serve_args()),
            stop_server,
            runner,
            &Children::default(),
            Duration::from_millis(200),
            MAX_IN_FLIGHT_REQUESTS,
        );
        began.elapsed()
    });
    let _client = thread::spawn(move || http_request(address, "hung"));
    started_rx.recv().unwrap();
    stop.store(true, Ordering::SeqCst);
    assert!(server_thread.join().unwrap() < Duration::from_secs(2));
}

#[test]
fn a_successful_bigquery_run_returns_its_outputs_without_other_fields() {
    let raw = br#"{"run_id":"run-1","status":"succeeded","bigquery_outputs":[{"stream":"items","project":"p","dataset":"d","table":"t","records":3,"query":"SELECT secret"}],"diagnostics":{"token":"secret"}}"#;
    let (status, body) = project_service_output(true, raw, b"");
    assert_eq!(status, 200);
    let value: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(
        value["bigquery_outputs"],
        serde_json::json!([{"stream":"items","project":"p","dataset":"d","table":"t","records":3}])
    );
    assert!(!String::from_utf8(body).unwrap().contains("secret"));
}

#[test]
fn a_busy_service_refuses_another_run_without_starting_it() {
    let slots = Arc::new(RunSlots::new(1));
    let _occupied = slots.try_acquire().unwrap();
    let response = service_response_with_slots(RUN_REQUEST, &slots, |_, _| {
        panic!("a refused request must not start a run")
    });
    assert!(
        response.starts_with("HTTP/1.1 503 Service Unavailable"),
        "{response}"
    );
    assert!(response.contains("Retry-After: 5"), "{response}");
    assert!(
        response.ends_with(r#"{"code":"service_busy"}"#),
        "{response}"
    );
}

#[test]
fn a_request_is_validated_before_it_asks_for_a_slot() {
    let slots = Arc::new(RunSlots::new(1));
    let _occupied = slots.try_acquire().unwrap();
    let response = service_response_with_slots(
        "POST /run HTTP/1.1\r\nHost: localhost\r\nx-runnel-idempotency-key: bad key\r\n\r\n",
        &slots,
        |_, _| panic!("invalid request must not run"),
    );
    assert!(
        response.starts_with("HTTP/1.1 400 Bad Request"),
        "{response}"
    );
}

#[test]
fn a_run_frees_its_slot_before_it_answers_whatever_its_outcome() {
    let slots = Arc::new(RunSlots::new(1));
    for status in [200, 502, 500] {
        let probe = Arc::clone(&slots);
        let response = service_response_with_slots(RUN_REQUEST, &slots, move |_, _| {
            assert!(probe.try_acquire().is_none(), "the run holds the slot");
            (status, b"{}".to_vec())
        });
        assert!(response.contains(&status.to_string()), "{response}");
        // The client has its answer: the next request must find the slot free.
        assert!(slots.try_acquire().is_some(), "slot leaked after {status}");
    }
}

#[test]
fn a_run_that_panics_frees_its_slot_and_is_answered() {
    let slots = Arc::new(RunSlots::new(1));
    let response =
        service_response_with_slots(RUN_REQUEST, &slots, |_, _| panic!("run thread lost"));
    assert!(response.starts_with("HTTP/1.1 500"), "{response}");
    assert!(response.contains("runtime_unavailable"), "{response}");
    assert!(slots.try_acquire().is_some());
}

#[test]
fn slots_never_admit_more_than_their_limit() {
    let slots = RunSlots::new(2);
    let first = slots.try_acquire().unwrap();
    let _second = slots.try_acquire().unwrap();
    assert!(slots.try_acquire().is_none());
    drop(first);
    let _third = slots.try_acquire().unwrap();
    assert!(slots.try_acquire().is_none());
}

#[test]
fn a_saturated_service_stays_responsive_and_recovers_when_its_run_ends() {
    use std::sync::mpsc;
    let (server, address) = test_listener();
    let (started, started_rx) = mpsc::channel();
    let (release, release_rx) = mpsc::channel::<()>();
    let release_rx = Mutex::new(release_rx);
    let spawned = Arc::new(AtomicU64::new(0));
    let spawned_runner = Arc::clone(&spawned);
    let runner: Arc<RunRunner> = Arc::new(move |key, _| {
        spawned_runner.fetch_add(1, Ordering::SeqCst);
        match key {
            "first" => {
                started.send(()).unwrap();
                release_rx.lock().unwrap().recv().unwrap();
                (200, br#"{"status":"succeeded"}"#.to_vec())
            }
            "failing" => (502, br#"{"code":"execution_failed"}"#.to_vec()),
            _ => (200, br#"{"status":"succeeded"}"#.to_vec()),
        }
    });
    let stop = Arc::new(AtomicBool::new(false));
    let stop_server = Arc::clone(&stop);
    let server_thread = thread::spawn(move || {
        serve_requests(
            server,
            Arc::new(test_serve_args()),
            stop_server,
            runner,
            &Children::default(),
            SHUTDOWN_GRACE,
            MAX_IN_FLIGHT_REQUESTS,
        );
    });
    let first = thread::spawn(move || http_request(address, "first"));
    started_rx.recv().unwrap();

    assert!(http_request(address, "second").starts_with("HTTP/1.1 503"));
    assert_eq!(
        spawned.load(Ordering::SeqCst),
        1,
        "a refused run was started"
    );
    let status = {
        use std::io::Write;
        let mut client = std::net::TcpStream::connect(address).unwrap();
        write!(
            client,
            "GET /status?run_id=nope HTTP/1.1\r\nHost: localhost\r\n\r\n"
        )
        .unwrap();
        read_http_response(client)
    };
    assert!(status.starts_with("HTTP/1.1 400"), "{status}");

    release.send(()).unwrap();
    assert!(first.join().unwrap().starts_with("HTTP/1.1 200"));
    assert!(http_request(address, "failing").starts_with("HTTP/1.1 502"));
    assert!(http_request(address, "after-failure").starts_with("HTTP/1.1 200"));
    stop.store(true, Ordering::SeqCst);
    server_thread.join().unwrap();
}

#[test]
fn the_active_run_limit_defaults_to_one_and_rejects_zero() {
    use clap::Parser;
    #[derive(Parser)]
    struct Probe {
        #[command(flatten)]
        serve: ServeArgs,
    }
    assert_eq!(
        Probe::try_parse_from(["probe"])
            .unwrap()
            .serve
            .max_active_runs,
        1
    );
    assert_eq!(
        Probe::try_parse_from(["probe", "--max-active-runs", "3"])
            .unwrap()
            .serve
            .max_active_runs,
        3
    );
    assert!(Probe::try_parse_from(["probe", "--max-active-runs", "0"]).is_err());
}

#[cfg(unix)]
#[test]
fn service_forwards_the_runs_peak_resident_set() {
    let events = Arc::new(std::sync::Mutex::new(Vec::new()));
    let observed = Arc::clone(&events);
    let mut command = ProcessCommand::new("sh");
    command.args(["-c", r#"printf '%s\n' '{"message":"runnel_run_lifecycle","run_id":"r1","phase":"run","state":"succeeded","process_peak_rss_kib":123456,"diagnostics":"secret-canary"}' >&2"#]);
    service_child_output(&mut command, &Children::default(), move |event| {
        observed.lock().unwrap().push(event);
    })
    .unwrap();
    let events = events.lock().unwrap();
    assert_eq!(events[0]["process_peak_rss_kib"], 123_456);
    assert!(!events[0].to_string().contains("secret-canary"));
}

#[test]
fn a_run_child_gets_its_share_of_the_service_resources() {
    use clap::Parser;
    #[derive(Parser)]
    struct Probe {
        #[command(flatten)]
        serve: ServeArgs,
    }
    let args = Probe::try_parse_from([
        "probe",
        "--pipeline",
        "c.yaml",
        "--max-active-runs",
        "2",
        "--memory-limit-bytes",
        "536870912",
    ])
    .unwrap()
    .serve;
    let command = run_command("runnel".into(), "key-1", &args).unwrap();
    let arguments: Vec<_> = command
        .get_args()
        .map(|argument| argument.to_string_lossy().into_owned())
        .collect();
    assert_eq!(
        arguments,
        [
            "run",
            "--pipeline",
            "c.yaml",
            "--idempotency-key=key-1",
            "--memory-limit-bytes",
            "268435456",
            "--json"
        ]
    );
    // Without a complete input configuration there is no child to start.
    assert!(run_command("runnel".into(), "key-1", &test_serve_args_without_inputs()).is_none());
}

fn test_serve_args_without_inputs() -> ServeArgs {
    ServeArgs {
        pipeline: None,
        ..test_serve_args()
    }
}

#[test]
fn service_hands_a_pipeline_document_alone_to_its_run_child() {
    // `run --pipeline <document>` is the one-document form. The service accepts the same
    // form at startup, so its child must receive it, or every request fails before a run.
    let args = test_serve_args();
    let command = run_command("runnel".into(), "key-1", &args)
        .expect("a pipeline document alone is a complete input");
    let arguments: Vec<_> = command
        .get_args()
        .map(|argument| argument.to_string_lossy().into_owned())
        .collect();
    assert_eq!(&arguments[..3], ["run", "--pipeline", "pipeline.yaml"]);
    assert!(!arguments.iter().any(|argument| argument == "--source"));
    assert!(!arguments.iter().any(|argument| argument == "--destination"));
}

#[test]
fn a_key_that_starts_with_a_dash_reaches_the_child_as_one_argument_not_an_option() {
    let command = run_command("runnel".into(), "-v", &test_serve_args()).unwrap();
    let arguments: Vec<_> = command
        .get_args()
        .map(|argument| argument.to_string_lossy().into_owned())
        .collect();
    assert!(
        arguments.contains(&"--idempotency-key=-v".to_owned()),
        "{arguments:?}"
    );
    assert!(!arguments.contains(&"--idempotency-key".to_owned()));
    assert!(!arguments.contains(&"-v".to_owned()));
}

const PUBSUB_ENVELOPE: &str = r#"{"message":{"data":"not decoded, idempotency-key=manual","messageId":"1234567890","attributes":{"idempotency_key":"manual"},"publishTime":"2026-11-16T10:00:00Z"},"subscription":"projects/example/subscriptions/derived"}"#;

fn pubsub_request(body: &str) -> String {
    format!(
        "POST /pubsub HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    )
}

/// An envelope of exactly `length` bytes whose message ID is `1`.
fn pubsub_envelope_of_length(length: usize) -> String {
    let frame = r#"{"message":{"data":"","messageId":"1"}}"#;
    format!(
        r#"{{"message":{{"data":"{}","messageId":"1"}}}}"#,
        "a".repeat(length - frame.len())
    )
}

#[test]
fn a_pubsub_push_runs_under_its_message_id_key_and_ignores_data_and_attributes() {
    let response = service_response(&pubsub_request(PUBSUB_ENVELOPE), |key, args| {
        assert_eq!(key, "pubsub-1234567890");
        assert_eq!(args.pipeline, Some(PathBuf::from("pipeline.yaml")));
        (
            200,
            br#"{"run_id":"run-1","status":"succeeded","records":0}"#.to_vec(),
        )
    });
    assert!(response.starts_with("HTTP/1.1 200 OK"), "{response}");
    assert!(response.contains(r#""status":"succeeded""#), "{response}");
}

#[test]
fn a_redelivered_pubsub_message_asks_for_the_same_run() {
    let keys = Arc::new(Mutex::new(Vec::new()));
    let observed = Arc::clone(&keys);
    let request = pubsub_request(PUBSUB_ENVELOPE);
    let mut responses = Vec::new();
    for _ in 0..2 {
        let observed = Arc::clone(&observed);
        responses.push(service_response(&request, move |key, _| {
            observed.lock().unwrap().push(key.to_owned());
            (
                200,
                serde_json::to_vec(&serde_json::json!({"run_id": key, "status": "succeeded"}))
                    .unwrap(),
            )
        }));
    }
    let keys = keys.lock().unwrap();
    assert_eq!(*keys, ["pubsub-1234567890", "pubsub-1234567890"]);
    for response in &responses {
        assert!(response.starts_with("HTTP/1.1 200 OK"), "{response}");
        assert!(
            response.contains(r#""run_id":"pubsub-1234567890""#),
            "{response}"
        );
    }
}

#[test]
fn an_invalid_pubsub_envelope_is_refused_without_running() {
    let invalid = [
        "not json".to_string(),
        "[]".to_string(),
        "{}".to_string(),
        r#"{"message":"1234"}"#.to_string(),
        r#"{"message":{}}"#.to_string(),
        r#"{"message":{"messageId":7}}"#.to_string(),
        r#"{"message":{"messageId":""}}"#.to_string(),
        r#"{"message":{"messageId":"has space"}}"#.to_string(),
        format!(r#"{{"message":{{"messageId":"{}"}}}}"#, "9".repeat(122)),
        r#"{"message":{"messageId":"1","attributes":["kind"]}}"#.to_string(),
        r#"{"message":{"messageId":"1","attributes":{"kind":7}}}"#.to_string(),
        r#"{"message":{"messageId":"1","data":5}}"#.to_string(),
        r#"{"message":{"messageId":"1"},"subscription":5}"#.to_string(),
    ];
    for body in invalid {
        let response = service_response(&pubsub_request(&body), |_, _| {
            panic!("an invalid envelope must not run")
        });
        assert!(
            response.starts_with("HTTP/1.1 400 Bad Request"),
            "{body}: {response}"
        );
        assert!(response.contains("envelope_invalid"), "{body}: {response}");
    }
}

#[test]
fn a_pubsub_envelope_at_the_limit_runs_and_one_byte_more_is_refused() {
    let at_limit = pubsub_envelope_of_length(PUBSUB_ENVELOPE_LIMIT);
    let response = service_response(&pubsub_request(&at_limit), |_, _| {
        (200, br#"{"status":"succeeded"}"#.to_vec())
    });
    assert!(response.starts_with("HTTP/1.1 200 OK"), "{response}");

    let over = pubsub_envelope_of_length(PUBSUB_ENVELOPE_LIMIT + 1);
    let response = service_response(&pubsub_request(&over), |_, _| {
        panic!("an oversized envelope must not run")
    });
    assert!(
        response.starts_with("HTTP/1.1 400 Bad Request"),
        "{response}"
    );
    assert!(response.contains("envelope_too_large"), "{response}");
}

/// Runs `future` on a current-thread runtime with timers, as `serve` does.
fn block_on<F: std::future::Future>(future: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(future)
}

#[test]
fn the_pubsub_body_read_never_takes_more_than_the_limit_plus_one_frame() {
    use hyper::body::{Body, Bytes, Frame};
    use std::pin::Pin;
    use std::task::{Context, Poll};
    /// A body that never ends, counting what the reader takes from it.
    struct Endless {
        taken: usize,
    }
    impl Body for Endless {
        type Data = Bytes;
        type Error = std::convert::Infallible;
        fn poll_frame(
            mut self: Pin<&mut Self>,
            _: &mut Context<'_>,
        ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
            self.taken += 1024;
            Poll::Ready(Some(Ok(Frame::data(Bytes::from(vec![b'a'; 1024])))))
        }
    }
    let mut endless = Endless { taken: 0 };
    let refused = block_on(routes::read_limited(
        &mut endless,
        PUBSUB_ENVELOPE_LIMIT,
        Duration::from_secs(5),
    ));
    assert_eq!(refused, Err("envelope_too_large"));
    assert!(
        endless.taken <= PUBSUB_ENVELOPE_LIMIT + 1024,
        "took {}",
        endless.taken
    );
}

#[test]
fn a_busy_service_refuses_a_pubsub_push_without_running_it() {
    let slots = Arc::new(RunSlots::new(1));
    let _occupied = slots.try_acquire().unwrap();
    let response = service_response_with_slots(&pubsub_request(PUBSUB_ENVELOPE), &slots, |_, _| {
        panic!("a refused push must not start a run")
    });
    assert!(
        response.starts_with("HTTP/1.1 503 Service Unavailable"),
        "{response}"
    );
    assert!(response.contains("Retry-After: 5"), "{response}");
    assert!(
        response.ends_with(r#"{"code":"service_busy"}"#),
        "{response}"
    );
}

#[test]
fn a_failed_pubsub_run_answers_an_error_status_so_pubsub_redelivers() {
    let response = service_response(&pubsub_request(PUBSUB_ENVELOPE), |_, _| {
        (502, br#"{"code":"execution_failed"}"#.to_vec())
    });
    assert!(response.starts_with("HTTP/1.1 502"), "{response}");
}

#[test]
fn run_still_refuses_a_request_body() {
    let response = service_response(
        "POST /run HTTP/1.1\r\nHost: localhost\r\nContent-Length: 2\r\n\r\n{}",
        |_, _| panic!("a /run with a body must not run"),
    );
    assert!(
        response.starts_with("HTTP/1.1 400 Bad Request"),
        "{response}"
    );
    assert!(response.contains("invalid_request"), "{response}");
}

/// What `runnel run --json` prints for a run that failed on its first delivery.
const FIRST_FAILURE_JSON: &[u8] = br#"{"run_id":"pubsub-run","status":"failed","reused":false,"run_record":null,"outputs":[],"error_code":"execution_failed"}"#;

/// The same run asked for again: the stored outcome, marked reused.
const REUSED_FAILURE_JSON: &[u8] = br#"{"run_id":"pubsub-run","status":"failed","reused":true,"run_record":null,"outputs":[],"error_code":"execution_failed"}"#;

#[test]
fn the_first_failure_of_a_pubsub_run_still_answers_an_error_status() {
    let response = service_response(&pubsub_request(PUBSUB_ENVELOPE), |_, _| {
        project_service_output(false, FIRST_FAILURE_JSON, b"")
    });
    assert!(response.starts_with("HTTP/1.1 502"), "{response}");
    assert!(response.contains("execution_failed"), "{response}");
}

#[test]
fn a_redelivery_of_a_stored_failure_is_acknowledged_with_a_distinct_code() {
    let response = service_response(&pubsub_request(PUBSUB_ENVELOPE), |_, _| {
        project_service_output(false, REUSED_FAILURE_JSON, b"")
    });
    assert!(response.starts_with("HTTP/1.1 200 OK"), "{response}");
    assert!(
        response.ends_with(r#"{"code":"run_already_failed","run_id":"pubsub-run"}"#),
        "{response}"
    );
}

#[test]
fn a_redelivery_of_a_stored_cancellation_is_acknowledged_too() {
    let cancelled = br#"{"run_id":"pubsub-run","status":"cancelled","reused":true,"run_record":null,"outputs":[],"error_code":"cancelled"}"#;
    let response = service_response(&pubsub_request(PUBSUB_ENVELOPE), |_, _| {
        project_service_output(false, cancelled, b"")
    });
    assert!(response.starts_with("HTTP/1.1 200 OK"), "{response}");
    assert!(response.contains("run_already_failed"), "{response}");
}

#[test]
fn a_post_run_for_a_stored_failure_keeps_its_error_status() {
    // The documented contract (docs/operations/cloud-run-scheduling.md and run-status-and-logs.md):
    // only `POST /pubsub` turns a stored failure into `200 run_already_failed`, because Pub/Sub
    // would redeliver a `502` until the dead-letter queue. `POST /run` is asked by a caller that
    // reads the status, so a stored failure or cancellation of its key stays a `502` with the run's
    // own code, and the body says the outcome was reused.
    let cancelled = br#"{"run_id":"pubsub-run","status":"cancelled","reused":true,"run_record":null,"outputs":[],"error_code":"cancelled"}"#;
    for (stored, status, code) in [
        (REUSED_FAILURE_JSON, "failed", "execution_failed"),
        (&cancelled[..], "cancelled", "cancelled"),
    ] {
        let response = service_response(RUN_REQUEST, |_, _| {
            project_service_output(false, stored, b"")
        });
        assert!(response.starts_with("HTTP/1.1 502"), "{response}");
        assert!(response.contains(r#""reused":true"#), "{response}");
        assert!(
            response.contains(&format!(r#""status":"{status}""#)),
            "{response}"
        );
        assert!(
            response.contains(&format!(r#""code":"{code}""#)),
            "{response}"
        );
        assert!(!response.contains("run_already_failed"), "{response}");
    }
}

#[test]
fn a_pubsub_key_asked_through_post_run_gets_the_stored_failure_as_an_error() {
    // `pubsub-<messageId>` shares the key namespace with `POST /run`: the same stored run answers
    // `200 run_already_failed` on `/pubsub` and `502` on `/run`.
    let stored = |_: &str, _: &ServeArgs| project_service_output(false, REUSED_FAILURE_JSON, b"");
    let through_run = service_response(
        "POST /run HTTP/1.1\r\nHost: localhost\r\nx-runnel-idempotency-key: pubsub-1234567890\r\nContent-Length: 0\r\n\r\n",
        stored,
    );
    assert!(through_run.starts_with("HTTP/1.1 502"), "{through_run}");
    let through_pubsub = service_response(&pubsub_request(PUBSUB_ENVELOPE), stored);
    assert!(
        through_pubsub.starts_with("HTTP/1.1 200 OK"),
        "{through_pubsub}"
    );
}

#[test]
fn a_redelivery_of_a_stored_success_keeps_its_outcome() {
    let succeeded = br#"{"run_id":"pubsub-run","status":"succeeded","reused":true,"run_record":null,"outputs":[]}"#;
    let response = service_response(&pubsub_request(PUBSUB_ENVELOPE), |_, _| {
        project_service_output(true, succeeded, b"")
    });
    assert!(response.starts_with("HTTP/1.1 200 OK"), "{response}");
    assert!(response.contains(r#""status":"succeeded""#), "{response}");
    assert!(!response.contains("run_already_failed"), "{response}");
}

#[test]
fn the_warning_for_a_redelivered_failure_names_the_outcome_and_no_run_text() {
    let event = redelivered_failure_event("failed");
    assert_eq!(event["severity"], "WARNING");
    assert_eq!(event["message"], "runnel_serve_pubsub_run_failed");
    assert_eq!(event["status"], "failed");
    assert_eq!(event["code"], "run_already_failed");
    assert!(event.get("run_id").is_none(), "{event}");
}

#[test]
fn a_successful_run_whose_output_is_not_json_is_not_answered_ok() {
    let (status, body) = project_service_output(true, b"not json", b"");
    assert_eq!(status, 502);
    assert_eq!(body, br#"{"code":"execution_failed"}"#);
}

#[test]
fn a_redelivery_runs_once_the_first_delivery_has_released_its_slot() {
    // One slot is shared by both deliveries: the second must find it free, not a copy of it.
    let slots = Arc::new(RunSlots::new(1));
    let first = service_response_with_slots(&pubsub_request(PUBSUB_ENVELOPE), &slots, |_, _| {
        (502, br#"{"code":"execution_failed"}"#.to_vec())
    });
    assert!(first.starts_with("HTTP/1.1 502"), "{first}");
    let second = service_response_with_slots(&pubsub_request(PUBSUB_ENVELOPE), &slots, |_, _| {
        (200, br#"{"status":"succeeded"}"#.to_vec())
    });
    assert!(second.starts_with("HTTP/1.1 200 OK"), "{second}");
}

#[test]
fn a_pubsub_push_with_a_chunked_body_is_read_in_full() {
    let body = PUBSUB_ENVELOPE;
    let (head, tail) = body.split_at(body.len() / 2);
    let request = format!(
        "POST /pubsub HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\n\r\n{:x}\r\n{head}\r\n{:x}\r\n{tail}\r\n0\r\n\r\n",
        head.len(),
        tail.len()
    );
    let response = service_response(&request, |key, _| {
        assert_eq!(key, "pubsub-1234567890");
        (200, br#"{"status":"succeeded"}"#.to_vec())
    });
    assert!(response.starts_with("HTTP/1.1 200 OK"), "{response}");
}

#[test]
fn a_pubsub_body_that_trickles_past_its_deadline_is_refused() {
    use hyper::body::{Body, Bytes, Frame};
    use std::pin::Pin;
    use std::task::{Context, Poll};
    /// A body that delivers one byte at a time, slowly, and never ends.
    struct Trickle {
        sleep: Pin<Box<tokio::time::Sleep>>,
    }
    impl Body for Trickle {
        type Data = Bytes;
        type Error = std::convert::Infallible;
        fn poll_frame(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
        ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
            if self.sleep.as_mut().poll(cx).is_pending() {
                return Poll::Pending;
            }
            let next = tokio::time::Instant::now() + Duration::from_millis(20);
            self.sleep.as_mut().reset(next);
            Poll::Ready(Some(Ok(Frame::data(Bytes::from_static(b"a")))))
        }
    }
    use std::future::Future;
    let began = Instant::now();
    let refused = block_on(async {
        let trickle = Trickle {
            sleep: Box::pin(tokio::time::sleep(Duration::ZERO)),
        };
        routes::read_limited(trickle, PUBSUB_ENVELOPE_LIMIT, Duration::from_millis(100)).await
    });
    assert_eq!(refused, Err("envelope_timeout"));
    assert!(began.elapsed() >= Duration::from_millis(100));
    assert!(began.elapsed() < Duration::from_secs(5));
}

#[test]
fn a_saturated_service_still_answers_status_lookups() {
    let (server, address) = test_listener();
    let (started, started_rx) = std::sync::mpsc::channel();
    let (release, release_rx) = std::sync::mpsc::channel::<()>();
    let release_rx = Mutex::new(release_rx);
    let runner: Arc<RunRunner> = Arc::new(move |key, _| {
        started.send(()).unwrap();
        release_rx.lock().unwrap().recv().unwrap();
        (200, format!(r#"{{"run_id":"{key}"}}"#).into_bytes())
    });
    let stop = Arc::new(AtomicBool::new(false));
    let stop_server = Arc::clone(&stop);
    let server_thread = thread::spawn(move || {
        serve_requests(
            server,
            Arc::new(ServeArgs {
                max_active_runs: 2,
                ..test_serve_args()
            }),
            stop_server,
            runner,
            &Children::default(),
            SHUTDOWN_GRACE,
            1,
        );
    });
    // One run holds the only handler, as a stalled push would. A status lookup must still be answered.
    let held = thread::spawn(move || http_request(address, "held"));
    started_rx.recv().unwrap();
    let status = {
        use std::io::Write;
        let mut client = std::net::TcpStream::connect(address).unwrap();
        write!(
            client,
            "GET /status?run_id=00000000-0000-5000-8000-000000000000 HTTP/1.1\r\nHost: localhost\r\n\r\n"
        )
        .unwrap();
        read_http_response(client)
    };
    assert!(
        !status.contains("service_busy"),
        "a saturated service refused a status lookup: {status}"
    );
    release.send(()).unwrap();
    assert!(held.join().unwrap().starts_with("HTTP/1.1 200"));
    stop.store(true, Ordering::SeqCst);
    server_thread.join().unwrap();
}

/// One `GET` of `path` from a live service, and its whole answer.
fn get_request(address: std::net::SocketAddr, path: &str) -> String {
    use std::io::Write;
    let mut client = std::net::TcpStream::connect(address).unwrap();
    write!(client, "GET {path} HTTP/1.1\r\nHost: localhost\r\n\r\n").unwrap();
    read_http_response(client)
}

#[test]
fn a_saturated_service_still_answers_both_health_probes() {
    let (server, address) = test_listener();
    let (started, started_rx) = std::sync::mpsc::channel();
    let (release, release_rx) = std::sync::mpsc::channel::<()>();
    let release_rx = Mutex::new(release_rx);
    let runner: Arc<RunRunner> = Arc::new(move |key, _| {
        started.send(()).unwrap();
        release_rx.lock().unwrap().recv().unwrap();
        (200, format!(r#"{{"run_id":"{key}"}}"#).into_bytes())
    });
    let stop = Arc::new(AtomicBool::new(false));
    let stop_server = Arc::clone(&stop);
    let server_thread = thread::spawn(move || {
        serve_requests(
            server,
            Arc::new(ServeArgs {
                max_active_runs: 1,
                ..test_serve_args()
            }),
            stop_server,
            runner,
            &Children::default(),
            SHUTDOWN_GRACE,
            1,
        );
    });
    // The only request handler and the only run slot are taken by a stalled push.
    let held = thread::spawn(move || http_request(address, "held"));
    started_rx.recv().unwrap();
    let refused = http_request(address, "refused");
    assert!(
        refused.contains("service_busy"),
        "the saturation did not hold: {refused}"
    );
    for path in ["/healthz", "/readyz"] {
        let answer = get_request(address, path);
        assert!(
            answer.starts_with("HTTP/1.1 200 OK"),
            "{path} is not answered while the service is saturated: {answer}"
        );
    }
    release.send(()).unwrap();
    assert!(held.join().unwrap().starts_with("HTTP/1.1 200"));
    stop.store(true, Ordering::SeqCst);
    server_thread.join().unwrap();
}

/// One `POST /pubsub` push to a live service, as the subscription sends it.
fn pubsub_post(address: std::net::SocketAddr, body: &str) -> String {
    use std::io::Write;
    let mut client = std::net::TcpStream::connect(address).unwrap();
    client.write_all(pubsub_request(body).as_bytes()).unwrap();
    read_http_response(client)
}

#[test]
fn two_concurrent_deliveries_of_one_message_id_run_once_and_the_second_is_busy() {
    let (server, address) = test_listener();
    let (started, started_rx) = std::sync::mpsc::channel();
    let (release, release_rx) = std::sync::mpsc::channel::<()>();
    let release_rx = Mutex::new(release_rx);
    let runs = Arc::new(AtomicU64::new(0));
    let counted = Arc::clone(&runs);
    let runner: Arc<RunRunner> = Arc::new(move |key, _| {
        counted.fetch_add(1, Ordering::SeqCst);
        started.send(()).unwrap();
        release_rx.lock().unwrap().recv().unwrap();
        (
            200,
            format!(r#"{{"run_id":"{key}","status":"succeeded"}}"#).into_bytes(),
        )
    });
    let stop = Arc::new(AtomicBool::new(false));
    let stop_server = Arc::clone(&stop);
    let server_thread = thread::spawn(move || {
        serve_requests(
            server,
            Arc::new(test_serve_args()),
            stop_server,
            runner,
            &Children::default(),
            SHUTDOWN_GRACE,
            MAX_IN_FLIGHT_REQUESTS,
        );
    });
    // The first delivery holds the service's one run slot while its run is in flight.
    let first = thread::spawn(move || pubsub_post(address, PUBSUB_ENVELOPE));
    started_rx.recv().unwrap();
    // The second delivery of the same message ID arrives while the first run is in flight.
    let second = pubsub_post(address, PUBSUB_ENVELOPE);
    release.send(()).unwrap();
    let first = first.join().unwrap();
    stop.store(true, Ordering::SeqCst);
    server_thread.join().unwrap();
    assert_eq!(
        runs.load(Ordering::SeqCst),
        1,
        "two deliveries of one message ID start one run"
    );
    assert!(second.starts_with("HTTP/1.1 503"), "{second}");
    assert!(
        second.ends_with(r#"{"code":"service_busy"}"#),
        "the second delivery is refused by the run slot, not by the run: {second}"
    );
    assert!(first.starts_with("HTTP/1.1 200"), "{first}");
}

#[test]
fn requests_beyond_the_handler_cap_are_refused_without_a_handler() {
    let (server, address) = test_listener();
    let (started, started_rx) = std::sync::mpsc::channel();
    let (release, release_rx) = std::sync::mpsc::channel::<()>();
    let release_rx = Mutex::new(release_rx);
    // Two run slots, so the slots never refuse the second request: only the handler cap can.
    let runner: Arc<RunRunner> = Arc::new(move |key, _| {
        if key == "held" {
            started.send(()).unwrap();
            release_rx.lock().unwrap().recv().unwrap();
        }
        (200, format!(r#"{{"run_id":"{key}"}}"#).into_bytes())
    });
    let stop = Arc::new(AtomicBool::new(false));
    let stop_server = Arc::clone(&stop);
    let server_thread = thread::spawn(move || {
        serve_requests(
            server,
            Arc::new(ServeArgs {
                max_active_runs: 2,
                ..test_serve_args()
            }),
            stop_server,
            runner,
            &Children::default(),
            SHUTDOWN_GRACE,
            1,
        );
    });
    let held = thread::spawn(move || http_request(address, "held"));
    started_rx.recv().unwrap();
    // The one handler is held, so the accept loop refuses the next request itself.
    let refused = http_request(address, "beyond-cap");
    assert!(refused.starts_with("HTTP/1.1 503"), "{refused}");
    assert!(refused.ends_with(r#"{"code":"service_busy"}"#), "{refused}");
    release.send(()).unwrap();
    assert!(held.join().unwrap().starts_with("HTTP/1.1 200"));
    stop.store(true, Ordering::SeqCst);
    server_thread.join().unwrap();
}

#[test]
fn an_idle_run_answers_200_and_keeps_its_idle_flag_for_run_and_pubsub() {
    let raw = br#"{"run_id":"run-1","status":"succeeded","reused":false,"idle":true,"published":{"iceberg_snapshots":1,"events":2},"run_record":null,"outputs":[]}"#;
    let (status, body) = project_service_output(true, raw, b"");
    assert_eq!(status, 200);
    let value: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(value["idle"], true);
    assert_eq!(
        value["published"],
        serde_json::json!({"iceberg_snapshots": 1, "events": 2})
    );
    assert_eq!(value["status"], "succeeded");
    assert_eq!(value["run_record"], serde_json::Value::Null);
    // A Pub/Sub push acknowledges it as any success.
    let (status, answer) = pubsub_answer(status, body.clone());
    assert_eq!((status, answer), (200, body));
}

/// Limits short enough for a test to wait out; the caps keep their documented values.
fn short_limits() -> ServerLimits {
    ServerLimits {
        header_read: Duration::from_millis(300),
        body_read: Duration::from_millis(300),
        request_total: Duration::from_secs(5),
        keep_alive_idle: Duration::from_millis(300),
        ..ServerLimits::default()
    }
}

/// A server on its own thread, stopped and joined by `finish`.
struct LiveServer {
    address: std::net::SocketAddr,
    stop: Arc<AtomicBool>,
    thread: thread::JoinHandle<()>,
}

impl LiveServer {
    fn start(limits: ServerLimits, runner: Arc<RunRunner>) -> Self {
        let (listener, address) = test_listener();
        let stop = Arc::new(AtomicBool::new(false));
        let stopping = Arc::clone(&stop);
        let thread = thread::spawn(move || {
            serve_with_limits(
                listener,
                Arc::new(ServeArgs {
                    max_active_runs: 2,
                    ..test_serve_args()
                }),
                stopping,
                runner,
                &Children::default(),
                SHUTDOWN_GRACE,
                limits,
            );
        });
        Self {
            address,
            stop,
            thread,
        }
    }

    /// A server whose runner fails the test if a run starts.
    fn without_runs(limits: ServerLimits) -> Self {
        Self::start(limits, Arc::new(|_, _| panic!("no run may start")))
    }

    fn connect(&self) -> std::net::TcpStream {
        let client = std::net::TcpStream::connect(self.address).unwrap();
        client
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        client
    }

    /// Stop the server and wait for it to return.
    fn finish(self) -> Duration {
        let began = Instant::now();
        self.stop.store(true, Ordering::SeqCst);
        self.thread.join().unwrap();
        began.elapsed()
    }
}

/// Everything the server sends until it closes the connection.
fn read_until_closed(mut client: std::net::TcpStream) -> String {
    use std::io::Read;
    client
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let mut bytes = Vec::new();
    let _ = client.read_to_end(&mut bytes);
    String::from_utf8_lossy(&bytes).into_owned()
}

/// A keep-alive `GET`, as a reader on its connection.
fn keep_alive_get(server: &LiveServer, path: &str) -> std::io::BufReader<std::net::TcpStream> {
    use std::io::Write;
    let mut client = server.connect();
    write!(client, "GET {path} HTTP/1.1\r\nHost: localhost\r\n\r\n").unwrap();
    std::io::BufReader::new(client)
}

#[test]
fn a_head_sent_one_byte_at_a_time_is_cut_at_the_header_timeout() {
    let limits = short_limits();
    let server = LiveServer::without_runs(limits);
    let began = Instant::now();
    let client = server.connect();
    let mut writer = client.try_clone().unwrap();
    let done = Arc::new(AtomicBool::new(false));
    let dribbler_done = Arc::clone(&done);
    // The head never ends: a byte every 20 ms, for as long as the server listens. The server's
    // deadline runs from the connection, so the pace of the bytes cannot move it.
    let dribbler = thread::spawn(move || {
        use std::io::Write;
        let head = b"POST /run HTTP/1.1\r\nHost: localhost\r\nX-Padding: ";
        for byte in head.iter().chain(std::iter::repeat(&b'a')) {
            if dribbler_done.load(Ordering::SeqCst) || writer.write_all(&[*byte]).is_err() {
                break;
            }
            thread::sleep(Duration::from_millis(20));
        }
    });
    let answer = read_until_closed(client);
    let waited = began.elapsed();
    done.store(true, Ordering::SeqCst);
    dribbler.join().unwrap();
    assert!(
        answer.starts_with("HTTP/1.1 408 Request Timeout"),
        "{answer}"
    );
    assert!(
        answer.ends_with(r#"{"code":"request_timeout"}"#),
        "{answer}"
    );
    assert!(waited >= limits.header_read, "cut after {waited:?}");
    assert!(waited < Duration::from_secs(5), "cut after {waited:?}");
    server.finish();
}

#[test]
fn a_connection_that_sends_nothing_is_cut_at_the_header_timeout() {
    let limits = short_limits();
    let server = LiveServer::without_runs(limits);
    let began = Instant::now();
    let answer = read_until_closed(server.connect());
    let waited = began.elapsed();
    assert!(
        answer.starts_with("HTTP/1.1 408 Request Timeout"),
        "{answer}"
    );
    assert!(waited >= limits.header_read, "cut after {waited:?}");
    assert!(waited < Duration::from_secs(5), "cut after {waited:?}");
    server.finish();
}

#[test]
fn a_client_that_stalls_on_the_body_is_cut_at_the_body_timeout() {
    use std::io::Write;
    let limits = short_limits();
    let server = LiveServer::without_runs(limits);
    let began = Instant::now();
    let mut client = server.connect();
    // The head is complete, and 10 of the 100 bytes it announces arrive. Nothing follows.
    client
        .write_all(
            b"POST /pubsub HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: 100\r\n\r\n{\"message\"",
        )
        .unwrap();
    let answer = read_http_response(client);
    let waited = began.elapsed();
    assert!(
        answer.starts_with("HTTP/1.1 408 Request Timeout"),
        "{answer}"
    );
    assert!(
        answer.ends_with(r#"{"code":"envelope_timeout"}"#),
        "{answer}"
    );
    assert!(waited >= limits.body_read, "cut after {waited:?}");
    assert!(waited < Duration::from_secs(5), "cut after {waited:?}");
    server.finish();
}

#[test]
fn an_idle_keep_alive_connection_is_closed_quietly_after_the_idle_timeout() {
    use std::io::{Read, Write};
    let limits = short_limits();
    let server = LiveServer::without_runs(limits);
    let mut reader = keep_alive_get(&server, "/healthz");
    assert!(read_response(&mut reader).starts_with("HTTP/1.1 200 OK"));
    // The connection serves a second request, so it was kept alive.
    let began = Instant::now();
    write!(
        reader.get_mut(),
        "GET /healthz HTTP/1.1\r\nHost: localhost\r\n\r\n"
    )
    .unwrap();
    assert!(read_response(&mut reader).starts_with("HTTP/1.1 200 OK"));
    let mut rest = Vec::new();
    reader.read_to_end(&mut rest).unwrap();
    let waited = began.elapsed();
    assert!(rest.is_empty(), "an idle close sends nothing: {rest:?}");
    assert!(waited >= limits.keep_alive_idle, "closed after {waited:?}");
    assert!(waited < Duration::from_secs(5), "closed after {waited:?}");
    server.finish();
}

#[test]
fn a_run_is_not_subject_to_the_read_timeouts() {
    let limits = ServerLimits {
        header_read: Duration::from_millis(150),
        body_read: Duration::from_millis(150),
        request_total: Duration::from_millis(150),
        keep_alive_idle: Duration::from_millis(150),
        ..ServerLimits::default()
    };
    let server = LiveServer::start(
        limits,
        Arc::new(|key, _| {
            thread::sleep(Duration::from_millis(700));
            (200, format!(r#"{{"run_id":"{key}"}}"#).into_bytes())
        }),
    );
    let answer = http_request(server.address, "long-run");
    assert!(answer.starts_with("HTTP/1.1 200 OK"), "{answer}");
    assert!(answer.ends_with(r#"{"run_id":"long-run"}"#), "{answer}");
    server.finish();
}

#[test]
fn saturating_the_connections_still_lets_both_probes_answer() {
    let server = LiveServer::without_runs(ServerLimits::default());
    // 64 connections that send nothing hold every ordinary place.
    let held: Vec<_> = (0..server::MAX_CONNECTIONS)
        .map(|_| server.connect())
        .collect();
    // The reserve of four answers the probes, on connections that stay open.
    let mut reserve = Vec::new();
    for path in ["/healthz", "/readyz", "/healthz", "/readyz"] {
        let mut reader = keep_alive_get(&server, path);
        let answer = read_response(&mut reader);
        assert!(answer.starts_with("HTTP/1.1 200 OK"), "{path}: {answer}");
        reserve.push(reader);
    }
    assert_eq!(reserve.len(), server::PROBE_CONNECTIONS);
    // Every place is taken: the next connection is refused before anything is read from it.
    let refused = read_until_closed(server.connect());
    assert!(
        refused.starts_with("HTTP/1.1 503 Service Unavailable"),
        "{refused}"
    );
    assert!(refused.contains("Retry-After: 5"), "{refused}");
    assert!(refused.ends_with(r#"{"code":"service_busy"}"#), "{refused}");
    drop((held, reserve));
    server.finish();
}

#[test]
fn a_reserve_connection_refuses_everything_but_the_probes() {
    use std::io::Write;
    let server = LiveServer::without_runs(ServerLimits {
        max_connections: 1,
        probe_connections: 1,
        ..ServerLimits::default()
    });
    let _held = server.connect();
    let mut client = server.connect();
    write!(
        client,
        "POST /run HTTP/1.1\r\nHost: localhost\r\nContent-Length: 0\r\n\r\n"
    )
    .unwrap();
    let answer = read_until_closed(client);
    assert!(
        answer.starts_with("HTTP/1.1 503 Service Unavailable"),
        "{answer}"
    );
    assert!(answer.contains("Retry-After: 5"), "{answer}");
    assert!(answer.contains("Connection: close"), "{answer}");
    assert!(answer.ends_with(r#"{"code":"service_busy"}"#), "{answer}");
    server.finish();
}

#[test]
fn a_stopping_service_does_not_wait_for_idle_or_half_sent_connections() {
    use std::io::Write;
    let server = LiveServer::without_runs(ServerLimits::default());
    let _silent = server.connect();
    let mut half_sent = server.connect();
    half_sent.write_all(b"GET /heal").unwrap();
    // Answered on a connection that stays open, so it is idle when the service stops.
    let mut idle = keep_alive_get(&server, "/healthz");
    assert!(read_response(&mut idle).starts_with("HTTP/1.1 200 OK"));
    let waited = server.finish();
    assert!(waited < Duration::from_secs(3), "stopped after {waited:?}");
}

#[test]
fn health_answers_carry_a_json_content_type_and_their_length() {
    let (listener, address) = test_listener();
    let stop = Arc::new(AtomicBool::new(false));
    let stopping = Arc::clone(&stop);
    let server = thread::spawn(move || {
        serve_with_limits(
            listener,
            Arc::new(test_serve_args()),
            stopping,
            Arc::new(|_, _| panic!("no run")),
            &Children::default(),
            SHUTDOWN_GRACE,
            ServerLimits::default(),
        );
    });
    let answer = get_request(address, "/healthz");
    stop.store(true, Ordering::SeqCst);
    server.join().unwrap();
    assert!(answer.starts_with("HTTP/1.1 200 OK\r\n"), "{answer}");
    assert!(
        answer.contains("Content-Type: application/json\r\n"),
        "{answer}"
    );
    assert!(answer.contains("Content-Length: 15\r\n"), "{answer}");
    assert!(answer.ends_with("\r\n\r\n{\"status\":\"ok\"}"), "{answer}");
}

/// A run request's trace context, through the real server and the in-memory span exporter.
#[cfg(feature = "otel")]
mod trace_context {
    use super::*;
    use crate::commands::telemetry::{RunSummary, Telemetry, trace_context};
    use opentelemetry_sdk::metrics::SdkMeterProvider;
    use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider, SpanData};
    use std::io::Write;
    use std::time::SystemTime;

    const HEADER_PARENT: &str = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
    const ATTRIBUTE_PARENT: &str = "00-11111111111111111111111111111111-2222222222222222-01";

    /// A server whose runner does what a `runnel run` child does: it takes the trace context from
    /// the environment of the command the service would start it with, and records its root span.
    fn traced_server() -> (LiveServer, InMemorySpanExporter) {
        let spans = InMemorySpanExporter::default();
        let telemetry = Arc::new(Telemetry::with_providers(
            SdkTracerProvider::builder()
                .with_simple_exporter(spans.clone())
                .build(),
            SdkMeterProvider::builder().build(),
        ));
        let runner: Arc<RunRunner> = Arc::new(move |key, _| {
            let mut command = ProcessCommand::new("runnel");
            trace_context::configure_child(&mut command);
            let environment = |name: &str| {
                command
                    .get_envs()
                    .find(|(variable, _)| *variable == name)
                    .and_then(|(_, value)| value.map(|value| value.to_string_lossy().into_owned()))
            };
            let parent = trace_context::remote_context(
                environment("RUNNEL_TRACEPARENT").as_deref(),
                environment("RUNNEL_TRACESTATE").as_deref(),
            );
            let now = SystemTime::now();
            let trace = telemetry.begin_run_with_parent("orders", key, now, &parent);
            telemetry.finish_run(
                &RunSummary {
                    run_id: "run-1",
                    pipeline_id: "orders",
                    destination_type: "gcs",
                    outcome: "succeeded",
                    error_code: None,
                    started: now,
                    loaded: now,
                    finished: now,
                    records: 0,
                    output_objects: 0,
                    destination_buffer_peak_bytes: None,
                    memory_estimate_peak_bytes: None,
                    process_peak_rss_kib: None,
                },
                trace,
            );
            (200, br#"{"run_id":"run-1","status":"succeeded"}"#.to_vec())
        });
        (LiveServer::start(ServerLimits::default(), runner), spans)
    }

    /// Send `request` and return the answer and the root span of the run it started.
    fn root_span(server: &LiveServer, spans: &InMemorySpanExporter, request: &str) -> SpanData {
        let mut client = server.connect();
        client.write_all(request.as_bytes()).unwrap();
        let answer = read_http_response(client);
        assert!(answer.starts_with("HTTP/1.1 200 OK"), "{answer}");
        let finished = spans.get_finished_spans().unwrap();
        let root = finished
            .iter()
            .rfind(|span| span.name == "runnel.run")
            .expect("the run has a root span")
            .clone();
        spans.reset();
        root
    }

    fn run_request(headers: &str) -> String {
        format!("POST /run HTTP/1.1\r\nHost: localhost\r\nContent-Length: 0\r\n{headers}\r\n")
    }

    fn pubsub_with(headers: &str, attributes: &str) -> String {
        let body = format!(
            r#"{{"message":{{"messageId":"77","attributes":{attributes}}},"subscription":"projects/p/subscriptions/s"}}"#
        );
        format!(
            "POST /pubsub HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\n{headers}\r\n{body}",
            body.len()
        )
    }

    #[test]
    fn a_run_request_with_a_traceparent_runs_under_that_trace() {
        let (server, spans) = traced_server();
        let root = root_span(
            &server,
            &spans,
            &run_request(&format!(
                "traceparent: {HEADER_PARENT}\r\ntracestate: vendor=header\r\n"
            )),
        );
        assert_eq!(
            root.span_context.trace_id().to_string(),
            "4bf92f3577b34da6a3ce929d0e0e4736"
        );
        assert_eq!(root.parent_span_id.to_string(), "00f067aa0ba902b7");
        assert_eq!(root.span_context.trace_state().header(), "vendor=header");
        server.finish();
    }

    #[test]
    fn a_malformed_or_missing_traceparent_starts_a_new_trace() {
        let (server, spans) = traced_server();
        for headers in ["traceparent: not-a-trace\r\n", ""] {
            let root = root_span(&server, &spans, &run_request(headers));
            assert_ne!(
                root.span_context.trace_id().to_string(),
                "4bf92f3577b34da6a3ce929d0e0e4736"
            );
            assert_eq!(root.parent_span_id.to_string(), "0000000000000000");
        }
        server.finish();
    }

    #[test]
    fn on_a_pubsub_push_the_header_wins_over_the_message_attribute() {
        let (server, spans) = traced_server();
        let attributes = format!(r#"{{"traceparent":"{ATTRIBUTE_PARENT}"}}"#);
        // The attribute alone supplies the context.
        let from_attribute = root_span(&server, &spans, &pubsub_with("", &attributes));
        assert_eq!(
            from_attribute.span_context.trace_id().to_string(),
            "11111111111111111111111111111111"
        );
        // A header present beats the attribute.
        let from_header = root_span(
            &server,
            &spans,
            &pubsub_with(&format!("traceparent: {HEADER_PARENT}\r\n"), &attributes),
        );
        assert_eq!(
            from_header.span_context.trace_id().to_string(),
            "4bf92f3577b34da6a3ce929d0e0e4736"
        );
        // A malformed header is ignored and does not fall back to the attribute.
        let malformed = root_span(
            &server,
            &spans,
            &pubsub_with("traceparent: bad\r\n", &attributes),
        );
        assert_eq!(malformed.parent_span_id.to_string(), "0000000000000000");
        assert_ne!(
            malformed.span_context.trace_id().to_string(),
            "11111111111111111111111111111111"
        );
        server.finish();
    }
}

fn service_response_with_auth(request: &str, tokens: &[&str]) -> String {
    service_response_behind(
        request,
        auth::ServeAuth::from_tokens(tokens.iter().copied()).unwrap(),
    )
}

fn service_response_behind(request: &str, auth: auth::ServeAuth) -> String {
    use std::io::Write;
    let (listener, address) = test_listener();
    let stop = Arc::new(AtomicBool::new(false));
    let stopping = Arc::clone(&stop);
    let auth = Some(auth);
    let server = thread::spawn(move || {
        let service = routes::Service::new(
            Arc::new(test_serve_args()),
            Arc::new(|_, _| (200, br#"{"status":"succeeded"}"#.to_vec())),
            stopping,
            test_readiness(),
            ServerLimits::default(),
        )
        .with_auth(auth);
        server::run_server(
            listener,
            Arc::new(service),
            &Children::default(),
            SHUTDOWN_GRACE,
        )
        .unwrap();
    });
    let mut stream = std::net::TcpStream::connect(address).unwrap();
    stream.write_all(request.as_bytes()).unwrap();
    stream.flush().unwrap();
    let response = read_http_response(stream);
    stop.store(true, Ordering::SeqCst);
    let _ = server.join();
    response
}

#[test]
fn default_bind_uses_loopback_outside_cloud_run_and_all_interfaces_inside() {
    assert_eq!(auth::default_bind_for_k_service(false), "127.0.0.1");
    assert_eq!(auth::default_bind_for_k_service(true), "0.0.0.0");
    assert_eq!(auth::resolved_bind_address(Some("10.0.0.2")), "10.0.0.2");
}

#[test]
fn serve_refuses_non_loopback_bind_without_auth() {
    for bind in ["0.0.0.0", "::"] {
        let error = auth::bind_listener(bind, 0, None).unwrap_err();
        assert!(
            error.contains(&format!("refusing non-loopback bind `{bind}`")),
            "{error}"
        );
    }
    let listener = auth::bind_listener("127.0.0.1", 0, None).unwrap();
    assert!(listener.local_addr().unwrap().ip().is_loopback());
}

#[test]
fn a_digest_satisfies_the_off_loopback_auth_requirement_and_holds_no_token() {
    let token = "0123456789abcdef0123456789abcdef-fixture";
    let digest = runnel_core::serve_auth::token_digest(token);
    let hex = digest.trim_start_matches("sha256:");
    let auth = auth::ServeAuth::from_digests([hex]).unwrap();
    let listener = auth::bind_listener("0.0.0.0", 0, Some(&auth)).unwrap();
    assert!(!listener.local_addr().unwrap().ip().is_loopback());
    let debug = format!("{auth:?}");
    assert!(!debug.contains(token) && !debug.contains(hex), "{debug}");
    // Neither a digest nor nothing configured: the bind stays refused.
    assert!(auth::ServeAuth::from_digests(Vec::<String>::new()).is_err());
    assert!(auth::ServeAuth::from_digests(["not-a-digest"]).is_err());
    assert!(auth::bind_listener("0.0.0.0", 0, None).is_err());
}

#[test]
fn a_service_behind_a_digest_runs_for_the_token_and_refuses_the_digest_itself() {
    let token = "0123456789abcdef0123456789abcdef-fixture";
    let digest = runnel_core::serve_auth::token_digest(token);
    let hex = digest.trim_start_matches("sha256:").to_owned();
    let response = |presented: &str| {
        service_response_behind(
            &format!(
                "POST /run HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer {presented}\r\n\
                 x-runnel-idempotency-key: digest-auth\r\nContent-Length: 0\r\n\r\n"
            ),
            auth::ServeAuth::from_digests([hex.clone()]).unwrap(),
        )
    };
    assert!(response(token).starts_with("HTTP/1.1 200 OK"));
    for wrong in ["wrong-token", digest.as_str(), hex.as_str()] {
        let refused = response(wrong);
        assert!(
            refused.starts_with("HTTP/1.1 401 Unauthorized"),
            "{refused}"
        );
        assert!(
            !refused.contains(token) && !refused.contains(&hex),
            "{refused}"
        );
    }
}

#[test]
fn serve_accepts_both_bearer_tokens_during_rotation() {
    let response = |authorization: &str, tokens: &[&str]| {
        service_response_with_auth(
            &format!(
                "POST /run HTTP/1.1\r\nHost: localhost\r\nAuthorization: {authorization}\r\n\
                 x-runnel-idempotency-key: auth-rotation\r\nContent-Length: 0\r\n\r\n"
            ),
            tokens,
        )
    };
    let tokens: &[&str] = &["old-token", "new-token"];
    for authorization in ["Bearer old-token", "bEaReR new-token"] {
        let result = response(authorization, tokens);
        assert!(result.starts_with("HTTP/1.1 200 OK"), "{result}");
    }
    for (authorization, tokens) in [
        ("Bearer old-token, new-token", tokens),
        ("Bearer old-token", &["new-token"][..]),
    ] {
        let result = response(authorization, tokens);
        assert!(result.starts_with("HTTP/1.1 401 Unauthorized"), "{result}");
    }
    assert!(auth::ServeAuth::from_tokens([" "]).is_err());
    let comma_token = response("Bearer old-token,new-token", &["old-token,new-token"]);
    assert!(comma_token.starts_with("HTTP/1.1 200 OK"), "{comma_token}");
    let partial = response("Bearer old-token", &["old-token,new-token"]);
    assert!(
        partial.starts_with("HTTP/1.1 401 Unauthorized"),
        "{partial}"
    );
}

#[test]
fn serve_auth_requires_matching_bearer_token_and_redacts_debug() {
    let auth = auth::ServeAuth::from_tokens(["top-secret-token"]).unwrap();
    assert!(!format!("{auth:?}").contains("top-secret-token"));
    let mut missing = hyper::header::HeaderMap::new();
    assert!(!auth.authorizes(&missing));
    missing.insert(
        hyper::header::AUTHORIZATION,
        "Bearer wrong-token".parse().unwrap(),
    );
    assert!(!auth.authorizes(&missing));
    missing.insert(
        hyper::header::AUTHORIZATION,
        "Basic top-secret-token".parse().unwrap(),
    );
    assert!(!auth.authorizes(&missing));
    missing.insert(
        hyper::header::AUTHORIZATION,
        "Bearer top-secret-token".parse().unwrap(),
    );
    assert!(auth.authorizes(&missing));
}

const STRONG_TOKEN: &str = "0123456789abcdef0123456789abcdef-current";

fn run_with_headers(headers: &str, tokens: &[&str]) -> String {
    service_response_with_auth(
        &format!(
            "POST /run HTTP/1.1\r\nHost: localhost\r\n{headers}\
             x-runnel-idempotency-key: auth-header\r\nContent-Length: 0\r\n\r\n"
        ),
        tokens,
    )
}

#[test]
fn serve_accepts_the_token_header_next_to_a_stripped_identity_token() {
    let tokens = [STRONG_TOKEN, "0123456789abcdef0123456789abcdef-previous"];
    // Behind Cloud Run IAM the Authorization header holds a Google identity token whose
    // signature Google replaced.
    let iam = "Authorization: Bearer eyJhbGciOi.eyJpc3MiOi.SIGNATURE_REMOVED_BY_GOOGLE\r\n";
    for token in tokens {
        let result = run_with_headers(&format!("{iam}X-Runnel-Token: {token}\r\n"), &tokens);
        assert!(result.starts_with("HTTP/1.1 200 OK"), "{result}");
        let lowercase = run_with_headers(&format!("x-runnel-token: {token}\r\n"), &tokens);
        assert!(lowercase.starts_with("HTTP/1.1 200 OK"), "{lowercase}");
    }
    // The bearer form still works.
    let bearer = run_with_headers(
        &format!("Authorization: Bearer {STRONG_TOKEN}\r\n"),
        &tokens,
    );
    assert!(bearer.starts_with("HTTP/1.1 200 OK"), "{bearer}");
    // A wrong token header, with or without the identity token, is refused.
    for headers in [
        format!("{iam}X-Runnel-Token: wrong\r\n"),
        format!("{iam}X-Other-Token: {STRONG_TOKEN}\r\n"),
        iam.to_owned(),
        format!("X-Runnel-Token: Bearer {STRONG_TOKEN}\r\n"),
    ] {
        let result = run_with_headers(&headers, &tokens);
        assert!(result.starts_with("HTTP/1.1 401 Unauthorized"), "{result}");
    }
}

#[test]
fn the_token_header_name_is_configurable() {
    let auth = auth::ServeAuth::from_tokens([STRONG_TOKEN])
        .unwrap()
        .with_token_header("x-my-token")
        .unwrap();
    let mut headers = hyper::header::HeaderMap::new();
    headers.insert("x-runnel-token", STRONG_TOKEN.parse().unwrap());
    assert!(!auth.authorizes(&headers));
    headers.insert("x-my-token", STRONG_TOKEN.parse().unwrap());
    assert!(auth.authorizes(&headers));
    assert!(
        auth::ServeAuth::from_tokens([STRONG_TOKEN])
            .unwrap()
            .with_token_header("not a header")
            .is_err()
    );
}

#[test]
fn a_401_carries_the_challenge_and_neither_it_nor_its_log_holds_the_token() {
    let result = service_response_with_auth(
        &format!(
            "POST /run?access={STRONG_TOKEN} HTTP/1.1\r\nHost: localhost\r\n\
             Authorization: Bearer {STRONG_TOKEN}x\r\nX-Runnel-Token: {STRONG_TOKEN}y\r\n\
             Content-Length: 0\r\n\r\n"
        ),
        &[STRONG_TOKEN],
    );
    assert!(result.starts_with("HTTP/1.1 401 Unauthorized"), "{result}");
    assert!(
        result
            .to_ascii_lowercase()
            .contains("www-authenticate: bearer"),
        "{result}"
    );
    // The log line names the route label, never the path, query or a header.
    let log = routes::unauthorized_event(&hyper::Method::POST, &format!("/{STRONG_TOKEN}/run"), 0);
    let event: serde_json::Value = serde_json::from_str(&log).unwrap();
    assert_eq!(event["severity"], "WARNING");
    assert_eq!(event["message"], "runnel_serve_unauthorized");
    assert_eq!(event["route"], "other");
    // The reason is a closed token the service names, never the caller's header.
    assert_eq!(event["reason"], "token_rejected");
    let known = routes::unauthorized_event(&hyper::Method::POST, "/pubsub", 0);
    assert!(known.contains(r#""route":"/pubsub""#), "{known}");
    // No prefix of the token, from 4 bytes up, appears in the response or the log.
    for end in 4..=STRONG_TOKEN.len() {
        let prefix = &STRONG_TOKEN[..end];
        assert!(!log.contains(prefix), "log holds {prefix}");
        assert!(!known.contains(prefix), "log holds {prefix}");
        assert!(!result.contains(prefix), "response holds {prefix}");
    }
}

#[test]
fn the_401_log_is_limited_per_second_and_reports_the_suppressed_count() {
    use std::time::{Duration, Instant};
    let limiter = runnel_core::serve_auth::LogLimiter::new(5);
    let start = Instant::now();
    let path = format!("/{STRONG_TOKEN}?access={STRONG_TOKEN}");
    let lines: Vec<String> = (0..200)
        .filter_map(|_| {
            routes::limited_unauthorized_event(&limiter, start, &hyper::Method::POST, &path)
        })
        .collect();
    assert_eq!(lines.len(), 5);
    assert!(lines.iter().all(|line| !line.contains("suppressed")));
    let next = routes::limited_unauthorized_event(
        &limiter,
        start + Duration::from_secs(1),
        &hyper::Method::POST,
        &path,
    )
    .unwrap();
    let event: serde_json::Value = serde_json::from_str(&next).unwrap();
    assert_eq!(event["suppressed"], 195);
    assert_eq!(event["route"], "other");
    for end in 4..=STRONG_TOKEN.len() {
        assert!(
            !next.contains(&STRONG_TOKEN[..end]),
            "line holds a token prefix"
        );
    }
}

#[test]
fn a_run_child_never_inherits_the_serve_token_variables() {
    let command = run_command("runnel".into(), "key-1", &test_serve_args()).unwrap();
    let removed: Vec<_> = command
        .get_envs()
        .filter(|(_, value)| value.is_none())
        .map(|(name, _)| name.to_string_lossy().into_owned())
        .collect();
    for name in runnel_core::serve_auth::SERVE_ENV_VARIABLES {
        assert!(removed.iter().any(|r| r == name), "{name} is inherited");
    }
}

#[test]
fn a_malformed_serve_token_is_refused_with_the_registered_code() {
    let good = "0123456789abcdef0123456789abcdef";
    for bad in [format!("{good}\n"), format!(" {good}"), format!("{good} x")] {
        let message =
            runnel_core::serve_auth::check_token("RUNNEL_SERVE_AUTH_TOKEN", &bad).unwrap_err();
        assert!(
            message.starts_with("RNL-SERVE-AUTH-TOKEN-MALFORMED"),
            "{message:?}"
        );
        assert!(!message.contains(good));
    }
    assert!(runnel_core::diagnostic_registry::lookup("RNL-SERVE-AUTH-TOKEN-MALFORMED").is_some());
}

#[test]
fn serve_auth_rejects_unauthenticated_run_but_allows_probes() {
    let health = service_response_with_auth(
        "GET /healthz HTTP/1.1\r\nHost: localhost\r\n\r\n",
        &["token-123"],
    );
    assert!(health.starts_with("HTTP/1.1 200 OK"), "{health}");

    let unauthorized = service_response_with_auth(
        "POST /run HTTP/1.1\r\nHost: localhost\r\nx-runnel-idempotency-key: auth-test-1\r\nContent-Length: 0\r\n\r\n",
        &["token-123"],
    );
    assert!(
        unauthorized.starts_with("HTTP/1.1 401 Unauthorized"),
        "{unauthorized}"
    );
    assert!(
        unauthorized.contains(r#"{"code":"unauthorized"}"#),
        "{unauthorized}"
    );

    let authorized = service_response_with_auth(
        "POST /run HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer token-123\r\nx-runnel-idempotency-key: auth-test-1\r\nContent-Length: 0\r\n\r\n",
        &["token-123"],
    );
    assert!(authorized.starts_with("HTTP/1.1 200 OK"), "{authorized}");
}

/// `runnel.serve.requests` counts each answered request of a service of one pipeline by a closed
/// outcome, and nothing a request carried.
#[cfg(feature = "otel")]
mod request_counter {
    use super::*;
    use crate::commands::telemetry::Telemetry;
    use opentelemetry_sdk::metrics::data::{AggregatedMetrics, MetricData};
    use opentelemetry_sdk::metrics::{InMemoryMetricExporter, SdkMeterProvider};
    use std::collections::BTreeMap;
    use std::io::Write;

    /// `requests`, sent one after another to a service behind a token whose run slot is taken, and
    /// the counts per outcome that the service exported.
    fn counted(requests: &[String]) -> BTreeMap<String, u64> {
        let exporter = InMemoryMetricExporter::default();
        let meter = SdkMeterProvider::builder()
            .with_periodic_exporter(exporter.clone())
            .build();
        let telemetry = Arc::new(Telemetry::with_providers(Default::default(), meter.clone()));
        let slots = Arc::new(RunSlots::new(1));
        let _occupied = slots.try_acquire().unwrap();
        let (listener, address) = test_listener();
        let stop = Arc::new(AtomicBool::new(false));
        let stopping = Arc::clone(&stop);
        let held = Arc::clone(&slots);
        // The test keeps its own handle: the last one dropped shuts the meter provider down.
        let served = Arc::clone(&telemetry);
        let server = thread::spawn(move || {
            let service = routes::Service::new(
                Arc::new(test_serve_args()),
                Arc::new(|_, _| panic!("a refused request must not start a run")),
                stopping,
                test_readiness(),
                ServerLimits::default(),
            )
            .with_slots(held)
            .with_auth(Some(auth::ServeAuth::from_tokens([STRONG_TOKEN]).unwrap()))
            .with_pipeline_id("orders".to_owned())
            .with_telemetry(served);
            server::run_server(
                listener,
                Arc::new(service),
                &Children::default(),
                SHUTDOWN_GRACE,
            )
            .unwrap();
        });
        for request in requests {
            let mut client = std::net::TcpStream::connect(address).unwrap();
            client.write_all(request.as_bytes()).unwrap();
            read_http_response(client);
        }
        stop.store(true, Ordering::SeqCst);
        server.join().unwrap();
        meter.force_flush().unwrap();
        let exported = exporter.get_finished_metrics().unwrap();
        let metric = exported
            .last()
            .expect("one export")
            .scope_metrics()
            .flat_map(|scope| scope.metrics())
            .find(|metric| metric.name() == "runnel.serve.requests")
            .expect("the request counter was exported");
        let AggregatedMetrics::U64(MetricData::Sum(sum)) = metric.data() else {
            panic!("the request counter is an unsigned sum");
        };
        let counts: BTreeMap<String, u64> = sum
            .data_points()
            .map(|point| {
                let labels: Vec<_> = point
                    .attributes()
                    .map(|kv| (kv.key.to_string(), kv.value.to_string()))
                    .collect();
                assert_eq!(labels.len(), 1, "outcome is the only label: {labels:?}");
                assert_eq!(labels[0].0, "outcome");
                (labels[0].1.clone(), point.value())
            })
            .collect();
        drop(telemetry);
        counts
    }

    #[test]
    fn a_busy_a_refused_a_missing_and_a_healthy_request_each_count_under_their_outcome() {
        let with_token = |line: &str| {
            format!(
                "{line} HTTP/1.1\r\nHost: localhost\r\n\
                 x-runnel-idempotency-key: k1\r\nAuthorization: Bearer {STRONG_TOKEN}\r\n\
                 Content-Length: 0\r\n\r\n"
            )
        };
        let requests = [
            // The only run slot is taken: `503 service_busy`, twice.
            with_token("POST /run"),
            with_token("POST /run"),
            // No token: `401`.
            RUN_REQUEST.to_owned(),
            // A route that does not exist: `404`.
            with_token("GET /nowhere"),
            // A probe answers without a token: `200`.
            "GET /healthz HTTP/1.1\r\nHost: localhost\r\nContent-Length: 0\r\n\r\n".to_owned(),
        ];
        let counts = counted(&requests);
        assert_eq!(
            counts,
            BTreeMap::from([
                ("not_found".to_owned(), 1),
                ("ok".to_owned(), 1),
                ("service_busy".to_owned(), 2),
                ("unauthorized".to_owned(), 1),
            ])
        );
        for outcome in counts.keys() {
            assert!(
                routes::REQUEST_OUTCOMES.contains(&outcome.as_str()),
                "{outcome} is not a closed outcome"
            );
        }
    }
}

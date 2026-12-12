//! The URL-secret matrix. A secret in a request URL's path or query (owner decision of 2026-10-12:
//! allowed in a path or query, never in a host, header or body) reaches no failure output for any
//! failure class below: not the error text on stderr, not the JSON diagnostic, and not any other
//! line the process writes. The run outcome and its lifecycle line are covered where a destination
//! exists; see `run::tests::failed_lifecycle_events_name_their_stable_error_kind`.
#![cfg_attr(not(feature = "airbyte-import"), allow(dead_code, unused_imports))]
use super::*;

/// The secret the path carries. Its characters are unchanged by percent-encoding.
const PATH_SECRET: &str = "PATH-SECRET-CANARY-7f3a";
/// The secret the query carries. It holds the characters a URL encoder changes (quote, angle
/// brackets, plus, ampersand, equals and a non-ASCII letter), and it passes the check a secret must
/// pass when a request is built: no delimiter, escape, whitespace or control character.
const QUERY_SECRET: &str = "QUERY-CANARY=7f3a&x+\"<é>\"";

/// The forms a copy of `secret` takes once it is in a URL: the raw text, percent-encoding with
/// upper-case hex, percent-encoding with lower-case hex, and form encoding (a space is `+`).
fn url_forms(secret: &str) -> Vec<String> {
    let raw = secret.to_owned();
    let (mut upper, mut lower, mut form) = (String::new(), String::new(), String::new());
    for byte in secret.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') {
            upper.push(char::from(byte));
            lower.push(char::from(byte));
            form.push(char::from(byte));
        } else if byte == b' ' {
            upper.push_str("%20");
            lower.push_str("%20");
            form.push('+');
        } else {
            upper.push_str(&format!("%{byte:02X}"));
            lower.push_str(&format!("%{byte:02x}"));
            form.push_str(&format!("%{byte:02X}"));
        }
    }
    vec![raw, upper, lower, form]
}

/// Asserts that `text` holds no copy of either secret in any URL form, and no fixture secret.
fn assert_no_secret(label: &str, text: &str) {
    assert!(
        !text.contains(CANARY),
        "{label} carries the fixture secret: {text}"
    );
    // Each secret's distinctive text survives any encoding, so it is checked whole.
    for fragment in ["PATH-SECRET-CANARY", "QUERY-CANARY"] {
        assert!(
            !text.contains(fragment),
            "{label} carries a URL secret fragment ({fragment}): {text}"
        );
    }
    for secret in [PATH_SECRET, QUERY_SECRET] {
        for form in url_forms(secret) {
            assert!(
                !text.contains(&form),
                "{label} carries a copy of a URL secret ({form}): {text}"
            );
        }
    }
}

/// The URL of the requester: the origin, then the path secret, then the query secret, both read
/// from the connection's configuration as a manifest reads a token.
fn secret_url(origin: &str) -> String {
    format!("{origin}/items/{{{{ config['path_secret'] }}}}?token={{{{ config['query_secret'] }}}}")
}

/// Runs `operation` (`read` or `check`) on a source whose requester is `url`, with `extra` merged
/// into the requester. Both secrets come from `env:` references, as a deployment supplies them, so
/// the request reads them as secrets and checks them as the product does.
fn run_against(
    fixture: &Fixture,
    url: &str,
    extra: &Value,
    operation: &str,
    retries: &str,
) -> Output {
    let mut requester = json!({"type":"HttpRequester", "url":url, "error_handler":fast_handler()});
    for (key, value) in extra.as_object().unwrap() {
        requester[key] = value.clone();
    }
    let source = json!({
        "type":"DeclarativeSource", "version":"7.45.0",
        "check":{"type":"CheckStream", "stream_names":["items"]},
        "streams":[{"type":"DeclarativeStream", "name":"items", "retriever":{
            "type":"SimpleRetriever", "requester":requester,
            "record_selector":{"type":"RecordSelector", "extractor":{"type":"DpathExtractor", "field_path":["items"]}}
        }}]
    });
    std::fs::write(
        fixture.dir.join("source.json"),
        serde_json::to_vec(&native::native_value(source)).unwrap(),
    )
    .unwrap();
    std::fs::write(
        fixture.dir.join("connection.json"),
        serde_json::to_vec(&json!({
            "id":"url-secret-matrix",
            "streams":[{"name":"items", "sync_mode":"full_refresh"}],
            "limits":{
                "max_retries":retries.parse::<u64>().unwrap(),
                "deadline_seconds":20
            },
            "secrets":{
                "path_secret":"env:RUNNEL_MATRIX_PATH_SECRET",
                "query_secret":"env:RUNNEL_MATRIX_QUERY_SECRET"
            }
        }))
        .unwrap(),
    )
    .unwrap();
    let mut command_args: Vec<String> = Vec::new();
    command_args.extend([
        operation.to_owned(),
        "--connection".to_owned(),
        fixture
            .dir
            .join("connection.json")
            .to_string_lossy()
            .into_owned(),
    ]);
    if operation == "check" {
        command_args.push("--json".to_owned());
    }
    command_args.extend([
        "--source".to_owned(),
        fixture
            .dir
            .join("source.json")
            .to_string_lossy()
            .into_owned(),
    ]);
    let mut command = Command::new(env!("CARGO_BIN_EXE_runnel"));
    command
        .args(super::legacy_args::expand(&command_args))
        .env("RUNNEL_TEST_CA_CERT", fixture.dir.join("ca.pem"))
        .env("RUNNEL_MATRIX_PATH_SECRET", PATH_SECRET)
        .env("RUNNEL_MATRIX_QUERY_SECRET", QUERY_SECRET);
    bounded_output(&mut command)
}

/// What a row's failure must carry in its `http_error`, or that it has none.
enum Expect {
    /// An HTTP answer with this status.
    Http(u16),
    /// No HTTP answer arrived: name resolution, connect, TLS or read.
    Transport,
    /// An answer whose body did not decode; no `http_error`.
    Decode,
}

/// Checks one row under `read` (text on stderr) and `check --json` (a JSON object on stderr): the
/// run fails, no output carries a copy of a secret, and the failure is the class the row names.
fn assert_row(
    class: &str,
    fixture: &Fixture,
    url: &str,
    extra: Value,
    retries: &str,
    expect: &Expect,
) {
    for operation in ["read", "check"] {
        let output = run_against(fixture, url, &extra, operation, retries);
        let stdout = String::from_utf8_lossy(&output.stdout).into_owned();
        let stderr = String::from_utf8_lossy(&output.stderr).into_owned();
        assert_no_secret(&format!("{class} {operation} stdout"), &stdout);
        assert_no_secret(&format!("{class} {operation} stderr"), &stderr);
        assert!(
            !output.status.success(),
            "{class} {operation}: the run succeeded"
        );
        if operation == "check" {
            let message: Value = serde_json::from_str(&stderr).unwrap_or_else(|error| {
                panic!("{class}: check stderr is not JSON ({error}): {stderr}")
            });
            match expect {
                Expect::Http(status) => {
                    assert_eq!(message["http_error"]["status"], json!(status), "{class}");
                    assert_eq!(message["code"], "RNL-SOURCE-HTTP", "{class}");
                    assert!(
                        message["message"]
                            .as_str()
                            .unwrap()
                            .contains("RNL-SOURCE-HTTP:"),
                        "{class}: {stderr}"
                    );
                }
                Expect::Transport => {
                    assert!(
                        message["http_error"]["status"].is_null(),
                        "{class}: {stderr}"
                    );
                    assert_eq!(
                        message["http_error"]["category"], "transient_error",
                        "{class}"
                    );
                }
                Expect::Decode => {
                    assert!(message.get("http_error").is_none(), "{class}: {stderr}");
                    assert!(
                        stderr.contains("RNL-EXECUTION-RESPONSE"),
                        "{class}: {stderr}"
                    );
                }
            }
        } else {
            let marker = match expect {
                Expect::Http(_) => "RNL-SOURCE-HTTP: ".to_owned(),
                Expect::Transport => "status=none category=transient_error".to_owned(),
                Expect::Decode => "RNL-EXECUTION-RESPONSE".to_owned(),
            };
            assert!(
                stderr.contains(&marker),
                "{class} read: expected {marker}, got {stderr}"
            );
            if let Expect::Http(status) = expect {
                assert!(
                    stderr.contains(&format!("status={status} ")),
                    "{class} read: {stderr}"
                );
            }
        }
    }
}

/// An origin whose TCP port has no listener: the connection is refused.
fn refused_origin() -> String {
    let port = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    format!("https://localhost:{port}")
}

/// An origin whose server answers in plain text, so the TLS handshake fails. Every connection
/// gets the same answer, as each row runs the CLI twice.
fn plain_text_origin() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    thread::spawn(move || {
        while let Ok((mut socket, _)) = listener.accept() {
            let _ = socket
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
        }
    });
    format!("https://localhost:{port}")
}

#[cfg(feature = "airbyte-import")]
#[test]
fn a_url_secret_reaches_no_failure_output_in_any_failure_class() {
    let no_extra = json!({});
    // HTTP answers, each from a fixture that answers every request the same way.
    for (status, retries, attempts_marker) in [
        (400, "0", "rejected"),
        (401, "0", "auth"),
        (403, "0", "permission"),
        (404, "0", "not_found"),
        (429, "1", "rate_limited"),
        (500, "1", "server"),
        (503, "1", "server"),
    ] {
        let body = format!(r#"{{"echo":"{PATH_SECRET}"}}"#);
        let fixture = Fixture::new(vec![Reply::new(status, body.as_bytes())]);
        let url = secret_url(fixture.url.trim_end_matches("/items"));
        assert_row(
            &format!("status {status} ({attempts_marker})"),
            &fixture,
            &url,
            no_extra.clone(),
            retries,
            &Expect::Http(status),
        );
    }
    // A redirect names the request's own target, secrets included, in `Location`.
    let fixture = Fixture::new(vec![Reply::new(302, b"").echoing_target()]);
    let url = secret_url(fixture.url.trim_end_matches("/items"));
    assert_row(
        "redirect 302",
        &fixture,
        &url,
        no_extra.clone(),
        "0",
        &Expect::Http(302),
    );
    // A 200 whose body is not JSON, and which echoes the path.
    let body = format!("<html>{PATH_SECRET} {QUERY_SECRET}</html>");
    let fixture = Fixture::new(vec![Reply::new(200, body.as_bytes())]);
    let url = secret_url(fixture.url.trim_end_matches("/items"));
    assert_row(
        "undecodable 200",
        &fixture,
        &url,
        no_extra.clone(),
        "0",
        &Expect::Decode,
    );
    // No HTTP answer at all.
    let fixture = Fixture::new(vec![Reply::new(200, b"{}")]);
    let transport = [
        (
            "dns failure",
            "https://does-not-exist.invalid".to_owned(),
            no_extra.clone(),
        ),
        ("connection refused", refused_origin(), no_extra.clone()),
        ("tls error", plain_text_origin(), no_extra.clone()),
    ];
    for (class, origin, extra) in transport {
        assert_row(
            class,
            &fixture,
            &secret_url(&origin),
            extra,
            "0",
            &Expect::Transport,
        );
    }
}

/// The leak check must fail on each form it is meant to catch. A check that never fails proves
/// nothing about the matrix above.
#[test]
fn the_leak_check_flags_every_form_of_each_secret() {
    for secret in [PATH_SECRET, QUERY_SECRET] {
        for form in url_forms(secret) {
            let leaked = format!("RNL-SOURCE-HTTP: https://host/items/{form}");
            let flagged = std::panic::catch_unwind(|| assert_no_secret("probe", &leaked));
            assert!(flagged.is_err(), "the check missed the form {form}");
        }
    }
    for fragment in ["PATH-SECRET-CANARY", "QUERY-CANARY"] {
        let flagged = std::panic::catch_unwind(|| assert_no_secret("probe", fragment));
        assert!(flagged.is_err(), "the check missed the fragment {fragment}");
    }
    assert_no_secret("probe", "RNL-SOURCE-HTTP: status=404 category=system_error");
}

#[test]
fn url_secret_forms_cover_each_encoding_of_both_secrets() {
    let query: Vec<String> = url_forms(QUERY_SECRET);
    assert_eq!(query[0], QUERY_SECRET);
    assert_eq!(query[1], "QUERY-CANARY%3D7f3a%26x%2B%22%3C%C3%A9%3E%22");
    assert_eq!(query[2], "QUERY-CANARY%3d7f3a%26x%2b%22%3c%c3%a9%3e%22");
    assert_eq!(query[3], "QUERY-CANARY%3D7f3a%26x%2B%22%3C%C3%A9%3E%22");
    assert_eq!(url_forms(PATH_SECRET), vec![PATH_SECRET; 4]);
}

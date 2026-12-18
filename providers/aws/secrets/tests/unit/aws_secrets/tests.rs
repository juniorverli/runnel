use super::*;
use runnel_s3_client::credentials::StaticCredentials;
use std::sync::Mutex;

const VERSION: &str = "0123456789abcdef0123456789abcdef";
const OTHER: &str = "fedcba9876543210fedcba9876543210";
const TIMEOUT: Duration = Duration::from_secs(5);

/// What the double saw of one request.
#[derive(Clone, Debug)]
struct Seen {
    url: String,
    target: String,
    authorization: String,
    token: String,
    body: Value,
}

/// A loopback Secrets Manager double: it answers each request with the next scripted
/// `(status, body)` and records what it was sent. It stops when the script is empty.
fn serve(script: Vec<(u16, String)>) -> (String, Arc<Mutex<Vec<Seen>>>) {
    let server = tiny_http::Server::http("127.0.0.1:0").expect("bind loopback");
    let address = server.server_addr().to_ip().expect("ip address");
    let seen = Arc::new(Mutex::new(Vec::new()));
    let record = Arc::clone(&seen);
    std::thread::spawn(move || {
        for (status, body) in script {
            let Ok(mut request) = server.recv() else {
                return;
            };
            let header = |request: &tiny_http::Request, name: &str| {
                request
                    .headers()
                    .iter()
                    .find(|header| header.field.as_str().as_str().eq_ignore_ascii_case(name))
                    .map(|header| header.value.as_str().to_owned())
                    .unwrap_or_default()
            };
            let mut text = String::new();
            let _ = request.as_reader().read_to_string(&mut text);
            record.lock().unwrap().push(Seen {
                url: request.url().to_owned(),
                target: header(&request, "x-amz-target"),
                authorization: header(&request, "authorization"),
                token: header(&request, "x-amz-security-token"),
                body: serde_json::from_str(&text).unwrap_or(Value::Null),
            });
            let _ =
                request.respond(tiny_http::Response::from_string(body).with_status_code(status));
        }
    });
    (format!("http://{address}"), seen)
}

fn secrets(endpoint: &str) -> AwsSecrets {
    AwsSecrets::loopback(
        endpoint,
        Arc::new(StaticCredentials::new(
            "AKIATESTKEY",
            "test-secret-key",
            Some("test-session".to_owned()),
        )),
    )
    .unwrap()
}

fn ok(value: &str, version: &str) -> (u16, String) {
    (
        200,
        json!({"Name": "key", "SecretString": value, "VersionId": version}).to_string(),
    )
}

#[test]
fn a_secret_is_read_with_a_signed_get_secret_value_and_reports_its_version() {
    let (endpoint, seen) = serve(vec![ok("the-value", VERSION)]);
    let mut secrets = secrets(&endpoint);
    let read = secrets.access("awssm:eu-west-1/prod/key", TIMEOUT).unwrap();
    assert_eq!(read.value, "the-value");
    assert_eq!(read.version, format!("awssm:eu-west-1/prod/key#{VERSION}"));
    let seen = seen.lock().unwrap();
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0].url, "/");
    assert_eq!(seen[0].target, "secretsmanager.GetSecretValue");
    assert_eq!(seen[0].body, json!({"SecretId": "prod/key"}));
    assert_eq!(seen[0].token, "test-session");
    assert!(
        seen[0]
            .authorization
            .starts_with("AWS4-HMAC-SHA256 Credential=AKIATESTKEY/"),
        "{}",
        seen[0].authorization
    );
    assert!(
        seen[0]
            .authorization
            .contains("/eu-west-1/secretsmanager/aws4_request"),
        "{}",
        seen[0].authorization
    );
    assert!(!seen[0].authorization.contains("test-secret-key"));
}

#[test]
fn a_pinned_reference_asks_for_that_version_and_a_read_is_not_repeated() {
    let (endpoint, seen) = serve(vec![ok("pinned", VERSION)]);
    let mut secrets = secrets(&endpoint);
    let reference = format!("awssm:eu-west-1/key#{VERSION}");
    let first = secrets.access(&reference, TIMEOUT).unwrap();
    let second = secrets.access(&reference, TIMEOUT).unwrap();
    assert_eq!(first.value, "pinned");
    assert_eq!(second.version, first.version);
    // The resolved version is served from the same snapshot.
    assert_eq!(
        secrets.access(&first.version, TIMEOUT).unwrap().value,
        "pinned"
    );
    let seen = seen.lock().unwrap();
    assert_eq!(seen.len(), 1, "one call serves every later read");
    assert_eq!(
        seen[0].body,
        json!({"SecretId": "key", "VersionId": VERSION})
    );
}

#[test]
fn an_answer_for_another_version_than_the_pin_is_refused() {
    let (endpoint, _) = serve(vec![ok("other", OTHER)]);
    let mut secrets = secrets(&endpoint);
    let error = secrets
        .access(&format!("awssm:eu-west-1/key#{VERSION}"), TIMEOUT)
        .err()
        .expect("the access is refused");
    assert_eq!(error, ExecutionError::Secret);
    assert_eq!(secrets.failure_class(&error), SecretClass::Invalid);
}

#[test]
fn a_failed_call_is_told_by_a_closed_class_and_never_by_the_text_of_the_service() {
    for (status, body, class) in [
        (
            400,
            r#"{"__type":"ResourceNotFoundException","message":"canary-text"}"#,
            SecretClass::NotFound,
        ),
        (
            400,
            r#"{"__type":"com.amazonaws.secretsmanager#AccessDeniedException","Message":"canary-text"}"#,
            SecretClass::Denied,
        ),
        (
            400,
            r#"{"__type":"UnrecognizedClientException","message":"canary-text"}"#,
            SecretClass::Denied,
        ),
        (
            400,
            r#"{"__type":"ThrottlingException","message":"canary-text"}"#,
            SecretClass::Unavailable,
        ),
        (500, "canary-text", SecretClass::Unavailable),
        (403, "canary-text", SecretClass::Denied),
        (404, "canary-text", SecretClass::NotFound),
    ] {
        let (endpoint, _) = serve(vec![(status, body.to_owned())]);
        let mut secrets = secrets(&endpoint);
        let error = secrets
            .access("awssm:eu-west-1/key", TIMEOUT)
            .err()
            .expect("the access is refused");
        assert_eq!(error, ExecutionError::Secret, "{body}");
        assert_eq!(secrets.failure_class(&error), class, "{body}");
        assert!(!format!("{error:?}").contains("canary-text"));
    }
}

#[test]
fn a_payload_that_is_not_a_text_secret_is_invalid() {
    for body in [
        json!({"SecretBinary": "AAEC", "VersionId": VERSION}).to_string(),
        json!({"SecretString": "", "VersionId": VERSION}).to_string(),
        json!({"SecretString": "x"}).to_string(),
        json!({"SecretString": "x", "VersionId": "short"}).to_string(),
        "not json".to_owned(),
    ] {
        let (endpoint, _) = serve(vec![(200, body.clone())]);
        let mut secrets = secrets(&endpoint);
        let error = secrets
            .access("awssm:eu-west-1/key", TIMEOUT)
            .err()
            .expect("the access is refused");
        assert_eq!(
            secrets.failure_class(&error),
            SecretClass::Invalid,
            "{body}"
        );
    }
}

#[test]
fn a_zero_time_limit_is_a_deadline_and_a_malformed_reference_is_invalid() {
    let mut secrets = AwsSecrets::default();
    assert_eq!(
        secrets
            .access("awssm:eu-west-1/key", Duration::ZERO)
            .err()
            .expect("the access is refused"),
        ExecutionError::Deadline
    );
    let error = secrets
        .access("env:NAME", TIMEOUT)
        .err()
        .expect("the access is refused");
    assert_eq!(secrets.failure_class(&error), SecretClass::Invalid);
}

#[test]
fn credentials_that_cannot_be_resolved_are_denied_before_any_call() {
    struct NoCredentials;
    impl CredentialsProvider for NoCredentials {
        fn credentials(&self) -> Result<runnel_s3_client::credentials::S3Credentials, String> {
            Err("no credentials".to_owned())
        }
    }
    let mut secrets = AwsSecrets::loopback("http://127.0.0.1:9", Arc::new(NoCredentials)).unwrap();
    let error = secrets
        .access("awssm:eu-west-1/key", TIMEOUT)
        .err()
        .expect("the access is refused");
    assert_eq!(error, ExecutionError::Secret);
    assert_eq!(secrets.failure_class(&error), SecretClass::Denied);
    assert_eq!(
        secrets.check_reference("awssm:eu-west-1/key"),
        Err(ExecutionError::Secret)
    );
}

#[test]
fn a_reference_check_needs_a_well_formed_reference_and_credentials_and_makes_no_call() {
    let mut secrets = secrets("http://127.0.0.1:9");
    assert!(secrets.check_reference("awssm:eu-west-1/key").is_ok());
    assert!(secrets.check_reference("awssm:eu-west-1/").is_err());
}

#[test]
fn only_a_loopback_http_address_builds_a_test_double() {
    let credentials =
        || -> Arc<dyn CredentialsProvider> { Arc::new(StaticCredentials::new("a", "b", None)) };
    assert!(AwsSecrets::loopback("http://127.0.0.1:1", credentials()).is_ok());
    assert!(AwsSecrets::loopback("https://127.0.0.1:1", credentials()).is_err());
    assert!(AwsSecrets::loopback("http://example.com", credentials()).is_err());
}

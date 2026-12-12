//! `auth.type: token_pool` of a native manifest: several secret credentials for one API. Requests
//! rotate across them, a credential that gets a rate-limit response rests until its reset, one that
//! gets an authentication failure is out for the run and reported, each credential has its own
//! rate budget, and no credential value reaches a report, an error or a diagnostic. The feature is
//! experimental. Everything runs against a scripted transport and clock.
mod common;

use common::scripted::{Documents, Rows, Time, reply};
use runnel_core::execution::{
    ExecutionError, HttpPort, HttpRequest, HttpResponse, Limits, SecretPort, SecretValue,
};
use runnel_core::load_source_execution;
use serde_json::{Value, json};
use std::{collections::BTreeMap, time::Duration};

/// The value each credential has: it names the credential, so a request shows which one it used.
fn value_of(name: &str) -> String {
    format!("value-of-{name}")
}

struct Secrets;

impl SecretPort for Secrets {
    fn access(&mut self, resource: &str, _: Duration) -> Result<SecretValue, ExecutionError> {
        let (secret, _) = resource.rsplit_once("/versions/").unwrap();
        let name = secret.rsplit('/').next().unwrap();
        Ok(SecretValue {
            version: format!("{secret}/versions/1"),
            value: value_of(name),
        })
    }
}

fn manifest(pool: Value, extra: Value) -> Value {
    let mut manifest = json!({
        "api_version": "runnel/v1", "kind": "manifest", "id": "pooled", "version": "0.1.0",
        "base_url": "https://api.example.com/v1/",
        "config_schema": {
            "type": "object", "additionalProperties": false,
            "properties": {
                "token_a": {"type": "string", "secret": true},
                "token_b": {"type": "string", "secret": true},
                "token_c": {"type": "string", "secret": true}
            }
        },
        "auth": pool,
        "streams": [{
            "name": "items", "path": "items", "records_path": ["data"],
            "pagination": {"type": "cursor", "cursor_path": ["next"], "param": "cursor"},
            "schema": {"type": "object", "properties": {"id": {"type": "integer"}}}
        }]
    });
    for (key, value) in extra.as_object().unwrap() {
        manifest[key] = value.clone();
    }
    manifest
}

fn pool(names: &[&str]) -> Value {
    json!({
        "type": "token_pool",
        "credentials": names.iter().map(|name| format!("{{{{ config['{name}'] }}}}")).collect::<Vec<_>>()
    })
}

fn connection(names: &[&str]) -> Value {
    let secrets: serde_json::Map<String, Value> = names
        .iter()
        .map(|name| {
            (
                (*name).to_owned(),
                json!(format!("projects/12345/secrets/{name}/versions/latest")),
            )
        })
        .collect();
    json!({
        "id": "pooled-example",
        "streams": [{"name": "items", "sync_mode": "full_refresh"}],
        "secrets": secrets
    })
}

/// One scripted answer: a status, the headers it carries and the id of the one record it holds.
struct Answer {
    status: u16,
    headers: &'static [(&'static str, &'static str)],
}

const OK: Answer = Answer {
    status: 200,
    headers: &[],
};

/// Serves the answers in order and keeps the credential each request carried.
struct Api {
    answers: Vec<Answer>,
    used: Vec<String>,
    requests: usize,
    /// Pages served so far, and how many there are.
    served: usize,
    pages: usize,
}

impl Api {
    fn new(answers: Vec<Answer>, pages: usize) -> Self {
        Self {
            answers,
            used: Vec::new(),
            requests: 0,
            served: 0,
            pages,
        }
    }
}

impl HttpPort for Api {
    fn send(
        &mut self,
        request: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        let header = request
            .headers
            .iter()
            .find(|(name, _)| name.eq_ignore_ascii_case("authorization"))
            .map(|(_, value)| value.clone())
            .expect("a pooled request carries a credential");
        self.used.push(
            header
                .strip_prefix("Bearer value-of-")
                .expect("the pool's prefix and a credential value")
                .to_owned(),
        );
        let answer = self.answers.get(self.requests).unwrap_or(&OK);
        self.requests += 1;
        let mut response = if answer.status == 200 {
            self.served += 1;
            let page = self.served;
            let mut body = json!({"data": [{"id": page}]});
            if page < self.pages {
                body["next"] = json!(format!("p{}", page + 1));
            }
            reply(200, body)
        } else {
            reply(answer.status, json!({"error": "no"}))
        };
        for (name, value) in answer.headers {
            response
                .headers
                .insert((*name).to_owned(), (*value).to_owned());
        }
        Ok(response)
    }
}

struct Run {
    rows: Vec<Value>,
    report: runnel_core::execution::ExecutionReport,
    elapsed: Duration,
}

fn run(
    manifest: &Value,
    names: &[&str],
    http: &mut Api,
) -> Result<Run, runnel_core::execution::ExecutionError> {
    let documents = Documents::new();
    let source = documents.write("source", manifest);
    let loaded = load_source_execution(&source, connection(names)).unwrap();
    let mut rows = Rows::default();
    let mut time = Time::default();
    let outcome = loaded.plan.execute_from_state(
        http,
        &mut Secrets,
        &mut time,
        &mut rows,
        &Limits {
            elapsed: Duration::from_secs(3600),
            ..Limits::default()
        },
        BTreeMap::new(),
    )?;
    Ok(Run {
        rows: rows.0.into_values().flatten().collect(),
        report: outcome.report,
        elapsed: time.0,
    })
}

const ALL: [&str; 3] = ["token_a", "token_b", "token_c"];

#[test]
fn requests_rotate_across_the_credentials() {
    let mut http = Api::new(vec![], 5);
    let run = run(&manifest(pool(&ALL), json!({})), &ALL, &mut http).unwrap();
    assert_eq!(run.rows.len(), 5);
    assert_eq!(
        http.used,
        ["token_a", "token_b", "token_c", "token_a", "token_b"]
    );
    assert_eq!(run.elapsed, Duration::ZERO);
    assert_eq!(run.report.credentials_rested, 0);
    assert!(run.report.credentials_removed.is_empty());
}

#[test]
fn a_rate_limited_credential_rests_until_its_reset_and_the_request_goes_to_another() {
    // The first credential is limited for 120 seconds: the same request goes again with the next
    // one, at once, and the first is skipped for the rest of this short run.
    let mut http = Api::new(
        vec![Answer {
            status: 429,
            headers: &[("retry-after", "120")],
        }],
        4,
    );
    let run = run(&manifest(pool(&ALL), json!({})), &ALL, &mut http).unwrap();
    assert_eq!(run.rows.len(), 4);
    assert_eq!(
        http.used,
        ["token_a", "token_b", "token_c", "token_b", "token_c"]
    );
    assert_eq!(run.report.credentials_rested, 1);
    assert_eq!(run.elapsed, Duration::ZERO, "nothing waited for the reset");
}

#[test]
fn when_every_credential_rests_the_run_waits_for_the_first_reset() {
    let mut http = Api::new(
        vec![
            Answer {
                status: 429,
                headers: &[("retry-after", "100")],
            },
            Answer {
                status: 429,
                headers: &[("retry-after", "50")],
            },
        ],
        2,
    );
    let names = ["token_a", "token_b"];
    let run = run(&manifest(pool(&names), json!({})), &names, &mut http).unwrap();
    assert_eq!(run.rows.len(), 2);
    // a and b are limited in turn; the run waits the 50 seconds b rests and sends with b.
    assert_eq!(http.used, ["token_a", "token_b", "token_b", "token_b"]);
    assert_eq!(run.report.credentials_rested, 2);
    assert_eq!(run.elapsed, Duration::from_secs(50));
}

#[test]
fn credentials_with_no_reset_rest_for_the_declared_default() {
    let limited = || Answer {
        status: 429,
        headers: &[],
    };
    let names = ["token_a", "token_b"];
    let mut pooled = pool(&names);
    pooled["default_rest_seconds"] = json!(7);
    let mut http = Api::new(vec![limited(), limited()], 1);
    let run = run(&manifest(pooled, json!({})), &names, &mut http).unwrap();
    assert_eq!(run.rows.len(), 1);
    assert_eq!(http.used, ["token_a", "token_b", "token_a"]);
    assert_eq!(run.report.credentials_rested, 2);
    assert_eq!(run.elapsed, Duration::from_secs(7));
}

#[test]
fn a_credential_refused_with_401_is_out_for_the_run_and_reported() {
    let mut http = Api::new(
        vec![
            Answer {
                status: 401,
                headers: &[],
            },
            OK,
        ],
        4,
    );
    let run = run(&manifest(pool(&ALL), json!({})), &ALL, &mut http).unwrap();
    assert_eq!(run.rows.len(), 4);
    // token_a never sends again.
    assert_eq!(
        http.used,
        ["token_a", "token_b", "token_c", "token_b", "token_c"]
    );
    assert_eq!(run.report.credentials_removed, ["token_a"]);
    let report = serde_json::to_value(&run.report).unwrap();
    assert_eq!(report["credentials_removed"], json!(["token_a"]));
}

#[test]
fn a_run_with_every_credential_refused_fails_with_a_registered_code_and_no_value() {
    let refused = |status| Answer {
        status,
        headers: &[],
    };
    let names = ["token_a", "token_b"];
    let mut http = Api::new(vec![refused(401), refused(401)], 3);
    let error = run(&manifest(pool(&names), json!({})), &names, &mut http)
        .err()
        .expect("no credential is left");
    assert_eq!(error.code(), "RNL-EXECUTION-TOKEN-POOL-EXHAUSTED");
    for text in [format!("{error}"), format!("{error:?}")] {
        for name in names {
            assert!(!text.contains(&value_of(name)), "{text}");
        }
    }
}

#[test]
fn each_credential_has_its_own_rate_budget() {
    // One call per 20 seconds for each credential: two calls go out at once, the third waits for the
    // first credential's window.
    let budget = json!({"api_budget": {"max_requests": 1, "window_seconds": 20}});
    let names = ["token_a", "token_b"];
    let mut http = Api::new(vec![], 3);
    let run = run(&manifest(pool(&names), budget.clone()), &names, &mut http).unwrap();
    assert_eq!(http.used, ["token_a", "token_b", "token_a"]);
    assert_eq!(run.elapsed, Duration::from_secs(20));
    // A single credential under the same budget waits for every call after the first.
    let mut single = Api::new(vec![], 2);
    let mut manifest = manifest(
        json!({"type": "bearer", "token": "{{ config['token_a'] }}"}),
        budget,
    );
    manifest["config_schema"]["properties"]
        .as_object_mut()
        .unwrap()
        .retain(|name, _| name == "token_a");
    let alone = run_single(&manifest, &mut single);
    assert_eq!(alone, Duration::from_secs(20));
    assert_eq!(single.requests, 2);
}

/// Run a manifest whose connection names `token_a` alone; the time it took.
fn run_single(manifest: &Value, http: &mut Api) -> Duration {
    run(manifest, &["token_a"], http).unwrap().elapsed
}

#[test]
fn no_credential_value_reaches_the_report_or_the_diagnostics() {
    let mut http = Api::new(
        vec![
            Answer {
                status: 429,
                headers: &[("retry-after", "5")],
            },
            Answer {
                status: 401,
                headers: &[],
            },
        ],
        3,
    );
    let run = run(&manifest(pool(&ALL), json!({})), &ALL, &mut http).unwrap();
    let text = format!(
        "{:?} {}",
        run.report,
        serde_json::to_string(&run.report).unwrap()
    );
    for name in ALL {
        assert!(!text.contains(&value_of(name)), "{text}");
    }
    // The load reports a value-free diagnostic for a credential that is not a secret reference.
    let documents = Documents::new();
    let mut bad = manifest(pool(&ALL), json!({}));
    bad["auth"]["credentials"][1] = json!("{{ config['plain'] }}");
    bad["config_schema"]["properties"]["plain"] = json!({"type": "string"});
    let source = documents.write("source", &bad);
    let failure = load_source_execution(&source, connection(&ALL))
        .err()
        .expect("a credential that is not a secret reference is refused");
    assert!(
        failure.0.iter().any(|d| d.code.starts_with("RNL-")),
        "{failure}"
    );
}

#[test]
fn malformed_declarations_are_refused_with_registered_codes() {
    let documents = Documents::new();
    let cases: Vec<(&str, Value, &str)> = vec![
        (
            "one credential",
            json!({"type": "token_pool", "credentials": ["{{ config['token_a'] }}"]}),
            "RNL-MANIFEST-INVALID",
        ),
        (
            "no credentials",
            json!({"type": "token_pool"}),
            "RNL-MANIFEST-INVALID",
        ),
        (
            "seventeen credentials",
            json!({"type": "token_pool", "credentials":
                (0..17).map(|n| format!("{{{{ config['t{n}'] }}}}")).collect::<Vec<_>>()}),
            "RNL-MANIFEST-INVALID",
        ),
        (
            "the same credential twice",
            json!({"type": "token_pool", "credentials":
                ["{{ config['token_a'] }}", "{{ config['token_a'] }}"]}),
            "RNL-AUTH-TOKEN-POOL-UNSUPPORTED",
        ),
        (
            "a credential that is a literal",
            json!({"type": "token_pool", "credentials": ["{{ config['token_a'] }}", "abc"]}),
            "RNL-MANIFEST-INVALID",
        ),
        (
            "a header the engine never sets",
            {
                let mut pooled = pool(&["token_a", "token_b"]);
                pooled["header"] = json!("Host");
                pooled
            },
            "RNL-AUTH-HEADER-UNSAFE",
        ),
        (
            "a rest of zero seconds",
            {
                let mut pooled = pool(&["token_a", "token_b"]);
                pooled["default_rest_seconds"] = json!(0);
                pooled
            },
            "RNL-MANIFEST-INVALID",
        ),
        (
            "an unknown field",
            {
                let mut pooled = pool(&["token_a", "token_b"]);
                pooled["quota_url"] = json!("https://api.example.com/quota");
                pooled
            },
            "RNL-MANIFEST-INVALID",
        ),
    ];
    for (what, auth, code) in cases {
        let source = documents.write("source", &manifest(auth, json!({})));
        let failure = load_source_execution(&source, connection(&["token_a", "token_b"]))
            .err()
            .unwrap_or_else(|| panic!("{what} must be refused"));
        assert!(
            failure.0.iter().any(|d| d.code == code),
            "{what}: expected {code}, got {failure}"
        );
        for diagnostic in &failure.0 {
            assert!(
                runnel_core::diagnostic_registry::lookup(diagnostic.code).is_some(),
                "{what}: {} is not registered",
                diagnostic.code
            );
        }
    }
}

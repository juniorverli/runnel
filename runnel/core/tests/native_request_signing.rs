//! `auth.type: hmac` and `auth.type: sigv4` of a native manifest, and `rotate` on a refresh-token
//! grant. A signed run carries one valid signature for each request it sends (each page), no
//! secret value reaches a header outside the signature, and a malformed declaration is refused
//! with a registered code. Everything runs against a scripted transport and clock.
mod common;

use common::scripted::{Documents, Rows, Time, reply};
use runnel_core::execution::{
    ExecutionError, HttpPort, HttpRequest, HttpResponse, Limits, SecretPort, SecretValue,
};
use runnel_core::load_source_execution;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, time::Duration};

/// The clock's start, `2026-10-30T00:00:00Z`, in Unix seconds.
const START: &str = "1793318400";

/// The secrets the declarations of each kind read, as the Pipeline maps them.
const SIGN: &[&str] = &["signing_secret"];
const AWS: &[&str] = &["secret_access_key"];
const REFRESH: &[&str] = &["client_secret", "refresh_token"];

/// The value each secret has: it names the secret, so a leak shows which one.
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

/// One request as the API saw it.
struct Seen {
    method: String,
    url: String,
    headers: BTreeMap<String, String>,
    body: Vec<u8>,
}

/// Serves `pages` pages of one record each, and keeps every request.
struct Api {
    pages: usize,
    seen: Vec<Seen>,
}

impl HttpPort for Api {
    fn send(
        &mut self,
        request: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        self.seen.push(Seen {
            method: request.method.as_str().to_owned(),
            url: request.url.clone(),
            headers: request.headers.clone(),
            body: request.body.clone().unwrap_or_default(),
        });
        let page = self.seen.len();
        let mut body = json!({"data": [{"id": page}]});
        if page < self.pages {
            body["next"] = json!(format!("p{}", page + 1));
        }
        Ok(reply(200, body))
    }
}

fn manifest(auth: Value) -> Value {
    json!({
        "api_version": "runnel/v1", "kind": "manifest", "id": "signed", "version": "0.1.0",
        "base_url": "https://api.example.com/v1/",
        "config_schema": {
            "type": "object", "additionalProperties": false,
            "properties": {
                "signing_secret": {"type": "string", "secret": true},
                "access_key_id": {"type": "string"},
                "secret_access_key": {"type": "string", "secret": true},
                "session_token": {"type": "string", "secret": true},
                "client_id": {"type": "string"},
                "client_secret": {"type": "string", "secret": true},
                "refresh_token": {"type": "string", "secret": true}
            }
        },
        "auth": auth,
        "streams": [{
            "name": "items", "path": "items", "records_path": ["data"],
            "pagination": {"type": "cursor", "cursor_path": ["next"], "param": "cursor"},
            "schema": {"type": "object", "properties": {"id": {"type": "integer"}}}
        }]
    })
}

fn pipeline(names: &[&str]) -> Value {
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
        "id": "signed-example",
        "streams": [{"name": "items", "sync_mode": "full_refresh"}],
        "config": {"access_key_id": "AKIDEXAMPLE", "client_id": "client-1"},
        "secrets": secrets
    })
}

/// Runs the manifest, whose auth reads the secrets `names`, to its end over `pages` pages and
/// returns what the API saw.
fn run(auth: Value, names: &[&str], pages: usize) -> Vec<Seen> {
    let documents = Documents::new();
    let source = documents.write("source", &manifest(auth));
    let loaded = load_source_execution(&source, pipeline(names)).unwrap();
    let mut api = Api {
        pages,
        seen: Vec::new(),
    };
    loaded
        .plan
        .execute_from_state(
            &mut api,
            &mut Secrets,
            &mut Time::default(),
            &mut Rows::default(),
            &Limits::default(),
            BTreeMap::new(),
        )
        .unwrap();
    api.seen
}

/// HMAC-SHA256 as RFC 2104 writes it, over the SHA-256 the crate already has.
fn hmac_sha256(key: &[u8], message: &[u8]) -> Vec<u8> {
    assert!(key.len() <= 64, "the test keys fit one block");
    let mut block = [0u8; 64];
    block[..key.len()].copy_from_slice(key);
    let mut inner = Sha256::new();
    inner.update(block.map(|byte| byte ^ 0x36));
    inner.update(message);
    let mut outer = Sha256::new();
    outer.update(block.map(|byte| byte ^ 0x5c));
    outer.update(inner.finalize());
    outer.finalize().to_vec()
}

#[test]
fn an_hmac_signature_covers_each_request() {
    let seen = run(
        json!({
            "type": "hmac",
            "secret": "{{ config['signing_secret'] }}",
            "signature_header": "X-Signature",
            "timestamp_header": "X-Timestamp",
            "string_to_sign": "{{ request.method }}\n{{ request.path_and_query }}\n{{ timestamp }}\n{{ request.body_sha256 }}"
        }),
        &["signing_secret"],
        3,
    );
    assert_eq!(seen.len(), 3);
    let mut signatures = Vec::new();
    for request in &seen {
        let url = url::Url::parse(&request.url).unwrap();
        let target = match url.query() {
            Some(query) => format!("{}?{query}", url.path()),
            None => url.path().to_owned(),
        };
        let text = format!(
            "{}\n{target}\n{START}\n{}",
            request.method,
            hex::encode(Sha256::new_with_prefix(&request.body).finalize())
        );
        let expected = hex::encode(hmac_sha256(
            value_of("signing_secret").as_bytes(),
            text.as_bytes(),
        ));
        assert_eq!(request.headers["x-signature"], expected, "{}", request.url);
        assert_eq!(request.headers["x-timestamp"], START);
        signatures.push(expected);
        for value in request.headers.values() {
            assert!(!value.contains(&value_of("signing_secret")), "{value}");
        }
    }
    // The pages differ in their URL, so their signatures differ.
    signatures.sort();
    signatures.dedup();
    assert_eq!(signatures.len(), 3);
}

#[test]
fn a_sigv4_signature_scopes_each_request_and_leaks_no_secret() {
    let seen = run(
        json!({
            "type": "sigv4",
            "access_key_id": "{{ config['access_key_id'] }}",
            "secret_access_key": "{{ config['secret_access_key'] }}",
            "session_token": "{{ config['session_token'] }}",
            "region": "eu-west-1",
            "service": "execute-api"
        }),
        &["secret_access_key", "session_token"],
        2,
    );
    assert_eq!(seen.len(), 2);
    for request in &seen {
        assert_eq!(request.headers["x-amz-date"], "20261030T000000Z");
        assert_eq!(
            request.headers["x-amz-security-token"],
            value_of("session_token")
        );
        let authorization = &request.headers["authorization"];
        let (scope, signature) = authorization.split_once(", Signature=").unwrap();
        assert_eq!(
            scope,
            "AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20261030/eu-west-1/execute-api/aws4_request, SignedHeaders=host;x-amz-date;x-amz-security-token"
        );
        assert_eq!(signature.len(), 64);
        assert!(signature.bytes().all(|b| b.is_ascii_hexdigit()));
        assert!(!authorization.contains(&value_of("secret_access_key")));
    }
    assert_ne!(
        seen[0].headers["authorization"],
        seen[1].headers["authorization"]
    );
}

#[test]
fn malformed_declarations_are_refused_with_registered_codes() {
    let documents = Documents::new();
    let hmac = |over: Value| {
        let mut auth = json!({
            "type": "hmac",
            "secret": "{{ config['signing_secret'] }}",
            "signature_header": "X-Signature",
            "string_to_sign": "{{ request.method }}"
        });
        for (key, value) in over.as_object().unwrap() {
            auth[key] = value.clone();
        }
        auth
    };
    let sigv4 = |over: Value| {
        let mut auth = json!({
            "type": "sigv4",
            "access_key_id": "{{ config['access_key_id'] }}",
            "secret_access_key": "{{ config['secret_access_key'] }}",
            "region": "eu-west-1",
            "service": "execute-api"
        });
        for (key, value) in over.as_object().unwrap() {
            auth[key] = value.clone();
        }
        auth
    };
    let refresh = |extra: Value| {
        let mut auth = json!({
            "type": "oauth2_refresh_token",
            "token_url": "https://auth.example.com/oauth/token",
            "client_id": "{{ config['client_id'] }}",
            "client_secret": "{{ config['client_secret'] }}",
            "refresh_token": "{{ config['refresh_token'] }}"
        });
        for (key, value) in extra.as_object().unwrap() {
            auth[key] = value.clone();
        }
        auth
    };
    let cases: Vec<(&str, Value, &str, &[&str])> = vec![
        (
            "a placeholder the signer does not know",
            hmac(json!({"string_to_sign": "{{ request.cookie }}"})),
            "RNL-AUTH-HMAC-UNSUPPORTED",
            SIGN,
        ),
        (
            "text to sign without a placeholder",
            hmac(json!({"string_to_sign": "constant"})),
            "RNL-AUTH-HMAC-UNSUPPORTED",
            SIGN,
        ),
        (
            "an algorithm that is not offered",
            hmac(json!({"algorithm": "md5"})),
            "RNL-AUTH-HMAC-UNSUPPORTED",
            SIGN,
        ),
        (
            "an HMAC secret that is a literal",
            hmac(json!({"secret": "literal-key"})),
            "RNL-MANIFEST-INVALID",
            SIGN,
        ),
        (
            "an HMAC without a signature header",
            {
                let mut auth = hmac(json!({}));
                auth.as_object_mut().unwrap().remove("signature_header");
                auth
            },
            "RNL-MANIFEST-INVALID",
            SIGN,
        ),
        (
            "a header the engine never sets",
            hmac(json!({"signature_header": "Host"})),
            "RNL-AUTH-HEADER-UNSAFE",
            SIGN,
        ),
        (
            "an HMAC field on a bearer token",
            json!({"type": "bearer", "token": "{{ config['signing_secret'] }}", "string_to_sign": "{{ timestamp }}"}),
            "RNL-MANIFEST-INVALID",
            SIGN,
        ),
        (
            "a SigV4 service that is object storage",
            sigv4(json!({"service": "s3"})),
            "RNL-AUTH-SIGV4-UNSUPPORTED",
            AWS,
        ),
        (
            "a SigV4 secret that is a literal",
            sigv4(json!({"secret_access_key": "literal-key"})),
            "RNL-MANIFEST-INVALID",
            AWS,
        ),
        (
            "rotation on a client-credentials grant",
            json!({
                "type": "oauth2_client_credentials",
                "token_url": "https://auth.example.com/oauth/token",
                "client_id": "{{ config['client_id'] }}",
                "client_secret": "{{ config['client_secret'] }}",
                "rotate": true
            }),
            "RNL-MANIFEST-INVALID",
            REFRESH,
        ),
        (
            "rotation of a token that is not one config read",
            refresh(json!({
                "rotate": true,
                "refresh_token": "{{ config['refresh_token'] }}{{ config['client_id'] }}"
            })),
            "RNL-MANIFEST-INVALID",
            REFRESH,
        ),
    ];
    for (what, auth, code, names) in cases {
        let source = documents.write("source", &manifest(auth));
        let failure = load_source_execution(&source, pipeline(names))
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

#[test]
fn a_rotating_refresh_token_loads_and_names_the_secret_the_grant_reads() {
    let documents = Documents::new();
    let refresh = |extra: Value| {
        let mut auth = json!({
            "type": "oauth2_refresh_token",
            "token_url": "https://auth.example.com/oauth/token",
            "client_id": "{{ config['client_id'] }}",
            "client_secret": "{{ config['client_secret'] }}",
            "refresh_token": "{{ config['refresh_token'] }}"
        });
        for (key, value) in extra.as_object().unwrap() {
            auth[key] = value.clone();
        }
        auth
    };
    let names = ["client_secret", "refresh_token"];
    for rotate in [
        json!({"rotate": true}),
        json!({"rotate": {"response_field": "new_refresh_token"}}),
        json!({"rotate": false}),
    ] {
        let source = documents.write("source", &manifest(refresh(rotate.clone())));
        if let Err(failure) = load_source_execution(&source, pipeline(&names)) {
            panic!("{rotate}: {failure}");
        }
    }
    // The rotated secret is the key the grant reads, so a token the pipeline does not map to a
    // secret reference is refused by name.
    let source = documents.write("source", &manifest(refresh(json!({"rotate": true}))));
    let failure = load_source_execution(&source, pipeline(&["client_secret"]))
        .err()
        .expect("a rotated token that is not a secret reference is refused");
    assert!(
        failure.0.iter().any(|d| matches!(
            d.code,
            "RNL-AUTH-OAUTH-REFRESH-TOKEN-UPDATER" | "RNL-SECRET-REFERENCE-REQUIRED"
        )),
        "{failure}"
    );
}

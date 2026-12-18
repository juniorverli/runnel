//! JWT, session-token, legacy session-token, selective, and API-key body
//! authentication tests. Every credential and token is a
//! `CANARY` value that must never reach an error or report.
use super::super::jwt::pkcs8_rsa;
use super::super::*;
use crate::execution::compile::compile;
use crate::execution::{
    ExecutionOutcome, ExecutionPlan, HttpMethod, HttpResponse, Limits, Mode, SecretPort,
    SecretValue,
};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use chrono::{DateTime, Utc};
use jsonwebtoken::{Algorithm, DecodingKey, EncodingKey, Validation, jwk::Jwk};
use serde_json::json;
use std::collections::BTreeMap;
use std::{
    cell::Cell,
    collections::{BTreeSet, VecDeque},
    rc::Rc,
    time::Duration,
};

/// 2026-09-21T14:13:20Z.
const BASE: i64 = 1_790_000_000;

const RSA_PKCS8: &str = "-----BEGIN PRIVATE KEY-----
MIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcwggSjAgEAAoIBAQCu1HaeMXMmXGtF
uDOqp5KTJgPV40DBd55tK6aUxzMdCnsV6od5mvrDk62R2uLqzjZdC3M8FuYtOIs9
2FlqYURQ3AILBWFdb687PcvKKShb5qzZIUk3X3CLGxqPABosZ5kkFnNwII8kyBNQ
UGTZ5IAgCnPf/tGWExHTQeJSiTSELayrCyMSxjUhkuoo+iS1t7J0beiQUFtFpZB8
CHdwf3WlwCyDBwui78khKjE0iZM9cu8pj8erpNNtL5k2j528tYtw2RxTdnSabm+S
ei0db8LH0PpMcLWtl77MI8goiMGTDPdy+17qUo34NEYfDeDh9g12zfrWpvk4w+4t
IYDVU9fJAgMBAAECggEAIo3Zl/CcGrPfe9spUwxluvGjhm2xCcvzow4ikXtBjfbZ
Vv6QoidQcsFIZ/CEMvZo5kDyGKlJ+xwW4TVWjuEEmJqzSKxajxYY4zOWiLFTyb4w
4YVjrC8P1l6YBDV39tjO+sP5Mussf4+PyarqE+rGrA6E0nvRvsCsID4AVmHJ4Gm2
oJnKPa88PNbO1ipwpmUZ81FZpN8UdyqBmoYcQZ2bsE/Bn8lGxa5nJRRkGkDjjIvY
zpuQYAa1/U+VqGrRL4DiXFgN+89y1C1Vv2detjQAJ2Lodc9MMgL8uXKF4OPkMQW+
rtRjwbknc8x5lDlrlWWiVke6JzHnR300tQZGbsVF9QKBgQDn8ljA2qWqx/T8m0oI
R9i9LuNcltJKVsCH+XyaueuzFJCNYkTqyfyN5lhlr7o76azz/9VHpl5Pl6y703xO
pqQVfVu+4w+pI3nKMzVAeVnfDAekBxI++Bw5dFNf8E4CZv4apWpwyeTPcupxFlFD
1EEUqoWzq53Gu+cVfWmT6k8MBwKBgQDA9cxRHT0t/hcL81307Lg76zcBkIhWLjfj
MgPA5Ce0nZGwzkk9+uabExBiGx0OXt9uCm9l67gd5GHH511aEYp6GNXDBwhKpuEp
EDEtl9Zw2+GwYSlgzfdYltsImCrV18RRxfm0wA/2MjP3SmlpbyhgsqCxSAIr9Tvy
HiihEFaprwKBgFgO4PUuzXCeA3uXtS6ZoEaKs5TmSaYhc2zsIgtYBIzzhMG4ijOd
Rb3Vsr/ATHMMjzX/bciK+Ak9qz2P2ATALVFfS2KYL8zmBAnpERGOQLl2hrwWVy4C
4ixJ5pFo2ST+VwBkxplVfQHpPep7L5UR0zd2WdZRlE/r7JpzB485iJMnAoGAds1f
NHnKFy0fx23ZZVjxvYJ+ZWo1ZsoiArHiebp/b8ar0q3PjmeR39yG88A5zYVADyJB
oADXZSAdy9R5N2EhXzc3NVJ5Gm1Qp9WeUbHwh5/5fnzz2vQ028hVpx75EJw99RLt
QQoXSb9zG0gnSpDzzUVthnkNTT8530IORcwnb2UCgYEA2xIB/zHIajRMPIHbpRid
Y3i1WmB7P8RULK/sqhhe/I7ylly2gyaGxZxG/QgcRv8GkTqPEQGf9EQEu1b/9q/8
AQrpwougIy69qORAqjfvCiizYZ4lYs+MdtAgTXJKDvvzZi1E0wVTCscYkU6PeZyc
X/s6KbhvZVW4eTv0B5uNAdE=
-----END PRIVATE KEY-----
";

/// The same RSA key in PKCS#1 form.
const RSA_PKCS1: &str = "-----BEGIN RSA PRIVATE KEY-----
MIIEowIBAAKCAQEArtR2njFzJlxrRbgzqqeSkyYD1eNAwXeebSumlMczHQp7FeqH
eZr6w5Otkdri6s42XQtzPBbmLTiLPdhZamFEUNwCCwVhXW+vOz3LyikoW+as2SFJ
N19wixsajwAaLGeZJBZzcCCPJMgTUFBk2eSAIApz3/7RlhMR00HiUok0hC2sqwsj
EsY1IZLqKPoktbeydG3okFBbRaWQfAh3cH91pcAsgwcLou/JISoxNImTPXLvKY/H
q6TTbS+ZNo+dvLWLcNkcU3Z0mm5vknotHW/Cx9D6THC1rZe+zCPIKIjBkwz3cvte
6lKN+DRGHw3g4fYNds361qb5OMPuLSGA1VPXyQIDAQABAoIBACKN2ZfwnBqz33vb
KVMMZbrxo4ZtsQnL86MOIpF7QY322Vb+kKInUHLBSGfwhDL2aOZA8hipSfscFuE1
Vo7hBJias0isWo8WGOMzloixU8m+MOGFY6wvD9ZemAQ1d/bYzvrD+TLrLH+Pj8mq
6hPqxqwOhNJ70b7ArCA+AFZhyeBptqCZyj2vPDzWztYqcKZlGfNRWaTfFHcqgZqG
HEGdm7BPwZ/JRsWuZyUUZBpA44yL2M6bkGAGtf1Plahq0S+A4lxYDfvPctQtVb9n
XrY0ACdi6HXPTDIC/LlyheDj5DEFvq7UY8G5J3PMeZQ5a5VlolZHuicx50d9NLUG
Rm7FRfUCgYEA5/JYwNqlqsf0/JtKCEfYvS7jXJbSSlbAh/l8mrnrsxSQjWJE6sn8
jeZYZa+6O+ms8//VR6ZeT5esu9N8TqakFX1bvuMPqSN5yjM1QHlZ3wwHpAcSPvgc
OXRTX/BOAmb+GqVqcMnkz3LqcRZRQ9RBFKqFs6udxrvnFX1pk+pPDAcCgYEAwPXM
UR09Lf4XC/Nd9Oy4O+s3AZCIVi434zIDwOQntJ2RsM5JPfrmmxMQYhsdDl7fbgpv
Zeu4HeRhx+ddWhGKehjVwwcISqbhKRAxLZfWcNvhsGEpYM33WJbbCJgq1dfEUcX5
tMAP9jIz90ppaW8oYLKgsUgCK/U78h4ooRBWqa8CgYBYDuD1Ls1wngN7l7UumaBG
irOU5kmmIXNs7CILWASM84TBuIoznUW91bK/wExzDI81/23IivgJPas9j9gEwC1R
X0timC/M5gQJ6RERjkC5doa8FlcuAuIsSeaRaNkk/lcAZMaZVX0B6T3qey+VEdM3
dlnWUZRP6+yacwePOYiTJwKBgHbNXzR5yhctH8dt2WVY8b2CfmVqNWbKIgKx4nm6
f2/Gq9Ktz45nkd/chvPAOc2FQA8iQaAA12UgHcvUeTdhIV83NzVSeRptUKfVnlGx
8Ief+X5889r0NNvIVace+RCcPfUS7UEKF0m/cxtIJ0qQ881FbYZ5DU0/Od9CDkXM
J29lAoGBANsSAf8xyGo0TDyB26UYnWN4tVpgez/EVCyv7KoYXvyO8pZctoMmhsWc
Rv0IHEb/BpE6jxEBn/REBLtW//av/AEK6cKLoCMuvajkQKo37woos2GeJWLPjHbQ
IE1ySg7782YtRNMFUwrHGJFOj3mcnF/7Oim4b2VVuHk79AebjQHR
-----END RSA PRIVATE KEY-----
";

/// A P-256 key in PKCS#8 form.
const EC_PKCS8: &str = "-----BEGIN PRIVATE KEY-----
MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgyTABG20NkTvaPtTl
iS364tR7g27lI0jOQtn0tyu0py+hRANCAARnJI2m0M2i4Not1QEWj+2y99mdghU7
H7jmZgczboOyYmLmj4jLYwMyrqreUPPWAwmcUOocJW6xLub9cRqlaNGL
-----END PRIVATE KEY-----
";

/// The RFC 8032 section 7.1 test 1 Ed25519 key in PKCS#8 v1 form.
fn ed_pkcs8() -> String {
    let mut der = hex::decode("302e020100300506032b657004220420").unwrap();
    der.extend(
        hex::decode("9d61b19deffd5a60ba844af492ec2cc44449c5697b326919703bac031cae7f60").unwrap(),
    );
    format!(
        "-----BEGIN PRIVATE KEY-----\n{}\n-----END PRIVATE KEY-----\n",
        STANDARD.encode(der)
    )
}

#[derive(Clone, Default)]
struct TestClock {
    now: Rc<Cell<i64>>,
}
impl Clock for TestClock {
    fn now(&self) -> DateTime<Utc> {
        DateTime::from_timestamp(BASE + self.now.get(), 0).unwrap()
    }
    fn elapsed(&self) -> Duration {
        Duration::ZERO
    }
    fn sleep(&mut self, d: Duration) {
        self.now.set(self.now.get() + d.as_secs() as i64);
    }
}

struct Sent {
    url: String,
    method: HttpMethod,
    headers: BTreeMap<String, String>,
    body: Option<Value>,
}

/// Scripted replies; each send advances the clock by `step` seconds.
struct Http {
    replies: VecDeque<(u16, Vec<u8>)>,
    sent: Vec<Sent>,
    clock: TestClock,
    step: i64,
}
impl Http {
    fn new(clock: &TestClock, replies: Vec<(u16, Value)>) -> Self {
        Self {
            replies: replies
                .into_iter()
                .map(|(status, v)| (status, serde_json::to_vec(&v).unwrap()))
                .collect(),
            sent: Vec::new(),
            clock: clock.clone(),
            step: 0,
        }
    }
    fn header(&self, index: usize, name: &str) -> Option<&str> {
        self.sent[index].headers.get(name).map(String::as_str)
    }
    /// The form fields of a form-encoded request body.
    fn form_of(&self, index: usize) -> Vec<(String, String)> {
        let body = self.sent[index]
            .body
            .as_ref()
            .and_then(Value::as_str)
            .unwrap();
        url::form_urlencoded::parse(body.as_bytes())
            .into_owned()
            .collect()
    }
}
impl HttpPort for Http {
    fn send(&mut self, r: &HttpRequest, _: usize, _: Duration) -> Result<HttpResponse> {
        self.sent.push(Sent {
            url: r.url.clone(),
            method: r.method,
            headers: r.headers.clone(),
            // A JSON body is parsed; a form body is kept as its text.
            body: r.body.as_deref().map(|b| {
                serde_json::from_slice(b)
                    .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(b).into_owned()))
            }),
        });
        self.clock.now.set(self.clock.now.get() + self.step);
        let (status, body) = self.replies.pop_front().ok_or(ExecutionError::Http)?;
        Ok(HttpResponse {
            status,
            headers: BTreeMap::new(),
            body,
        })
    }
}

/// Each secret resolves to its `values` entry, or `CANARY-<name>`.
#[derive(Default)]
struct Secrets(BTreeMap<String, String>);
impl SecretPort for Secrets {
    fn access(&mut self, resource: &str, _: Duration) -> Result<SecretValue> {
        let name = resource.split('/').nth(3).unwrap();
        Ok(SecretValue {
            version: resource.into(),
            value: self
                .0
                .get(name)
                .cloned()
                .unwrap_or_else(|| format!("CANARY-{name}")),
        })
    }
}

#[derive(Default)]
struct Sink(Vec<Vec<Value>>);
impl RecordSink for Sink {
    fn page(&mut self, _: usize, records: &[Value]) -> Result<()> {
        self.0.push(records.to_vec());
        Ok(())
    }
}

fn requester(auth: &Value) -> Value {
    json!({"type":"HttpRequester","url_base":"https://api.example.invalid/v1/","path":"items","authenticator":auth})
}

/// One `items` stream whose requester is `requester`, and a pipeline with
/// `config` and Secret Manager references for `secrets`.
fn documents(requester: Value, secrets: &[&str], config: Value) -> (Value, Value) {
    let references: Map<String, Value> = secrets
        .iter()
        .map(|s| {
            (
                (*s).to_owned(),
                format!("projects/test/secrets/{s}/versions/1").into(),
            )
        })
        .collect();
    (
        json!({"type":"DeclarativeSource","version":"0.1.0","check":{"type":"CheckStream","stream_names":["items"]},
            "streams":[{"type":"DeclarativeStream","name":"items","retriever":{"type":"SimpleRetriever","requester":requester,
            "record_selector":{"type":"RecordSelector","extractor":{"type":"DpathExtractor","field_path":["items"]}}}}]}),
        json!({"id":"test","streams":[{"name":"items","sync_mode":"full_refresh"}],
            "config":config,"secrets":references}),
    )
}

/// `documents` with one page per record (`PageIncrement`, page size 1).
fn paged(mut source: Value) -> Value {
    source["streams"][0]["retriever"]["paginator"] = json!({"type":"DefaultPaginator",
        "pagination_strategy":{"type":"PageIncrement","page_size":1,"start_from_page":1},
        "page_token_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"page"}});
    source
}

fn run(
    plan: &ExecutionPlan,
    http: &mut Http,
    clock: &TestClock,
    secrets: Secrets,
) -> Result<ExecutionOutcome> {
    let mut secrets = secrets;
    plan.execute(
        http,
        &mut secrets,
        &mut clock.clone(),
        &mut Sink::default(),
        &Limits::default(),
        Mode::Extract,
        &BTreeMap::new(),
    )
}

fn page(id: u64) -> (u16, Value) {
    (200, json!({"items":[{"id":id}]}))
}

fn assert_clean(text: &str) {
    assert!(!text.contains("CANARY"), "{text}");
}

/// The validation codes for `requester`.
fn validate(requester: &Value, pipeline: &Value) -> Vec<&'static str> {
    let references = pipeline["secrets"]
        .as_object()
        .unwrap()
        .keys()
        .cloned()
        .collect();
    let mut errors = Vec::new();
    crate::components::validate_component_semantics(
        requester,
        "",
        &references,
        pipeline["config"].as_object().unwrap(),
        &mut errors,
    );
    errors.into_iter().map(|e| e.code).collect()
}

/// Validation and compilation agree on every case; rejected ones name `code`.
fn assert_agreement(cases: Vec<(Value, &[&str], Value, Option<&str>)>) {
    for (requester, secrets, config, code) in cases {
        let (source, pipeline) = documents(requester.clone(), secrets, config);
        let compiled = compile(&source, &pipeline);
        let codes = validate(&requester, &pipeline);
        assert_eq!(compiled.is_ok(), code.is_none(), "compile: {requester}");
        assert_eq!(
            codes.is_empty(),
            code.is_none(),
            "validate: {requester}: {codes:?}"
        );
        if let Some(code) = code {
            assert!(codes.contains(&code), "{requester}: {codes:?}");
            assert_clean(&compiled.err().unwrap().to_string());
        }
    }
}

// --- JWT ---------------------------------------------------------------

fn der(pem: &str) -> Vec<u8> {
    let body: String = pem.lines().filter(|l| !l.starts_with("-----")).collect();
    STANDARD.decode(body).unwrap()
}

/// The verification key for a signing key.
fn decoding_key(algorithm: Algorithm, pem: &str) -> DecodingKey {
    let key = match algorithm {
        Algorithm::RS256 | Algorithm::RS384 | Algorithm::PS256 => {
            EncodingKey::from_rsa_der(&der(RSA_PKCS1))
        }
        Algorithm::ES256 => EncodingKey::from_ec_der(&der(pem)),
        _ => EncodingKey::from_ed_der(&der(pem)),
    };
    DecodingKey::from_jwk(&Jwk::from_encoding_key(&key, algorithm).unwrap()).unwrap()
}

/// Verify `token`'s signature and return its header and claims.
fn verify(token: &str, key: &DecodingKey, algorithm: Algorithm) -> (Value, Value) {
    let mut validation = Validation::new(algorithm);
    // The test clock is not the system clock: claims are compared exactly.
    validation.validate_exp = false;
    validation.required_spec_claims.clear();
    validation.validate_aud = false;
    let data = jsonwebtoken::decode::<Value>(token, key, &validation).unwrap();
    let header = token.split('.').next().unwrap();
    let header = serde_json::from_slice(
        &base64::engine::general_purpose::URL_SAFE_NO_PAD
            .decode(header)
            .unwrap(),
    )
    .unwrap();
    (header, data.claims)
}

fn jwt(algorithm: &str) -> Value {
    json!({"type":"JwtAuthenticator","secret_key":"{{ config['signing_key'] }}","algorithm":algorithm,
        "token_duration":600,"header_prefix":"Bearer",
        "jwt_headers":{"kid":"{{ config['key_id'] }}","cty":"JWT"},
        "additional_jwt_headers":{"x-tenant":"{{ config['tenant'] }}"},
        "jwt_payload":{"iss":"{{ config['issuer'] }}","sub":"runnel","aud":"appstoreconnect-v1"},
        "additional_jwt_payload":{"scope":"read","level":3}})
}

fn jwt_config() -> Value {
    json!({"key_id":"kid-1","tenant":"acme","issuer":"issuer-1"})
}

#[test]
fn jwt_signs_with_the_declared_algorithm_claims_and_expiry() {
    let hmac = "CANARY-hmac-secret";
    let cases: Vec<(&str, String, Option<DecodingKey>, Algorithm)> = vec![
        (
            "HS256",
            hmac.into(),
            Some(DecodingKey::from_secret(hmac.as_bytes()).unwrap()),
            Algorithm::HS256,
        ),
        (
            "HS512",
            hmac.into(),
            Some(DecodingKey::from_secret(hmac.as_bytes()).unwrap()),
            Algorithm::HS512,
        ),
        ("RS256", RSA_PKCS8.into(), None, Algorithm::RS256),
        ("RS384", RSA_PKCS1.into(), None, Algorithm::RS384),
        ("PS256", RSA_PKCS8.into(), None, Algorithm::PS256),
        ("ES256", EC_PKCS8.into(), None, Algorithm::ES256),
        ("EdDSA", ed_pkcs8(), None, Algorithm::EdDSA),
    ];
    for (name, secret, key, algorithm) in cases {
        let key = key.unwrap_or_else(|| decoding_key(algorithm, &secret));
        let (source, pipeline) = documents(requester(&jwt(name)), &["signing_key"], jwt_config());
        let plan = compile(&source, &pipeline).unwrap();
        let clock = TestClock::default();
        let mut http = Http::new(&clock, vec![page(1)]);
        let secrets = Secrets(BTreeMap::from([("signing_key".into(), secret)]));
        let outcome = run(&plan, &mut http, &clock, secrets).unwrap();
        let sent = http.header(0, "authorization").unwrap();
        let token = sent.strip_prefix("Bearer ").unwrap();
        let (header, claims) = verify(token, &key, algorithm);
        assert_eq!(
            header,
            json!({"alg":name,"typ":"JWT","kid":"kid-1","cty":"JWT","x-tenant":"acme"}),
            "{name}"
        );
        assert_eq!(
            claims,
            json!({"iss":"issuer-1","sub":"runnel","aud":"appstoreconnect-v1","scope":"read","level":3,
                "iat":BASE,"nbf":BASE,"exp":BASE + 600}),
            "{name}"
        );
        // Signing is offline: one request, and the report carries no value.
        assert_eq!(outcome.report.requests, 1);
        assert_clean(&serde_json::to_string(&outcome.report).unwrap());
    }
}

#[test]
fn jwt_base64_secret_and_request_parameter_follow_the_manifest() {
    let mut auth = json!({"type":"JwtAuthenticator","secret_key":"{{ config['signing_key'] }}","algorithm":"HS256",
        "base64_encode_secret_key":true,
        "request_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"jwt"}});
    let (source, pipeline) = documents(requester(&auth), &["signing_key"], json!({}));
    let plan = compile(&source, &pipeline).unwrap();
    let clock = TestClock::default();
    let mut http = Http::new(&clock, vec![page(1)]);
    run(&plan, &mut http, &clock, Secrets::default()).unwrap();
    let url = url::Url::parse(&http.sent[0].url).unwrap();
    let (_, token) = url.query_pairs().find(|(k, _)| k == "jwt").unwrap();
    // The signature uses the base64 text of the secret.
    let key = DecodingKey::from_secret(STANDARD.encode("CANARY-signing_key").as_bytes()).unwrap();
    let (header, claims) = verify(&token, &key, Algorithm::HS256);
    assert_eq!(header, json!({"alg":"HS256","typ":"JWT"}));
    assert_eq!(claims, json!({"iat":BASE,"nbf":BASE,"exp":BASE + 1200}));
    assert!(!http.sent[0].headers.contains_key("authorization"));
    // An empty prefix sends the bare token.
    auth["header_prefix"] = json!("");
    auth.as_object_mut().unwrap().remove("request_option");
    let (source, pipeline) = documents(requester(&auth), &["signing_key"], json!({}));
    let plan = compile(&source, &pipeline).unwrap();
    let mut http = Http::new(&clock, vec![page(1)]);
    run(&plan, &mut http, &clock, Secrets::default()).unwrap();
    assert_eq!(
        http.header(0, "authorization").unwrap().split('.').count(),
        3
    );
}

#[test]
fn jwt_is_signed_again_before_it_expires() {
    let auth = json!({"type":"JwtAuthenticator","secret_key":"{{ config['signing_key'] }}","algorithm":"HS256","token_duration":120});
    let (source, pipeline) = documents(requester(&auth), &["signing_key"], json!({}));
    let plan = compile(&paged(source), &pipeline).unwrap();
    let clock = TestClock::default();
    let mut http = Http::new(
        &clock,
        vec![page(1), page(2), page(3), (200, json!({"items":[]}))],
    );
    http.step = 50;
    run(&plan, &mut http, &clock, Secrets::default()).unwrap();
    let key = DecodingKey::from_secret(b"CANARY-signing_key").unwrap();
    let issued: Vec<i64> = (0..4)
        .map(|i| {
            let token = http.header(i, "authorization").unwrap();
            verify(token, &key, Algorithm::HS256).1["iat"]
                .as_i64()
                .unwrap()
                - BASE
        })
        .collect();
    // A 120-second token is renewed 60 seconds before it expires.
    assert_eq!(issued, [0, 0, 100, 100]);
}

#[test]
fn jwt_unusable_keys_fail_without_values() {
    for (algorithm, secret) in [
        ("RS256", "CANARY-not-a-pem".to_owned()),
        ("RS256", EC_PKCS8.to_owned()),
        ("ES256", RSA_PKCS1.to_owned()),
        ("ES256", "-----BEGIN ENCRYPTED PRIVATE KEY-----\nQ0FOQVJZ\n-----END ENCRYPTED PRIVATE KEY-----\n".to_owned()),
        ("HS256", String::new()),
    ] {
        let auth = json!({"type":"JwtAuthenticator","secret_key":"{{ config['signing_key'] }}","algorithm":algorithm});
        let (source, pipeline) = documents(requester(&auth), &["signing_key"], json!({}));
        let plan = compile(&source, &pipeline).unwrap();
        let clock = TestClock::default();
        let mut http = Http::new(&clock, vec![page(1)]);
        let secrets = Secrets(BTreeMap::from([("signing_key".into(), secret)]));
        let error = run(&plan, &mut http, &clock, secrets).err().unwrap();
        assert!(matches!(error, ExecutionError::JwtSigning | ExecutionError::Secret), "{error}");
        assert!(http.sent.is_empty(), "nothing is sent unsigned");
        assert_clean(&error.to_string());
    }
}

/// Encrypted PKCS#8 keys, decrypted with the passphrase `runnel-test`, and their unencrypted
/// twins, which verify the tokens.
const EC_ENCRYPTED: &str =
    include_str!("../../../../fixtures/jwt/jwt-ec-p256.enc-sha256-aes256.pem");
const RSA_ENCRYPTED: &str =
    include_str!("../../../../fixtures/jwt/jwt-rsa2048.enc-sha384-aes192.pem");
const EC_PLAIN: &str = include_str!("../../../../fixtures/jwt/jwt-ec-p256.plain.pem");
const RSA_PLAIN: &str = include_str!("../../../../fixtures/jwt/jwt-rsa2048.plain.pem");

/// The verification key of an unencrypted PKCS#8 fixture key.
fn verifying_key(algorithm: Algorithm, plain: &str) -> DecodingKey {
    let bytes = der(plain);
    let key = match algorithm {
        Algorithm::RS256 => EncodingKey::from_rsa_der(pkcs8_rsa(&bytes).unwrap()),
        _ => EncodingKey::from_ec_der(&bytes),
    };
    DecodingKey::from_jwk(&Jwk::from_encoding_key(&key, algorithm).unwrap()).unwrap()
}

#[test]
fn jwt_signs_with_an_encrypted_key() {
    for (name, encrypted, plain, algorithm) in [
        ("ES256", EC_ENCRYPTED, EC_PLAIN, Algorithm::ES256),
        ("RS256", RSA_ENCRYPTED, RSA_PLAIN, Algorithm::RS256),
    ] {
        let auth = json!({"type":"JwtAuthenticator","secret_key":"{{ config['signing_key'] }}",
            "passphrase":"{{ config['passphrase_key'] }}","algorithm":name});
        let (source, pipeline) = documents(
            requester(&auth),
            &["signing_key", "passphrase_key"],
            json!({}),
        );
        let plan = compile(&source, &pipeline).unwrap();
        let clock = TestClock::default();
        let mut http = Http::new(&clock, vec![page(1)]);
        let secrets = Secrets(BTreeMap::from([
            ("signing_key".into(), encrypted.into()),
            ("passphrase_key".into(), "runnel-test".into()),
        ]));
        let outcome = run(&plan, &mut http, &clock, secrets).unwrap();
        let token = http.header(0, "authorization").unwrap();
        let (header, claims) = verify(token, &verifying_key(algorithm, plain), algorithm);
        assert_eq!(header["alg"], json!(name));
        assert_eq!(claims["iat"], json!(BASE));
        assert_eq!(outcome.report.requests, 1);
        assert_clean(&serde_json::to_string(&outcome.report).unwrap());
    }
}

#[test]
fn jwt_wrong_passphrase_fails_without_values() {
    // A run fails with the same value-free error for every passphrase fault: a wrong
    // passphrase, no passphrase for an encrypted key, a passphrase for a plain key, and a
    // passphrase with an HMAC algorithm.
    let fail = |auth: Value, secrets: &[&str], values: &[(&str, &str)]| {
        let (source, pipeline) = documents(requester(&auth), secrets, json!({}));
        let plan = compile(&source, &pipeline).unwrap();
        let clock = TestClock::default();
        let mut http = Http::new(&clock, vec![page(1)]);
        let values = Secrets(
            values
                .iter()
                .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
                .collect(),
        );
        let error = run(&plan, &mut http, &clock, values).err().unwrap();
        assert!(matches!(error, ExecutionError::JwtSigning), "{error}");
        assert!(http.sent.is_empty(), "nothing is sent unsigned");
        for text in [error.to_string(), format!("{error:?}")] {
            assert_clean(&text);
            assert!(
                !text.contains("runnel-test") && !text.contains("BEGIN"),
                "{text}"
            );
        }
    };
    let signed = |algorithm: &str, passphrase: bool| {
        let mut auth = json!({"type":"JwtAuthenticator","secret_key":"{{ config['signing_key'] }}",
            "algorithm":algorithm});
        if passphrase {
            auth["passphrase"] = json!("{{ config['passphrase_key'] }}");
        }
        auth
    };
    fail(
        signed("ES256", true),
        &["signing_key", "passphrase_key"],
        &[
            ("signing_key", EC_ENCRYPTED),
            ("passphrase_key", "CANARY-wrong"),
        ],
    );
    fail(
        signed("ES256", false),
        &["signing_key"],
        &[("signing_key", EC_ENCRYPTED)],
    );
    fail(
        signed("ES256", true),
        &["signing_key", "passphrase_key"],
        &[("signing_key", EC_PLAIN), ("passphrase_key", "runnel-test")],
    );
    fail(
        signed("HS256", true),
        &["signing_key", "passphrase_key"],
        &[
            ("signing_key", "CANARY-hmac-secret"),
            ("passphrase_key", "runnel-test"),
        ],
    );
}

#[test]
fn jwt_validation_and_compilation_share_one_verdict() {
    let with = |field: &str, value: Value| {
        let mut auth = json!({"type":"JwtAuthenticator","secret_key":"{{ config['signing_key'] }}","algorithm":"RS256"});
        auth[field] = value;
        requester(&auth)
    };
    let keys: &[&str] = &["signing_key"];
    let mut header = with("algorithm", json!("HS256"));
    header["request_headers"] = json!({"authorization":"x"});
    assert_agreement(vec![
        (with("token_duration", json!(3600)), keys, json!({}), None),
        (
            with("passphrase", json!("{{ config['passphrase_key'] }}")),
            &["signing_key", "passphrase_key"],
            json!({}),
            None,
        ),
        (
            with("passphrase", json!("runnel-test")),
            keys,
            json!({}),
            Some("RNL-SECRET-REFERENCE-REQUIRED"),
        ),
        (
            with("passphrase", json!("{{ config['passphrase_plain'] }}")),
            keys,
            json!({"passphrase_plain": "runnel-test"}),
            Some("RNL-SECRET-REFERENCE-REQUIRED"),
        ),
        (
            with("algorithm", json!("ES512")),
            keys,
            json!({}),
            Some("RNL-AUTH-JWT-UNSUPPORTED"),
        ),
        (
            with("algorithm", json!("ES256K")),
            keys,
            json!({}),
            Some("RNL-AUTH-JWT-UNSUPPORTED"),
        ),
        (
            with("base64_encode_secret_key", json!(true)),
            keys,
            json!({}),
            Some("RNL-AUTH-JWT-UNSUPPORTED"),
        ),
        (
            with("token_duration", json!(0)),
            keys,
            json!({}),
            Some("RNL-AUTH-JWT-UNSUPPORTED"),
        ),
        (
            with("token_duration", json!(86_401)),
            keys,
            json!({}),
            Some("RNL-AUTH-JWT-UNSUPPORTED"),
        ),
        (
            with("additional_jwt_headers", json!({"alg":"none"})),
            keys,
            json!({}),
            Some("RNL-AUTH-JWT-UNSUPPORTED"),
        ),
        (
            with("additional_jwt_payload", json!({"exp":1})),
            keys,
            json!({}),
            Some("RNL-AUTH-JWT-UNSUPPORTED"),
        ),
        (
            with("additional_jwt_payload", json!({"roles":["a"]})),
            keys,
            json!({}),
            Some("RNL-AUTH-JWT-UNSUPPORTED"),
        ),
        (
            with("jwt_payload", json!({"jti":"x"})),
            keys,
            json!({}),
            Some("RNL-AUTH-JWT-UNSUPPORTED"),
        ),
        (
            with("jwt_payload", json!({"iss":"{{ stream_partition.id }}"})),
            keys,
            json!({}),
            Some("RNL-AUTH-JWT-UNSUPPORTED"),
        ),
        (
            with(
                "request_option",
                json!({"type":"RequestOption","inject_into":"body_json","field_name":"jwt"}),
            ),
            keys,
            json!({}),
            Some("RNL-AUTH-JWT-UNSUPPORTED"),
        ),
        (
            with("secret_key", json!("CANARY-literal")),
            keys,
            json!({}),
            Some("RNL-SECRET-REFERENCE-REQUIRED"),
        ),
        (
            with("algorithm", json!("RS256")),
            &[],
            json!({"signing_key":"x"}),
            Some("RNL-SECRET-REFERENCE-REQUIRED"),
        ),
        (header, keys, json!({}), Some("RNL-AUTH-OPTION-COLLISION")),
    ]);
}

// --- Session tokens ----------------------------------------------------

fn login_requester() -> Value {
    json!({"type":"HttpRequester","url_base":"https://auth.example.invalid/{{ config['tenant'] }}/","path":"session",
        "http_method":"POST","request_headers":{"X-Client":"runnel"},
        "request_body_json":{"username":"{{ config['username'] }}","password":"{{ config['password'] }}"}})
}

fn session(authentication: Value) -> Value {
    json!({"type":"SessionTokenAuthenticator","login_requester":login_requester(),
        "session_token_path":["data","token"],"expiration_duration":"PT2M",
        "request_authentication":authentication})
}

const SESSION_SECRETS: &[&str] = &["username", "password"];

fn login(token: &str) -> (u16, Value) {
    (200, json!({"data":{"token":token}}))
}

#[test]
fn a_session_login_may_send_a_form_body() {
    // keka, pardot, ebay (`request_body_data`), ramp (a typed `RequestBodyUrlEncodedForm`): the
    // login is a credential place, so its fields may read secrets.
    let with_body = |field: &str, body: Value| {
        let mut auth = session(json!({"type":"Bearer"}));
        let login = auth["login_requester"].as_object_mut().unwrap();
        login.remove("request_body_json");
        login.remove("request_headers");
        login.insert(field.to_owned(), body);
        auth
    };
    let form_fields = json!({"grant_type":"password","user":"{{ config['username'] }}",
        "secret":"{{ config['password'] }}","tenant":"{{ config['tenant'] }}"});
    for (field, body) in [
        ("request_body_data", form_fields.clone()),
        (
            "request_body",
            json!({"type":"RequestBodyUrlEncodedForm","value":form_fields.clone()}),
        ),
    ] {
        let auth = with_body(field, body);
        let (source, pipeline) =
            documents(requester(&auth), SESSION_SECRETS, json!({"tenant":"acme"}));
        let plan = compile(&paged(source), &pipeline).unwrap_or_else(|e| panic!("{field}: {e:?}"));
        let clock = TestClock::default();
        let mut http = Http::new(
            &clock,
            vec![login("CANARY-SESSION"), page(1), (200, json!({"items":[]}))],
        );
        run(&plan, &mut http, &clock, Secrets::default()).unwrap();
        let first = &http.sent[0];
        assert_eq!(
            first.body,
            Some(Value::String(
                "grant_type=password&secret=CANARY-password&tenant=acme&user=CANARY-username"
                    .into()
            )),
            "{field}"
        );
        assert_eq!(
            first.headers.get("content-type").map(String::as_str),
            Some("application/x-www-form-urlencoded"),
            "{field}"
        );
    }
    // A typed JSON object is the JSON body; the rest is refused: a raw string, two bodies at
    // once, a nested form, a JSON content type on a form, and the typed kinds with no object.
    let typed_json = with_body(
        "request_body",
        json!({"type":"RequestBodyJsonObject","value":{"user":"{{ config['username'] }}"}}),
    );
    let (source, pipeline) = documents(
        requester(&typed_json),
        SESSION_SECRETS,
        json!({"tenant":"acme"}),
    );
    assert!(compile(&paged(source), &pipeline).is_ok());
    let mut two = with_body("request_body_data", form_fields.clone());
    two["login_requester"]["request_body_json"] = json!({"a":"b"});
    let mut nested = with_body("request_body_data", json!({"a":{"b":"c"}}));
    nested["login_requester"]["http_method"] = json!("POST");
    let mut wrong_type = with_body("request_body_data", form_fields.clone());
    wrong_type["login_requester"]["request_headers"] = json!({"Content-Type":"application/json"});
    for refused in [
        with_body("request_body_data", json!("a=b")),
        two,
        nested,
        wrong_type,
        with_body(
            "request_body",
            json!({"type":"RequestBodyPlainText","value":"x"}),
        ),
        with_body(
            "request_body",
            json!({"type":"RequestBodyUrlEncodedForm","value":"x"}),
        ),
    ] {
        let (source, pipeline) = documents(
            requester(&refused),
            SESSION_SECRETS,
            json!({"tenant":"acme"}),
        );
        assert!(compile(&paged(source), &pipeline).is_err(), "{refused}");
    }
}

#[test]
fn session_logs_in_once_and_injects_an_api_key_template() {
    for (option, located) in [("header", true), ("request_parameter", false)] {
        let auth = session(
            json!({"type":"ApiKey","api_token":"Token {{ session_token }}",
            "inject_into":{"type":"RequestOption","inject_into":option,"field_name":"X-Session"}}),
        );
        let (source, pipeline) =
            documents(requester(&auth), SESSION_SECRETS, json!({"tenant":"acme"}));
        let plan = compile(&paged(source), &pipeline).unwrap();
        let clock = TestClock::default();
        let mut http = Http::new(
            &clock,
            vec![login("CANARY-SESSION"), page(1), (200, json!({"items":[]}))],
        );
        let outcome = run(&plan, &mut http, &clock, Secrets::default()).unwrap();
        let first = &http.sent[0];
        assert_eq!(first.url, "https://auth.example.invalid/acme/session");
        assert_eq!(first.method, HttpMethod::Post);
        assert_eq!(
            first.body,
            Some(json!({"username":"CANARY-username","password":"CANARY-password"}))
        );
        assert_eq!(
            first.headers,
            BTreeMap::from([
                ("content-type".into(), "application/json".into()),
                ("x-client".into(), "runnel".into()),
            ])
        );
        for sent in &http.sent[1..] {
            let value = if located {
                sent.headers.get("x-session").cloned()
            } else {
                url::Url::parse(&sent.url)
                    .unwrap()
                    .query_pairs()
                    .find(|(k, _)| k == "X-Session")
                    .map(|(_, v)| v.into_owned())
            };
            assert_eq!(value.as_deref(), Some("Token CANARY-SESSION"));
        }
        // One login, counted against the run's request budget.
        assert_eq!(outcome.report.requests, 3);
        assert_clean(&serde_json::to_string(&outcome.report).unwrap());
    }
}

#[test]
fn session_bearer_logs_in_again_only_after_expiry() {
    let auth = session(json!({"type":"Bearer"}));
    let (source, pipeline) = documents(requester(&auth), SESSION_SECRETS, json!({"tenant":"acme"}));
    let plan = compile(&paged(source), &pipeline).unwrap();
    let clock = TestClock::default();
    let mut http = Http::new(
        &clock,
        vec![
            login("CANARY-ONE"),
            page(1),
            page(2),
            login("CANARY-TWO"),
            page(3),
            (200, json!({"items":[]})),
        ],
    );
    http.step = 30;
    run(&plan, &mut http, &clock, Secrets::default()).unwrap();
    // A PT2M session is renewed 60 seconds before it lapses: at t = 90.
    let bearer: Vec<Option<&str>> = (0..6).map(|i| http.header(i, "authorization")).collect();
    assert_eq!(
        bearer,
        [
            None,
            Some("Bearer CANARY-ONE"),
            Some("Bearer CANARY-ONE"),
            None,
            Some("Bearer CANARY-TWO"),
            Some("Bearer CANARY-TWO")
        ]
    );
    assert!(http.sent[3].url.ends_with("/session"));
}

#[test]
fn session_login_failures_fail_safely_without_values() {
    let cases = [
        (
            (400, json!({"error":"CANARY-denied"})),
            ExecutionError::SessionLoginEndpoint,
        ),
        (
            (403, json!({"error":"CANARY-denied"})),
            ExecutionError::SessionLoginEndpoint,
        ),
        (
            (401, json!({"error":"CANARY-denied"})),
            ExecutionError::SessionLoginEndpoint,
        ),
        (
            (200, json!({"data":{}})),
            ExecutionError::SessionTokenMissing,
        ),
        (
            (200, json!({"data":{"token":""}})),
            ExecutionError::SessionTokenMissing,
        ),
        (
            (200, json!({"data":{"token":{"CANARY":1}}})),
            ExecutionError::SessionTokenMalformed,
        ),
        (
            (200, json!({"data":{"token":"CANARY with space"}})),
            ExecutionError::SessionTokenMalformed,
        ),
    ];
    for (reply, expected) in cases {
        let status = reply.0;
        let auth = session(json!({"type":"Bearer"}));
        let (source, pipeline) =
            documents(requester(&auth), SESSION_SECRETS, json!({"tenant":"acme"}));
        let plan = compile(&source, &pipeline).unwrap();
        let clock = TestClock::default();
        let mut http = Http::new(&clock, vec![reply]);
        let error = run(&plan, &mut http, &clock, Secrets::default())
            .err()
            .unwrap();
        assert_eq!(error.primary_error(), &expected);
        let diagnostic = error.source_http_diagnostic().unwrap();
        assert_eq!((diagnostic.status, diagnostic.attempts), (Some(status), 1));
        assert!(!diagnostic.retry_exhausted);
        assert!(diagnostic.stop_reason.is_some());
        assert!(diagnostic.is_valid());
        assert_clean(&serde_json::to_string(&error).unwrap());
        assert_eq!(http.sent.len(), 1, "no data request after a failed login");
        assert_clean(&error.to_string());
    }
    // The login request is inside the run's request budget.
    let auth = session(json!({"type":"Bearer"}));
    let (source, pipeline) = documents(requester(&auth), SESSION_SECRETS, json!({"tenant":"acme"}));
    let plan = compile(&source, &pipeline).unwrap();
    let clock = TestClock::default();
    let mut http = Http::new(&clock, vec![login("CANARY-T"), page(1)]);
    let limits = Limits {
        requests: 1,
        ..Limits::default()
    };
    let error = plan
        .execute(
            &mut http,
            &mut Secrets::default(),
            &mut clock.clone(),
            &mut Sink::default(),
            &limits,
            Mode::Extract,
            &BTreeMap::new(),
        )
        .err()
        .unwrap();
    assert_eq!(error, ExecutionError::Budget);
}

#[test]
fn session_validation_and_compilation_share_one_verdict() {
    let with = |change: &dyn Fn(&mut Value)| {
        let mut auth = session(json!({"type":"Bearer"}));
        change(&mut auth);
        requester(&auth)
    };
    let config = || json!({"tenant":"acme","url":"https://auth.example.invalid/x"});
    let s = SESSION_SECRETS;
    assert_agreement(vec![
        (with(&|_| {}), s, config(), None),
        (
            with(&|a| a["expiration_duration"] = json!("P1DT2H")),
            s,
            config(),
            None,
        ),
        (
            with(
                &|a| a["login_requester"]["authenticator"] = json!({"type":"BasicHttpAuthenticator","username":"{{ config['username'] }}","password":"{{ config['password'] }}"}),
            ),
            s,
            config(),
            None,
        ),
        (
            with(
                &|a| a["request_authentication"] = json!({"type":"ApiKey","inject_into":{"type":"RequestOption","inject_into":"header","field_name":"X-Session"}}),
            ),
            s,
            config(),
            None,
        ),
        (
            with(&|a| a["expiration_duration"] = json!("1 hour")),
            s,
            config(),
            Some("RNL-AUTH-SESSION-UNSUPPORTED"),
        ),
        (
            with(&|a| a["decoder"] = json!({"type":"XmlDecoder"})),
            s,
            config(),
            Some("RNL-AUTH-SESSION-UNSUPPORTED"),
        ),
        // A handler with response filters would change what counts as a login failure.
        (
            with(&|a| {
                a["login_requester"]["error_handler"] = json!({"type":"DefaultErrorHandler",
                    "response_filters":[{"type":"HttpResponseFilter","http_codes":[401],"action":"FAIL"}]})
            }),
            s,
            config(),
            Some("RNL-AUTH-SESSION-UNSUPPORTED"),
        ),
        // A plain handler (a retry count) asks for what the login send already does.
        (
            with(&|a| {
                a["login_requester"]["error_handler"] =
                    json!({"type":"DefaultErrorHandler","max_retries":5})
            }),
            s,
            config(),
            None,
        ),
        (
            with(
                &|a| a["login_requester"]["authenticator"] = json!({"type":"OAuthAuthenticator","access_token_value":"{{ config['username'] }}"}),
            ),
            s,
            config(),
            Some("RNL-AUTH-SESSION-UNSUPPORTED"),
        ),
        (
            with(&|a| a["login_requester"]["http_method"] = json!("GET")),
            s,
            config(),
            Some("RNL-AUTH-SESSION-UNSUPPORTED"),
        ),
        (
            with(
                &|a| a["request_authentication"] = json!({"type":"ApiKey","api_token":"{{ config['tenant'] }}","inject_into":{"type":"RequestOption","inject_into":"header","field_name":"X"}}),
            ),
            s,
            config(),
            Some("RNL-AUTH-SESSION-UNSUPPORTED"),
        ),
        (
            with(&|a| a["login_requester"]["url_base"] = json!("ftp://auth.example.invalid/")),
            s,
            config(),
            Some("RNL-AUTH-SESSION-ENDPOINT-UNSAFE"),
        ),
        (
            with(&|a| a["login_requester"]["path"] = json!("https://elsewhere.invalid/session")),
            s,
            config(),
            Some("RNL-AUTH-SESSION-ENDPOINT-UNSAFE"),
        ),
        (
            with(&|a| a["login_requester"]["path"] = json!("session?user=x")),
            s,
            config(),
            Some("RNL-AUTH-SESSION-ENDPOINT-UNSAFE"),
        ),
        (
            with(&|a| {
                a["login_requester"]["url_base"] =
                    json!("https://{{ config['username'] }}.example.invalid/")
            }),
            s,
            config(),
            Some("RNL-AUTH-SESSION-ENDPOINT-UNSAFE"),
        ),
        (
            with(&|a| {
                a["login_requester"]["url_base"] = json!("{{ config['url'] }}");
            }),
            s,
            config(),
            Some("RNL-AUTH-SESSION-ENDPOINT-CONFIG-UNSAFE"),
        ),
        (
            with(&|a| {
                a["login_requester"]["authenticator"] =
                    json!({"type":"BearerAuthenticator","api_token":"{{ config['username'] }}"})
            }),
            s,
            config(),
            Some("RNL-AUTH-SESSION-UNSUPPORTED"),
        ),
        // The whole login URL may come from one config read when there is no path to join (ebay's
        // `token_refresh_endpoint`); credential-like query parameters and plain-text userinfo
        // stay out, as for an OAuth token endpoint.
        (
            with(&|a| {
                a["login_requester"]["url_base"] = json!("{{ config['token_url'] }}");
                a["login_requester"].as_object_mut().unwrap().remove("path");
            }),
            s,
            json!({"tenant":"acme","token_url":"https://auth.example.invalid/identity/v1/token"}),
            None,
        ),
        (
            with(&|a| {
                a["login_requester"]["url_base"] = json!("{{ config['token_url'] }}");
                a["login_requester"].as_object_mut().unwrap().remove("path");
            }),
            s,
            json!({"tenant":"acme","token_url":"https://u:p@auth.example.invalid/token"}),
            Some("RNL-AUTH-SESSION-ENDPOINT-CONFIG-UNSAFE"),
        ),
        // A user name that is a plain config value the pipeline sets names the account (ebay,
        // greythr, jamf-pro); a key it neither sets nor maps is no credential at all.
        (
            with(&|a| {
                a["login_requester"]["authenticator"] =
                    json!({"type":"BasicHttpAuthenticator","username":"{{ config['tenant'] }}"})
            }),
            s,
            config(),
            None,
        ),
        (
            with(&|a| {
                a["login_requester"]["authenticator"] =
                    json!({"type":"BasicHttpAuthenticator","username":"{{ config['unset'] }}"})
            }),
            s,
            config(),
            Some("RNL-SECRET-REFERENCE-REQUIRED"),
        ),
        (
            with(&|a| {
                a["login_requester"]["authenticator"] =
                    json!({"type":"BasicHttpAuthenticator","username":"{{ config['username'] }}"});
                a["login_requester"]["request_headers"] = json!({"Authorization":"x"});
            }),
            s,
            config(),
            Some("RNL-AUTH-OPTION-COLLISION"),
        ),
    ]);
}

// --- Legacy session tokens ---------------------------------------------

fn legacy(fields: Value) -> Value {
    let mut auth = json!({"type":"LegacySessionTokenAuthenticator","header":"X-Session",
        "login_url":"session","session_token_response_key":"id","validate_session_url":"user/current"});
    auth.as_object_mut()
        .unwrap()
        .extend(fields.as_object().unwrap().clone());
    auth
}

#[test]
fn legacy_predefined_token_is_validated_once_and_sent() {
    let auth = legacy(json!({"session_token":"{{ config['session_token'] }}"}));
    let (source, pipeline) = documents(requester(&auth), &["session_token"], json!({}));
    let plan = compile(&paged(source), &pipeline).unwrap();
    let clock = TestClock::default();
    let mut http = Http::new(
        &clock,
        vec![(200, json!({})), page(1), (200, json!({"items":[]}))],
    );
    run(&plan, &mut http, &clock, Secrets::default()).unwrap();
    // The requester's base URL and the path are concatenated.
    assert_eq!(
        http.sent[0].url,
        "https://api.example.invalid/v1/user/current"
    );
    assert_eq!(http.sent[0].method, HttpMethod::Get);
    for i in 0..3 {
        assert_eq!(http.header(i, "x-session"), Some("CANARY-session_token"));
    }
}

#[test]
fn legacy_login_posts_credentials_when_validation_is_refused() {
    let both = json!({"session_token":"{{ config['session_token'] }}",
        "username":"{{ config['username'] }}","password":"{{ config['password'] }}"});
    let login_only =
        json!({"username":"{{ config['username'] }}","password":"{{ config['password'] }}"});
    for (fields, mut replies, login_index) in
        [(both, vec![(401, json!({}))], 1), (login_only, vec![], 0)]
    {
        replies.extend([(200, json!({"id":"CANARY-LEGACY"})), page(1)]);
        let auth = legacy(fields);
        let (source, pipeline) = documents(
            requester(&auth),
            &["session_token", "username", "password"],
            json!({}),
        );
        let plan = compile(&source, &pipeline).unwrap();
        let clock = TestClock::default();
        let mut http = Http::new(&clock, replies);
        let outcome = run(&plan, &mut http, &clock, Secrets::default()).unwrap();
        let login = &http.sent[login_index];
        assert_eq!(login.url, "https://api.example.invalid/v1/session");
        assert_eq!(login.method, HttpMethod::Post);
        assert_eq!(
            login.body,
            Some(json!({"username":"CANARY-username","password":"CANARY-password"}))
        );
        assert_eq!(login.headers.get("x-session"), None);
        assert_eq!(
            http.header(login_index + 1, "x-session"),
            Some("CANARY-LEGACY")
        );
        assert_clean(&serde_json::to_string(&outcome.report).unwrap());
    }
    // A refused token without credentials, or another failure, is value-free.
    for (fields, reply) in [
        (
            json!({"session_token":"{{ config['session_token'] }}"}),
            (401, json!({"CANARY":1})),
        ),
        (
            json!({"session_token":"{{ config['session_token'] }}"}),
            (500, json!({})),
        ),
    ] {
        let auth = legacy(fields);
        let (source, pipeline) = documents(requester(&auth), &["session_token"], json!({}));
        let plan = compile(&source, &pipeline).unwrap();
        let clock = TestClock::default();
        let mut http = Http::new(
            &clock,
            vec![
                reply.clone(),
                reply.clone(),
                reply.clone(),
                reply.clone(),
                reply.clone(),
                reply.clone(),
                reply,
            ],
        );
        let expected_status = http.replies.front().unwrap().0;
        let error = run(&plan, &mut http, &clock, Secrets::default())
            .err()
            .unwrap();
        assert_eq!(error.primary_error(), &ExecutionError::SessionLoginEndpoint);
        let diagnostic = error.source_http_diagnostic().unwrap();
        if expected_status == 401 {
            assert_eq!(
                diagnostic,
                &crate::execution::SourceHttpDiagnostic {
                    status: Some(401),
                    category: crate::execution::SourceHttpFailureCategory::ConfigError,
                    action: crate::execution::SourceHttpAction::Fail,
                    attempts: 1,
                    retry_exhausted: false,
                    stop_reason: Some(crate::execution::SourceHttpStopReason::SessionLoginEndpoint),
                    request_id: None,
                }
            );
            assert_eq!(http.sent.len(), 1);
        }
        assert_clean(&error.to_string());
        assert_clean(&serde_json::to_string(&error).unwrap());
    }
}

#[test]
fn legacy_validation_and_compilation_share_one_verdict() {
    let all: &[&str] = &["session_token", "username", "password"];
    let token = || json!({"session_token":"{{ config['session_token'] }}"});
    let mut collides = requester(&legacy(token()));
    collides["request_headers"] = json!({"x-session":"1"});
    let mut stream_base = requester(&legacy(token()));
    stream_base["url_base"] = json!("https://{{ config['host'] }}/v1/");
    assert_agreement(vec![
        (requester(&legacy(token())), all, json!({}), None),
        (
            stream_base.clone(),
            all,
            json!({"host":"api.example.invalid"}),
            None,
        ),
        (
            stream_base,
            all,
            json!({"host":"api.example.invalid/x"}),
            Some("RNL-AUTH-SESSION-ENDPOINT-CONFIG-UNSAFE"),
        ),
        (
            requester(&legacy(json!({}))),
            all,
            json!({}),
            Some("RNL-AUTH-LEGACY-SESSION-UNSUPPORTED"),
        ),
        (
            requester(&legacy(json!({"username":"{{ config['username'] }}"}))),
            all,
            json!({}),
            Some("RNL-SECRET-REFERENCE-REQUIRED"),
        ),
        (
            requester(&legacy(json!({"session_token":"CANARY-inline"}))),
            all,
            json!({}),
            Some("RNL-SECRET-REFERENCE-REQUIRED"),
        ),
        (
            requester(&legacy(
                json!({"session_token":"{{ config['session_token'] }}","header":"Bad Header"}),
            )),
            all,
            json!({}),
            Some("RNL-AUTH-HEADER-UNSAFE"),
        ),
        (
            requester(&legacy(
                json!({"session_token":"{{ config['session_token'] }}","login_url":"session?x=1"}),
            )),
            all,
            json!({}),
            Some("RNL-AUTH-SESSION-ENDPOINT-UNSAFE"),
        ),
        (collides, all, json!({}), Some("RNL-AUTH-OPTION-COLLISION")),
    ]);
}

#[test]
fn legacy_username_may_be_a_plain_config_value() {
    // The user name names the account; only the password is a credential.
    let auth = legacy(
        json!({"username":"{{ config['username'] }}","password":"{{ config['password'] }}"}),
    );
    let (source, pipeline) =
        documents(requester(&auth), &["password"], json!({"username":"alice"}));
    let plan = compile(&source, &pipeline).unwrap();
    let clock = TestClock::default();
    let mut http = Http::new(&clock, vec![(200, json!({"id":"CANARY-LEGACY"})), page(1)]);
    run(&plan, &mut http, &clock, Secrets::default()).unwrap();
    assert_eq!(http.sent[0].url, "https://api.example.invalid/v1/session");
    assert_eq!(http.sent[0].method, HttpMethod::Post);
    assert_eq!(
        http.sent[0].body,
        Some(json!({"username":"alice","password":"CANARY-password"}))
    );
    assert_eq!(http.header(1, "x-session"), Some("CANARY-LEGACY"));
    let secrets: &[&str] = &["password"];
    assert_agreement(vec![(
        requester(&auth),
        secrets,
        json!({"username":"alice"}),
        None,
    )]);
}

#[test]
fn legacy_username_literal_or_composite_or_missing_is_refused() {
    let with = |username: &str| {
        requester(&legacy(
            json!({"username":username,"password":"{{ config['password'] }}"}),
        ))
    };
    let secrets: &[&str] = &["password"];
    let none: &[&str] = &[];
    let code = Some("RNL-SECRET-REFERENCE-REQUIRED");
    assert_agreement(vec![
        (with("alice"), secrets, json!({"username":"alice"}), code),
        (
            with("{{ config['username'] }}x"),
            secrets,
            json!({"username":"alice"}),
            code,
        ),
        (
            with("pre-{{ config['username'] }}"),
            secrets,
            json!({"username":"alice"}),
            code,
        ),
        (with("{{ config['username'] }}"), secrets, json!({}), code),
        // The password and the session token stay secret references: a plain value is refused.
        (
            requester(&legacy(json!({
                "username":"{{ config['username'] }}","password":"{{ config['password'] }}"
            }))),
            none,
            json!({"username":"alice","password":"plain"}),
            code,
        ),
        (
            requester(&legacy(
                json!({"session_token":"{{ config['session_token'] }}"}),
            )),
            none,
            json!({"session_token":"plain"}),
            code,
        ),
    ]);
}

#[test]
fn legacy_plain_username_login_never_leaks_the_password() {
    let auth = legacy(
        json!({"username":"{{ config['username'] }}","password":"{{ config['password'] }}"}),
    );
    let (source, pipeline) =
        documents(requester(&auth), &["password"], json!({"username":"alice"}));
    let plan = compile(&source, &pipeline).unwrap();
    // The login succeeds: the password travels in the body only.
    let clock = TestClock::default();
    let mut http = Http::new(&clock, vec![(200, json!({"id":"CANARY-LEGACY"})), page(1)]);
    let outcome = run(&plan, &mut http, &clock, Secrets::default()).unwrap();
    assert_eq!(
        http.sent[0].body,
        Some(json!({"username":"alice","password":"CANARY-password"}))
    );
    for sent in &http.sent {
        assert_clean(&sent.url);
    }
    assert_clean(&serde_json::to_string(&outcome.report).unwrap());
    // The login is refused: the error and its report stay value-free.
    let clock = TestClock::default();
    let mut http = Http::new(&clock, vec![(401, json!({"CANARY":1}))]);
    let error = run(&plan, &mut http, &clock, Secrets::default())
        .err()
        .unwrap();
    assert_eq!(error.primary_error(), &ExecutionError::SessionLoginEndpoint);
    for sent in &http.sent {
        assert_clean(&sent.url);
    }
    assert_clean(&error.to_string());
    assert_clean(&serde_json::to_string(&error).unwrap());
}

// --- Selective ---------------------------------------------------------

fn selective(path: Value) -> Value {
    json!({"type":"SelectiveAuthenticator","authenticator_selection_path":path,"authenticators":{
        "token":{"type":"BearerAuthenticator","api_token":"{{ config['token'] }}"},
        "oauth":{"type":"OAuthAuthenticator","client_id":"{{ config['client_id'] }}","client_secret":"{{ config['client_secret'] }}",
            "refresh_token":"{{ config['refresh_token'] }}","token_refresh_endpoint":"https://auth.example.invalid/token"},
        "jwt":{"type":"JwtAuthenticator","secret_key":"{{ config['signing_key'] }}","algorithm":"HS256"},
        "custom":{"type":"CustomAuthenticator","class_name":"source.Custom"}}})
}

fn without_custom(path: Value) -> Value {
    let mut auth = selective(path);
    auth["authenticators"]
        .as_object_mut()
        .unwrap()
        .remove("custom");
    auth
}

#[test]
fn selective_runs_exactly_the_selected_child() {
    // Only the selected child's credentials need a secret reference.
    for (path, config, secret, expected) in [
        (
            json!(["auth"]),
            json!({"auth":"token"}),
            "token",
            "Bearer CANARY-token",
        ),
        (
            json!(["credentials", "auth_type"]),
            json!({"credentials":{"auth_type":"token"}}),
            "token",
            "Bearer CANARY-token",
        ),
    ] {
        let (source, pipeline) = documents(requester(&without_custom(path)), &[secret], config);
        let plan = compile(&source, &pipeline).unwrap();
        let clock = TestClock::default();
        let mut http = Http::new(&clock, vec![page(1)]);
        let outcome = run(&plan, &mut http, &clock, Secrets::default()).unwrap();
        assert_eq!(http.header(0, "authorization"), Some(expected));
        assert_eq!(outcome.report.requests, 1);
        assert_eq!(outcome.secret_pins.keys().collect::<Vec<_>>(), [secret]);
        let codes = validate(
            &requester(&without_custom(json!(["auth"]))),
            &json!({"config":{"auth":"token"},"secrets":{"token":"x"}}),
        );
        assert!(codes.is_empty(), "{codes:?}");
    }
    // A token child selected through the selector runs as itself.
    let (source, pipeline) = documents(
        requester(&without_custom(json!(["auth"]))),
        &["signing_key"],
        json!({"auth":"jwt"}),
    );
    let plan = compile(&source, &pipeline).unwrap();
    let clock = TestClock::default();
    let mut http = Http::new(&clock, vec![page(1)]);
    run(&plan, &mut http, &clock, Secrets::default()).unwrap();
    assert_eq!(
        http.header(0, "authorization").unwrap().split('.').count(),
        3
    );
}

#[test]
fn selective_selection_failures_are_named_before_effects() {
    let path = || json!(["auth"]);
    assert_agreement(vec![
        (
            requester(&without_custom(path())),
            &["token"],
            json!({}),
            Some("RNL-AUTH-SELECTIVE-SELECTION-MISSING"),
        ),
        (
            requester(&without_custom(json!(["auth", "type"]))),
            &["token"],
            json!({"auth":"token"}),
            Some("RNL-AUTH-SELECTIVE-SELECTION-MISSING"),
        ),
        (
            requester(&without_custom(path())),
            &["token"],
            json!({"auth":"basic"}),
            Some("RNL-AUTH-SELECTIVE-SELECTION-UNKNOWN"),
        ),
        (
            requester(&without_custom(path())),
            &["token"],
            json!({"auth":["token"]}),
            Some("RNL-AUTH-SELECTIVE-SELECTION-UNKNOWN"),
        ),
        (
            requester(&selective(path())),
            &["token"],
            json!({"auth":"custom"}),
            Some("RNL-AUTH-SELECTIVE-CHILD-UNSUPPORTED"),
        ),
        // The selected child keeps its own rules.
        (
            requester(&without_custom(path())),
            &[],
            json!({"auth":"token","token":"x"}),
            Some("RNL-SECRET-REFERENCE-REQUIRED"),
        ),
        (
            requester(&without_custom(path())),
            &["client_id"],
            json!({"auth":"oauth"}),
            Some("RNL-SECRET-REFERENCE-REQUIRED"),
        ),
    ]);
    // A secret is never a selector: the path reads non-secret config only.
    let (source, pipeline) = documents(
        requester(&without_custom(path())),
        &["auth", "token"],
        json!({}),
    );
    assert_eq!(
        compile(&source, &pipeline).err(),
        Some(ExecutionError::Configuration)
    );
    // A custom child is rejected even when unselected, by the allowlist.
    let mut errors = Vec::new();
    crate::components::inspect_components(&selective(path()), "", &mut errors);
    assert_eq!(errors.len(), 1);
}

// --- API-key body injection --------------------------------------------

fn body_key() -> Value {
    json!({"type":"ApiKeyAuthenticator","api_token":"{{ config['api_key'] }}",
        "inject_into":{"type":"RequestOption","inject_into":"body_json","field_name":"api_key"}})
}

fn post(body: Option<Value>) -> Value {
    let mut q = requester(&body_key());
    q["http_method"] = json!("POST");
    if let Some(body) = body {
        q["request_body_json"] = body;
    }
    q
}

#[test]
fn api_key_body_injection_sets_the_declared_field() {
    for (body, expected) in [
        (
            Some(json!({"query":"all","limit":2})),
            json!({"query":"all","limit":2,"api_key":"CANARY-api_key"}),
        ),
        (None, json!({"api_key":"CANARY-api_key"})),
    ] {
        let (source, pipeline) = documents(post(body), &["api_key"], json!({}));
        let plan = compile(&source, &pipeline).unwrap();
        let clock = TestClock::default();
        let mut http = Http::new(&clock, vec![page(1)]);
        let outcome = run(&plan, &mut http, &clock, Secrets::default()).unwrap();
        assert_eq!(http.sent[0].body, Some(expected));
        assert_eq!(http.header(0, "content-type"), Some("application/json"));
        assert!(!http.sent[0].url.contains("api_key"));
        assert_clean(&serde_json::to_string(&outcome.report).unwrap());
    }
}

#[test]
fn api_key_body_injection_conflicts_and_forms_are_rejected() {
    let mut get = post(None);
    get["http_method"] = json!("GET");
    let mut path = post(None);
    path["authenticator"]["inject_into"]["field_path"] = json!(["a", "b"]);
    assert_agreement(vec![
        (
            post(Some(json!({"query":"all"}))),
            &["api_key"],
            json!({}),
            None,
        ),
        (
            post(Some(json!({"api_key":"other"}))),
            &["api_key"],
            json!({}),
            Some("RNL-AUTH-OPTION-COLLISION"),
        ),
        (
            post(Some(json!("{\"query\": \"all\"}"))),
            &["api_key"],
            json!({}),
            Some("RNL-AUTH-API-KEY-BODY-UNSUPPORTED"),
        ),
        (
            get,
            &["api_key"],
            json!({}),
            Some("RNL-AUTH-API-KEY-BODY-UNSUPPORTED"),
        ),
        (
            path,
            &["api_key"],
            json!({}),
            Some("RNL-AUTH-API-KEY-BODY-UNSUPPORTED"),
        ),
        (
            post(None),
            &[],
            json!({"api_key":"x"}),
            Some("RNL-SECRET-REFERENCE-REQUIRED"),
        ),
    ]);
    // A cursor token in the same body field collides before any effect.
    let (mut source, pipeline) = documents(post(None), &["api_key"], json!({}));
    let retriever = &mut source["streams"][0]["retriever"];
    retriever["paginator"] = json!({"type":"DefaultPaginator",
        "pagination_strategy":{"type":"CursorPagination","cursor_value":"{{ response.next }}"},
        "page_token_option":{"type":"RequestOption","inject_into":"body_json","field_name":"api_key"}});
    assert_eq!(
        compile(&source, &pipeline).err(),
        Some(ExecutionError::Collision)
    );
    let mut errors = Vec::new();
    crate::components::validate_component_semantics(
        &source,
        "",
        &BTreeSet::from(["api_key".to_owned()]),
        &Map::new(),
        &mut errors,
    );
    assert!(
        errors.iter().any(|e| e.code == "RNL-AUTH-OPTION-COLLISION"),
        "{errors:?}"
    );
}

// --- Inline secrets and canaries ---------------------------------------

#[test]
fn token_authenticator_structure_is_not_an_inline_secret_but_credentials_are() {
    let scan = |auth: Value| {
        let mut errors = Vec::new();
        crate::validation::inspect_inline_secrets(&requester(&auth), "source", "", &mut errors);
        errors.into_iter().map(|e| e.path).collect::<Vec<_>>()
    };
    let structured = [
        jwt("HS256"),
        json!({"type":"JwtAuthenticator","secret_key":"{{ config['k'] }}","algorithm":"HS256","token_duration":60,"base64_encode_secret_key":true}),
        session(
            json!({"type":"ApiKey","api_token":"Token {{ session_token }}","inject_into":{"type":"RequestOption","inject_into":"header","field_name":"X"}}),
        ),
        legacy(json!({"session_token":"{{ config['session_token'] }}"})),
        without_custom(json!(["auth"])),
        json!({"type":"SelectiveAuthenticator","authenticator_selection_path":["auth"],"authenticators":{"api_key":body_key(),"token":{"type":"NoAuth"}}}),
    ];
    for auth in structured {
        assert!(
            scan(auth.clone()).is_empty(),
            "{auth}: {:?}",
            scan(auth.clone())
        );
    }
    let mut literal_login = session(json!({"type":"Bearer"}));
    literal_login["login_requester"]["request_body_json"]["password"] = json!("CANARY-literal");
    let mut literal_child = without_custom(json!(["auth"]));
    literal_child["authenticators"]["token"]["api_token"] = json!("CANARY-literal");
    for (auth, path) in [
        (
            session(
                json!({"type":"ApiKey","api_token":"CANARY-literal","inject_into":{"type":"RequestOption","inject_into":"header","field_name":"X"}}),
            ),
            "/authenticator/request_authentication/api_token",
        ),
        (
            literal_login,
            "/authenticator/login_requester/request_body_json/password",
        ),
        (
            legacy(json!({"session_token":"CANARY-literal"})),
            "/authenticator/session_token",
        ),
        (
            literal_child,
            "/authenticator/authenticators/token/api_token",
        ),
        (
            json!({"type":"JwtAuthenticator","secret_key":"CANARY-literal","algorithm":"HS256"}),
            "/authenticator/secret_key",
        ),
    ] {
        assert_eq!(scan(auth), [path]);
    }
}

// --- Review regressions --------------------------------------------------

#[test]
fn legacy_urls_stay_on_the_requester_origin() {
    let token = |login: &str, validate: &str| {
        legacy(json!({"session_token":"{{ config['session_token'] }}",
            "login_url":login,"validate_session_url":validate}))
    };
    let on = |base: &str, auth: Value| {
        let mut q = requester(&auth);
        q["url_base"] = json!(base);
        q
    };
    let all: &[&str] = &["session_token"];
    let unsafe_url = Some("RNL-AUTH-SESSION-ENDPOINT-UNSAFE");
    let mut cases = vec![
        // The plain string join is kept when it meets at a `/`.
        (
            on("https://api.example.invalid", token("/session", "/me")),
            all,
            json!({}),
            None,
        ),
        (
            on("https://api.example.invalid/v1/", token("session", "me")),
            all,
            json!({}),
            None,
        ),
    ];
    // Each of these would reach another host, port, or authority.
    for path in [
        ".evil.invalid/me",
        "me",
        ":8443/me",
        "//evil.invalid/me",
        "@evil.invalid/me",
    ] {
        cases.push((
            on("https://api.example.invalid", token("/session", path)),
            all,
            json!({}),
            unsafe_url,
        ));
        cases.push((
            on("https://api.example.invalid", token(path, "/me")),
            all,
            json!({}),
            unsafe_url,
        ));
    }
    for path in [
        "//evil.invalid/me",
        "@evil.invalid/me",
        ":8443/me",
        "x@evil.invalid",
    ] {
        cases.push((
            on("https://api.example.invalid/v1/", token("session", path)),
            all,
            json!({}),
            unsafe_url,
        ));
    }
    assert_agreement(cases);
    // The accepted join sends the token to the requester's own origin.
    let (source, pipeline) = documents(
        on("https://api.example.invalid", token("/session", "/me")),
        all,
        json!({}),
    );
    let plan = compile(&source, &pipeline).unwrap();
    let clock = TestClock::default();
    let mut http = Http::new(&clock, vec![(200, json!({})), page(1)]);
    run(&plan, &mut http, &clock, Secrets::default()).unwrap();
    assert_eq!(http.sent[0].url, "https://api.example.invalid/me");
}

#[test]
fn every_auth_injection_path_checks_its_header_name() {
    let rejected = Some("RNL-AUTH-HEADER-UNSAFE");
    let option =
        |name: &str| json!({"type":"RequestOption","inject_into":"header","field_name":name});
    for name in [
        "Host",
        "Content-Length",
        "transfer-encoding",
        "Content-Type",
        "Connection",
        "Bad Header:",
    ] {
        let jwt = json!({"type":"JwtAuthenticator","secret_key":"{{ config['signing_key'] }}","algorithm":"HS256",
            "request_option":option(name)});
        let session = session(json!({"type":"ApiKey","inject_into":option(name)}));
        let mut login = session.clone();
        login["request_authentication"] = json!({"type":"Bearer"});
        login["login_requester"]["authenticator"] = json!({"type":"ApiKeyAuthenticator","api_token":"{{ config['signing_key'] }}","header":name});
        let mut login_option = login.clone();
        login_option["login_requester"]["authenticator"] = json!({"type":"ApiKeyAuthenticator","api_token":"{{ config['signing_key'] }}","inject_into":option(name)});
        let legacy = legacy(json!({"session_token":"{{ config['session_token'] }}","header":name}));
        let static_key = json!({"type":"ApiKeyAuthenticator","api_token":"{{ config['signing_key'] }}","inject_into":option(name)});
        let static_header = json!({"type":"ApiKeyAuthenticator","api_token":"{{ config['signing_key'] }}","header":name});
        let secrets: &[&str] = &["signing_key", "session_token", "username", "password"];
        let config = || json!({"tenant":"acme"});
        assert_agreement(
            [
                jwt,
                session,
                login,
                login_option,
                legacy,
                static_key,
                static_header,
            ]
            .into_iter()
            .map(|auth| (requester(&auth), secrets, config(), rejected))
            .collect(),
        );
    }
}

#[test]
fn selective_identical_siblings_keep_the_selected_child_checked() {
    // The selected child reads a missing key; an identical unselected
    // sibling must not exempt it.
    let jwt = json!({"type":"JwtAuthenticator","secret_key":"{{ config['signing_key'] }}","algorithm":"HS256",
        "jwt_headers":{"kid":"{{ config['missing_kid'] }}"}});
    let twins = json!({"type":"SelectiveAuthenticator","authenticator_selection_path":["auth"],
        "authenticators":{"a":jwt.clone(),"b":jwt.clone()}});
    let (source, pipeline) = documents(requester(&twins), &["signing_key"], json!({"auth":"a"}));
    let secrets = BTreeSet::from(["signing_key".to_owned()]);
    let config = pipeline["config"].as_object().unwrap();
    assert!(crate::manifest::audit(&source, "", config, &secrets).is_err());
    assert!(compile(&source, &pipeline).is_err());
    // With a distinct unselected sibling, the same missing key only fails
    // when it is the selected child that reads it.
    let alone = json!({"type":"SelectiveAuthenticator","authenticator_selection_path":["auth"],
        "authenticators":{"a":{"type":"NoAuth"},"b":jwt}});
    let (source, pipeline) = documents(requester(&alone), &["signing_key"], json!({"auth":"a"}));
    let config = pipeline["config"].as_object().unwrap();
    assert!(crate::manifest::audit(&source, "", config, &secrets).is_ok());
    assert!(compile(&source, &pipeline).is_ok());
}

#[test]
fn session_token_template_exemption_allows_only_a_bare_scheme() {
    let scan = |api_token: &str| {
        let auth = session(json!({"type":"ApiKey","api_token":api_token,
            "inject_into":{"type":"RequestOption","inject_into":"header","field_name":"X-Session"}}));
        let mut errors = Vec::new();
        crate::validation::inspect_inline_secrets(&requester(&auth), "source", "", &mut errors);
        errors.len()
    };
    for exempt in [
        "{{ session_token }}",
        "Bearer {{ session_token }}",
        "Token {{session_token}}",
    ] {
        assert_eq!(scan(exempt), 0, "{exempt}");
    }
    for flagged in [
        "sk_live_LITERAL {{ session_token }}",
        "{{ session_token }} CANARY",
        "Bearer CANARY-{{ session_token }}",
        "{{ session_token }}{{ session_token }}",
    ] {
        assert_eq!(scan(flagged), 1, "{flagged}");
    }
}

#[test]
fn a_basic_user_name_is_one_plain_config_read_in_validation_and_compilation_alike() {
    let with = |username: &str| {
        requester(
            &json!({"type":"BasicHttpAuthenticator","username":username,"password":"{{ config['pw'] }}"}),
        )
    };
    let secrets: &[&str] = &["pw"];
    let config = json!({"user":"alice"});
    let code = Some("RNL-SECRET-REFERENCE-REQUIRED");
    assert_agreement(vec![
        (with("{{ config['user'] }}"), secrets, config.clone(), None),
        (
            with("{{ config['user'] | lower }}"),
            secrets,
            config.clone(),
            code,
        ),
        (
            with("pre-{{ config['user'] }}"),
            secrets,
            config.clone(),
            code,
        ),
        (
            with("{{ config['missing'] }}"),
            secrets,
            config.clone(),
            code,
        ),
    ]);
}

#[test]
fn a_jwt_identifier_may_be_one_secret_of_its_own() {
    // `kid`, `iss`, `sub` and `aud` are identifiers some specs mark secret (app-store-connect).
    let with = |change: &dyn Fn(&mut Value)| {
        let mut auth = json!({"type":"JwtAuthenticator","secret_key":"{{ config['signing_key'] }}","algorithm":"HS256",
            "jwt_headers":{"kid":"{{ config['kid'] }}"},"jwt_payload":{"iss":"{{ config['issuer'] }}"}});
        change(&mut auth);
        requester(&auth)
    };
    let secrets: &[&str] = &["signing_key", "kid", "issuer"];
    let code = Some("RNL-AUTH-JWT-SECRET-TEMPLATE");
    assert_agreement(vec![
        (with(&|_| {}), secrets, json!({}), None),
        // Text around the read, a filter, or any other slot is still refused.
        (
            with(&|a| a["jwt_payload"]["iss"] = json!("x-{{ config['issuer'] }}")),
            secrets,
            json!({}),
            code,
        ),
        (
            with(&|a| a["jwt_payload"]["iss"] = json!("{{ config['issuer'] | lower }}")),
            secrets,
            json!({}),
            code,
        ),
        (
            with(&|a| a["additional_jwt_payload"] = json!({"note":"{{ config['issuer'] }}"})),
            secrets,
            json!({}),
            code,
        ),
        (
            with(&|a| a["header_prefix"] = json!("{{ config['issuer'] }}")),
            secrets,
            json!({}),
            code,
        ),
        // Not the signing key, nor an object that holds it.
        (
            with(&|a| a["jwt_payload"]["iss"] = json!("{{ config['signing_key'] }}")),
            secrets,
            json!({}),
            code,
        ),
    ]);
}

#[test]
fn jwt_templates_may_not_read_secrets() {
    let with = |field: &str, value: Value| {
        let mut auth = json!({"type":"JwtAuthenticator","secret_key":"{{ config['signing_key'] }}","algorithm":"HS256"});
        auth[field] = value;
        requester(&auth)
    };
    let secrets: &[&str] = &["signing_key", "client_secret"];
    let code = Some("RNL-AUTH-JWT-SECRET-TEMPLATE");
    assert_agreement(vec![
        (
            with("header_prefix", json!("{{ config['signing_key'] }}")),
            secrets,
            json!({}),
            code,
        ),
        (
            with("jwt_payload", json!({"sub":"{{ config['signing_key'] }}"})),
            secrets,
            json!({}),
            code,
        ),
        // The signing key is never an identifier.
        (
            with("jwt_headers", json!({"kid":"{{ config['signing_key'] }}"})),
            secrets,
            json!({}),
            code,
        ),
        // `typ` is not an identifier slot.
        (
            with(
                "jwt_headers",
                json!({"typ":"{{ config['client_secret'] }}"}),
            ),
            secrets,
            json!({}),
            code,
        ),
        (
            with(
                "additional_jwt_headers",
                json!({"x":"{{ config['signing_key'] }}"}),
            ),
            secrets,
            json!({}),
            code,
        ),
        (
            with(
                "additional_jwt_payload",
                json!({"y":"{{ config['client_secret'] }}"}),
            ),
            secrets,
            json!({}),
            code,
        ),
        (
            with("jwt_payload", json!({"iss":"{{ config['issuer'] }}"})),
            secrets,
            json!({"issuer":"i"}),
            None,
        ),
    ]);
}

#[test]
fn hmac_secrets_never_take_pem_key_material() {
    for secret in [RSA_PKCS8, RSA_PKCS1, EC_PKCS8, "prefix -----BEGIN anything"] {
        let auth = json!({"type":"JwtAuthenticator","secret_key":"{{ config['signing_key'] }}","algorithm":"HS256"});
        let (source, pipeline) = documents(requester(&auth), &["signing_key"], json!({}));
        let plan = compile(&source, &pipeline).unwrap();
        let clock = TestClock::default();
        let mut http = Http::new(&clock, vec![page(1)]);
        let secrets = Secrets(BTreeMap::from([("signing_key".into(), secret.to_owned())]));
        let error = run(&plan, &mut http, &clock, secrets).err().unwrap();
        assert_eq!(error, ExecutionError::JwtSigning);
        assert!(http.sent.is_empty());
    }
}

#[test]
fn session_durations_reject_fractions_and_overflow_and_cap_at_a_day() {
    let with = |duration: &str| {
        let mut auth = session(json!({"type":"Bearer"}));
        auth["expiration_duration"] = json!(duration);
        requester(&auth)
    };
    let s = SESSION_SECRETS;
    let config = || json!({"tenant":"acme"});
    let unsupported = Some("RNL-AUTH-SESSION-UNSUPPORTED");
    assert_agreement(vec![
        (with("P1W"), s, config(), None),
        (with("PT1S"), s, config(), None),
        (with("PT0.5H"), s, config(), unsupported),
        (with("P99999999999999999999D"), s, config(), unsupported),
        (with("P999999999999999D"), s, config(), unsupported),
        (with("PT0S"), s, config(), unsupported),
        (with("P"), s, config(), unsupported),
        (with("-PT1H"), s, config(), unsupported),
    ]);
    // A week is held for at most 24 hours: the session renews 60 s before.
    let (source, pipeline) = documents(with("P1W"), s, config());
    let plan = compile(&paged(source), &pipeline).unwrap();
    let clock = TestClock::default();
    let mut http = Http::new(
        &clock,
        vec![
            login("CANARY-ONE"),
            page(1),
            login("CANARY-TWO"),
            (200, json!({"items":[]})),
        ],
    );
    http.step = 86_400 - 60;
    run(&plan, &mut http, &clock, Secrets::default()).unwrap();
    assert!(http.sent[2].url.ends_with("/session"));
    assert_eq!(http.header(3, "authorization"), Some("Bearer CANARY-TWO"));
}

/// jsonwebtoken panics on its process-wide default provider when both of
/// its backends are enabled; Runnel signs with the aws-lc-rs provider
/// named explicitly, so another crate installing a default cannot change
/// it either.
#[test]
fn jwt_signing_is_pinned_to_the_aws_lc_rs_provider() {
    let key = EncodingKey::from_secret(b"CANARY-hmac").unwrap();
    let signed = super::super::jwt::sign_for_test(b"a.b", &key, Algorithm::HS256).unwrap();
    let expected = jsonwebtoken::crypto::sign(b"a.b", &key, Algorithm::HS256).unwrap();
    assert_eq!(signed, expected);
    let manifest = include_str!("../../../../../../../Cargo.toml");
    let line = manifest
        .lines()
        .find(|l| l.starts_with("jsonwebtoken"))
        .unwrap();
    assert!(
        line.contains("aws_lc_rs") && !line.contains("rust_crypto"),
        "{line}"
    );
}

// --- Credentials that are leaves of an object field ---------------------

#[test]
fn jwt_signs_with_a_key_that_is_a_leaf_of_an_object_field() {
    let hmac = "CANARY-hmac-secret";
    let mut auth = jwt("HS256");
    auth["secret_key"] = "{{ config['credentials']['signing_key'] }}".into();
    let mut config = jwt_config();
    config["credentials"] = json!({"kind":"service"});
    let (source, pipeline) = documents(requester(&auth), &["credentials.signing_key"], config);
    let plan = compile(&source, &pipeline).unwrap();
    let clock = TestClock::default();
    let mut http = Http::new(&clock, vec![page(1)]);
    let secrets = Secrets(BTreeMap::from([(
        "credentials.signing_key".into(),
        hmac.into(),
    )]));
    let outcome = run(&plan, &mut http, &clock, secrets).unwrap();
    let sent = http.header(0, "authorization").unwrap();
    let key = DecodingKey::from_secret(hmac.as_bytes()).unwrap();
    verify(
        sent.strip_prefix("Bearer ").unwrap(),
        &key,
        Algorithm::HS256,
    );
    assert_clean(&serde_json::to_string(&outcome.report).unwrap());
}

#[test]
fn legacy_session_token_reads_a_leaf_of_an_object_field() {
    let auth = legacy(json!({"session_token":"{{ config['credentials']['session_token'] }}"}));
    let (source, pipeline) = documents(
        requester(&auth),
        &["credentials.session_token"],
        json!({"credentials":{"kind":"legacy"}}),
    );
    let plan = compile(&paged(source), &pipeline).unwrap();
    let clock = TestClock::default();
    let mut http = Http::new(
        &clock,
        vec![(200, json!({})), page(1), (200, json!({"items":[]}))],
    );
    run(&plan, &mut http, &clock, Secrets::default()).unwrap();
    for i in 0..3 {
        assert_eq!(
            http.header(i, "x-session"),
            Some("CANARY-credentials.session_token")
        );
    }
}

#[test]
fn a_login_url_may_carry_a_literal_plain_query_and_nothing_else() {
    let with_base = |base: &str| {
        let mut auth = session(json!({"type":"Bearer"}));
        auth["login_requester"]["url_base"] = json!(base);
        auth["login_requester"]["path"] = json!("");
        let (source, pipeline) =
            documents(requester(&auth), SESSION_SECRETS, json!({"tenant":"acme"}));
        compile(&source, &pipeline).map(|plan| (plan, ()))
    };
    // A literal query of plain parameters is sent as written.
    let (plan, ()) = with_base(
        "https://auth.example.invalid/token?service=registry.example&scope=repo:lib/alpine:pull",
    )
    .unwrap();
    let clock = TestClock::default();
    let mut http = Http::new(&clock, vec![login("CANARY-T"), page(1)]);
    run(&plan, &mut http, &clock, Secrets::default()).unwrap();
    let sent = &http.sent[0].url;
    assert!(
        sent.starts_with("https://auth.example.invalid/token?service=registry.example&scope="),
        "{sent}"
    );
    // A query that could carry a credential, a template in it, a fragment, or a query
    // reached through the path stays refused.
    for base in [
        "https://auth.example.invalid/token?api_key=abc",
        "https://auth.example.invalid/token?Password=abc",
        "https://auth.example.invalid/token?access_token=abc",
        "https://auth.example.invalid/token?q={{ config['tenant'] }}",
        "https://auth.example.invalid/token?q=1#frag",
        "https://user:pw@auth.example.invalid/token?q=1",
        "https://auth.example.invalid/token?q=a b",
        "https://auth.example.invalid/token?q=1&&&",
        "https://auth.example.invalid/token?",
    ] {
        assert!(with_base(base).is_err(), "{base}");
    }
}

#[test]
fn a_login_url_may_open_with_a_whole_https_origin_from_config_and_only_there() {
    let compile_with = |base: &str, config: Value| {
        let mut auth = session(json!({"type":"Bearer"}));
        auth["login_requester"]["url_base"] = json!(base);
        let (source, pipeline) = documents(requester(&auth), SESSION_SECRETS, config);
        compile(&source, &pipeline)
    };
    let ok = json!({"tenant":"acme","host":"https://pim.example.invalid"});
    assert!(compile_with("{{ config['host'] }}/api/oauth/v1", ok.clone()).is_ok());
    assert!(
        compile_with(
            "{{ config['host'] }}",
            json!({"tenant":"a","host":"https://pim.example.invalid:8443/"})
        )
        .is_ok()
    );
    // Not at the start, not an origin, not https, or carrying more than an origin: refused.
    for (base, host) in [
        (
            "https://x.invalid/{{ config['host'] }}/api",
            "https://pim.example.invalid",
        ),
        ("{{ config['host'] }}/api", "ftp://pim.example.invalid"),
        (
            "{{ config['host'] }}/api",
            "https://pim.example.invalid/path",
        ),
        (
            "{{ config['host'] }}/api",
            "https://pim.example.invalid?q=1",
        ),
        (
            "{{ config['host'] }}/api",
            "https://user:pw@pim.example.invalid",
        ),
        ("{{ config['host'] }}/api", "https://pim.example.invalid#f"),
        ("{{ config['host'] }}/api", "pim.example.invalid"),
        (
            "{{ config['host'] }}/api",
            "https://pim.example.invalid evil",
        ),
    ] {
        assert!(
            compile_with(base, json!({"tenant":"a","host":host})).is_err(),
            "{base} with {host}"
        );
    }
}

#[test]
fn the_origin_exemption_needs_the_config_read_to_be_the_first_thing_in_the_template() {
    let compile_with = |base: &str, host: &str| {
        let mut auth = session(json!({"type":"Bearer"}));
        auth["login_requester"]["url_base"] = json!(base);
        let (source, pipeline) = documents(
            requester(&auth),
            SESSION_SECRETS,
            json!({"tenant":"a","host":host,"p":host}),
        );
        compile(&source, &pipeline)
    };
    assert!(compile_with("{{ config['host'] }}/x", "https://pim.example.invalid").is_ok());
    // Text or another expression ahead of the read: the origin is not the start of the URL.
    for base in [
        "{{ 'https://' }}{{ config['p'] }}",
        "{{ config['tenant'] }}{{ config['host'] }}/x",
        "https://a.invalid/{{ config['host'] }}",
    ] {
        assert!(
            compile_with(base, "https://pim.example.invalid").is_err(),
            "{base}"
        );
    }
}

#[test]
fn a_literal_login_query_refuses_credential_looking_names_and_duplicates() {
    let compile_with = |base: &str, parameters: Value| {
        let mut auth = session(json!({"type":"Bearer"}));
        auth["login_requester"]["url_base"] = json!(base);
        auth["login_requester"]["path"] = json!("");
        auth["login_requester"]["request_parameters"] = parameters;
        let (source, pipeline) =
            documents(requester(&auth), SESSION_SECRETS, json!({"tenant":"acme"}));
        compile(&source, &pipeline)
    };
    assert!(compile_with("https://a.invalid/t?service=x", json!({})).is_ok());
    for name in [
        "key",
        "sig",
        "auth",
        "pwd",
        "passwd",
        "pass",
        "cred",
        "bearer",
        "jwt",
        "session",
        "api.key",
        "Signature",
    ] {
        assert!(
            compile_with(&format!("https://a.invalid/t?{name}=abc"), json!({})).is_err(),
            "{name}"
        );
    }
    // A request parameter may not repeat a name already in the literal query.
    assert!(compile_with("https://a.invalid/t?scope=x", json!({"scope":"y"})).is_err());
    assert!(compile_with("https://a.invalid/t?scope=x", json!({"other":"y"})).is_ok());
}

// --- A service-account JSON held as one secret --------------------------

const SA_PATH: &str = "credentials.service_account_info";

fn service_account(key: &str) -> String {
    json!({
        "type":"service_account","project_id":"proj","private_key_id":"kid-9",
        "private_key":key,"client_email":"svc@proj.example.invalid",
        "token_uri":"https://oauth.example.invalid/token"
    })
    .to_string()
}

fn sa_jwt() -> Value {
    json!({"type":"JwtAuthenticator",
        "secret_key":"{{ json_loads(config['credentials']['service_account_info'])['private_key'] }}",
        "algorithm":"RS256","token_duration":600,"header_prefix":"Bearer",
        "jwt_payload":{
            "iss":"{{ json_loads(config['credentials']['service_account_info'])['client_email'] }}",
            "aud":"{{ json_loads(config['credentials']['service_account_info'])['token_uri'] }}"
        },
        "additional_jwt_payload":{"scope":"read"}})
}

fn sa_documents(auth: &Value) -> (Value, Value) {
    documents(
        requester(auth),
        &[SA_PATH],
        json!({"credentials":{"auth_type":"Service"}}),
    )
}

#[test]
fn a_jwt_signs_with_the_private_key_of_a_secret_json_and_names_itself_from_its_plain_fields() {
    let (source, pipeline) = sa_documents(&sa_jwt());
    let plan = compile(&source, &pipeline).unwrap();
    let clock = TestClock::default();
    let mut http = Http::new(&clock, vec![page(1)]);
    let secrets = Secrets(BTreeMap::from([(
        SA_PATH.into(),
        service_account(RSA_PKCS8),
    )]));
    let outcome = run(&plan, &mut http, &clock, secrets).unwrap();
    let sent = http.header(0, "authorization").unwrap();
    let key = decoding_key(Algorithm::RS256, RSA_PKCS8);
    let (_, claims) = verify(
        sent.strip_prefix("Bearer ").unwrap(),
        &key,
        Algorithm::RS256,
    );
    assert_eq!(claims["iss"], "svc@proj.example.invalid");
    assert_eq!(claims["aud"], "https://oauth.example.invalid/token");
    // Neither the key nor the JSON reaches the report.
    assert_clean(&serde_json::to_string(&outcome.report).unwrap());
    assert!(
        !serde_json::to_string(&outcome.report)
            .unwrap()
            .contains("BEGIN")
    );
}

#[test]
fn a_secret_json_may_reach_a_claim_only_through_its_plain_fields() {
    let compile_with = |change: &dyn Fn(&mut Value)| {
        let mut auth = sa_jwt();
        change(&mut auth);
        let (source, pipeline) = sa_documents(&auth);
        compile(&source, &pipeline)
    };
    let read = |field: &str| {
        format!("{{{{ json_loads(config['credentials']['service_account_info'])['{field}'] }}}}")
    };
    // The plain fields are allowed in a claim; anything else is not.
    for field in [
        "client_email",
        "token_uri",
        "client_id",
        "project_id",
        "private_key_id",
    ] {
        assert!(
            compile_with(&|a| a["jwt_payload"]["iss"] = json!(read(field))).is_ok(),
            "{field}"
        );
    }
    for field in ["private_key", "type", "anything_else"] {
        assert!(
            compile_with(&|a| a["jwt_payload"]["iss"] = json!(read(field))).is_err(),
            "{field}"
        );
    }
    // The whole secret, a mix with text, or a read of the key as a header or prefix: refused.
    for claim in [
        "{{ config['credentials']['service_account_info'] }}",
        "x-{{ json_loads(config['credentials']['service_account_info'])['client_email'] }}",
        "{{ json_loads(config['credentials']['service_account_info'])['client_email'] ~ 'x' }}",
        "{% if json_loads(config['credentials']['service_account_info'])['client_email'] %}x{% endif %}",
        "{{ json_loads(config['credentials']['service_account_info'])['client_email'] | lower }}",
        "{{ json_loads(config['credentials']['service_account_info'])['client_email'].get('x') }}",
    ] {
        assert!(
            compile_with(&|a| a["jwt_payload"]["iss"] = json!(claim)).is_err(),
            "{claim}"
        );
    }
    assert!(compile_with(&|a| a["header_prefix"] = json!(read("client_email"))).is_err());
    // Neither an extra claim nor a header is a place the secret JSON may speak.
    assert!(
        compile_with(&|a| a["additional_jwt_payload"]["note"] = json!(read("client_email")))
            .is_err()
    );
    assert!(
        compile_with(&|a| a["additional_jwt_headers"] = json!({"x-note": read("client_email")}))
            .is_err()
    );
    assert!(compile_with(&|a| a["jwt_headers"] = json!({"kid": read("client_email")})).is_err());
    // The signing key is the `private_key` field and nothing else.
    for field in ["client_email", "token_uri"] {
        assert!(
            compile_with(&|a| a["secret_key"] = json!(read(field))).is_err(),
            "{field}"
        );
    }
}

#[test]
fn a_secret_json_that_is_not_json_or_lacks_the_field_fails_without_a_value() {
    let (source, pipeline) = sa_documents(&sa_jwt());
    let plan = compile(&source, &pipeline).unwrap();
    for bad in [
        "not json CANARY-SECRET",
        "[1,2]",
        "{\"private_key\":\"x\"}",
        "\"CANARY-SECRET\"",
    ] {
        let clock = TestClock::default();
        let mut http = Http::new(&clock, vec![page(1)]);
        let secrets = Secrets(BTreeMap::from([(SA_PATH.into(), bad.to_owned())]));
        let error = run(&plan, &mut http, &clock, secrets).err().unwrap();
        assert_clean(&format!("{error:?} {error}"));
        assert!(!format!("{error:?} {error}").contains("CANARY-SECRET"));
        assert!(
            http.sent.is_empty(),
            "no request before the credential is usable"
        );
    }
}

fn assertion_oauth() -> Value {
    json!({
        "type":"OAuthAuthenticator","use_profile_assertion":true,
        "token_refresh_endpoint":"https://oauth.example.invalid/token",
        "refresh_request_headers":{"Content-Type":"application/x-www-form-urlencoded"},
        "profile_assertion": sa_jwt()
    })
}

#[test]
fn an_oauth_profile_assertion_posts_a_signed_jwt_and_then_sends_the_access_token() {
    let (source, pipeline) = sa_documents(&assertion_oauth());
    let plan = compile(&source, &pipeline).unwrap();
    let clock = TestClock::default();
    let mut http = Http::new(
        &clock,
        vec![
            (
                200,
                json!({"access_token":"CANARY-ACCESS","expires_in":3600}),
            ),
            page(1),
        ],
    );
    let secrets = Secrets(BTreeMap::from([(
        SA_PATH.into(),
        service_account(RSA_PKCS8),
    )]));
    let outcome = run(&plan, &mut http, &clock, secrets).unwrap();
    // The token request: the JWT-bearer grant and the signed assertion, nothing else.
    let form = http.form_of(0);
    assert_eq!(form.len(), 2, "{form:?}");
    assert_eq!(
        form[0],
        (
            "grant_type".into(),
            "urn:ietf:params:oauth:grant-type:jwt-bearer".into()
        )
    );
    assert_eq!(form[1].0, "assertion");
    let key = decoding_key(Algorithm::RS256, RSA_PKCS8);
    let (_, claims) = verify(&form[1].1, &key, Algorithm::RS256);
    assert_eq!(claims["iss"], "svc@proj.example.invalid");
    assert_eq!(
        http.header(1, "authorization"),
        Some("Bearer CANARY-ACCESS")
    );
    assert_clean(&serde_json::to_string(&outcome.report).unwrap());
    assert!(
        !serde_json::to_string(&outcome.report)
            .unwrap()
            .contains("BEGIN")
    );
}

#[test]
fn an_oauth_profile_assertion_needs_a_jwt_and_takes_no_client_credentials() {
    let compile_with = |change: &dyn Fn(&mut Value)| {
        let mut auth = assertion_oauth();
        change(&mut auth);
        let (source, pipeline) = sa_documents(&auth);
        compile(&source, &pipeline)
    };
    assert!(compile_with(&|_| {}).is_ok());
    assert!(
        compile_with(&|a| {
            a.as_object_mut().unwrap().remove("profile_assertion");
        })
        .is_err()
    );
    assert!(
        compile_with(&|a| a["profile_assertion"] = json!({"type":"BearerAuthenticator"})).is_err()
    );
    // The JWT inside obeys every JWT rule: its key must come from a secret.
    assert!(
        compile_with(&|a| a["profile_assertion"]["secret_key"] = json!("literal-key")).is_err()
    );
    assert!(compile_with(&|a| a["profile_assertion"]["algorithm"] = json!("none")).is_err());
}

#[test]
fn an_origin_read_may_carry_a_literal_default_and_a_trimmed_slash() {
    use super::opening_config_key;
    assert_eq!(opening_config_key("{{ config['host'] }}/x"), Some("host"));
    assert_eq!(
        opening_config_key("{{ config.get('host') }}/x"),
        Some("host")
    );
    assert_eq!(
        opening_config_key("{{ config.get('api_url', 'https://api.ramp.com').rstrip('/') }}/x"),
        Some("api_url")
    );
    // Anything else after the key is still not an origin read.
    assert_eq!(opening_config_key("{{ config['host'] + 'x' }}/x"), None);
    assert_eq!(opening_config_key("{{ config['a'].upper() }}/x"), None);
}

#[test]
fn session_exhaustion_retains_endpoint_context() {
    let auth = session(json!({"type":"Bearer"}));
    let (source, pipeline) = documents(requester(&auth), SESSION_SECRETS, json!({"tenant":"acme"}));
    let plan = compile(&source, &pipeline).unwrap();
    for status in [Some(429), Some(503), None] {
        let clock = TestClock::default();
        let replies = status
            .map(|status| vec![(status, json!({"error":"CANARY-detail"})); 3])
            .unwrap_or_default();
        let mut http = Http::new(&clock, replies);
        let error = plan
            .execute(
                &mut http,
                &mut Secrets::default(),
                &mut clock.clone(),
                &mut Sink::default(),
                &Limits {
                    retries: 2,
                    ..Limits::default()
                },
                Mode::Extract,
                &BTreeMap::new(),
            )
            .err()
            .unwrap();
        assert_eq!(error.primary_error(), &ExecutionError::SessionLoginEndpoint);
        let diagnostic = error.source_http_diagnostic().unwrap();
        assert_eq!(
            (
                diagnostic.status,
                diagnostic.attempts,
                diagnostic.retry_exhausted
            ),
            (status, 3, true)
        );
        assert!(diagnostic.is_valid());
        assert_eq!(http.sent.len(), 3);
        assert_clean(&format!(
            "{error} {}",
            serde_json::to_string(&error).unwrap()
        ));
    }
}

#[test]
fn legacy_fallback_uses_the_login_failure_context() {
    let auth = legacy(json!({"session_token":"{{ config['session_token'] }}",
        "username":"{{ config['username'] }}","password":"{{ config['password'] }}"}));
    let (source, pipeline) = documents(
        requester(&auth),
        &["session_token", "username", "password"],
        json!({}),
    );
    let plan = compile(&source, &pipeline).unwrap();
    let clock = TestClock::default();
    let mut http = Http::new(
        &clock,
        vec![
            (401, json!({"error":"CANARY-validation"})),
            (403, json!({"error":"CANARY-login"})),
        ],
    );
    let error = run(&plan, &mut http, &clock, Secrets::default())
        .err()
        .unwrap();
    assert_eq!(error.primary_error(), &ExecutionError::SessionLoginEndpoint);
    let diagnostic = error.source_http_diagnostic().unwrap();
    assert_eq!((diagnostic.status, diagnostic.attempts), (Some(403), 1));
    assert_eq!(http.sent.len(), 2);
    assert_clean(&error.to_string());
}

#[test]
fn every_auth_response_reservation_is_refunded_and_settled_once() {
    use crate::execution::{budget::BudgetState, concurrency::RunUsage, runner::Runner};
    use std::sync::{Arc, Mutex};

    struct Port(Option<Result<HttpResponse>>);
    impl HttpPort for Port {
        fn send(&mut self, _: &HttpRequest, _: usize, _: Duration) -> Result<HttpResponse> {
            self.0.take().unwrap()
        }
    }
    let response = |status, bytes| {
        Ok(HttpResponse {
            status,
            headers: BTreeMap::new(),
            body: vec![b'x'; bytes],
        })
    };
    let (source, pipeline) = documents(requester(&json!({"type":"NoAuth"})), &[], json!({}));
    let plan = compile(&source, &pipeline).unwrap();
    let request = HttpRequest {
        url: "https://auth.example.invalid/token".into(),
        method: HttpMethod::Post,
        headers: BTreeMap::new(),
        body: None,
        json_rpc_id: None,
        transport: Default::default(),
    };
    for (answer, consumed) in [
        (response(200, 4), 4),
        (response(401, 4), 4),
        (response(200, 9), 0),
        (Err(ExecutionError::Http), 0),
        (Err(ExecutionError::HttpResponseBudget { status: 401 }), 0),
        (Err(ExecutionError::Budget), 0),
        (Err(ExecutionError::Cancelled), 0),
        (Err(ExecutionError::Lease), 0),
    ] {
        let usage = Arc::new(RunUsage::default());
        let mut http = Port(Some(answer));
        let mut clock = TestClock::default();
        let mut sink = Sink::default();
        let mut pinned = BTreeMap::new();
        let limits = Limits {
            total_bytes: 8,
            response_bytes: 8,
            retries: 0,
            ..Limits::default()
        };
        let mut runner = Runner {
            plan: &plan,
            http: &mut http,
            now: clock.now(),
            clock: &mut clock,
            sink: &mut sink,
            limits: &limits,
            mode: Mode::Extract,
            start: Duration::ZERO,
            config: Map::new(),
            report: Default::default(),
            usage: Arc::clone(&usage),
            retry_delay: Arc::new(Mutex::new(Duration::ZERO)),
            budget: Arc::new(Mutex::new(BudgetState::new(None, Duration::ZERO))),
            cursor_states: Default::default(),
            cursor_candidates: Default::default(),
            discovered_schemas: Default::default(),
            mapped_record_ordinals: Default::default(),
            record_contexts: Default::default(),
            resolved_partition_keys: Default::default(),
            async_cleanup_requests: Default::default(),
            sample_max_records: None,
            sample_records_taken: 0,
            sample_truncated: false,
            sample_compute_cursor: false,
            tokens: Default::default(),
            lease_supervisor: None,
            cancellation: None,
            secrets: None,
            pinned: &mut pinned,
            cursor_boundary: None,
            defer_mapping: false,
            parallel_worker: false,
            window_workers: Vec::new(),
            parent_records: Default::default(),
            parent_consumers: Default::default(),
            incremental_parents: Default::default(),
            continuations: Default::default(),
            repair_dedup: None,
            repair_source_count: None,
        };
        let _ = runner.auth_exchange(&request, ExecutionError::OAuthTokenEndpoint);
        assert_eq!(runner.report.response_bytes, consumed);
        assert_eq!(usage.response_bytes(), consumed);
        // Consume the remainder with one peer, then settle it. A phantom auth
        // reservation would turn the final exhausted-budget result into a wait.
        assert_eq!(
            usage.reserve_response_capacity_or_wait(8, 8),
            Ok(Some(8 - consumed))
        );
        usage.settle_response_reservation();
        assert_eq!(
            usage.reserve_response_capacity_or_wait(8, 8),
            Err(ExecutionError::Budget)
        );
    }
}

// --- Request signing, `runnel.ext.sigv4` -------------------

/// The overlay-only SigV4 declaration; each field of `over` replaces the default, and `null`
/// removes it.
fn sigv4(over: Value) -> Value {
    let mut node = json!({"type":"CustomAuthenticator","class_name":"runnel.ext.sigv4",
        "access_key_id":"{{ config['aws_key_id'] }}",
        "secret_access_key":"{{ config['aws_secret_key'] }}",
        "region":"us-east-1","service":"cloudtrail"});
    for (key, value) in over.as_object().unwrap() {
        if value.is_null() {
            node.as_object_mut().unwrap().remove(key);
        } else {
            node[key] = value.clone();
        }
    }
    node
}

const SIGV4_SECRETS: &[&str] = &["aws_secret_key"];

/// One `exports` stream whose retriever is an `AsyncRetriever` (creation, polling, download).
fn async_documents() -> (Value, Value) {
    (
        json!({
            "type":"DeclarativeSource",
            "version":"0.1.0",
            "check":{"type":"CheckStream","stream_names":["exports"]},
            "streams":[{
                "type":"DeclarativeStream",
                "name":"exports",
                "retriever":{
                    "type":"AsyncRetriever",
                    "creation_requester":{"type":"HttpRequester","url":"https://api.example.invalid/exports","http_method":"POST","request_body_json":{"kind":"daily"}},
                    "polling_requester":{"type":"HttpRequester","url":"https://api.example.invalid/exports/{{ creation_response.id }}"},
                    "status_mapping":{"type":"AsyncJobStatusMap","running":["RUNNING"],"completed":["DONE"],"failed":["ERROR"],"timeout":["EXPIRED"],"skipped":["EMPTY"]},
                    "status_extractor":{"type":"DpathExtractor","field_path":["status"]},
                    "download_target_extractor":{"type":"DpathExtractor","field_path":["download_url"]},
                    "download_extractor":{"type":"DpathExtractor","field_path":["records"]},
                    "download_requester":{"type":"HttpRequester","url":"https://example.invalid/","request_headers":{"x-download-mode":"export-file"}},
                    "record_selector":{"type":"RecordSelector","extractor":{"type":"DpathExtractor","field_path":["records"]}},
                    "download_decoder":{"type":"JsonDecoder"}
                }
            }]
        }),
        json!({"id":"test","streams":[{"name":"exports","sync_mode":"full_refresh"}]}),
    )
}

#[test]
fn sigv4_fail_closed_positions() {
    let config = json!({"aws_key_id":"AKIDEXAMPLE"});
    // Accepted on a stream's main requester.
    let (source, pipeline) = documents(requester(&sigv4(json!({}))), SIGV4_SECRETS, config.clone());
    assert!(compile(&source, &pipeline).is_ok());
    assert!(validate(&requester(&sigv4(json!({}))), &pipeline).is_empty());

    // Refused declarations: each fails compilation, and validation names its code.
    let refused: [(Value, &str); 8] = [
        (
            sigv4(json!({"secret_access_key":"AKIDEXAMPLESECRET"})),
            "RNL-SECRET-REFERENCE-REQUIRED",
        ),
        (
            sigv4(json!({"secret_access_key":"{{ config['aws_key_id'] }}"})),
            "RNL-SECRET-REFERENCE-REQUIRED",
        ),
        (
            sigv4(json!({"session_token":"TOKEN-LITERAL"})),
            "RNL-SECRET-REFERENCE-REQUIRED",
        ),
        (sigv4(json!({"service":"s3"})), "RNL-AUTH-SIGV4-UNSUPPORTED"),
        (
            sigv4(json!({"service":"Cloud_Trail"})),
            "RNL-AUTH-SIGV4-UNSUPPORTED",
        ),
        (sigv4(json!({"region":null})), "RNL-AUTH-SIGV4-UNSUPPORTED"),
        (
            sigv4(json!({"region":"US East"})),
            "RNL-AUTH-SIGV4-UNSUPPORTED",
        ),
        (
            sigv4(json!({"unknown_field":"x"})),
            "RNL-AUTH-SIGV4-UNSUPPORTED",
        ),
    ];
    for (node, code) in refused {
        let (source, pipeline) = documents(
            requester(&node),
            &["aws_secret_key", "aws_session_token"],
            config.clone(),
        );
        assert!(compile(&source, &pipeline).is_err(), "{node}");
        assert_eq!(validate(&requester(&node), &pipeline), vec![code], "{node}");
    }

    // A secret that is only a plain config value is not a credential reference.
    let plain = json!({"aws_key_id":"AKIDEXAMPLE","aws_secret_key":"plain"});
    let (source, pipeline) = documents(requester(&sigv4(json!({}))), &[], plain);
    assert!(matches!(
        compile(&source, &pipeline),
        Err(ExecutionError::Secret)
    ));

    // A selective child is refused, as every other authenticator the selection cannot run.
    let mut selected_config = config.clone();
    selected_config["auth"] = json!("sig");
    let selective = json!({"type":"SelectiveAuthenticator","authenticator_selection_path":["auth"],
        "authenticators":{"sig": sigv4(json!({}))}});
    let (source, pipeline) = documents(requester(&selective), SIGV4_SECRETS, selected_config);
    assert!(compile(&source, &pipeline).is_err());
    assert!(
        validate(&requester(&selective), &pipeline)
            .contains(&"RNL-AUTH-SELECTIVE-CHILD-UNSUPPORTED"),
        "selective child"
    );

    // A session login cannot sign: its login requester is refused.
    let request_auth = json!({"type":"ApiKey","api_token":"Token {{ session_token }}",
        "inject_into":{"type":"RequestOption","inject_into":"header","field_name":"X-Session"}});
    let control = session(request_auth.clone());
    let mut login_signed = session(request_auth);
    login_signed["login_requester"]["authenticator"] = sigv4(json!({}));
    let login_config = json!({"tenant":"acme","aws_key_id":"AKIDEXAMPLE"});
    let secrets = ["username", "password", "aws_secret_key"];
    let (source, pipeline) = documents(requester(&control), &secrets, login_config.clone());
    assert!(compile(&source, &pipeline).is_ok(), "session control");
    let (source, pipeline) = documents(requester(&login_signed), &secrets, login_config);
    assert!(matches!(
        compile(&source, &pipeline),
        Err(ExecutionError::Unsupported)
    ));

    // An async job's requesters are sent with their token, never signed: refused at compile.
    let (mut source, mut pipeline) = async_documents();
    pipeline["config"] = config.clone();
    pipeline["secrets"] =
        json!({"aws_secret_key": "projects/test/secrets/aws_secret_key/versions/1"});
    assert!(compile(&source, &pipeline).is_ok(), "async control");
    // The same job with a supported authenticator on its creation requester compiles, so the
    // refusal below is the signer's alone.
    source["streams"][0]["retriever"]["creation_requester"]["authenticator"] =
        json!({"type":"BearerAuthenticator","api_token":"{{ config['aws_secret_key'] }}"});
    assert!(compile(&source, &pipeline).is_ok(), "async bearer control");
    source["streams"][0]["retriever"]["creation_requester"]["authenticator"] = sigv4(json!({}));
    assert!(matches!(
        compile(&source, &pipeline),
        Err(ExecutionError::Unsupported)
    ));

    // A manifest may not name the extension itself.
    let forged = documents(requester(&sigv4(json!({}))), SIGV4_SECRETS, config).0;
    let diagnostic = crate::extensions::forbid_forged(&forged).unwrap_err();
    assert_eq!(diagnostic.code, "RNL-EXTENSION-FORBIDDEN");
}

/// One request as the recorder keeps it: URL, method, headers and body bytes.
type Recorded = (String, String, BTreeMap<String, String>, Vec<u8>);

/// A recorder that keeps each request's URL, method, headers and body bytes.
#[derive(Default)]
struct Signing {
    sent: Vec<Recorded>,
    replies: VecDeque<(u16, Vec<u8>)>,
}

impl HttpPort for Signing {
    fn send(&mut self, request: &HttpRequest, _: usize, _: Duration) -> Result<HttpResponse> {
        self.sent.push((
            request.url.clone(),
            request.method.as_str().to_owned(),
            request.headers.clone(),
            request.body.clone().unwrap_or_default(),
        ));
        let (status, body) = self.replies.pop_front().ok_or(ExecutionError::Http)?;
        Ok(HttpResponse {
            status,
            headers: BTreeMap::new(),
            body,
        })
    }
}

/// The SigV4 `authorization` of one request, computed here step by step from the specification
/// (not with `sigv4_headers`): the signed headers are the content type, the `x-amz-` headers,
/// and the host, date and token the signer sets.
fn reference_authorization(
    method: &str,
    url: &str,
    headers: &BTreeMap<String, String>,
    body: &[u8],
    keys: (&str, &str),
    scope: (&str, &str),
    amz_date: &str,
) -> String {
    use sha2::{Digest, Sha256};
    let url = url::Url::parse(url).unwrap();
    let mut signed: BTreeMap<String, String> = headers
        .iter()
        .map(|(name, value)| (name.to_ascii_lowercase(), value.trim().to_owned()))
        .filter(|(name, _)| {
            name == "content-type"
                || (name.starts_with("x-amz-")
                    && name != "x-amz-date"
                    && name != "x-amz-security-token")
        })
        .collect();
    signed.insert("host".into(), url.host_str().unwrap().to_owned());
    signed.insert("x-amz-date".into(), amz_date.to_owned());
    if let Some(token) = headers.get("x-amz-security-token") {
        signed.insert("x-amz-security-token".into(), token.clone());
    }
    let names: Vec<&str> = signed.keys().map(String::as_str).collect();
    let canonical_headers: String = signed
        .iter()
        .map(|(name, value)| format!("{name}:{value}\n"))
        .collect();
    let canonical = format!(
        "{method}\n{}\n\n{canonical_headers}\n{}\n{}",
        url.path(),
        names.join(";"),
        hex::encode(Sha256::digest(body)),
    );
    let date = &amz_date[..8];
    let scope_text = format!("{date}/{}/{}/aws4_request", scope.0, scope.1);
    let to_sign = format!(
        "AWS4-HMAC-SHA256\n{amz_date}\n{scope_text}\n{}",
        hex::encode(Sha256::digest(canonical.as_bytes()))
    );
    let secret = format!("AWS4{}", keys.1);
    let k_date = crate::hmac_sha2::hmac(
        crate::hmac_sha2::Hash::Sha256,
        secret.as_bytes(),
        date.as_bytes(),
    );
    let k_region =
        crate::hmac_sha2::hmac(crate::hmac_sha2::Hash::Sha256, &k_date, scope.0.as_bytes());
    let k_service = crate::hmac_sha2::hmac(
        crate::hmac_sha2::Hash::Sha256,
        &k_region,
        scope.1.as_bytes(),
    );
    let k_signing =
        crate::hmac_sha2::hmac(crate::hmac_sha2::Hash::Sha256, &k_service, b"aws4_request");
    let signature = hex::encode(crate::hmac_sha2::hmac(
        crate::hmac_sha2::Hash::Sha256,
        &k_signing,
        to_sign.as_bytes(),
    ));
    format!(
        "AWS4-HMAC-SHA256 Credential={}/{scope_text}, SignedHeaders={}, Signature={signature}",
        keys.0,
        names.join(";"),
    )
}

#[test]
fn sigv4_run_signs_every_page() {
    let auth = sigv4(json!({"session_token":"{{ config['aws_session_token'] }}"}));
    let mut source = documents(
        json!({"type":"HttpRequester","url_base":"https://cloudtrail.us-east-1.amazonaws.com/",
            "path":"","http_method":"POST",
            "request_headers":{"x-amz-target":"CloudTrail_20131101.LookupEvents"},
            "request_body_json":{"MaxResults":1},"authenticator":auth}),
        &["aws_secret_key", "aws_session_token"],
        json!({"aws_key_id":"AKIDEXAMPLE"}),
    );
    // A JSON body field carries the page token, one record per page.
    source.0["streams"][0]["retriever"]["paginator"] = json!({"type":"DefaultPaginator",
        "pagination_strategy":{"type":"PageIncrement","page_size":1,"start_from_page":1},
        "page_token_option":{"type":"RequestOption","inject_into":"body_json","field_name":"NextPage"}});
    let plan = compile(&source.0, &source.1).unwrap();
    let clock = TestClock::default();
    let mut http = Signing {
        replies: [page(1), page(2), page(3), (200, json!({"items":[]}))]
            .into_iter()
            .map(|(status, body)| (status, serde_json::to_vec(&body).unwrap()))
            .collect(),
        sent: Vec::new(),
    };
    plan.execute(
        &mut http,
        &mut Secrets::default(),
        &mut clock.clone(),
        &mut Sink::default(),
        &Limits::default(),
        Mode::Extract,
        &BTreeMap::new(),
    )
    .unwrap();
    assert_eq!(http.sent.len(), 4);
    let amz_date = DateTime::from_timestamp(BASE, 0)
        .unwrap()
        .format("%Y%m%dT%H%M%SZ")
        .to_string();
    for (url, method, headers, body) in &http.sent {
        assert_clean(url);
        assert_eq!(method, "POST");
        assert_eq!(headers["x-amz-date"], amz_date);
        assert_eq!(headers["x-amz-security-token"], "CANARY-aws_session_token");
        assert_eq!(
            headers["authorization"],
            reference_authorization(
                method,
                url,
                headers,
                body,
                ("AKIDEXAMPLE", "CANARY-aws_secret_key"),
                ("us-east-1", "cloudtrail"),
                &amz_date,
            )
        );
    }
    // A failed run's error text carries no secret either.
    let mut failing = Signing::default();
    let error = plan
        .execute(
            &mut failing,
            &mut Secrets::default(),
            &mut clock.clone(),
            &mut Sink::default(),
            &Limits::default(),
            Mode::Extract,
            &BTreeMap::new(),
        )
        .err()
        .unwrap();
    assert_clean(&format!("{error:?} {error}"));
    for (url, ..) in &failing.sent {
        assert_clean(url);
    }
}

// --- Request signing, `runnel.ext.hmac` -------------------

/// The HMAC declaration; each field of `over` replaces the default, and `null` removes it.
fn hmac_declaration(over: Value) -> Value {
    let mut node = json!({"type":"CustomAuthenticator","class_name":"runnel.ext.hmac",
        "secret":"{{ config['hmac_secret'] }}",
        "signature_header":"X-Signature","timestamp_header":"X-Timestamp",
        "string_to_sign":"{{ request.method }}\n{{ request.path_and_query }}\n{{ timestamp }}\n{{ request.body_sha256 }}"});
    for (key, value) in over.as_object().unwrap() {
        if value.is_null() {
            node.as_object_mut().unwrap().remove(key);
        } else {
            node[key] = value.clone();
        }
    }
    node
}

const HMAC_SECRETS: &[&str] = &["hmac_secret"];

#[test]
fn hmac_fail_closed_positions() {
    let config = json!({});
    // Accepted on a stream's main requester.
    let declaration = hmac_declaration(json!({}));
    let (source, pipeline) = documents(requester(&declaration), HMAC_SECRETS, config.clone());
    assert!(compile(&source, &pipeline).is_ok());
    assert!(validate(&requester(&declaration), &pipeline).is_empty());

    // Refused declarations: each fails compilation, and validation names its code.
    let refused: [(Value, &str); 5] = [
        (
            hmac_declaration(json!({"secret":"LITERAL-KEY"})),
            "RNL-SECRET-REFERENCE-REQUIRED",
        ),
        (
            hmac_declaration(json!({"string_to_sign":"{{ request.cookie }}"})),
            "RNL-AUTH-HMAC-UNSUPPORTED",
        ),
        (
            hmac_declaration(json!({"algorithm":"md5"})),
            "RNL-AUTH-HMAC-UNSUPPORTED",
        ),
        (
            hmac_declaration(json!({"unknown_field":"x"})),
            "RNL-AUTH-HMAC-UNSUPPORTED",
        ),
        (
            hmac_declaration(json!({"signature_header":"X Sig"})),
            "RNL-AUTH-HEADER-UNSAFE",
        ),
    ];
    for (node, code) in refused {
        let (source, pipeline) = documents(requester(&node), HMAC_SECRETS, config.clone());
        assert!(compile(&source, &pipeline).is_err(), "{node}");
        assert_eq!(validate(&requester(&node), &pipeline), vec![code], "{node}");
    }

    // A secret that is only a plain config value is not a credential reference.
    let plain = json!({"hmac_secret":"plain"});
    let (source, pipeline) = documents(requester(&declaration), &[], plain);
    assert!(matches!(
        compile(&source, &pipeline),
        Err(ExecutionError::Secret)
    ));

    // An async job's requesters are sent with their token, never signed: refused at compile.
    let (mut source, mut pipeline) = async_documents();
    pipeline["config"] = config;
    pipeline["secrets"] = json!({"hmac_secret": "projects/test/secrets/hmac_secret/versions/1"});
    source["streams"][0]["retriever"]["creation_requester"]["authenticator"] = declaration.clone();
    assert!(matches!(
        compile(&source, &pipeline),
        Err(ExecutionError::Unsupported)
    ));

    // A manifest may not name the extension itself.
    let forged = documents(requester(&declaration), HMAC_SECRETS, json!({})).0;
    let diagnostic = crate::extensions::forbid_forged(&forged).unwrap_err();
    assert_eq!(diagnostic.code, "RNL-EXTENSION-FORBIDDEN");
}

/// The signature of one request, computed here from the specification of HMAC and of the text
/// the declaration above signs (not with the signer).
fn reference_hmac(secret: &str, method: &str, url: &str, timestamp: &str, body: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    let url = url::Url::parse(url).unwrap();
    let target = match url.query() {
        Some(query) => format!("{}?{query}", url.path()),
        None => url.path().to_owned(),
    };
    let text = format!(
        "{method}\n{target}\n{timestamp}\n{}",
        hex::encode(Sha256::digest(body))
    );
    hex::encode(crate::hmac_sha2::hmac(
        crate::hmac_sha2::Hash::Sha256,
        secret.as_bytes(),
        text.as_bytes(),
    ))
}

#[test]
fn hmac_run_signs_every_attempt_and_every_page() {
    let (source, pipeline) = documents(
        requester(&hmac_declaration(json!({}))),
        HMAC_SECRETS,
        json!({}),
    );
    let plan = compile(&paged(source), &pipeline).unwrap();
    let clock = TestClock::default();
    let mut http = Signing {
        // The first attempt fails and is retried: the retry is signed again.
        replies: [
            (503, json!({"error":"busy"})),
            page(1),
            page(2),
            (200, json!({"items":[]})),
        ]
        .into_iter()
        .map(|(status, body)| (status, serde_json::to_vec(&body).unwrap()))
        .collect(),
        sent: Vec::new(),
    };
    plan.execute(
        &mut http,
        &mut Secrets::default(),
        &mut clock.clone(),
        &mut Sink::default(),
        &Limits::default(),
        Mode::Extract,
        &BTreeMap::new(),
    )
    .unwrap();
    assert_eq!(http.sent.len(), 4);
    for (url, method, headers, body) in &http.sent {
        assert_clean(url);
        let timestamp = &headers["x-timestamp"];
        assert!(timestamp.parse::<i64>().unwrap() >= BASE);
        assert_eq!(
            headers["x-signature"],
            reference_hmac("CANARY-hmac_secret", method, url, timestamp, body)
        );
        assert_clean(&format!("{headers:?}"));
    }
    // The pages differ in their URL, so their signatures differ.
    assert_ne!(http.sent[1].2["x-signature"], http.sent[2].2["x-signature"]);
    // A failed run's error text carries no secret either.
    let mut failing = Signing::default();
    let error = plan
        .execute(
            &mut failing,
            &mut Secrets::default(),
            &mut clock.clone(),
            &mut Sink::default(),
            &Limits::default(),
            Mode::Extract,
            &BTreeMap::new(),
        )
        .err()
        .unwrap();
    assert_clean(&format!("{error:?} {error}"));
}

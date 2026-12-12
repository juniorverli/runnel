use super::*;
use runnel_gcp_auth::{GoogleAccessToken, GoogleAuthError};
use serde_json::{Value, json};
use std::cell::RefCell;
use std::collections::VecDeque;
use std::rc::Rc;

struct Token;
impl GoogleTokenPort for Token {
    fn access_token(&mut self, _: Duration) -> Result<GoogleAccessToken, GoogleAuthError> {
        GoogleAccessToken::from_value("token-abc")
    }
}

struct RefusedToken;
impl GoogleTokenPort for RefusedToken {
    fn access_token(&mut self, _: Duration) -> Result<GoogleAccessToken, GoogleAuthError> {
        Err(GoogleAuthError::Credentials)
    }
}

/// One request the fake saw: method, URL, bearer value and body as JSON.
type Sent = (CatalogMethod, String, Option<Value>, String);
type Log = Rc<RefCell<Vec<Sent>>>;

#[derive(Default)]
struct Fake {
    responses: VecDeque<CatalogHttpResponse>,
    requests: Log,
}
impl CatalogHttpPort for Fake {
    fn send(
        &mut self,
        method: CatalogMethod,
        url: &str,
        token: Option<&BearerToken>,
        body: Option<Vec<u8>>,
        _content_type: &str,
        _: Duration,
    ) -> Result<CatalogHttpResponse, CatalogError> {
        let body = body.map(|bytes| serde_json::from_slice(&bytes).unwrap());
        self.requests.borrow_mut().push((
            method,
            url.to_string(),
            body,
            token
                .map(|token| token.expose().to_string())
                .unwrap_or_default(),
        ));
        self.responses.pop_front().ok_or(CatalogError::Transport)
    }
}

fn reply(status: u16, body: Value) -> CatalogHttpResponse {
    CatalogHttpResponse {
        status,
        body: serde_json::to_vec(&body).unwrap(),
    }
}

const BASE: &str = "https://biglake.googleapis.com/iceberg/v1/restcatalog";
const WAREHOUSE: &str = "bl://projects/example-project/catalogs/runnel-iceberg-test";
const TIMEOUT: Duration = Duration::from_secs(30);

fn catalog(responses: Vec<CatalogHttpResponse>) -> (BigLakeCatalog<Fake, Token>, Log) {
    let requests = Log::default();
    let fake = Fake {
        responses: responses.into(),
        requests: requests.clone(),
    };
    (
        biglake_catalog(BASE, WAREHOUSE, fake, Token).unwrap(),
        requests,
    )
}

fn config_reply() -> CatalogHttpResponse {
    reply(
        200,
        json!({"overrides": {"prefix": "projects/p/catalogs/c"}}),
    )
}

#[test]
fn config_prefix_is_fetched_once_and_used_in_every_path() {
    let (mut client, requests) = catalog(vec![
        config_reply(),
        reply(200, json!({})),
        reply(404, json!({})),
    ]);
    client.ensure_namespace("raw", TIMEOUT).unwrap();
    assert_eq!(client.load_table("raw", "records", TIMEOUT).unwrap(), None);
    let requests = requests.borrow().clone();
    assert_eq!(requests.len(), 3);
    assert_eq!(
        requests[0].1,
        format!(
            "{BASE}/v1/config?warehouse=bl%3A%2F%2Fprojects%2Fexample-project%2Fcatalogs%2Frunnel-iceberg-test"
        )
    );
    assert_eq!(
        requests[1].1,
        format!("{BASE}/v1/projects/p/catalogs/c/namespaces")
    );
    assert_eq!(
        requests[2].1,
        format!("{BASE}/v1/projects/p/catalogs/c/namespaces/raw/tables/records")
    );
    assert!(requests.iter().all(|request| request.3 == "token-abc"));
}

#[test]
fn a_commit_sends_requirements_and_updates_and_returns_the_new_location() {
    let (mut client, requests) = catalog(vec![
        config_reply(),
        reply(
            200,
            json!({"metadata-location": "gs://w/metadata/2.metadata.json"}),
        ),
    ]);
    let outcome = client
        .commit(
            "raw",
            "records",
            vec![json!({"type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": 1})],
            vec![json!({"action": "add-snapshot", "snapshot": {"snapshot-id": 2}})],
            TIMEOUT,
        )
        .unwrap();
    assert_eq!(outcome.metadata_location, "gs://w/metadata/2.metadata.json");
    let requests = requests.borrow();
    let body = requests[1].2.clone().unwrap();
    assert_eq!(body["identifier"]["name"], "records");
    assert_eq!(body["requirements"][0]["snapshot-id"], 1);
    assert_eq!(body["updates"][0]["action"], "add-snapshot");
    assert_eq!(requests[1].0, CatalogMethod::Post);
}

#[test]
fn a_lost_commit_race_is_a_conflict_that_changes_nothing() {
    let (mut client, _) = catalog(vec![config_reply(), reply(409, json!({"error": {}}))]);
    assert_eq!(
        client.commit("raw", "records", vec![], vec![], TIMEOUT),
        Err(CatalogError::Conflict)
    );
}

#[test]
fn existing_namespace_is_success_and_auth_refusals_are_not_retried() {
    let (mut client, _) = catalog(vec![config_reply(), reply(409, json!({}))]);
    client.ensure_namespace("raw", TIMEOUT).unwrap();
    let (mut refused, requests) = catalog(vec![config_reply(), reply(403, json!({}))]);
    assert_eq!(
        refused.load_table("raw", "records", TIMEOUT),
        Err(CatalogError::Unauthorized)
    );
    assert_eq!(requests.borrow().len(), 2);
}

#[test]
fn malformed_responses_and_unsafe_identifiers_are_refused() {
    let (mut no_metadata, _) = catalog(vec![
        config_reply(),
        reply(200, json!({"metadata-location": "x"})),
    ]);
    assert_eq!(
        no_metadata.load_table("raw", "records", TIMEOUT),
        Err(CatalogError::InvalidResponse)
    );
    let (mut traversal, _) = catalog(vec![config_reply()]);
    assert_eq!(
        traversal.load_table("../other", "records", TIMEOUT),
        Err(CatalogError::InvalidResponse)
    );
    let (mut bad_prefix, _) = catalog(vec![reply(200, json!({"overrides": {"prefix": "a?b"}}))]);
    assert_eq!(
        bad_prefix.prefix(TIMEOUT),
        Err(CatalogError::InvalidResponse)
    );
}

#[test]
fn construction_needs_https_and_a_biglake_warehouse() {
    assert!(biglake_catalog("http://catalog", WAREHOUSE, Fake::default(), Token).is_err());
    assert!(biglake_catalog(BASE, "gs://bucket/warehouse", Fake::default(), Token).is_err());
    assert!(biglake_catalog(BASE, "bl://projects/p", Fake::default(), Token).is_err());
    assert_eq!(biglake_project(WAREHOUSE), Some("example-project"));
    assert!(biglake_catalog(BASE, WAREHOUSE, Fake::default(), Token).is_ok());
}

#[test]
fn a_token_failure_is_credentials_and_no_request_is_sent() {
    let requests = Log::default();
    let fake = Fake {
        responses: VecDeque::new(),
        requests: requests.clone(),
    };
    let mut client = biglake_catalog(BASE, WAREHOUSE, fake, RefusedToken).unwrap();
    assert_eq!(
        client.load_table("raw", "records", TIMEOUT),
        Err(CatalogError::Credentials)
    );
    assert!(requests.borrow().is_empty());
}

#[test]
fn the_quota_project_header_is_refused_when_it_is_not_a_header_value() {
    assert!(biglake_http("example-project").is_ok());
    assert!(biglake_http("bad\nproject").is_err());
}

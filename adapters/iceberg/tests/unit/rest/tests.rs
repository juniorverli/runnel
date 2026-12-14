use super::*;
use reqwest::header::AUTHORIZATION;

fn client() -> reqwest::blocking::Client {
    hardened_blocking_client(&HardenedOptions::https()).unwrap()
}

#[test]
fn requests_carry_the_bearer_and_the_constant_headers_only_when_given() {
    let http = ReqwestCatalogHttp::default()
        .with_header("X-Goog-User-Project", "example-project")
        .unwrap();
    let token = BearerToken::new("tok.en-1").unwrap();
    let url = "https://catalog.example.com/v1/config";
    let with = http
        .build_request(
            &client(),
            CatalogMethod::Get,
            url,
            Some(&token),
            None,
            "application/json",
        )
        .build()
        .unwrap();
    assert_eq!(
        with.headers()[AUTHORIZATION].to_str().unwrap(),
        "Bearer tok.en-1"
    );
    assert_eq!(
        with.headers()["x-goog-user-project"].to_str().unwrap(),
        "example-project"
    );
    assert!(with.headers().get(CONTENT_TYPE).is_none());
    let without = http
        .build_request(
            &client(),
            CatalogMethod::Get,
            url,
            None,
            None,
            "application/json",
        )
        .build()
        .unwrap();
    assert!(without.headers().get(AUTHORIZATION).is_none());
}

#[test]
fn a_body_carries_its_own_content_type() {
    let url = "https://catalog.example.com/v1/oauth/tokens";
    let built = ReqwestCatalogHttp::default()
        .build_request(
            &client(),
            CatalogMethod::Post,
            url,
            None,
            Some(b"grant_type=client_credentials".to_vec()),
            "application/x-www-form-urlencoded",
        )
        .build()
        .unwrap();
    assert_eq!(
        built.headers()[CONTENT_TYPE].to_str().unwrap(),
        "application/x-www-form-urlencoded"
    );
}

#[test]
fn constant_headers_refuse_credentials_framing_and_control_bytes() {
    for name in [
        "Authorization",
        "Proxy-Authorization",
        "Cookie",
        "X-Api-Key",
        "X-Session-Id",
        "Content-Type",
        "Host",
    ] {
        assert!(
            ReqwestCatalogHttp::default()
                .with_header(name, "value")
                .is_err(),
            "{name} must be refused"
        );
    }
    assert!(
        ReqwestCatalogHttp::default()
            .with_header("X-Goog-User-Project", "bad\nvalue")
            .is_err()
    );
    assert!(
        ReqwestCatalogHttp::default()
            .with_header("X-Goog-User-Project", "")
            .is_err()
    );
    assert!(
        ReqwestCatalogHttp::default()
            .with_header("X-Goog-User-Project", "example-project")
            .is_ok()
    );
}

#[test]
fn the_response_debug_output_omits_the_body() {
    let response = CatalogHttpResponse {
        status: 200,
        body: b"canary-access-token".to_vec(),
    };
    let rendered = format!("{response:?}");
    assert!(rendered.contains("200"));
    assert!(!rendered.contains("canary-access-token"));
}

/// A catalog and an authentication that each take `delay` per call, and fail as a timeout when the
/// timeout they are given is shorter. The catalog refuses the first namespace request with a 401, so
/// the operation makes five calls: the token and the read of the configuration, then the token, the
/// request and (after the 401) the token and the request again.
struct Slow {
    delay: Duration,
    refused_once: bool,
    reached: usize,
}

impl Slow {
    fn take(&mut self, timeout: Duration) -> Result<(), CatalogError> {
        if timeout < self.delay {
            std::thread::sleep(timeout);
            return Err(CatalogError::Transport);
        }
        std::thread::sleep(self.delay);
        self.reached += 1;
        Ok(())
    }
}

struct SlowCatalog(std::sync::Arc<std::sync::Mutex<Slow>>);

impl CatalogHttpPort for SlowCatalog {
    fn send(
        &mut self,
        _: CatalogMethod,
        url: &str,
        _: Option<&BearerToken>,
        _: Option<Vec<u8>>,
        _: &str,
        timeout: Duration,
    ) -> Result<CatalogHttpResponse, CatalogError> {
        let mut state = self.0.lock().unwrap();
        state.take(timeout)?;
        if url.contains("/v1/config") {
            return Ok(CatalogHttpResponse {
                status: 200,
                body: br#"{"defaults":{}}"#.to_vec(),
            });
        }
        if !state.refused_once {
            state.refused_once = true;
            return Ok(CatalogHttpResponse {
                status: 401,
                body: Vec::new(),
            });
        }
        Ok(CatalogHttpResponse {
            status: 200,
            body: b"{}".to_vec(),
        })
    }
}

struct SlowAuth(std::sync::Arc<std::sync::Mutex<Slow>>);

impl CatalogAuth for SlowAuth {
    fn bearer(
        &mut self,
        _: &mut dyn CatalogExchange,
        timeout: Duration,
    ) -> Result<Option<BearerToken>, CatalogError> {
        self.0.lock().unwrap().take(timeout)?;
        Ok(Some(BearerToken::new("tok.en-1").unwrap()))
    }

    fn retries_unauthorized(&self) -> bool {
        true
    }
}

/// The configuration read, the token, the request and the request sent again after a 401 shared
/// the one timeout of the operation, each taking all of it: a catalog that answers slowly kept
/// the run for several times what it was given, past the lease the caller had.
#[test]
fn a_catalog_operation_ends_by_its_one_timeout_whatever_it_takes_to_authenticate_and_retry() {
    let state = std::sync::Arc::new(std::sync::Mutex::new(Slow {
        delay: Duration::from_millis(150),
        refused_once: false,
        reached: 0,
    }));
    let mut catalog = RestCatalog::new(
        "https://catalog.example.com/api",
        None,
        SlowCatalog(state.clone()),
        SlowAuth(state.clone()),
    )
    .unwrap();
    let timeout = Duration::from_millis(400);
    let started = Instant::now();
    let outcome = catalog.ensure_namespace("derived", timeout);
    let took = started.elapsed();
    assert!(
        state.lock().unwrap().reached >= 2,
        "the operation reached the catalog"
    );
    assert!(
        outcome.is_err(),
        "the operation needs more calls than the timeout allows: {outcome:?}"
    );
    assert!(
        took < timeout + Duration::from_millis(100),
        "the operation ran {took:?} against a timeout of {timeout:?}"
    );
}

#[test]
fn loopback_urls_are_plain_http_on_a_loopback_host_with_a_port_other_than_80() {
    for url in [
        "http://127.0.0.1:8181/v1/config",
        "http://localhost:8181/v1/config?warehouse=w",
        "http://[::1]:1/v1",
        "https://catalog.example.com/v1/config",
    ] {
        assert!(scheme_allowed(url), "{url}");
    }
    for url in [
        "http://127.0.0.1/v1/config",
        "http://127.0.0.1:80/v1/config",
        "http://127.0.0.1:0/v1/config",
        "http://127.0.0.2:8181/v1/config",
        "http://127.0.0.1.example.com:8181/v1/config",
        "http://catalog.example.com:8181/v1/config",
        "ftp://127.0.0.1:8181/v1/config",
        "127.0.0.1:8181/v1/config",
    ] {
        assert!(!scheme_allowed(url), "{url}");
    }
    assert_eq!(validate_endpoint("http://127.0.0.1:8181/a", true), Ok(()));
    assert!(validate_endpoint("http://127.0.0.1:8181/a", false).is_err());
    assert!(validate_endpoint("http://127.0.0.1:8181/a?x=1", true).is_err());
}

#[derive(Debug)]
struct FixedSigner(Vec<(String, String)>);

impl RequestSigner for FixedSigner {
    fn sign(
        &mut self,
        _method: CatalogMethod,
        _url: &str,
        body: &[u8],
    ) -> Result<Vec<(String, String)>, CatalogError> {
        let mut headers = self.0.clone();
        headers.push(("x-body-length".to_owned(), body.len().to_string()));
        Ok(headers)
    }
}

#[test]
fn a_signer_adds_sensitive_headers_computed_from_the_final_body() {
    let mut http = ReqwestCatalogHttp::default().with_signer(FixedSigner(vec![(
        "authorization".to_owned(),
        "signature-canary".to_owned(),
    )]));
    let headers = http
        .signature_headers(
            CatalogMethod::Post,
            "https://catalog.example.com/v1/x",
            Some(b"{}"),
        )
        .unwrap();
    assert_eq!(headers.len(), 2);
    assert!(headers.iter().all(|(_, value)| value.is_sensitive()));
    assert_eq!(headers[0].0, AUTHORIZATION);
    assert_eq!(headers[1].1.to_str().unwrap(), "2", "the body length");
    // A request without a body is signed as an empty body.
    let empty = http
        .signature_headers(CatalogMethod::Get, "https://catalog.example.com/v1/x", None)
        .unwrap();
    assert_eq!(empty[1].1.to_str().unwrap(), "0");
    // The port prints no signature.
    assert!(!format!("{http:?}").contains("signature-canary"));
}

#[test]
fn a_port_without_a_signer_adds_no_signature_header() {
    let mut http = ReqwestCatalogHttp::default();
    assert!(
        http.signature_headers(CatalogMethod::Get, "https://catalog.example.com/v1/x", None)
            .unwrap()
            .is_empty()
    );
}

#[test]
fn a_signer_header_that_is_not_a_header_is_a_credentials_failure() {
    for (name, value) in [("bad name", "v"), ("x-ok", "a\nb")] {
        let mut http = ReqwestCatalogHttp::default()
            .with_signer(FixedSigner(vec![(name.to_owned(), value.to_owned())]));
        assert_eq!(
            http.signature_headers(CatalogMethod::Get, "https://catalog.example.com/v1/x", None),
            Err(CatalogError::Credentials)
        );
    }
}

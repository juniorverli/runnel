//! Shared setup of the `floci-gcp` emulator tests: switching them on, finding the emulator, a
//! bucket per test that is emptied and removed afterwards, and plain REST calls for the checks
//! that must not go through the client under test. See `emulator_gcs.rs` for how to run them.
#![allow(dead_code)]
use runnel_gcs_client::GoogleStorageClient;
use std::{sync::atomic::AtomicU64, time::Duration};

const ENABLE_ENV: &str = "RUNNEL_TEST_FLOCI_GCP";
const ENDPOINT_ENV: &str = "RUNNEL_FLOCI_GCP_ENDPOINT";
const DEFAULT_ENDPOINT: &str = "http://127.0.0.1:4588";

/// The emulator a test runs against: its endpoint and a plain HTTP client for the setup, the
/// cleanup and the cross-checks that must not go through the client under test.
pub struct Emulator {
    pub endpoint: String,
    pub http: reqwest::blocking::Client,
}

impl Emulator {
    /// `None`, after printing the reason, when the emulator is not switched on or does not answer.
    pub fn locate(test: &str) -> Option<Self> {
        if std::env::var_os(ENABLE_ENV).is_none() {
            eprintln!("{test}: skipped, {ENABLE_ENV} is not set");
            return None;
        }
        let configured =
            std::env::var(ENDPOINT_ENV).unwrap_or_else(|_| DEFAULT_ENDPOINT.to_owned());
        let Some(endpoint) = runnel_gcp_auth::loopback_endpoint(&configured) else {
            eprintln!("{test}: skipped, {configured:?} is not an accepted loopback endpoint");
            return None;
        };
        let http = reqwest::blocking::Client::builder()
            .timeout(Duration::from_secs(30))
            .build()
            .expect("an HTTP client builds");
        match http
            .get(format!("{endpoint}/_floci/health"))
            .timeout(Duration::from_secs(3))
            .send()
        {
            Ok(response) if response.status().is_success() => Some(Self { endpoint, http }),
            Ok(response) => {
                eprintln!(
                    "{test}: skipped, {endpoint}/_floci/health answered {}",
                    response.status()
                );
                None
            }
            Err(_) => {
                eprintln!("{test}: skipped, {endpoint}/_floci/health does not answer");
                None
            }
        }
    }

    pub fn client(&self) -> GoogleStorageClient {
        GoogleStorageClient::loopback(&self.endpoint).expect("the loopback client builds")
    }

    pub fn url(&self, segments: &[&str]) -> url::Url {
        let mut url = url::Url::parse(&self.endpoint).expect("the endpoint parses");
        url.path_segments_mut()
            .expect("the endpoint can be a base")
            .extend(segments);
        url
    }

    /// Every object name of `bucket` with this prefix, read page by page over the REST API.
    pub fn names(&self, bucket: &str, prefix: &str) -> Vec<String> {
        let mut names = Vec::new();
        let mut token: Option<String> = None;
        loop {
            let mut url = self.url(&["storage", "v1", "b", bucket, "o"]);
            url.query_pairs_mut()
                .append_pair("prefix", prefix)
                .append_pair("maxResults", "1000");
            if let Some(token) = &token {
                url.query_pairs_mut().append_pair("pageToken", token);
            }
            let page: serde_json::Value = self
                .http
                .get(url)
                .send()
                .and_then(reqwest::blocking::Response::json)
                .expect("a REST listing answers");
            for item in page["items"].as_array().into_iter().flatten() {
                names.push(item["name"].as_str().expect("a name").to_owned());
            }
            match page["nextPageToken"].as_str() {
                Some(next) => token = Some(next.to_owned()),
                None => return names,
            }
        }
    }
}

/// A bucket that exists for one test and is emptied and removed when the test ends, passed or not.
pub struct Bucket<'a> {
    emulator: &'a Emulator,
    pub name: String,
}

static BUCKETS: AtomicU64 = AtomicU64::new(0);

impl<'a> Bucket<'a> {
    pub fn create(emulator: &'a Emulator, label: &str) -> Self {
        let serial = BUCKETS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let stamp = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |elapsed| elapsed.as_millis());
        let name = format!("runnel-emu-{label}-{stamp}-{}-{serial}", std::process::id());
        let mut url = emulator.url(&["storage", "v1", "b"]);
        url.query_pairs_mut().append_pair("project", "runnel-test");
        let response = emulator
            .http
            .post(url)
            .json(&serde_json::json!({ "name": name }))
            .send()
            .expect("the bucket request is sent");
        assert!(
            response.status().is_success(),
            "creating bucket {name} answered {}",
            response.status()
        );
        Self { emulator, name }
    }
}

impl Drop for Bucket<'_> {
    fn drop(&mut self) {
        let emulator = self.emulator;
        for name in emulator.names(&self.name, "") {
            let _ = emulator
                .http
                .delete(emulator.url(&["storage", "v1", "b", &self.name, "o", &name]))
                .send();
        }
        let _ = emulator
            .http
            .delete(emulator.url(&["storage", "v1", "b", &self.name]))
            .send();
    }
}

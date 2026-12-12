//! Explicit short-lived gcloud identity for the opt-in synthetic maintenance probe.
//! Tokens stay in memory and all error/debug paths are redacted.
use google_cloud_auth::credentials::{
    CacheableResource, Credentials, CredentialsProvider, EntityTag,
};
use google_cloud_storage::client::{Storage, StorageControl};
use http::{Extensions, HeaderMap, HeaderValue};
use runnel_gcs_client::GoogleStorageClient;
use serde_json::Value;
use std::{
    io::Read,
    process::{Command, Stdio},
    time::{Duration, Instant},
};

pub struct Scope {
    pub project: String,
    pub project_number: String,
    pub bucket: String,
    pub location: String,
    pub account: String,
    pub connection: String,
    pub prefix: String,
}
impl Scope {
    pub fn from_env() -> Self {
        assert_eq!(
            std::env::var("RUNNEL_MAINTENANCE_NATIVE").ok().as_deref(),
            Some("1"),
            "explicit native opt-in required"
        );
        let required = |key| std::env::var(key).expect("explicit maintenance scope missing");
        let scope = Self {
            project: required("RUNNEL_MAINTENANCE_PROJECT"),
            project_number: required("RUNNEL_MAINTENANCE_PROJECT_NUMBER"),
            bucket: required("RUNNEL_MAINTENANCE_BUCKET"),
            location: required("RUNNEL_MAINTENANCE_LOCATION"),
            account: required("RUNNEL_MAINTENANCE_ACCOUNT"),
            connection: required("RUNNEL_MAINTENANCE_RUN_ID"),
            prefix: "runnel-maintenance-qualification".into(),
        };
        assert!(
            scope.connection.starts_with("maintenance-qualification-")
                && scope.connection.len() <= 100
        );
        assert!(
            scope
                .connection
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || c == b'-')
        );
        assert!(
            !scope.project.is_empty() && scope.project_number.bytes().all(|c| c.is_ascii_digit())
        );
        assert!(!scope.project_number.is_empty() && scope.account.contains('@'));
        assert!(runnel_gcs::valid_gcs_bucket_name(&scope.bucket));
        scope
    }
}
struct TokenHeaders {
    headers: HeaderMap,
    until: Instant,
}
impl std::fmt::Debug for TokenHeaders {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("TokenHeaders([redacted])")
    }
}
impl CredentialsProvider for TokenHeaders {
    async fn headers(
        &self,
        _: Extensions,
    ) -> Result<CacheableResource<HeaderMap>, google_cloud_auth::errors::CredentialsError> {
        if Instant::now() >= self.until {
            return Err(google_cloud_auth::errors::CredentialsError::from_msg(
                false,
                "qualification credential expired",
            ));
        }
        Ok(CacheableResource::New {
            entity_tag: EntityTag::new(),
            data: self.headers.clone(),
        })
    }
    async fn universe_domain(&self) -> Option<String> {
        Some("googleapis.com".into())
    }
}
fn access_token(scope: &Scope) -> String {
    let mut child = Command::new("gcloud")
        .args([
            "auth",
            "print-access-token",
            "--account",
            &scope.account,
            "--project",
            &scope.project,
            "--quiet",
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("gcloud unavailable");
    let start = Instant::now();
    let status = loop {
        if let Some(status) = child.try_wait().expect("gcloud process unavailable") {
            break status;
        }
        if start.elapsed() > Duration::from_secs(45) {
            let _ = child.kill();
            let _ = child.wait();
            panic!("credential acquisition timed out");
        }
        std::thread::sleep(Duration::from_millis(20));
    };
    assert!(status.success(), "explicit gcloud identity unavailable");
    let mut bytes = Vec::new();
    child
        .stdout
        .take()
        .unwrap()
        .take(16_384)
        .read_to_end(&mut bytes)
        .expect("credential unavailable");
    assert!(
        !bytes.is_empty() && bytes.len() < 16_384,
        "credential length refused"
    );
    String::from_utf8(bytes)
        .unwrap_or_else(|_| panic!("credential encoding refused"))
        .trim()
        .to_owned()
}
pub fn adapter(scope: &Scope) -> GoogleStorageClient {
    let token = access_token(scope);
    let http = reqwest::blocking::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(20))
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .expect("identity client unavailable");
    let response = http
        .get("https://openidconnect.googleapis.com/v1/userinfo")
        .bearer_auth(&token)
        .send()
        .unwrap_or_else(|_| panic!("identity verification unavailable"));
    assert!(
        response.status().is_success(),
        "identity verification refused"
    );
    let mut bytes = Vec::new();
    response
        .take(16_384)
        .read_to_end(&mut bytes)
        .expect("identity response unavailable");
    assert!(bytes.len() < 16_384);
    let identity: Value = serde_json::from_slice(&bytes).expect("identity response invalid");
    assert!(
        identity["email"].as_str() == Some(&scope.account) && identity["email_verified"] == true,
        "token identity mismatch"
    );
    let mut authorization =
        HeaderValue::from_str(&format!("Bearer {token}")).expect("credential header invalid");
    authorization.set_sensitive(true);
    let mut headers = HeaderMap::new();
    headers.insert(http::header::AUTHORIZATION, authorization);
    let credentials = Credentials::from(TokenHeaders {
        headers,
        until: Instant::now() + Duration::from_secs(780),
    });
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let (storage, control) = runtime.block_on(async {
        tokio::time::timeout(Duration::from_secs(30), async {
            let control = StorageControl::builder()
                .with_credentials(credentials.clone())
                .build()
                .await
                .map_err(|_| ())?;
            let bucket = control
                .get_bucket()
                .set_name(format!("projects/_/buckets/{}", scope.bucket))
                .send()
                .await
                .map_err(|_| ())?;
            assert_eq!(bucket.bucket_id, scope.bucket);
            assert_eq!(bucket.project, format!("projects/{}", scope.project_number));
            assert!(bucket.location.eq_ignore_ascii_case(&scope.location));
            assert!(
                !bucket.default_event_based_hold
                    && bucket.retention_policy.is_none()
                    && !bucket.object_retention.as_ref().is_some_and(|v| v.enabled),
                "retention prevents disposable cleanup"
            );
            assert!(
                !bucket.versioning.as_ref().is_some_and(|v| v.enabled),
                "versioned bucket refused"
            );
            assert_eq!(
                bucket
                    .soft_delete_policy
                    .as_ref()
                    .and_then(|v| v.retention_duration.as_ref())
                    .map(|d| (d.seconds(), d.nanos())),
                Some((0, 0)),
                "soft delete must explicitly be disabled"
            );
            let storage = Storage::builder()
                .with_credentials(credentials)
                .build()
                .await
                .map_err(|_| ())?;
            Ok::<_, ()>((storage, control))
        })
        .await
        .expect("bucket preflight timed out")
        .expect("bucket preflight unavailable")
    });
    GoogleStorageClient::from_bound_clients(runtime, storage, control)
}

//! Bounded native GCS CAS and exact-version-loss probes. Ignored by default. Never use
//! ambient identity or infer that this isolated storage probe certifies GCS.
use google_cloud_auth::credentials::service_account;
use google_cloud_storage::client::{Storage, StorageControl};
use runnel_core::commit::{CasResult, CommitError, ObjectRef};
use runnel_gcs_client::{GoogleStorageClient, StorageClient};
use sha2::{Digest, Sha256};
use std::{
    env,
    io::Read,
    sync::Arc,
    time::{Duration, Instant},
};

const BODY: &[u8] = b"runnel-conformance-cas-v1\n";

pub(crate) struct Approved {
    pub(crate) bucket: String,
    project_number: String,
    location: String,
    pub(crate) run_id: String,
    pub(crate) seconds: u64,
    // No SDK credentials or refresh task exist during preflight.
    credential_json: Arc<serde_json::Value>,
    #[allow(dead_code)] // Used by the separately compiled publication probe.
    pub(crate) max_bytes: usize,
}

fn required(name: &str) -> Result<String, &'static str> {
    env::var(name)
        .ok()
        .filter(|value| !value.trim().is_empty())
        .ok_or("missing required input")
}
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Scenario {
    StaleCas,
    ExactVersionLoss,
    #[allow(dead_code)] // Used by the separately compiled publication probe.
    FailedVerification,
}

fn read_validated_credentials(
    path: &str,
    project: &str,
    identity: &str,
) -> Result<Arc<serde_json::Value>, &'static str> {
    let mut credentials = Vec::new();
    std::fs::File::open(path)
        .map_err(|_| "credential file unavailable")?
        .take(65_537)
        .read_to_end(&mut credentials)
        .map_err(|_| "credential file unavailable")?;
    if credentials.len() > 64 * 1024 {
        return Err("credential file too large");
    }
    let value: serde_json::Value =
        serde_json::from_slice(&credentials).map_err(|_| "invalid credential file")?;
    if value["type"] != "service_account"
        || value["project_id"] != project
        || value["client_email"] != identity
        || value["token_uri"] != "https://oauth2.googleapis.com/token"
        || value
            .get("universe_domain")
            .is_some_and(|v| v != "googleapis.com")
    {
        return Err("credential type, project, principal or endpoint mismatch");
    }
    Ok(Arc::new(value))
}

pub(crate) fn preflight(scenario: Scenario) -> Result<Approved, &'static str> {
    let invoke = match scenario {
        Scenario::StaleCas => "gcs-stale-cas-v1",
        Scenario::ExactVersionLoss => "gcs-exact-version-loss-v1",
        Scenario::FailedVerification => "gcs-failed-verification-v1",
    };
    if required("RUNNEL_CONFORMANCE_INVOKE")? != invoke
        || required("RUNNEL_CONFORMANCE_EFFECTS")? != "disposable-writes-and-owned-cleanup"
        || required("RUNNEL_CONFORMANCE_BUDGET_ENFORCED")? != "operator-controlled"
    {
        return Err("explicit invocation, effects and budget control required");
    }
    for name in [
        "STORAGE_EMULATOR_HOST",
        "GOOGLE_CLOUD_UNIVERSE_DOMAIN",
        "GOOGLE_CLOUD_QUOTA_PROJECT",
        "HTTPS_PROXY",
        "HTTP_PROXY",
        "ALL_PROXY",
        "https_proxy",
        "http_proxy",
        "all_proxy",
        "SSL_CERT_FILE",
        "SSL_CERT_DIR",
        "GRPC_DEFAULT_SSL_ROOTS_FILE_PATH",
    ] {
        if env::var_os(name).is_some() {
            return Err("provider endpoint or trust override forbidden");
        }
    }
    let project = required("RUNNEL_CONFORMANCE_SCOPE")?;
    let identity = required("RUNNEL_CONFORMANCE_IDENTITY")?;
    let path = required("RUNNEL_CONFORMANCE_CREDENTIAL_FILE")?;
    let adc = required("GOOGLE_APPLICATION_CREDENTIALS")?;
    if std::fs::canonicalize(&path).ok() != std::fs::canonicalize(&adc).ok() {
        return Err("explicit credential file mismatch");
    }
    // Capture once; each retained runtime will build from this exact immutable JSON.
    let credential_json = read_validated_credentials(&path, &project, &identity)?;
    let bucket = required("RUNNEL_CONFORMANCE_BUCKET")?;
    if !bucket.starts_with("runnel-conformance-")
        || bucket.len() > 63
        || !bucket
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
    {
        return Err("invalid disposable bucket name");
    }
    let project_number = required("RUNNEL_CONFORMANCE_PROJECT_NUMBER")?;
    if !project_number.bytes().all(|b| b.is_ascii_digit()) {
        return Err("invalid project number");
    }
    let location = required("RUNNEL_CONFORMANCE_REGION")?;
    if !location
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || b == b'-')
    {
        return Err("invalid location");
    }
    let run_id = required("RUNNEL_CONFORMANCE_RUN_ID")?;
    if !(16..=32).contains(&run_id.len())
        || !run_id
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return Err("invalid run id");
    }
    let seconds = required("RUNNEL_CONFORMANCE_MAX_SECONDS")?
        .parse::<u64>()
        .map_err(|_| "invalid runtime bound")?;
    let bytes = required("RUNNEL_CONFORMANCE_MAX_BYTES")?
        .parse::<u64>()
        .map_err(|_| "invalid byte bound")?;
    let rows = required("RUNNEL_CONFORMANCE_MAX_ROWS")?
        .parse::<u64>()
        .map_err(|_| "invalid row bound")?;
    let cost = required("RUNNEL_CONFORMANCE_MAX_COST")?;
    let (amount, currency) = cost.split_once(' ').ok_or("invalid cost bound")?;
    let amount = amount.parse::<f64>().map_err(|_| "invalid cost bound")?;
    if !amount.is_finite()
        || amount <= 0.0
        || currency.len() != 3
        || !currency.bytes().all(|b| b.is_ascii_uppercase())
    {
        return Err("invalid cost bound");
    }
    let retention = required("RUNNEL_CONFORMANCE_RETENTION")?
        .parse::<u64>()
        .map_err(|_| "invalid retention bound")?;
    if !(1..=31_536_000).contains(&retention) {
        return Err("invalid retention bound");
    }
    if !(20..=300).contains(&seconds) || bytes < (5 * BODY.len()) as u64 || rows < 1 {
        return Err("bounds too low or runtime too high");
    }
    if scenario == Scenario::FailedVerification && (bytes < 512 * 1024 * 1024 || rows < 2) {
        return Err("publication bounds too low");
    }
    let max_bytes = usize::try_from(bytes).map_err(|_| "invalid byte bound")?;
    Ok(Approved {
        bucket,
        project_number,
        location,
        run_id,
        seconds,
        credential_json,
        max_bytes,
    })
}

pub(crate) fn empty_object_page(objects: usize, prefixes: usize, next_token: &str) -> bool {
    objects == 0 && prefixes == 0 && next_token.is_empty()
}

#[test]
fn freshness_requires_one_empty_page_without_continuation() {
    assert!(empty_object_page(0, 0, ""));
    assert!(!empty_object_page(1, 0, ""));
    assert!(!empty_object_page(0, 1, ""));
    assert!(!empty_object_page(0, 0, "next"));
}

// This ignored child only runs local preflight; it never constructs a provider client.
#[test]
#[ignore = "invoked only by the isolated quota override host test"]
fn quota_override_refusal_child() {
    assert_eq!(
        preflight(Scenario::StaleCas).err(),
        Some("provider endpoint or trust override forbidden")
    );
}

#[test]
fn quota_override_refuses_before_credentials_or_provider_initialization() {
    let executable = std::env::current_exe().unwrap();
    let mut child = std::process::Command::new(executable);
    child
        .args(["--ignored", "quota_override_refusal_child"])
        .env_clear()
        .env("RUNNEL_CONFORMANCE_INVOKE", "gcs-stale-cas-v1")
        .env(
            "RUNNEL_CONFORMANCE_EFFECTS",
            "disposable-writes-and-owned-cleanup",
        )
        .env("RUNNEL_CONFORMANCE_BUDGET_ENFORCED", "operator-controlled")
        .env("GOOGLE_CLOUD_QUOTA_PROJECT", "synthetic-unapproved-project");
    if let Some(value) = std::env::var_os("DYLD_LIBRARY_PATH") {
        child.env("DYLD_LIBRARY_PATH", value);
    }
    if let Some(value) = std::env::var_os("LD_LIBRARY_PATH") {
        child.env("LD_LIBRARY_PATH", value);
    }
    let result = child.output().expect("isolated quota preflight test");
    assert!(result.status.success(), "isolated quota refusal failed");
    assert!(
        String::from_utf8_lossy(&result.stdout)
            .contains("test result: ok. 1 passed; 0 failed; 0 ignored;")
    );
}

fn soft_delete_explicitly_disabled(duration: Option<(i64, i32)>) -> bool {
    duration == Some((0, 0))
}

#[test]
fn soft_delete_preflight_requires_explicit_zero_duration() {
    assert!(!soft_delete_explicitly_disabled(None));
    assert!(!soft_delete_explicitly_disabled(Some((1, 0))));
    assert!(!soft_delete_explicitly_disabled(Some((0, 1))));
    assert!(soft_delete_explicitly_disabled(Some((0, 0))));
}

pub(crate) fn remaining(start: Instant, limit: Duration) -> Result<Duration, &'static str> {
    limit
        .checked_sub(start.elapsed())
        .filter(|duration| !duration.is_zero())
        .ok_or("deadline exhausted")
}

// Only an explicit 404 from the exact-generation metadata lookup confirms loss.
fn confirmed_missing(status: Option<u16>) -> bool {
    status == Some(404)
}

#[test]
fn exact_version_loss_requires_confirmed_absence() {
    assert!(confirmed_missing(Some(404)));
    for status in [None, Some(403), Some(500), Some(200)] {
        assert!(!confirmed_missing(status));
    }
}

pub(crate) fn checked_bucket(
    approved: &Approved,
    started: Instant,
    work_limit: Duration,
) -> (tokio::runtime::Runtime, StorageControl) {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime unavailable");
    let (control, bucket) = runtime
        .block_on(async {
            tokio::time::timeout(remaining(started, work_limit).map_err(|_| ())?, async {
                let credentials = build_from_captured(&approved.credential_json, |json| {
                    service_account::Builder::new(json.clone()).build()
                })
                .map_err(|_| ())?;
                let control = StorageControl::builder()
                    .with_credentials(credentials)
                    .build()
                    .await
                    .map_err(|_| ())?;
                let bucket = control
                    .get_bucket()
                    .set_name(format!("projects/_/buckets/{}", approved.bucket))
                    .send()
                    .await
                    .map_err(|_| ())?;
                Ok::<_, ()>((control, bucket))
            })
            .await
            .map_err(|_| ())?
        })
        .expect("bucket metadata unavailable");
    assert_eq!(
        bucket.bucket_id, approved.bucket,
        "bucket identity mismatch"
    );
    assert_eq!(
        bucket.project,
        format!("projects/{}", approved.project_number),
        "bucket project mismatch"
    );
    assert!(
        bucket.location.eq_ignore_ascii_case(&approved.location),
        "bucket location mismatch"
    );
    assert_eq!(
        bucket.labels.get("runnel-conformance").map(String::as_str),
        Some("disposable"),
        "disposable label missing"
    );
    assert!(
        !bucket.default_event_based_hold
            && bucket.retention_policy.is_none()
            && !bucket.object_retention.as_ref().is_some_and(|p| p.enabled),
        "bucket retention or holds forbid cleanup"
    );
    assert!(
        soft_delete_explicitly_disabled(
            bucket
                .soft_delete_policy
                .as_ref()
                .and_then(|p| p.retention_duration.as_ref())
                .map(|d| (d.seconds(), d.nanos()))
        ),
        "soft delete retains artifacts; probe refused"
    );
    (runtime, control)
}

// All credential builders consume the captured value; no path is consulted again.
fn build_from_captured<T>(
    captured: &Arc<serde_json::Value>,
    build: impl FnOnce(&serde_json::Value) -> T,
) -> T {
    build(captured.as_ref())
}

// Within the adapter runtime both SDK clients share one SDK credential object.
// The metadata runtime builds its own object from the same captured JSON.
fn bind_both<C: Clone, S, T>(
    credential: C,
    storage: impl FnOnce(C) -> S,
    control: impl FnOnce(C) -> T,
) -> (S, T) {
    (storage(credential.clone()), control(credential))
}

#[test]
fn captured_credentials_survive_source_replacement_and_removal_without_client_io() {
    use std::{fs::OpenOptions, io::Write, sync::Arc};
    let name = format!(
        "runnel-identity-fixture-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    );
    let path = std::env::temp_dir().join(name);
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&path)
        .unwrap();
    let original = serde_json::json!({
        "type": "service_account", "project_id": "fixture-project", "client_email": "first@example.invalid",
        "private_key_id": "synthetic-key-id", "private_key": "synthetic-not-a-private-key",
        "token_uri": "https://oauth2.googleapis.com/token", "universe_domain": "googleapis.com"
    });
    file.write_all(serde_json::to_string(&original).unwrap().as_bytes())
        .unwrap();
    drop(file);
    let path_str = path.to_str().unwrap();
    let captured =
        read_validated_credentials(path_str, "fixture-project", "first@example.invalid").unwrap();
    let replacement = serde_json::json!({
        "type": "service_account", "project_id": "fixture-project", "client_email": "second@example.invalid",
        "private_key_id": "other-synthetic-id", "private_key": "other-synthetic-value",
        "token_uri": "https://oauth2.googleapis.com/token"
    });
    std::fs::write(&path, serde_json::to_vec(&replacement).unwrap()).unwrap();
    assert!(
        read_validated_credentials(path_str, "fixture-project", "first@example.invalid").is_err()
    );
    std::fs::remove_file(&path).unwrap();
    assert!(
        read_validated_credentials(path_str, "fixture-project", "first@example.invalid").is_err()
    );
    // The injected seam used by each runtime sees the same immutable captured
    // JSON after replacement and removal. No SDK auth builder or task runs here.
    let metadata = build_from_captured(&captured, |value| value == &original);
    let (storage, control) = bind_both(
        captured.clone(),
        |value| build_from_captured(&value, |json| json == &original),
        |value| build_from_captured(&value, |json| json == &original),
    );
    assert!(metadata && storage && control);
    let (a, b) = bind_both(
        captured.clone(),
        |credential| credential,
        |credential| credential,
    );
    assert!(Arc::ptr_eq(&captured, &a) && Arc::ptr_eq(&a, &b));
}

pub(crate) fn bound_adapter(
    approved: &Approved,
    started: Instant,
    work_limit: Duration,
) -> Result<GoogleStorageClient, &'static str> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|_| "runtime unavailable")?;
    let (storage, control) = runtime
        .block_on(async {
            tokio::time::timeout(remaining(started, work_limit).map_err(|_| ())?, async {
                // This runtime owns the SDK refresh task for both adapter clients.
                let credentials = build_from_captured(&approved.credential_json, |json| {
                    service_account::Builder::new(json.clone()).build()
                })
                .map_err(|_| ())?;
                let (storage_builder, control_builder) = bind_both(
                    credentials,
                    |credential| Storage::builder().with_credentials(credential),
                    |credential| StorageControl::builder().with_credentials(credential),
                );
                let storage = storage_builder.build().await.map_err(|_| ())?;
                let control = control_builder.build().await.map_err(|_| ())?;
                Ok::<_, ()>((storage, control))
            })
            .await
            .map_err(|_| ())?
        })
        .map_err(|_| "bound SDK clients unavailable")?;
    Ok(GoogleStorageClient::from_bound_clients(
        runtime, storage, control,
    ))
}

#[test]
#[ignore = "native cloud effects require explicit disposable authorization"]
fn native_gcs_create_only_and_stale_cas() {
    run_native_probe(Scenario::StaleCas);
}

#[test]
#[ignore = "native cloud effects require explicit disposable authorization"]
fn native_gcs_exact_version_loss() {
    run_native_probe(Scenario::ExactVersionLoss);
}

fn native_gcs_identity_gate() -> Result<(), &'static str> {
    Err("native GCS probes disabled pending credential identity binding")
}

#[test]
fn native_gcs_identity_gate_refuses_without_initialization() {
    assert!(native_gcs_identity_gate().is_err());
}

fn run_native_probe(scenario: Scenario) {
    native_gcs_identity_gate().expect("native GCS preflight refused");
    let approved = preflight(scenario).expect("native GCS preflight refused");
    let started = Instant::now();
    let limit = Duration::from_secs(approved.seconds);
    // Leave a separate tail for the exact-generation cleanup attempts.
    let work_limit = limit - Duration::from_secs(5);
    let (runtime, control) = checked_bucket(&approved, started, work_limit);
    let suffix = match scenario {
        Scenario::StaleCas => "stale-cas-v1",
        Scenario::ExactVersionLoss => "exact-version-loss-v1",
        Scenario::FailedVerification => unreachable!("separate publication driver"),
    };
    let key = format!("runnel-conformance/{}/{suffix}", approved.run_id);
    // Refuse any existing live or noncurrent version under the exact run prefix.
    let empty = runtime
        .block_on(async {
            tokio::time::timeout(remaining(started, work_limit).map_err(|_| ())?, async {
                let page = control
                    .list_objects()
                    .set_parent(format!("projects/_/buckets/{}", approved.bucket))
                    .set_prefix(&key)
                    .set_versions(true)
                    .set_page_size(1)
                    .send()
                    .await
                    .map_err(|_| ())?;
                Ok::<bool, ()>(empty_object_page(
                    page.objects.len(),
                    page.prefixes.len(),
                    &page.next_page_token,
                ))
            })
            .await
            .map_err(|_| ())?
        })
        .expect("namespace listing unavailable");
    assert!(empty, "probe namespace is not fresh");
    let mut client =
        bound_adapter(&approved, started, work_limit).expect("bound SDK clients unavailable");
    let call = || remaining(started, work_limit);
    let first = match client.compare_exchange_control(
        &approved.bucket,
        &key,
        None,
        BODY.to_vec(),
        call().expect("deadline"),
    ) {
        Ok(CasResult::Written { generation }) if generation > 0 => generation,
        // A lost create reply may leave an artifact. Never delete an unconfirmed generation.
        _ => panic!("create refused or outcome unknown; inspect exact authorized probe key"),
    };
    let mut owned = vec![first];
    let outcome = (|| -> Result<u64, &'static str> {
        if scenario == Scenario::ExactVersionLoss {
            let expected = ObjectRef {
                path: key.clone(),
                generation: first,
                sha256: hex::encode(Sha256::digest(BODY)),
                bytes: BODY.len() as u64,
                records: 1,
            };
            if !matches!(client.read_output_control(&approved.bucket, &expected, BODY.len(), call()?), Ok(bytes) if bytes == BODY)
                || client
                    .verify_output_control(&approved.bucket, &expected, call()?)
                    .is_err()
            {
                return Err("owned exact version did not verify before deletion");
            }
            runtime
                .block_on(async {
                    let generation = i64::try_from(first).map_err(|_| ())?;
                    tokio::time::timeout(
                        remaining(started, work_limit).map_err(|_| ())?,
                        control
                            .delete_object()
                            .set_bucket(format!("projects/_/buckets/{}", approved.bucket))
                            .set_object(&key)
                            .set_generation(generation)
                            .send(),
                    )
                    .await
                    .map_err(|_| ())?
                    .map_err(|_| ())
                })
                .map_err(|_| "owned deletion failed or outcome unknown")?;
            let missing = runtime
                .block_on(async {
                    let generation = i64::try_from(first).map_err(|_| ())?;
                    let response = tokio::time::timeout(
                        remaining(started, work_limit).map_err(|_| ())?,
                        control
                            .get_object()
                            .set_bucket(format!("projects/_/buckets/{}", approved.bucket))
                            .set_object(&key)
                            .set_generation(generation)
                            .send(),
                    )
                    .await
                    .map_err(|_| ())?;
                    Ok::<_, ()>(match response {
                        Ok(_) => false,
                        Err(error) => confirmed_missing(error.http_status_code()),
                    })
                })
                .map_err(|_| "exact-version absence lookup failed or timed out")?;
            if !missing {
                return Err("exact-version absence not confirmed");
            }
            if !matches!(
                client.verify_output_control(&approved.bucket, &expected, call()?),
                Err(CommitError::InvalidPreparedOutput)
            ) {
                return Err("missing exact version did not fail verification as invalid");
            }
            return Ok(first);
        }
        // Both writes are conditional on an observed owned state. Never guess a generation.
        let second = match client.compare_exchange_control(
            &approved.bucket,
            &key,
            Some(first),
            BODY.to_vec(),
            call()?,
        ) {
            Ok(CasResult::Written { generation }) if generation > 0 => {
                if !owned.contains(&generation) {
                    owned.push(generation);
                }
                if generation == first {
                    return Err("replacement generation was not distinct");
                }
                generation
            }
            _ => return Err("replacement refused or outcome unknown; inspect probe key"),
        };
        for expected in [None, Some(first)] {
            match client.compare_exchange_control(
                &approved.bucket,
                &key,
                expected,
                BODY.to_vec(),
                call()?,
            ) {
                Ok(CasResult::Conflict) => {}
                Ok(CasResult::Written { generation }) => {
                    if generation > 0 && !owned.contains(&generation) {
                        owned.push(generation);
                    }
                    return Err("create-only or stale CAS unexpectedly wrote");
                }
                Err(_) => return Err("CAS outcome unknown; inspect probe key"),
            }
        }
        // Read current metadata and independently fetch exactly the owned version.
        // Never read a concurrent writer's unknown body into memory.
        let metadata = runtime
            .block_on(async {
                tokio::time::timeout(
                    remaining(started, work_limit).map_err(|_| ())?,
                    control
                        .get_object()
                        .set_bucket(format!("projects/_/buckets/{}", approved.bucket))
                        .set_object(&key)
                        .send(),
                )
                .await
                .map_err(|_| ())?
                .map_err(|_| ())
            })
            .map_err(|_| "current metadata unavailable")?;
        if u64::try_from(metadata.generation).ok() != Some(second) {
            return Err("current generation changed after conflicts");
        }
        let expected = ObjectRef {
            path: key.clone(),
            generation: second,
            sha256: hex::encode(Sha256::digest(BODY)),
            bytes: BODY.len() as u64,
            records: 1,
        };
        if !matches!(client.read_output_control(&approved.bucket, &expected, BODY.len(), call()?), Ok(bytes) if bytes == BODY)
        {
            return Err("exact version failed independent read");
        }
        Ok(second)
    })();
    // Delete exactly the generations confirmed as ours, including a noncurrent first
    // generation. In a non-versioned bucket the first version may already be absent.
    let mut cleanup_ok = true;
    for generation in owned.iter().rev().copied() {
        let cleanup = runtime.block_on(async {
            let generation = i64::try_from(generation).map_err(|_| ())?;
            match tokio::time::timeout(
                remaining(started, limit).map_err(|_| ())?,
                control
                    .delete_object()
                    .set_bucket(format!("projects/_/buckets/{}", approved.bucket))
                    .set_object(&key)
                    .set_generation(generation)
                    .send(),
            )
            .await
            .map_err(|_| ())?
            {
                Ok(()) => Ok(()),
                Err(error) if error.http_status_code() == Some(404) => Ok(()),
                Err(_) => Err(()),
            }
        });
        cleanup_ok &= cleanup.is_ok();
    }
    assert!(
        cleanup_ok,
        "owned generation cleanup incomplete; inspect authorized probe key"
    );
    let second = outcome
        .expect("native CAS assertion failed or write outcome unknown after known-owned cleanup");
    match scenario {
        Scenario::StaleCas => println!(
            "native-gcs-stale-cas: passed; generations={first},{second}; cleanup=generation-qualified"
        ),
        Scenario::ExactVersionLoss => println!(
            "native-gcs-exact-version-loss: passed; generations={first}; cleanup=generation-qualified"
        ),
        Scenario::FailedVerification => unreachable!("separate publication driver"),
    }
}

//! Provider conformance plans and host-only fixture runner. Native calls are never enabled.
use crate::postman::exact_harness;
use regex::Regex;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
#[cfg(unix)]
use std::os::unix::{fs::OpenOptionsExt, process::CommandExt};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, OpenOptions},
    io::{Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    process::{Command, Stdio},
    sync::atomic::{AtomicU64, Ordering},
    thread,
    time::{Duration, Instant},
};

const REQUIRED: &[&str] = &[
    "RUNNEL_CONFORMANCE_SCOPE",
    "RUNNEL_CONFORMANCE_IDENTITY",
    "RUNNEL_CONFORMANCE_REGION",
    "RUNNEL_CONFORMANCE_RUN_ID",
    "RUNNEL_CONFORMANCE_MAX_SECONDS",
    "RUNNEL_CONFORMANCE_MAX_BYTES",
    "RUNNEL_CONFORMANCE_MAX_ROWS",
    "RUNNEL_CONFORMANCE_MAX_COST",
    "RUNNEL_CONFORMANCE_RETENTION",
    "RUNNEL_CONFORMANCE_EFFECTS",
];
const GCS_REQUIRED: &[&str] = &[
    "RUNNEL_CONFORMANCE_BUCKET",
    "RUNNEL_CONFORMANCE_PROJECT_NUMBER",
    "RUNNEL_CONFORMANCE_CREDENTIAL_FILE",
    "RUNNEL_CONFORMANCE_BUDGET_ENFORCED",
];
const BQ_REQUIRED: &[&str] = &["RUNNEL_CONFORMANCE_BUCKET", "RUNNEL_CONFORMANCE_DATASET"];
const GCS: &[&str] = &[
    "mode-matrix",
    "incremental-reload",
    "encoding-metadata",
    "stale-cas",
    "stale-cas-fence",
    "failed-verification",
    "lost-write-retry",
    "exact-version-loss",
    "namespace-isolation",
];
const BQ: &[&str] = &[
    "mode-matrix",
    "incremental-reload",
    "encoding-metadata",
    "stale-cas-fence",
    "failed-verification",
    "lost-job-retry",
    "namespace-isolation",
];
// name, package, integration target, exact test
const HOST: &[(&str, &str, &str, &str)] = &[
    (
        "object-matrix",
        "runnel-formats",
        "object_publication",
        "neutral_objects_publish_real_formats_and_persist_two_runs_without_duplicate_replay",
    ),
    (
        "object-faults",
        "runnel-formats",
        "object_publication",
        "neutral_objects_reconcile_lost_publication_and_preserve_state_on_fencing_or_cancellation",
    ),
    (
        "object-cas",
        "runnel-formats",
        "object_publication",
        "neutral_control_preconditions_reject_create_only_and_stale_generation_writes",
    ),
    (
        "gcs-matrix",
        "runnel-gcs",
        "provider_conformance",
        "gcs_adapter_shared_format_and_two_commit_contract_on_host_storage",
    ),
    (
        "gcs-faults",
        "runnel-gcs",
        "provider_conformance",
        "gcs_adapter_shared_fault_and_precondition_contract_on_host_storage",
    ),
];
type Result<T> = std::result::Result<T, String>;
fn refuse(message: &str) -> String {
    format!("provider conformance refused: {message}")
}
fn provider_info(provider: &str) -> Result<(&'static [&'static str], &'static [&'static str])> {
    match provider {
        "gcs" => Ok((GCS, GCS_REQUIRED)),
        "bigquery" => Ok((BQ, BQ_REQUIRED)),
        _ => Err(refuse("unknown provider")),
    }
}
fn unique_known(names: &[String], known: impl Fn(&str) -> bool) -> Result<()> {
    let mut seen = BTreeSet::new();
    if names.is_empty() || names.iter().any(|n| !known(n) || !seen.insert(n)) {
        return Err(refuse("select one or more distinct known scenarios"));
    }
    Ok(())
}
pub fn host_plan(names: &[String]) -> Result<Value> {
    unique_known(names, |n| HOST.iter().any(|v| v.0 == n))?;
    Ok(
        json!({"kind":"host-plan", "scenarios": names.iter().map(|n| json!({"name":n,"expected_tests":1,"status":"unrun"})).collect::<Vec<_>>(), "provider_requests":0}),
    )
}
fn matches(pattern: &str, value: &str) -> bool {
    Regex::new(pattern).expect("static regex").is_match(value)
}
pub fn native_plan(
    provider: &str,
    names: &[String],
    env: &BTreeMap<String, String>,
) -> Result<Value> {
    let (known, extra) = provider_info(provider)?;
    unique_known(names, |n| known.contains(&n))?;
    for key in REQUIRED.iter().chain(extra) {
        if env.get(*key).is_none_or(|s| s.trim().is_empty()) {
            return Err(refuse(&format!("missing {key}")));
        }
    }
    let get = |key: &str| env.get(key).map(String::as_str).unwrap_or("");
    if get("RUNNEL_CONFORMANCE_EFFECTS") != "disposable-writes-and-owned-cleanup" {
        return Err(refuse(
            "effects authorization must include disposable writes and owned cleanup",
        ));
    }
    if !matches(r"^[a-f0-9]{16,32}$", get("RUNNEL_CONFORMANCE_RUN_ID")) {
        return Err(refuse(
            "run ID must be 16-32 lowercase hexadecimal characters",
        ));
    }
    for key in [
        "RUNNEL_CONFORMANCE_MAX_SECONDS",
        "RUNNEL_CONFORMANCE_MAX_BYTES",
        "RUNNEL_CONFORMANCE_MAX_ROWS",
    ] {
        if !matches(r"^[1-9][0-9]{0,9}$", get(key)) {
            return Err(refuse(&format!("{key} must be a positive bounded integer")));
        }
    }
    let retention = get("RUNNEL_CONFORMANCE_RETENTION");
    if !matches(r"^[1-9][0-9]{0,7}$", retention)
        || retention.parse::<u64>().unwrap_or(u64::MAX) > 31_536_000
    {
        return Err(refuse("retention must be 1–31536000 seconds"));
    }
    if !matches(
        r"^(?:0|[1-9][0-9]{0,6})(?:\.[0-9]{1,2})? [A-Z]{3}$",
        get("RUNNEL_CONFORMANCE_MAX_COST"),
    ) {
        return Err(refuse(
            "max cost must be a nonnegative decimal and ISO currency",
        ));
    }
    Ok(
        json!({"kind":"native-plan", "provider":provider, "scenarios": names.iter().map(|n| json!({"name":n,"status":"unrun"})).collect::<Vec<_>>(), "provider_requests":0, "notice":"A plan is not a native result; scope and bounds remain declarations until verified."}),
    )
}

/// Validate explicitly supplied credential bytes and GCS scope declarations without I/O.
/// This does not authorize, select, or execute a native provider operation.
pub fn validate_gcs_inputs(env: &BTreeMap<String, String>, credential_bytes: &[u8]) -> Result<()> {
    native_plan("gcs", &["stale-cas".to_owned()], env)?;
    let get = |k: &str| env.get(k).map(String::as_str).unwrap_or("");
    if get("RUNNEL_CONFORMANCE_BUDGET_ENFORCED") != "operator-controlled"
        || !matches(
            r"^runnel-conformance-[a-z0-9-]{1,44}$",
            get("RUNNEL_CONFORMANCE_BUCKET"),
        )
        || !matches(r"^[0-9]{1,20}$", get("RUNNEL_CONFORMANCE_PROJECT_NUMBER"))
        || !matches(
            r"^[a-z][a-z0-9-]{4,28}[a-z0-9]$",
            get("RUNNEL_CONFORMANCE_SCOPE"),
        )
        || !matches(r"^[A-Za-z0-9-]+$", get("RUNNEL_CONFORMANCE_REGION"))
        || !get("RUNNEL_CONFORMANCE_MAX_SECONDS")
            .parse::<u64>()
            .is_ok_and(|n| (20..=300).contains(&n))
        || !get("RUNNEL_CONFORMANCE_MAX_BYTES")
            .parse::<u64>()
            .is_ok_and(|n| n >= 130)
        || !get("RUNNEL_CONFORMANCE_MAX_COST")
            .split(' ')
            .next()
            .and_then(|n| n.parse::<f64>().ok())
            .is_some_and(|n| n > 0.0)
    {
        return Err(refuse(
            "invalid GCS scope, identity bounds or operator-controlled budget",
        ));
    }
    if credential_bytes.len() > 65_536 {
        return Err(refuse("invalid credential bytes"));
    }
    let credential: Value =
        serde_json::from_slice(credential_bytes).map_err(|_| refuse("invalid credential bytes"))?;
    if credential["type"] != "service_account"
        || credential["project_id"] != get("RUNNEL_CONFORMANCE_SCOPE")
        || credential["client_email"] != get("RUNNEL_CONFORMANCE_IDENTITY")
        || credential["token_uri"] != "https://oauth2.googleapis.com/token"
        || credential
            .get("universe_domain")
            .is_some_and(|domain| domain.as_str() != Some("googleapis.com"))
    {
        return Err(refuse(
            "credential type, project, principal or token endpoint mismatch",
        ));
    }
    Ok(())
}

/// Return immutable selector metadata only; it cannot dispatch or execute anything.
pub fn native_descriptor(scenario: &str) -> Option<(&'static str, &'static str)> {
    match scenario {
        "stale-cas" => Some(("gcs-stale-cas-v1", "native_gcs_create_only_and_stale_cas")),
        "exact-version-loss" => {
            Some(("gcs-exact-version-loss-v1", "native_gcs_exact_version_loss"))
        }
        _ => None,
    }
}

/// Build isolated synthetic environment maps from explicitly supplied values; no process is started.
pub fn native_environments(
    ambient: &BTreeMap<String, String>,
    env: &BTreeMap<String, String>,
    credential_path: &str,
    scenario: &str,
) -> Result<(BTreeMap<String, String>, BTreeMap<String, String>)> {
    let (invocation, _) = native_descriptor(scenario)
        .ok_or_else(|| refuse("selected GCS native driver is not implemented"))?;
    let allowed = [
        "HOME",
        "PATH",
        "CARGO_HOME",
        "RUSTUP_HOME",
        "DUCKDB_LIB_DIR",
        "DYLD_LIBRARY_PATH",
        "LD_LIBRARY_PATH",
    ];
    let build: BTreeMap<_, _> = ambient
        .iter()
        .filter(|(k, _)| allowed.contains(&k.as_str()))
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    let mut live = BTreeMap::new();
    for key in REQUIRED.iter().chain(GCS_REQUIRED) {
        let value = env
            .get(*key)
            .ok_or_else(|| refuse(&format!("missing {key}")))?;
        live.insert((*key).to_owned(), value.clone());
    }
    live.insert(
        "GOOGLE_APPLICATION_CREDENTIALS".into(),
        credential_path.into(),
    );
    live.insert(
        "RUNNEL_CONFORMANCE_CREDENTIAL_FILE".into(),
        credential_path.into(),
    );
    live.insert("RUNNEL_CONFORMANCE_INVOKE".into(), invocation.into());
    for key in ["DYLD_LIBRARY_PATH", "LD_LIBRARY_PATH"] {
        if let Some(v) = build.get(key) {
            live.insert(key.into(), v.clone());
        }
    }
    Ok((build, live))
}

/// Classify supplied synthetic/native-looking output; never executes a provider or proves a run occurred.
pub fn classify_native_evidence(scenario: &str, output: &str, code: i32, stable: bool) -> Value {
    let pattern = match scenario {
        "stale-cas" => {
            r"native-gcs-stale-cas: passed; generations=([0-9]+),([0-9]+); cleanup=generation-qualified"
        }
        "exact-version-loss" => {
            r"native-gcs-exact-version-loss: passed; generations=([0-9]+); cleanup=generation-qualified"
        }
        _ => {
            return json!({"phase":"native-result","status":"failed-or-unknown","generations":null,"cleanup":"unknown; inspect exact run-owned key"});
        }
    };
    let regex = Regex::new(pattern).expect("static regex");
    let captures = regex.captures(output);
    let passed = code == 0 && stable && exact_harness(output) && captures.is_some();
    let generations = if passed {
        captures.map(|c| (1..c.len()).map(|i| c[i].to_owned()).collect::<Vec<_>>())
    } else {
        None
    };
    json!({"phase":"native-result", "status":if passed { "passed" } else { "failed-or-unknown" }, "generations":generations, "body_sha256":if passed { Some(hex::encode(Sha256::digest(b"runnel-conformance-cas-v1\n"))) } else { None }, "cleanup":if passed { "generation-qualified" } else { "unknown; inspect exact run-owned key" }, "source_stable":stable})
}

fn collect_sources(dir: &Path, paths: &mut BTreeSet<PathBuf>) -> std::io::Result<()> {
    if !fs::symlink_metadata(dir)?.file_type().is_dir() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!(
                "source snapshot refuses non-directory or symlink: {}",
                dir.display()
            ),
        ));
    }
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let ty = entry.file_type()?;
        let path = entry.path();
        if ty.is_symlink() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("source snapshot refuses symlink: {}", path.display()),
            ));
        } else if ty.is_dir() {
            collect_sources(&path, paths)?;
        } else if ty.is_file()
            && path
                .extension()
                .and_then(|x| x.to_str())
                .is_some_and(|x| ["rs", "toml", "json", "yaml", "yml"].contains(&x))
        {
            paths.insert(path);
        }
    }
    Ok(())
}
fn snapshot(root: &Path) -> Result<Value> {
    let mut paths = BTreeSet::new();
    paths.insert(root.join("Cargo.toml"));
    paths.insert(root.join("Cargo.lock"));
    for area in ["runnel", "transform", "common", "sources", "destinations"] {
        for entry in fs::read_dir(root.join(area)).map_err(|e| e.to_string())? {
            let entry = entry.map_err(|e| e.to_string())?;
            let path = entry.path();
            if entry.file_type().map_err(|e| e.to_string())?.is_symlink() {
                return Err(format!(
                    "source snapshot refuses symlink: {}",
                    path.display()
                ));
            }
            if path.join("Cargo.toml").is_file() {
                collect_sources(&path, &mut paths).map_err(|e| e.to_string())?;
            }
        }
    }
    paths.remove(&root.join("sources/postgres/manifest.yaml"));
    collect_sources(&root.join("dev/tools/runnel-ci"), &mut paths).map_err(|e| e.to_string())?;
    let mut digest = Sha256::new();
    for path in &paths {
        if !fs::symlink_metadata(path)
            .map_err(|e| e.to_string())?
            .file_type()
            .is_file()
        {
            return Err(format!(
                "source snapshot refuses non-regular file: {}",
                path.display()
            ));
        }
        let name = path
            .strip_prefix(root)
            .map_err(|e| e.to_string())?
            .to_str()
            .ok_or("non-UTF-8 source path")?
            .as_bytes();
        let data = fs::read(path).map_err(|e| e.to_string())?;
        digest.update((name.len() as u64).to_be_bytes());
        digest.update(name);
        digest.update((data.len() as u64).to_be_bytes());
        digest.update(data);
    }
    Ok(json!({"sha256":hex::encode(digest.finalize()),"file_count":paths.len()}))
}
#[cfg(unix)]
fn free_space(root: &Path) -> Result<u64> {
    let stat = nix::sys::statvfs::statvfs(root).map_err(|e| e.to_string())?;
    let bytes =
        u128::from(stat.blocks_available()).saturating_mul(u128::from(stat.fragment_size()));
    Ok(u64::try_from(bytes).unwrap_or(u64::MAX))
}
#[cfg(not(unix))]
fn free_space(_: &Path) -> Result<u64> {
    Err(refuse("host execution requires Unix process groups"))
}
static NEXT: AtomicU64 = AtomicU64::new(0);
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ExecutionFailure {
    Setup,
    Spawn,
    ObservationReapPending,
    CleanupReapPending,
    ReaperUnavailable,
    OwnershipLost,
    CleanupAfterReap,
}
impl ExecutionFailure {
    fn reason(self) -> &'static str {
        match self {
            Self::Setup => "setup-error",
            Self::Spawn => "spawn-error",
            Self::ObservationReapPending => "observation-error-reap-pending",
            Self::CleanupReapPending => "cleanup-error-reap-pending",
            Self::ReaperUnavailable => "cleanup-error-reaper-unavailable",
            Self::OwnershipLost => "observation-error-ownership-lost",
            Self::CleanupAfterReap => "cleanup-error-after-reap",
        }
    }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "kebab-case")]
enum Trigger {
    LeaderExited,
    WorkloadTimeout,
    CaptureReadError,
    CaptureWriteError,
    CaptureClosureDeadline,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "kebab-case")]
enum SignalOutcome {
    Sent,
    NoGroup,
    PermissionDenied,
    Interrupted,
    OtherError,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "kebab-case")]
enum LeaderObservation {
    Waitable,
    NotWaitable,
    NotWaitableAtDeadline,
    OwnershipLost,
    ObservationError,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "kebab-case")]
enum CaptureState {
    Open,
    Eof,
    OpenAtDeadline,
    ReadError,
    WriteError,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "kebab-case")]
enum CleanupOutcome {
    Reaped,
    ReapPending,
    ReaperUnavailable,
    Unknown,
}
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize)]
struct Diagnostics {
    trigger: Option<Trigger>,
    signal_outcome: Option<SignalOutcome>,
    leader_observation: Option<LeaderObservation>,
    capture_state: Option<CaptureState>,
    cleanup_outcome: Option<CleanupOutcome>,
}
#[derive(Clone, Copy, Debug)]
struct ExecutionError {
    kind: ExecutionFailure,
    diagnostics: Diagnostics,
}
impl ExecutionError {
    fn new(kind: ExecutionFailure, diagnostics: Diagnostics) -> Self {
        Self { kind, diagnostics }
    }
}
type ExecutionResult<T> = std::result::Result<T, ExecutionError>;

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn schedule_direct_reap(mut child: std::process::Child) -> bool {
    // Once handed off, this thread only waits: it never signals a PID or group.
    // An uninterruptible child may keep this thread blocked until it exits.
    thread::Builder::new()
        .name("runnel-child-reaper".into())
        .spawn(move || {
            let _ = child.wait();
        })
        .is_ok()
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn failure_after_spawn(
    failure: ExecutionFailure,
    mut diagnostics: Diagnostics,
    schedule: impl FnOnce() -> bool,
) -> ExecutionError {
    if schedule() {
        diagnostics.cleanup_outcome = Some(CleanupOutcome::ReapPending);
        ExecutionError::new(failure, diagnostics)
    } else {
        diagnostics.cleanup_outcome = Some(CleanupOutcome::ReaperUnavailable);
        ExecutionError::new(ExecutionFailure::ReaperUnavailable, diagnostics)
    }
}
#[cfg(any(target_os = "linux", target_os = "macos"))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CaptureFailure {
    Read,
    Write,
    Deadline,
}
#[cfg(any(target_os = "linux", target_os = "macos"))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CaptureProgress {
    Eof,
    Pending,
    More,
}
#[cfg(any(target_os = "linux", target_os = "macos"))]
impl CaptureFailure {
    fn state(self) -> CaptureState {
        match self {
            Self::Read => CaptureState::ReadError,
            Self::Write => CaptureState::WriteError,
            Self::Deadline => CaptureState::OpenAtDeadline,
        }
    }
}
#[cfg(any(target_os = "linux", target_os = "macos"))]
fn drain_capture(
    reader: &mut impl Read,
    output: &mut impl Write,
) -> std::result::Result<CaptureProgress, CaptureFailure> {
    let mut buffer = [0u8; 8192];
    // Bound each pass so a continuously writing child cannot starve deadline checks.
    for _ in 0..16 {
        match reader.read(&mut buffer) {
            Ok(0) => return Ok(CaptureProgress::Eof),
            Ok(n) => output
                .write_all(&buffer[..n])
                .map_err(|_| CaptureFailure::Write)?,
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                return Ok(CaptureProgress::Pending);
            }
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(_) => return Err(CaptureFailure::Read),
        }
    }
    Ok(CaptureProgress::More)
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn finish_capture(
    mut drain: impl FnMut() -> std::result::Result<CaptureProgress, CaptureFailure>,
    mut eof: bool,
    deadline: Instant,
) -> std::result::Result<(), CaptureFailure> {
    while !eof {
        if Instant::now() >= deadline {
            return Err(CaptureFailure::Deadline);
        }
        eof = drain()? == CaptureProgress::Eof;
        if !eof {
            thread::sleep(Duration::from_millis(10));
        }
    }
    Ok(())
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn drain_streams(
    stdout: &mut impl Read,
    stderr: &mut impl Read,
    output: &mut impl Write,
    stdout_eof: &mut bool,
    stderr_eof: &mut bool,
) -> std::result::Result<CaptureProgress, CaptureFailure> {
    let stdout_progress = if *stdout_eof {
        CaptureProgress::Eof
    } else {
        drain_capture(stdout, output)?
    };
    let stderr_progress = if *stderr_eof {
        CaptureProgress::Eof
    } else {
        drain_capture(stderr, &mut std::io::sink())?
    };
    *stdout_eof |= stdout_progress == CaptureProgress::Eof;
    *stderr_eof |= stderr_progress == CaptureProgress::Eof;
    Ok(if *stdout_eof && *stderr_eof {
        CaptureProgress::Eof
    } else if stdout_progress == CaptureProgress::More || stderr_progress == CaptureProgress::More {
        CaptureProgress::More
    } else {
        CaptureProgress::Pending
    })
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn signal_outcome(result: &nix::Result<()>) -> SignalOutcome {
    match result {
        Ok(()) => SignalOutcome::Sent,
        Err(nix::errno::Errno::ESRCH) => SignalOutcome::NoGroup,
        Err(nix::errno::Errno::EPERM | nix::errno::Errno::EACCES) => {
            SignalOutcome::PermissionDenied
        }
        Err(nix::errno::Errno::EINTR) => SignalOutcome::Interrupted,
        Err(_) => SignalOutcome::OtherError,
    }
}
#[cfg(any(target_os = "linux", target_os = "macos"))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Observation {
    Running,
    Exited,
    Interrupted,
    OwnershipLost,
    Error,
}

// Private boundary: the real adapter owns the child; tests use scripted operations
// without a PID, command, provider client, or runtime configuration switch.
#[cfg(any(target_os = "linux", target_os = "macos"))]
trait HostControl {
    fn drain(&mut self) -> std::result::Result<CaptureProgress, CaptureFailure>;
    fn observe(&mut self) -> Observation;
    fn signal_group(&mut self) -> nix::Result<()>;
    fn kill_leader(&mut self);
    fn wait_leader(&mut self) -> std::result::Result<Option<i32>, ()>;
    fn schedule_reap(&mut self) -> bool;
    fn elapsed(&mut self) -> Duration;
    fn pause(&mut self);
    fn finish_capture(
        &mut self,
        eof: bool,
        deadline: Duration,
    ) -> std::result::Result<(), CaptureFailure>;
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
struct RealHostControl<'a> {
    child: Option<std::process::Child>,
    group: nix::unistd::Pid,
    pid: rustix::process::Pid,
    stdout: fs::File,
    stderr: fs::File,
    stdout_eof: bool,
    stderr_eof: bool,
    output: &'a mut fs::File,
    started: Instant,
}
#[cfg(any(target_os = "linux", target_os = "macos"))]
impl HostControl for RealHostControl<'_> {
    fn drain(&mut self) -> std::result::Result<CaptureProgress, CaptureFailure> {
        drain_streams(
            &mut self.stdout,
            &mut self.stderr,
            self.output,
            &mut self.stdout_eof,
            &mut self.stderr_eof,
        )
    }
    fn observe(&mut self) -> Observation {
        match rustix::process::waitid(
            rustix::process::WaitId::Pid(self.pid),
            rustix::process::WaitIdOptions::EXITED
                | rustix::process::WaitIdOptions::NOHANG
                | rustix::process::WaitIdOptions::NOWAIT,
        ) {
            Ok(Some(_)) => Observation::Exited,
            Ok(None) => Observation::Running,
            Err(rustix::io::Errno::INTR) => Observation::Interrupted,
            Err(rustix::io::Errno::CHILD) => Observation::OwnershipLost,
            Err(_) => Observation::Error,
        }
    }
    fn signal_group(&mut self) -> nix::Result<()> {
        nix::sys::signal::killpg(self.group, nix::sys::signal::Signal::SIGKILL)
    }
    fn kill_leader(&mut self) {
        if let Some(child) = &mut self.child {
            let _ = child.kill();
        }
    }
    fn wait_leader(&mut self) -> std::result::Result<Option<i32>, ()> {
        self.child
            .as_mut()
            .ok_or(())?
            .wait()
            .map(|status| status.code())
            .map_err(|_| ())
    }
    fn schedule_reap(&mut self) -> bool {
        self.child.take().is_some_and(schedule_direct_reap)
    }
    fn elapsed(&mut self) -> Duration {
        self.started.elapsed()
    }
    fn pause(&mut self) {
        thread::sleep(Duration::from_millis(10));
    }
    fn finish_capture(
        &mut self,
        eof: bool,
        deadline: Duration,
    ) -> std::result::Result<(), CaptureFailure> {
        let deadline = self.started + deadline;
        finish_capture(|| self.drain(), eof, deadline)
    }
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn supervise_host(
    control: &mut impl HostControl,
    timeout: Duration,
) -> ExecutionResult<(Option<i32>, &'static str, Diagnostics)> {
    let mut eof = false;
    let mut signalled: Option<(bool, Duration)> = None;
    let mut capture_error: Option<CaptureFailure> = None;
    let mut diagnostics = Diagnostics {
        capture_state: Some(CaptureState::Open),
        cleanup_outcome: Some(CleanupOutcome::Unknown),
        ..Diagnostics::default()
    };
    loop {
        if !eof && capture_error.is_none() {
            match control.drain() {
                Ok(state) => {
                    eof = state == CaptureProgress::Eof;
                    if eof {
                        diagnostics.capture_state = Some(CaptureState::Eof);
                    }
                }
                Err(error) => {
                    diagnostics.capture_state = Some(error.state());
                    capture_error = Some(error);
                }
            }
        }
        // The production observer keeps the leader unreaped until group signalling.
        match control.observe() {
            observed @ (Observation::Running | Observation::Exited) => {
                let exited = observed == Observation::Exited;
                diagnostics.leader_observation = Some(if exited {
                    LeaderObservation::Waitable
                } else {
                    LeaderObservation::NotWaitable
                });
                // Check after each bounded drain pass: EOF discovered after the
                // workload deadline is a timeout, not a successful completion.
                let deadline_reached = control.elapsed() >= timeout;
                if signalled.is_none() && exited && capture_error.is_none() && eof {
                    // EOF confirms no inherited capture writers remain. It does not
                    // prove that processes which closed both streams or escaped have exited.
                    diagnostics.trigger = Some(if deadline_reached {
                        Trigger::WorkloadTimeout
                    } else {
                        Trigger::LeaderExited
                    });
                    let code = match control.wait_leader() {
                        Ok(code) => code,
                        Err(()) => {
                            diagnostics.leader_observation =
                                Some(LeaderObservation::ObservationError);
                            return Err(failure_after_spawn(
                                ExecutionFailure::ObservationReapPending,
                                diagnostics,
                                || control.schedule_reap(),
                            ));
                        }
                    };
                    diagnostics.cleanup_outcome = Some(CleanupOutcome::Reaped);
                    return Ok((
                        if deadline_reached { None } else { code },
                        if deadline_reached {
                            "timeout"
                        } else {
                            "completed"
                        },
                        diagnostics,
                    ));
                }
                if signalled.is_none() && (deadline_reached || capture_error.is_some()) {
                    let timed_out = deadline_reached && capture_error.is_none();
                    diagnostics.trigger = Some(match capture_error {
                        Some(CaptureFailure::Read) => Trigger::CaptureReadError,
                        Some(CaptureFailure::Write) => Trigger::CaptureWriteError,
                        Some(CaptureFailure::Deadline) => Trigger::CaptureClosureDeadline,
                        None if timed_out => Trigger::WorkloadTimeout,
                        None => Trigger::LeaderExited,
                    });
                    let killed = control.signal_group();
                    diagnostics.signal_outcome = Some(signal_outcome(&killed));
                    if let Err(error) = killed
                        && error != nix::errno::Errno::ESRCH
                    {
                        control.kill_leader();
                        return Err(failure_after_spawn(
                            ExecutionFailure::CleanupReapPending,
                            diagnostics,
                            || control.schedule_reap(),
                        ));
                    }
                    signalled = Some((timed_out, control.elapsed() + Duration::from_secs(5)));
                }
                if let Some((timed_out, deadline)) = signalled {
                    if exited {
                        let code = match control.wait_leader() {
                            Ok(code) => code,
                            Err(()) => {
                                diagnostics.leader_observation =
                                    Some(LeaderObservation::ObservationError);
                                return Err(failure_after_spawn(
                                    ExecutionFailure::ObservationReapPending,
                                    diagnostics,
                                    || control.schedule_reap(),
                                ));
                            }
                        };
                        diagnostics.cleanup_outcome = Some(CleanupOutcome::Reaped);
                        if capture_error.is_some() {
                            return Err(ExecutionError::new(
                                ExecutionFailure::CleanupAfterReap,
                                diagnostics,
                            ));
                        }
                        if let Err(error) = control.finish_capture(eof, deadline) {
                            diagnostics.capture_state = Some(error.state());
                            return Err(ExecutionError::new(
                                ExecutionFailure::CleanupAfterReap,
                                diagnostics,
                            ));
                        }
                        diagnostics.capture_state = Some(CaptureState::Eof);
                        return Ok((
                            if timed_out { None } else { code },
                            if timed_out { "timeout" } else { "completed" },
                            diagnostics,
                        ));
                    }
                    if control.elapsed() >= deadline {
                        diagnostics.leader_observation =
                            Some(LeaderObservation::NotWaitableAtDeadline);
                        return Err(failure_after_spawn(
                            ExecutionFailure::CleanupReapPending,
                            diagnostics,
                            || control.schedule_reap(),
                        ));
                    }
                }
                control.pause();
            }
            Observation::Interrupted => {
                let now = control.elapsed();
                if let Some((_, deadline)) = signalled {
                    if now >= deadline {
                        diagnostics.leader_observation = Some(LeaderObservation::ObservationError);
                        return Err(failure_after_spawn(
                            ExecutionFailure::CleanupReapPending,
                            diagnostics,
                            || control.schedule_reap(),
                        ));
                    }
                } else if now >= timeout || capture_error.is_some() {
                    // An interrupted observation does not establish current group
                    // ownership. Fail closed and arrange a wait-only reaper; do not
                    // signal a group that an external reaper may have released.
                    diagnostics.leader_observation = Some(LeaderObservation::ObservationError);
                    diagnostics.trigger = Some(match capture_error {
                        Some(CaptureFailure::Read) => Trigger::CaptureReadError,
                        Some(CaptureFailure::Write) => Trigger::CaptureWriteError,
                        Some(CaptureFailure::Deadline) => Trigger::CaptureClosureDeadline,
                        None => Trigger::WorkloadTimeout,
                    });
                    return Err(failure_after_spawn(
                        ExecutionFailure::ObservationReapPending,
                        diagnostics,
                        || control.schedule_reap(),
                    ));
                }
                control.pause();
            }
            Observation::OwnershipLost => {
                diagnostics.leader_observation = Some(LeaderObservation::OwnershipLost);
                return Err(ExecutionError::new(
                    ExecutionFailure::OwnershipLost,
                    diagnostics,
                ));
            }
            Observation::Error => {
                diagnostics.leader_observation = Some(LeaderObservation::ObservationError);
                let killed = control.signal_group();
                diagnostics.signal_outcome = Some(signal_outcome(&killed));
                if killed.is_err() {
                    control.kill_leader();
                }
                return Err(failure_after_spawn(
                    ExecutionFailure::ObservationReapPending,
                    diagnostics,
                    || control.schedule_reap(),
                ));
            }
        }
    }
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn execute_host(
    command: &mut Command,
    timeout: Duration,
) -> ExecutionResult<(Option<i32>, String, &'static str)> {
    let setup = || ExecutionError::new(ExecutionFailure::Setup, Diagnostics::default());
    let output_path = std::env::temp_dir().join(format!(
        "runnel-provider-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    let mut output = OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&output_path)
        .map_err(|_| setup())?;
    struct Cleanup(PathBuf);
    impl Drop for Cleanup {
        fn drop(&mut self) {
            let _ = fs::remove_file(&self.0);
        }
    }
    let _cleanup = Cleanup(output_path);
    let (stdout_read, stdout_write) = nix::unistd::pipe().map_err(|_| setup())?;
    let (stderr_read, stderr_write) = nix::unistd::pipe().map_err(|_| setup())?;
    use nix::fcntl::{FcntlArg, FdFlag, OFlag, fcntl};
    for fd in [&stdout_read, &stdout_write, &stderr_read, &stderr_write] {
        fcntl(fd, FcntlArg::F_SETFD(FdFlag::FD_CLOEXEC)).map_err(|_| setup())?;
    }
    for fd in [&stdout_read, &stderr_read] {
        let flags = OFlag::from_bits_truncate(fcntl(fd, FcntlArg::F_GETFL).map_err(|_| setup())?);
        fcntl(fd, FcntlArg::F_SETFL(flags | OFlag::O_NONBLOCK)).map_err(|_| setup())?;
    }
    let stdout = fs::File::from(stdout_read);
    let stderr = fs::File::from(stderr_read);
    command
        .process_group(0)
        .stdout(Stdio::from(stdout_write))
        .stderr(Stdio::from(stderr_write));
    let child = command
        .spawn()
        .map_err(|_| ExecutionError::new(ExecutionFailure::Spawn, Diagnostics::default()))?;
    command.stdout(Stdio::null());
    command.stderr(Stdio::null());
    let pid = rustix::process::Pid::from_child(&child);
    let (code, reason, mut diagnostics) = {
        let mut control = RealHostControl {
            child: Some(child),
            group: nix::unistd::Pid::from_raw(pid.as_raw_pid()),
            pid,
            stdout,
            stderr,
            stdout_eof: false,
            stderr_eof: false,
            output: &mut output,
            started: Instant::now(),
        };
        supervise_host(&mut control, timeout)?
    };
    let mut stdout = String::new();
    output
        .seek(SeekFrom::Start(0))
        .and_then(|_| output.read_to_string(&mut stdout))
        .map_err(|_| {
            diagnostics.capture_state = Some(CaptureState::ReadError);
            ExecutionError::new(ExecutionFailure::CleanupAfterReap, diagnostics)
        })?;
    Ok((code, stdout, reason))
}
#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn execute_host(
    _: &mut Command,
    _: Duration,
) -> ExecutionResult<(Option<i32>, String, &'static str)> {
    Err(ExecutionError::new(
        ExecutionFailure::Setup,
        Diagnostics::default(),
    ))
}

fn host_command(root: &Path, selector: &str) -> Result<Command> {
    let (_, package, target, test) = HOST
        .iter()
        .find(|v| v.0 == selector)
        .ok_or_else(|| refuse("unknown scenario"))?;
    let home = std::env::var_os("HOME").ok_or_else(|| refuse("HOME is required"))?;
    let mut command = Command::new(PathBuf::from(home).join(".cargo/bin/cargo"));
    command.current_dir(root).args([
        "test",
        "--locked",
        "--offline",
        "-j",
        "2",
        "-p",
        package,
        "--test",
        target,
        test,
        "--",
        "--exact",
        "--test-threads=1",
    ]);
    #[cfg(target_os = "macos")]
    for key in ["DUCKDB_LIB_DIR", "DYLD_LIBRARY_PATH"] {
        if std::env::var_os(key).is_none() {
            command.env(key, "/opt/homebrew/lib");
        }
    }
    Ok(command)
}
fn host_result(code: Option<i32>, stdout: &str, reason: &str) -> (&'static str, String) {
    if code == Some(0) && exact_harness(stdout) {
        ("passed", reason.to_owned())
    } else {
        (
            "failed",
            if reason == "completed" {
                "exit-or-selection-mismatch".to_owned()
            } else {
                reason.to_owned()
            },
        )
    }
}
pub fn run_host(root: &Path, names: &[String], evidence: &Path) -> Result<bool> {
    run_host_with(root, names, evidence, free_space(root)?, |root, name| {
        host_command(root, name)
            .map_err(|_| ExecutionError::new(ExecutionFailure::Setup, Diagnostics::default()))
            .and_then(|mut command| execute_host(&mut command, Duration::from_secs(900)))
    })
}
fn run_host_with<F>(
    root: &Path,
    names: &[String],
    evidence: &Path,
    available: u64,
    mut execute: F,
) -> Result<bool>
where
    F: FnMut(&Path, &str) -> ExecutionResult<(Option<i32>, String, &'static str)>,
{
    host_plan(names)?;
    if available < 15 * 1024 * 1024 * 1024 {
        return Err(refuse("less than 15 GiB free; host build refused"));
    }
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    options.mode(0o600);
    let mut file = options
        .open(evidence)
        .map_err(|e| format!("{}: {e}", evidence.display()))?;
    let before = snapshot(root)?;
    let mut results = Vec::new();
    for name in names {
        let execution = execute(root, name);
        let (code, stdout, reason, diagnostics) = match execution {
            Ok((code, stdout, reason)) => (code, stdout, reason, None),
            Err(failure) => (
                None,
                String::new(),
                failure.kind.reason(),
                Some(failure.diagnostics),
            ),
        };
        let (status, reason) = host_result(code, &stdout, reason);
        results.push(json!({"name":name,"status":status,"expected_tests":1,"exit_code":code,"reason":reason,"diagnostics":diagnostics}));
        if status != "passed" {
            break;
        }
    }
    let after = snapshot(root)?;
    let passed = before == after
        && results.len() == names.len()
        && results.iter().all(|r| r["status"] == "passed");
    let unrun = &names[results.len()..];
    let record = json!({"kind":"host-fixture","provider_certification":false,"results":results,"unrun":unrun,"input_snapshot_before":before,"input_snapshot_after":after,"source_stable":before == after});
    serde_json::to_writer_pretty(&mut file, &record).map_err(|e| e.to_string())?;
    file.write_all(b"\n").map_err(|e| e.to_string())?;
    Ok(passed)
}
/// Native execution has no routing, feature flag, environment switch, or injected live driver.
pub fn execute_native_disabled() -> Result<bool> {
    Err(refuse(
        "native execution disabled pending credential identity binding; no provider requests made",
    ))
}

#[cfg(test)]
#[path = "../tests/unit/provider_conformance/tests.rs"]
mod tests;

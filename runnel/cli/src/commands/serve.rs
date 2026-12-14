//! `runnel serve`: authenticated on-demand HTTP run requests for a Cloud Run
//! Service. Each accepted request runs a child `runnel run`.
use runnel_runtime::exit::{EXIT_NOT_STARTED, EXIT_SUCCESS};
use runnel_runtime::log::HTTP_ERROR_FIELDS;
use std::collections::BTreeSet;
use std::ffi::OsString;
use std::path::PathBuf;
use std::process::{Command as ProcessCommand, ExitCode, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::thread;
use std::time::{Duration, Instant};

#[path = "serve/auth.rs"]
mod auth;
#[path = "serve/hosted.rs"]
mod hosted;
#[path = "serve/interval.rs"]
mod interval;
#[path = "serve/maintenance.rs"]
mod maintenance;
#[path = "serve/multi.rs"]
mod multi;
#[path = "serve/project.rs"]
pub(crate) mod project;
#[path = "serve/readiness.rs"]
mod readiness;
#[path = "serve/routes.rs"]
mod routes;
#[path = "serve/server.rs"]
mod server;
#[path = "serve/transform.rs"]
pub(crate) mod transform;
#[path = "serve/webhook.rs"]
mod webhook;

#[cfg(test)]
use server::MAX_IN_FLIGHT_REQUESTS;
use server::ServerLimits;

use uuid::Uuid;

use super::log;
use super::resources::{ResourceArgs, child_environment};
use super::telemetry::Telemetry;
use super::{
    configured_pipeline_digest, destination_control_bucket, load_selected_pipeline,
    pipeline_digest_matches, valid_idempotency_key,
};

#[derive(clap::Args)]
pub(crate) struct ServeArgs {
    /// A serve project (`kind: serve`) that lists several Pipeline documents to host in this
    /// process, each on its own cadence. Its `limits` replace `--max-active-runs`.
    #[arg(long, conflicts_with = "pipeline")]
    serve_project: Option<PathBuf>,
    /// Pipeline document; it names its source and destination.
    #[arg(long)]
    pipeline: Option<PathBuf>,
    /// Bind address. Defaults to `0.0.0.0` in Cloud Run (`K_SERVICE` set) and `127.0.0.1` locally.
    /// Non-loopback addresses require a bearer token via `RUNNEL_SERVE_AUTH_TOKEN` or `RUNNEL_SERVE_AUTH_PREVIOUS_TOKEN`, or its digest from `runnel serve-token-digest` via `RUNNEL_SERVE_AUTH_TOKEN_SHA256` or `RUNNEL_SERVE_AUTH_PREVIOUS_TOKEN_SHA256`.
    #[arg(long)]
    bind: Option<String>,
    #[arg(long, default_value_t = 8080)]
    port: u16,
    /// Extraction runs this process executes at once; a request beyond it is answered 503.
    #[arg(long, default_value_t = 1, value_parser = clap::value_parser!(u32).range(1..))]
    max_active_runs: u32,
    /// Applied to every run the service starts; the memory limit is the whole process's, split
    /// among `--max-active-runs`.
    #[command(flatten)]
    resources: ResourceArgs,
    /// The address and port of the listener a webhook stream needs; see `runnel run --help`.
    #[command(flatten)]
    webhook: super::webhook::WebhookArgs,
}

type RunRunner = dyn Fn(&str, &ServeArgs) -> (u16, Vec<u8>) + Send + Sync;

/// How long a stopping service waits for its runs to record their outcome: Cloud Run sends
/// SIGKILL ten seconds after SIGTERM.
const SHUTDOWN_GRACE: Duration = Duration::from_secs(9);

/// How long a Pub/Sub push body may take to arrive. Pub/Sub gives a push ten seconds. The body read
/// limit of the server applies too: the shorter of the two ends the read.
const PUBSUB_BODY_TIMEOUT: Duration = Duration::from_secs(10);

/// The extraction slots of one service: each admitted `POST /run` holds one while its child
/// runs, so the children alive never outnumber `max_active_runs`.
struct RunSlots {
    limit: u32,
    active: AtomicU32,
}

impl RunSlots {
    fn new(limit: u32) -> Self {
        Self {
            limit,
            active: AtomicU32::new(0),
        }
    }

    /// Whether no run holds a slot now.
    fn is_idle(&self) -> bool {
        self.active.load(Ordering::SeqCst) == 0
    }

    /// Take a slot, or `None` when every one is held. The slot returns when dropped, on any
    /// exit of the run, a panic included.
    fn try_acquire(&self) -> Option<RunSlot<'_>> {
        self.active
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |active| {
                (active < self.limit).then_some(active + 1)
            })
            .ok()
            .map(|_| RunSlot(self))
    }
}

struct RunSlot<'a>(&'a RunSlots);

impl Drop for RunSlot<'_> {
    fn drop(&mut self) {
        self.0.active.fetch_sub(1, Ordering::SeqCst);
    }
}

/// The `runnel run` children serving requests now. Cloud Run sends SIGTERM to this process
/// only, so a stopping service hands it to each of them, and to any child started after.
#[derive(Default)]
struct Children {
    pids: Mutex<BTreeSet<u32>>,
    stopping: AtomicBool,
}

impl Children {
    /// Track a child while it runs. One registered once shutdown began is told to stop at once:
    /// either the sweep in `terminate_all` sees it, or it sees the flag the sweep set first.
    fn register(&self, pid: u32) -> RegisteredChild<'_> {
        self.pids
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(pid);
        if self.stopping.load(Ordering::SeqCst) {
            terminate(pid);
        }
        RegisteredChild(self, pid)
    }

    fn terminate_all(&self) {
        self.stopping.store(true, Ordering::SeqCst);
        let pids = self
            .pids
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        for pid in pids {
            terminate(pid);
        }
    }
}

/// Keeps a child's id in its registry until the child has been waited for.
struct RegisteredChild<'a>(&'a Children, u32);

impl Drop for RegisteredChild<'_> {
    fn drop(&mut self) {
        self.0
            .pids
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&self.1);
    }
}

/// Send SIGTERM to one child: its `runnel run` marks the run cancelled and records it.
#[cfg(unix)]
fn terminate(pid: u32) {
    use nix::sys::signal::{Signal, kill};
    use nix::unistd::Pid;
    if let Ok(pid) = i32::try_from(pid) {
        let _ = kill(Pid::from_raw(pid), Signal::SIGTERM);
    }
}

/// No signal can be sent off Unix: a stopping service only waits out its grace.
#[cfg(not(unix))]
fn terminate(_: u32) {}

pub(crate) fn serve(mut args: ServeArgs) -> ExitCode {
    if let Some(pipeline) = args.pipeline.as_deref() {
        args.pipeline = Some(super::config_dir::resolve_pipeline(pipeline));
    }
    let _snapshot = match args
        .pipeline
        .as_deref()
        .map(super::config_snapshot::load)
        .transpose()
    {
        Ok(snapshot) => snapshot.flatten(),
        Err(error) => {
            eprintln!("runnel serve configuration: {error}");
            return ExitCode::from(EXIT_NOT_STARTED);
        }
    };
    if let Some(snapshot) = &_snapshot {
        args.pipeline = Some(snapshot.pipeline.clone());
    }
    if let Some(path) = args.serve_project.clone() {
        return hosted::serve_project(args, &path);
    }
    let loaded = match load_selected_pipeline(args.pipeline.as_deref()) {
        Ok(report) => report,
        Err(failure) => {
            eprintln!("runnel serve configuration is invalid");
            eprint!("{failure}");
            return ExitCode::from(EXIT_NOT_STARTED);
        }
    };
    if let Err(failure) = super::check_transform(&loaded) {
        eprintln!("runnel serve configuration is invalid");
        eprint!("{failure}");
        return ExitCode::from(EXIT_NOT_STARTED);
    }
    if let Err(message) = check_control_store(&loaded) {
        eprintln!("{message}");
        return ExitCode::from(EXIT_NOT_STARTED);
    }
    if !pipeline_digest_matches(
        &loaded.report.pipeline_sha256,
        configured_pipeline_digest().as_deref(),
    ) {
        eprintln!("runnel serve pipeline config does not match its schedule configuration");
        return ExitCode::from(EXIT_NOT_STARTED);
    }
    if !super::config_snapshot::local_manifest_pin_matches(&loaded.source_bytes) {
        eprintln!("RUNNEL_MANIFEST_SHA256 does not match the manifest bytes");
        return ExitCode::from(EXIT_NOT_STARTED);
    }
    let pipeline =
        runnel_core::transform::pipeline_document(&loaded.pipeline_bytes).unwrap_or_default();
    args.resources = args.resources.with_pipeline_defaults(&pipeline);
    if args.resources.validate(args.max_active_runs).is_err() {
        eprintln!(
            "runnel serve resource options are invalid: each active run's share of \
             --memory-limit-bytes must be at least 8 times resources.batch_bytes plus resources.record_bytes"
        );
        return ExitCode::from(EXIT_NOT_STARTED);
    }
    let stopping = Arc::new(AtomicBool::new(false));
    let stopped_at = Arc::new(OnceLock::new());
    let (flag, at) = (Arc::clone(&stopping), Arc::clone(&stopped_at));
    if ctrlc::set_handler(move || {
        let _ = at.set(Instant::now());
        flag.store(true, Ordering::SeqCst);
    })
    .is_err()
    {
        eprintln!("runnel serve could not install its shutdown handler");
        return ExitCode::from(EXIT_NOT_STARTED);
    }
    let (listener, serve_auth) = match auth::listener_and_auth(args.bind.as_deref(), args.port) {
        Ok(configured) => configured,
        Err(message) => {
            eprintln!("{message}");
            return ExitCode::from(EXIT_NOT_STARTED);
        }
    };
    let interval_policy = loaded.plan.interval_config().map(|cfg| {
        interval::IntervalPolicy::new(
            loaded.pipeline_id.clone(),
            cfg.interval_seconds,
            cfg.period_seconds,
        )
        .with_failure_backoff(interval::failure_backoff_from_env())
    });
    let maintenance = match maintenance_pass(&loaded) {
        Ok(maintenance) => maintenance,
        Err(message) => {
            eprintln!("{message}");
            return ExitCode::from(EXIT_NOT_STARTED);
        }
    };
    let webhook = match webhook::prepare(&loaded, &args) {
        Ok(status) => status,
        Err(message) => {
            eprintln!("{message}");
            return ExitCode::from(EXIT_NOT_STARTED);
        }
    };
    let args = Arc::new(args);
    let readiness = Arc::new(live_readiness(&loaded, &args));
    let children = Arc::new(Children::default());
    let runner_children = Arc::clone(&children);
    let service = routes::Service::new(
        Arc::clone(&args),
        Arc::new(move |key: &str, args: &ServeArgs| {
            execute_service_run(key, args, &runner_children)
        }),
        Arc::clone(&stopping),
        readiness,
        ServerLimits::default(),
    )
    .with_interval_policy(interval_policy)
    .with_auth(serve_auth)
    .with_webhook(webhook.clone());
    let telemetry = Arc::new(if maintenance.is_some() {
        Telemetry::from_environment()
    } else {
        Telemetry::disabled()
    });
    let worker = maintenance.and_then(|(policy, pass)| {
        spawn_maintenance(
            policy,
            pass,
            Arc::clone(&service.slots) as Arc<dyn maintenance::RunActivity>,
            Arc::clone(&stopping),
            Arc::clone(&telemetry),
        )
    });
    let supervised = webhook.clone();
    let supervisor = webhook.and_then(|status| {
        webhook::supervise(
            Arc::clone(&args),
            Arc::clone(&children),
            Arc::clone(&service.slots),
            Arc::clone(&stopping),
            status,
        )
    });
    let drain_grace = shutdown_drain_grace(SHUTDOWN_GRACE, &telemetry);
    let served = server::run_server_with_stop_time(
        listener,
        Arc::new(service),
        &children,
        drain_grace,
        &stopped_at,
    );
    stopping.store(true, Ordering::SeqCst);
    let stopped_at = stopped_at.get().copied().unwrap_or_else(Instant::now);
    drain_maintenance(
        worker.into_iter().chain(supervisor),
        stopped_at + drain_grace,
    );
    telemetry.shutdown_with_timeout(
        (stopped_at + SHUTDOWN_GRACE).saturating_duration_since(Instant::now()),
    );
    if let Err(message) = served {
        eprintln!("{message}");
        return ExitCode::from(EXIT_NOT_STARTED);
    }
    if let Some((code, message)) = supervised.and_then(|status| status.gave_up()) {
        eprintln!("{message}");
        return ExitCode::from(code);
    }
    ExitCode::from(EXIT_SUCCESS)
}

/// Check the destination's control-store contract before starting the service.
fn check_control_store(loaded: &runnel_core::ValidatedConfiguration) -> Result<(), String> {
    if !runnel_core::destinations::supports_control_store(&loaded.destination_type) {
        return Err(
            runnel_core::diagnostic_registry::with_hint(super::destination_type_refusal(
                &loaded.destination_type,
            ))
            .to_string(),
        );
    }
    if destination_control_bucket(
        &loaded.destination_type,
        std::env::var("RUNNEL_CONTROL_BUCKET").ok(),
    )
    .is_err()
    {
        return Err(format!(
            "runnel serve requires a valid RUNNEL_CONTROL_BUCKET for {} run state",
            loaded.destination_type
        ));
    }
    Ok(())
}

/// The settings of the maintenance tick and the pass it runs.
type ConfiguredMaintenance = (
    maintenance::MaintenancePolicy,
    Arc<dyn maintenance::MaintenancePass>,
);

/// The maintenance tick of the loaded pipeline and what it runs, when its `maintenance` block is
/// enabled. A destination the pass does not cover refuses to start the service rather than
/// silently never collecting.
fn maintenance_pass(
    loaded: &runnel_core::ValidatedConfiguration,
) -> Result<Option<ConfiguredMaintenance>, &'static str> {
    let Some(config) = loaded.plan.maintenance_config() else {
        return Ok(None);
    };
    #[cfg(feature = "gcs")]
    let pass = maintenance::gcs::GcsMaintenance::for_loaded(loaded)
        .map(|pass| Arc::new(pass) as Arc<dyn maintenance::MaintenancePass>);
    #[cfg(not(feature = "gcs"))]
    let pass: Option<Arc<dyn maintenance::MaintenancePass>> = None;
    let Some(pass) = pass else {
        return Err(
            "runnel serve maintenance needs a gcs destination in a build with the gcs feature",
        );
    };
    Ok(Some((
        maintenance::MaintenancePolicy {
            pipeline_id: loaded.pipeline_id.clone(),
            config,
        },
        pass,
    )))
}

/// Run the maintenance tick on its own thread until `stopping` is set.
fn spawn_maintenance(
    policy: maintenance::MaintenancePolicy,
    pass: Arc<dyn maintenance::MaintenancePass>,
    slots: Arc<dyn maintenance::RunActivity>,
    stopping: Arc<AtomicBool>,
    telemetry: Arc<Telemetry>,
) -> Option<thread::JoinHandle<()>> {
    let spawned = thread::Builder::new()
        .name("runnel-maintenance".to_owned())
        .spawn(move || {
            let clock = interval::SystemServeClock::new();
            maintenance::run_loop(
                &policy,
                slots.as_ref(),
                pass.as_ref(),
                &clock,
                &stopping,
                &mut |outcome| maintenance::report_tick(&policy.pipeline_id, outcome, &telemetry),
            );
        });
    match spawned {
        Ok(worker) => Some(worker),
        Err(_) => {
            log::emit(&serde_json::json!({
                "severity": "WARNING",
                "message": "runnel_maintenance_unavailable",
            }));
            None
        }
    }
}

/// Reserve up to one second of the service's grace for the final export.
fn shutdown_drain_grace(grace: Duration, telemetry: &Telemetry) -> Duration {
    if telemetry.is_active() {
        grace - (grace / 2).min(Duration::from_secs(1))
    } else {
        grace
    }
}

/// Let in-flight passes report their final metrics within the service's drain deadline.
fn drain_maintenance(workers: impl IntoIterator<Item = thread::JoinHandle<()>>, deadline: Instant) {
    for worker in workers {
        while !worker.is_finished() {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                break;
            }
            thread::sleep(remaining.min(Duration::from_millis(10)));
        }
        if worker.is_finished() {
            let _ = worker.join();
        }
    }
}

/// The readiness answer of the loaded service: its configuration check, the secret references the
/// pipeline declares, and its control store. A configuration that names no control store is never
/// ready.
fn live_readiness(
    loaded: &runnel_core::ValidatedConfiguration,
    args: &Arc<ServeArgs>,
) -> readiness::Readiness {
    let references: Vec<String> = loaded
        .plan
        .secret_references()
        .values()
        .map(ToString::to_string)
        .collect();
    let control = readiness::control_target(loaded, args);
    let probes = readiness::LiveProbes::new(
        readiness::configuration_check(Arc::clone(args)),
        references,
        readiness::ComposedSecrets::new(),
        readiness::ControlStore::new(control),
        &loaded.pipeline_id,
    );
    readiness::Readiness::new(
        Box::new(probes),
        Box::new(readiness::SystemReadinessClock),
        readiness::READINESS_CACHE_TTL,
    )
}

/// Serve on `listener` with the documented limits except the handler cap, until `stopping` is set.
#[cfg(test)]
fn serve_requests(
    listener: std::net::TcpListener,
    args: Arc<ServeArgs>,
    stopping: Arc<AtomicBool>,
    runner: Arc<RunRunner>,
    children: &Children,
    grace: Duration,
    max_in_flight: usize,
) {
    let limits = ServerLimits {
        max_requests: max_in_flight,
        ..ServerLimits::default()
    };
    serve_with_limits(listener, args, stopping, runner, children, grace, limits);
}

/// Serve on `listener` with the limits given, until `stopping` is set.
#[cfg(test)]
fn serve_with_limits(
    listener: std::net::TcpListener,
    args: Arc<ServeArgs>,
    stopping: Arc<AtomicBool>,
    runner: Arc<RunRunner>,
    children: &Children,
    grace: Duration,
    limits: ServerLimits,
) {
    let service = routes::Service::new(args, runner, stopping, test_readiness(), limits);
    server::run_server(listener, Arc::new(service), children, grace).unwrap();
}

/// A readiness answer that always says ready, for tests of the server itself.
#[cfg(test)]
fn test_readiness() -> Arc<readiness::Readiness> {
    struct Always;
    impl readiness::ReadinessProbes for Always {
        fn configuration(&self) -> bool {
            true
        }
        fn secrets(&self, _: Duration) -> bool {
            true
        }
        fn control_store(&self, _: Duration) -> bool {
            true
        }
    }
    Arc::new(readiness::Readiness::new(
        Box::new(Always),
        Box::new(readiness::SystemReadinessClock),
        readiness::READINESS_CACHE_TTL,
    ))
}

fn resolve_run_idempotency_key(
    headers: &hyper::header::HeaderMap,
) -> Result<String, (u16, &'static [u8])> {
    let text = |name: &str| {
        headers
            .get(name)
            .map(|value| String::from_utf8_lossy(value.as_bytes()).into_owned())
    };
    let key = text("x-runnel-idempotency-key");
    let scheduled = headers
        .get_all("x-cloudscheduler")
        .iter()
        .any(|value| value.as_bytes().eq_ignore_ascii_case(b"true"));
    let idempotency_key = if scheduled {
        let Some(schedule_time) = text("x-cloudscheduler-scheduletime")
            .as_deref()
            .and_then(scheduled_idempotency_key)
        else {
            return Err((400, br#"{"code":"scheduler_occurrence_invalid"}"#));
        };
        if key
            .as_deref()
            .is_some_and(|provided| provided != schedule_time)
        {
            return Err((400, br#"{"code":"idempotency_key_conflict"}"#));
        }
        schedule_time
    } else {
        key.unwrap_or_else(|| Uuid::new_v4().to_string())
    };
    if !valid_idempotency_key(&idempotency_key) {
        return Err((400, br#"{"code":"idempotency_key_invalid"}"#));
    }
    Ok(idempotency_key)
}

#[allow(clippy::too_many_arguments)]
fn execute_run_http(
    scheduled: bool,
    idempotency_key: &str,
    args: &ServeArgs,
    slots: &RunSlots,
    runner: &Arc<RunRunner>,
    interval_policy: Option<&interval::IntervalPolicy>,
    stopping: &AtomicBool,
    clock: &dyn interval::ServeClock,
    on_event: Option<&(dyn Fn(&serde_json::Value) + Send + Sync)>,
) -> (u16, Vec<u8>) {
    if scheduled && let Some(policy) = interval_policy {
        return interval::run_interval_loop(
            policy,
            idempotency_key,
            args,
            slots,
            runner,
            stopping,
            clock,
            on_event,
        );
    }
    // The slot is back before the client has its answer, so a retry never meets its own run.
    let Some(_slot) = slots.try_acquire() else {
        return (503, br#"{"code":"service_busy"}"#.to_vec());
    };
    runner(idempotency_key, args)
}

/// The largest `POST /pubsub` body read. A notification names the objects of one commit and
/// carries no rows, so a longer body is refused before anything parses it.
const PUBSUB_ENVELOPE_LIMIT: usize = 64 * 1024;

/// The answer to a Pub/Sub push, from the run's own answer. A run that ends in failure answers
/// `502` on its first delivery, so the subscription redelivers the message. A redelivery finds the
/// stored outcome, marked `reused`. A stored failure or cancellation answers the same `502` for
/// every later delivery, until the message dead-letters, so it is acknowledged as
/// `run_already_failed` instead, and a process-scoped warning is logged for operators. The cursor
/// did not advance, so the next notification reads what this one did not commit.
pub(crate) fn pubsub_answer(status: u16, body: Vec<u8>) -> (u16, Vec<u8>) {
    let Ok(value) = serde_json::from_slice::<serde_json::Value>(&body) else {
        return (status, body);
    };
    let outcome = value["status"]
        .as_str()
        .filter(|outcome| matches!(*outcome, "failed" | "cancelled"));
    match outcome {
        Some(outcome) if status == 502 && value["reused"] == true => {
            log::emit(&redelivered_failure_event(outcome));
            let answer = serde_json::json!({
                "code": "run_already_failed",
                "run_id": value["run_id"],
            });
            (200, serde_json::to_vec(&answer).unwrap_or_default())
        }
        _ => (status, body),
    }
}

/// The warning for a redelivery answered `run_already_failed`. It names the stored outcome and
/// carries no run field: it describes the service's answer, and the run's own lifecycle events
/// carry its `run_id`.
fn redelivered_failure_event(outcome: &str) -> serde_json::Value {
    serde_json::json!({
        "severity": "WARNING",
        "message": "runnel_serve_pubsub_run_failed",
        "status": outcome,
        "code": "run_already_failed",
    })
}

/// The idempotency key of a Pub/Sub push envelope. Only `message.messageId` names the run. The
/// `data`, `attributes` and `subscription` fields are checked for shape. Trace attributes may
/// supply telemetry context, but no payload can choose the run.
fn pubsub_idempotency_key(body: &[u8]) -> Option<String> {
    let envelope: serde_json::Value = serde_json::from_slice(body).ok()?;
    let envelope = envelope.as_object()?;
    if envelope
        .get("subscription")
        .is_some_and(|value| !value.is_string())
    {
        return None;
    }
    let message = envelope.get("message")?.as_object()?;
    if message.get("data").is_some_and(|value| !value.is_string())
        || message.get("attributes").is_some_and(|value| {
            !value
                .as_object()
                .is_some_and(|map| map.values().all(serde_json::Value::is_string))
        })
    {
        return None;
    }
    let message_id = message
        .get("messageId")?
        .as_str()
        .filter(|id| !id.is_empty())?;
    let key = format!("pubsub-{message_id}");
    valid_idempotency_key(&key).then_some(key)
}

/// The run ID of `GET /status?run_id=<uuid>`, canonicalized; `None` unless the
/// request carries exactly that one UUID parameter.
fn status_run_id(url: &str) -> Option<String> {
    let query = url.strip_prefix("/status?")?;
    let value = query.strip_prefix("run_id=")?;
    (!value.contains('&'))
        .then(|| Uuid::parse_str(value).ok())
        .flatten()
        .map(|id| id.to_string())
}

/// The `limit` of `GET /status` without `run_id`: `Some(None)` for `/status`, `Some(Some(n))` for
/// `/status?limit=<n>`, and `None` for anything else. The list needs `runnel status` to take
/// `--limit` and to list the newest runs when it has no `--run-id`.
fn status_list_limit(url: &str) -> Option<Option<u64>> {
    if url == "/status" {
        return Some(None);
    }
    let value = url.strip_prefix("/status?limit=")?;
    (!value.contains('&'))
        .then(|| value.parse::<u64>().ok())
        .flatten()
        .map(Some)
}

/// Look a run up through `runnel status`, scoped to this service's pipeline
/// and destination. The service never reads the pointer itself.
fn execute_service_status(run_id: &str, args: &ServeArgs) -> (u16, Vec<u8>) {
    service_status(&["--run-id", run_id], args)
}

/// List the newest runs through `runnel status` without `--run-id`, scoped like
/// [`execute_service_status`]. `limit` is the child's own `--limit` (its default when `None`).
fn execute_service_status_list(limit: Option<u64>, args: &ServeArgs) -> (u16, Vec<u8>) {
    match limit {
        Some(limit) => service_status(&["--limit", &limit.to_string()], args),
        None => service_status(&[], args),
    }
}

fn service_status(selector: &[&str], args: &ServeArgs) -> (u16, Vec<u8>) {
    let Ok(exe) = std::env::current_exe() else {
        return (500, br#"{"code":"runtime_unavailable"}"#.to_vec());
    };
    let Some(pipeline) = args.pipeline.as_deref() else {
        return (500, br#"{"code":"RNL-CONFIGURATION-INVALID"}"#.to_vec());
    };
    let mut command = ProcessCommand::new(exe);
    runnel_core::serve_auth::remove_serve_variables(&mut command);
    command
        .arg("status")
        .args(selector)
        .arg("--json")
        .arg("--pipeline")
        .arg(pipeline);
    run_status_child(&mut command)
}

fn run_status_child(command: &mut ProcessCommand) -> (u16, Vec<u8>) {
    match command.stdin(Stdio::null()).output() {
        Ok(output) => project_status_output(output.status.code(), &output.stdout),
        Err(_) => (500, br#"{"code":"runtime_unavailable"}"#.to_vec()),
    }
}

/// Map `runnel status --json` to an HTTP answer: its exit code `0` carries the
/// run or the list of runs, `1` means the run is unknown, anything else is an opaque failure.
fn project_status_output(exit_code: Option<i32>, stdout: &[u8]) -> (u16, Vec<u8>) {
    match exit_code {
        Some(0)
            if serde_json::from_slice::<serde_json::Value>(stdout).is_ok_and(|v| v.is_object()) =>
        {
            (200, stdout.to_vec())
        }
        Some(1) => (404, br#"{"code":"run_not_found"}"#.to_vec()),
        _ => (502, br#"{"code":"status_unavailable"}"#.to_vec()),
    }
}

fn scheduled_idempotency_key(schedule_time: &str) -> Option<String> {
    use chrono::{DateTime, SecondsFormat, Utc};

    let occurrence = DateTime::parse_from_rfc3339(schedule_time)
        .ok()?
        .with_timezone(&Utc)
        .to_rfc3339_opts(SecondsFormat::AutoSi, true);
    let key = format!("scheduler:{occurrence}");
    valid_idempotency_key(&key).then_some(key)
}

fn execute_service_run(
    idempotency_key: &str,
    args: &ServeArgs,
    children: &Children,
) -> (u16, Vec<u8>) {
    let exe = match std::env::current_exe() {
        Ok(exe) => exe,
        Err(_) => {
            return (500, br#"{"code":"runtime_unavailable"}"#.to_vec());
        }
    };
    let Some(mut command) = run_command(exe, idempotency_key, args) else {
        return (400, br#"{"code":"RNL-CONFIGURATION-INVALID"}"#.to_vec());
    };
    match service_child_output(&mut command, children, |event| log::emit_relayed(&event)) {
        Ok(output) => {
            project_service_output(output.status.success(), &output.stdout, &output.stderr)
        }
        Err(_) => (500, br#"{"code":"runtime_unavailable"}"#.to_vec()),
    }
}

/// The one argument that hands `key` to a child, as `--idempotency-key=<key>`.
pub(super) fn idempotency_key_argument(key: &str) -> OsString {
    let mut argument = OsString::from("--idempotency-key=");
    argument.push(key);
    argument
}

/// The `runnel run` that serves one request, or `None` when the service has no complete input
/// configuration. Its memory options are this run's share of the service's.
fn run_command(exe: PathBuf, idempotency_key: &str, args: &ServeArgs) -> Option<ProcessCommand> {
    let mut command = ProcessCommand::new(exe);
    command.arg("run");
    // Startup has already loaded this Pipeline document, so the child receives exactly the
    // input the service accepted.
    command.arg("--pipeline").arg(args.pipeline.as_ref()?);
    // The child runs at this service's level. It takes it from the environment, not an argument,
    // so the argument list of a run child is unchanged.
    // One `--idempotency-key=<value>` argument: a key that starts with `-` is read as the value,
    // never as an option.
    command
        .arg(idempotency_key_argument(idempotency_key))
        .args(args.resources.child_args(args.max_active_runs))
        .args(args.webhook.child_args())
        .envs(child_environment(args.max_active_runs))
        .env("RUNNEL_LOG_LEVEL", log::level().as_str())
        .arg("--json")
        .stdin(Stdio::null());
    runnel_core::serve_auth::remove_serve_variables(&mut command);
    #[cfg(feature = "otel")]
    super::telemetry::trace_context::configure_child(&mut command);
    Some(command)
}

/// The structured events a `run` child writes that the service forwards to its own log. Every other
/// event of the child is dropped, so a child's free text never reaches the service log.
const FORWARDED_EVENTS: [&str; 15] = [
    "runnel_run_lifecycle",
    "runnel_run_terminal",
    "runnel_serve_backoff_skipped",
    "runnel_insecure_transport",
    "runnel_run_progress",
    "runnel_partition_retries",
    "runnel_quality_checks",
    "runnel_run_budget_refused",
    "runnel_run_dedup_refused",
    "runnel_iceberg_full_listing",
    "runnel_iceberg_publication_pending",
    "runnel_events_publication",
    "runnel_panic",
    "runnel_webhook_listening",
    "runnel_webhook_counters",
];

fn service_child_output(
    command: &mut ProcessCommand,
    children: &Children,
    forward: impl FnMut(serde_json::Value) + Send + 'static,
) -> std::io::Result<std::process::Output> {
    service_child_answer(command, children, forward).map(|(output, _)| output)
}

/// The same, with the child's last error answer (`{"code":"RNL-…"}`) that names the diagnostic
/// code of a failure, when it wrote one. The service reads the child's stderr itself, so the
/// `stderr` of the output stays empty.
fn service_child_answer(
    command: &mut ProcessCommand,
    children: &Children,
    mut forward: impl FnMut(serde_json::Value) + Send + 'static,
) -> std::io::Result<(std::process::Output, Option<String>)> {
    use std::io::BufRead;
    let mut child = command
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    let registered = children.register(child.id());
    let stderr = child.stderr.take().expect("stderr is piped");
    let logs = thread::spawn(move || {
        // The last error answer of the child, a `{"code":"RNL-…"}` line without an event name.
        let mut error_answer = None;
        for line in std::io::BufReader::new(stderr)
            .lines()
            .map_while(Result::ok)
        {
            let Ok(mut event) = serde_json::from_str::<serde_json::Value>(&line) else {
                continue;
            };
            if event.get("event").is_none()
                && event
                    .get("code")
                    .and_then(serde_json::Value::as_str)
                    .is_some_and(|code| code.starts_with("RNL-"))
            {
                error_answer = Some(line.clone());
            }
            let event_name = event["event"]
                .as_str()
                .or_else(|| event["message"].as_str())
                .unwrap_or_default();
            if !FORWARDED_EVENTS.contains(&event_name) {
                continue;
            }
            let is_progress = event_name == "runnel_run_progress";
            if let Some(fields) = event.as_object_mut() {
                fields.retain(|key, _| {
                    matches!(
                        key.as_str(),
                        "severity"
                            | "level"
                            | "event"
                            | "message"
                            | "run_id"
                            | "invocation_id"
                            | "attempt_id"
                            | "pipeline_id"
                            | "stream_index"
                            | "raw_path"
                            | "raw_name"
                            | "source_sha256"
                            | "stream_sha256"
                            | "phase"
                            | "state"
                            | "error_code"
                            | "error"
                            | "component"
                            | "step"
                            | "diagnostic"
                            | "transport_kind"
                            | "streams_selected"
                            | "output_objects"
                            | "duration_ms"
                            | "reused"
                            | "idle"
                            | "start_index"
                            | "failure_streak"
                            | "backoff_seconds"
                            | "execution_failure"
                            | "http_error"
                            | "panic_message"
                            | "panic_payload"
                            | "location"
                            | "execution_reference"
                            | "records"
                            | "pages"
                            | "checkpoints"
                            | "elapsed_seconds"
                            | "dt_partition_count"
                            | "dt_min"
                            | "dt_max"
                            | "dt_partitions"
                            | "dt_partitions_truncated"
                            | "files_reused"
                            | "files_stored"
                            | "files_skipped"
                            | "files_deferred"
                            | "files_failed"
                            | "files_expired"
                            | "windows_remaining"
                            | "partition_states_evicted"
                            | "partition_retries"
                            | "process_peak_rss_kib"
                            | "table"
                            | "reason"
                            | "published"
                            | "skipped"
                            | "skip_reason"
                            | "pending_runs"
                            | "pending_rows"
                            | "cursor_run_id"
                            | "resumed_from"
                            | "error_object"
                            | "pending"
                            | "insecure_http_hosts"
                            | "insecure_transport_warning"
                            | "webhook"
                    ) || (is_progress && key == "stream")
                });
                project_partition_warning(fields, "warning");
                project_error_fields(fields);
                project_partition_retry_fields(fields);
                forward(event);
            }
        }
        error_answer
    });
    let output = child.wait_with_output();
    // Out of the registry as soon as the child is reaped, before its id can be reused.
    drop(registered);
    let error_answer = logs.join().ok().flatten();
    output.map(|output| (output, error_answer))
}

/// Retry telemetry forwards only the closed counter names and unsigned counts, never partition
/// values or arbitrary fields a child might include alongside them.
fn project_partition_retry_fields(fields: &mut serde_json::Map<String, serde_json::Value>) {
    let Some(serde_json::Value::Object(mut report)) = fields.remove("partition_retries") else {
        return;
    };
    let dropped = report.remove("dropped");
    report.retain(|key, value| {
        matches!(
            key.as_str(),
            "retried" | "landed_late" | "owed" | "postponed" | "pending"
        ) && value.as_u64().is_some()
    });
    if let Some(serde_json::Value::Object(mut dropped)) = dropped {
        dropped.retain(|key, value| {
            matches!(key.as_str(), "retention" | "overflow" | "gone" | "disabled")
                && value.as_u64().is_some()
        });
        if !dropped.is_empty() {
            report.insert("dropped".into(), serde_json::Value::Object(dropped));
        }
    }
    fields.insert(
        "partition_retries".into(),
        serde_json::Value::Object(report),
    );
}

/// Reduces `http_error` and `error` to their forwarded keys, and keeps `component`, `step` and
/// `diagnostic` only when they are closed safe tokens. Values of another shape are dropped.
fn project_error_fields(fields: &mut serde_json::Map<String, serde_json::Value>) {
    for (key, keep) in [
        ("http_error", &HTTP_ERROR_FIELDS[..]),
        ("error", &["kind"][..]),
    ] {
        if let Some(serde_json::Value::Object(object)) = fields.remove(key) {
            let kept = object
                .into_iter()
                .filter(|(name, _)| keep.contains(&name.as_str()))
                .collect();
            fields.insert(key.into(), serde_json::Value::Object(kept));
        }
    }
    for key in ["component", "step", "diagnostic", "transport_kind"] {
        let valid = fields
            .get(key)
            .and_then(serde_json::Value::as_str)
            .is_some_and(runnel_core::sources::failure::is_safe_token);
        if !valid {
            fields.remove(key);
        }
    }
}

fn project_partition_warning(
    fields: &mut serde_json::Map<String, serde_json::Value>,
    warning_key: &str,
) {
    if fields
        .get("partition_states_evicted")
        .and_then(serde_json::Value::as_u64)
        .is_some_and(|count| count > 0)
    {
        fields.insert(
            warning_key.into(),
            serde_json::json!(runnel_core::execution::PARTITION_STATE_EVICTION_WARNING),
        );
    } else {
        fields.remove("partition_states_evicted");
    }
}

pub(crate) fn project_service_output(
    success: bool,
    stdout: &[u8],
    stderr: &[u8],
) -> (u16, Vec<u8>) {
    let raw = if stdout.is_empty() { stderr } else { stdout };
    // A run's answer is always its JSON. Output that is not JSON is a failure, even when the run
    // exited successfully.
    let Ok(mut value) = serde_json::from_slice::<serde_json::Value>(raw) else {
        return (502, br#"{"code":"execution_failed"}"#.to_vec());
    };
    let Some(object) = value.as_object_mut() else {
        return (502, br#"{"code":"execution_failed"}"#.to_vec());
    };
    if success {
        object.retain(|key, _| {
            matches!(
                key.as_str(),
                "run_id"
                    | "status"
                    | "reused"
                    | "idle"
                    | "published"
                    | "manifest"
                    | "outputs"
                    | "bigquery_outputs"
                    | "duckdb_outputs"
                    | "error_code"
                    | "code"
                    | "partition_states_evicted"
                    | "partition_retries"
            )
        });
        project_partition_warning(object, "partition_state_warning");
        if let Some(outputs) = object
            .get_mut("outputs")
            .and_then(serde_json::Value::as_array_mut)
        {
            for output in outputs {
                if let Some(fields) = output.as_object_mut() {
                    fields.retain(|key, _| {
                        matches!(
                            key.as_str(),
                            "stream" | "uri" | "generation" | "sha256" | "bytes" | "records"
                        )
                    });
                }
            }
        }
        if let Some(outputs) = object
            .get_mut("duckdb_outputs")
            .and_then(serde_json::Value::as_array_mut)
        {
            for output in outputs {
                if let Some(fields) = output.as_object_mut() {
                    fields.retain(|key, _| matches!(key.as_str(), "stream" | "table" | "records"));
                }
            }
        }
        if let Some(outputs) = object
            .get_mut("bigquery_outputs")
            .and_then(serde_json::Value::as_array_mut)
        {
            for output in outputs {
                if let Some(fields) = output.as_object_mut() {
                    fields.retain(|key, _| {
                        matches!(
                            key.as_str(),
                            "stream" | "project" | "dataset" | "table" | "records"
                        )
                    });
                }
            }
        }
        (
            200,
            serde_json::to_vec(&value)
                .unwrap_or_else(|_| br#"{"code":"execution_failed"}"#.to_vec()),
        )
    } else {
        if !object.contains_key("code")
            && let Some(code) = object.remove("error_code")
        {
            object.insert("code".into(), code);
        }
        object.retain(|key, _| matches!(key.as_str(), "code" | "run_id" | "status" | "reused"));
        if !object.contains_key("code") {
            object.insert("code".into(), serde_json::json!("execution_failed"));
        }
        (
            502,
            serde_json::to_vec(&value)
                .unwrap_or_else(|_| br#"{"code":"execution_failed"}"#.to_vec()),
        )
    }
}

#[cfg(test)]
#[path = "../../tests/unit/commands/serve/tests.rs"]
mod tests;

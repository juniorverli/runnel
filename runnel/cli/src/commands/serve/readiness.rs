//! `GET /readyz` of `runnel serve`: whether the service can run, not only whether it is up.
//!
//! Three checks, each named in the answer: the configuration of the connection still loads and
//! validates (the offline path of `runnel validate`, no network), the secret backend serves every
//! secret reference the connection declares (syntax, and a metadata call where the backend has one;
//! never a secret value), and the control store answers a bounded read of the connection's commit
//! pointer path (a pointer that exists or is absent are both fine). Results are cached for
//! [`READINESS_CACHE_TTL`], so a probe storm does not reach the backends.
use std::sync::{Mutex, PoisonError};
use std::time::{Duration, Instant};

/// How long a readiness answer is reused before the backends are asked again.
pub(super) const READINESS_CACHE_TTL: Duration = Duration::from_secs(5);

/// The bound on one backend call of a readiness check: a Secret Manager metadata call and a control
/// store read each get this long, so the whole check answers within a Cloud Run probe period.
pub(super) const READINESS_BACKEND_TIMEOUT: Duration = Duration::from_secs(2);

/// The clock of the cache: `Instant` in the service, a fake in the tests.
pub(super) trait ReadinessClock: Send + Sync {
    fn now(&self) -> Instant;
}

/// The wall clock.
pub(super) struct SystemReadinessClock;

impl ReadinessClock for SystemReadinessClock {
    fn now(&self) -> Instant {
        Instant::now()
    }
}

/// Why a secret reference or the control store was not usable. It carries nothing: the answer
/// names the check, never a reference, a bucket or an error text.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct CheckFailed;

/// The secret backend as readiness sees it: it never returns a value.
pub(super) trait SecretProbe: Send {
    /// Whether `reference` is usable now, within `timeout`.
    fn check(&mut self, reference: &str, timeout: Duration) -> Result<(), CheckFailed>;
}

/// The control store as readiness sees it: one bounded read.
pub(super) trait ControlProbe: Send {
    /// Read `path`. The object existing or being absent is `Ok`; an error or a timeout is not.
    fn read(&mut self, path: &str, timeout: Duration) -> Result<(), CheckFailed>;
}

/// The three checks, each answered `true` for `ok`.
pub(super) trait ReadinessProbes: Send + Sync {
    fn configuration(&self) -> bool;
    fn secrets(&self, timeout: Duration) -> bool;
    fn control_store(&self, timeout: Duration) -> bool;
}

/// What each check found.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Report {
    pub(super) configuration: bool,
    pub(super) secrets: bool,
    pub(super) control_store: bool,
}

impl Report {
    pub(super) fn ready(self) -> bool {
        self.configuration && self.secrets && self.control_store
    }

    /// The HTTP status: `200` when every check passed, else `503`.
    pub(super) fn status(self) -> u16 {
        if self.ready() { 200 } else { 503 }
    }

    /// `{"ready":…,"checks":{"configuration":"ok"|"fail","secrets":…,"control_store":…}}`. Nothing
    /// else is in it: no reference, path, bucket or error text.
    pub(super) fn body(self) -> Vec<u8> {
        let word = |ok: bool| if ok { "ok" } else { "fail" };
        format!(
            r#"{{"ready":{},"checks":{{"configuration":"{}","secrets":"{}","control_store":"{}"}}}}"#,
            self.ready(),
            word(self.configuration),
            word(self.secrets),
            word(self.control_store),
        )
        .into_bytes()
    }
}

struct Cached {
    at: Instant,
    report: Report,
}

/// The readiness answer of one service, cached.
pub(super) struct Readiness {
    probes: Box<dyn ReadinessProbes>,
    clock: Box<dyn ReadinessClock>,
    ttl: Duration,
    cached: Mutex<Option<Cached>>,
}

impl Readiness {
    pub(super) fn new(
        probes: Box<dyn ReadinessProbes>,
        clock: Box<dyn ReadinessClock>,
        ttl: Duration,
    ) -> Self {
        Self {
            probes,
            clock,
            ttl,
            cached: Mutex::new(None),
        }
    }

    /// The report of the last check when it is younger than the TTL, else a new one. The lock is
    /// held while the backends are asked, so concurrent probes share one check instead of each
    /// starting its own. Blocking: call it off the async runtime.
    pub(super) fn report(&self) -> Report {
        let mut cached = self.cached.lock().unwrap_or_else(PoisonError::into_inner);
        let now = self.clock.now();
        if let Some(entry) = cached.as_ref()
            && now.saturating_duration_since(entry.at) < self.ttl
        {
            return entry.report;
        }
        let report = Report {
            configuration: self.probes.configuration(),
            secrets: self.probes.secrets(READINESS_BACKEND_TIMEOUT),
            control_store: self.probes.control_store(READINESS_BACKEND_TIMEOUT),
        };
        // The clock is read again after the checks, so a slow check does not shorten the life of
        // its own answer.
        *cached = Some(Cached {
            at: self.clock.now(),
            report,
        });
        report
    }
}

/// The probes of a running service: a configuration check, the secret references the connection
/// declares, and its control store.
pub(super) struct LiveProbes<S, C> {
    configuration: Box<dyn Fn() -> bool + Send + Sync>,
    references: Vec<String>,
    secrets: Mutex<S>,
    control: Mutex<C>,
    pointer_path: String,
}

impl<S: SecretProbe, C: ControlProbe> LiveProbes<S, C> {
    pub(super) fn new(
        configuration: Box<dyn Fn() -> bool + Send + Sync>,
        references: Vec<String>,
        secrets: S,
        control: C,
        connection_id: &str,
    ) -> Self {
        Self {
            configuration,
            references,
            secrets: Mutex::new(secrets),
            control: Mutex::new(control),
            pointer_path: runnel_core::commit::pointer_path(connection_id),
        }
    }
}

impl<S: SecretProbe, C: ControlProbe> ReadinessProbes for LiveProbes<S, C> {
    fn configuration(&self) -> bool {
        (self.configuration)()
    }

    /// Every reference must pass, each within `timeout`; the first failure ends the check.
    fn secrets(&self, timeout: Duration) -> bool {
        let mut backend = self.secrets.lock().unwrap_or_else(PoisonError::into_inner);
        self.references
            .iter()
            .all(|reference| backend.check(reference, timeout).is_ok())
    }

    fn control_store(&self, timeout: Duration) -> bool {
        self.control
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .read(&self.pointer_path, timeout)
            .is_ok()
    }
}

/// The offline configuration check: the load `runnel serve` made at start, run again on the
/// files now on disk.
pub(super) fn configuration_check(
    args: std::sync::Arc<super::ServeArgs>,
) -> Box<dyn Fn() -> bool + Send + Sync> {
    Box::new(move || {
        super::load_selected_connection(args.connection.as_deref())
            .is_ok_and(|loaded| super::super::check_transform(&loaded).is_ok())
    })
}

/// The secret probe of the service: the build's secret composition.
pub(super) struct ComposedSecrets(Option<runnel_runtime::composition::Secrets>);

impl ComposedSecrets {
    /// `None` inside when the composition cannot start (an unreadable local secrets file): every
    /// reference then fails, and a connection with no reference still passes.
    pub(super) fn new() -> Self {
        Self(super::super::composition::secrets().ok())
    }
}

impl SecretProbe for ComposedSecrets {
    fn check(&mut self, reference: &str, timeout: Duration) -> Result<(), CheckFailed> {
        self.0
            .as_mut()
            .ok_or(CheckFailed)?
            .check_reference(reference, timeout)
            .map_err(|_| CheckFailed)
    }
}

/// Where the connection's commit pointer lives.
pub(super) enum ControlTarget {
    /// Any destination whose registered contract opens its commit control store via `open_control`.
    Connection {
        connection: std::path::PathBuf,
        configured_bucket: Option<String>,
    },
    /// A local directory target constructed directly by readiness unit tests.
    #[cfg(all(test, feature = "localfs"))]
    Directory(std::path::PathBuf),
}

/// The control store of the service: one target per service, opened read-only per probe so no
/// single-writer lock (such as DuckDB's) or stale database connection is held while idle.
pub(super) struct ControlStore {
    target: Option<ControlTarget>,
}

impl ControlStore {
    /// `None` for a configuration that names no control store: the check then always fails.
    pub(super) fn new(target: Option<ControlTarget>) -> Self {
        Self { target }
    }
}

/// One bounded read of `path` through any commit control store.
pub(super) fn read_pointer(
    store: &mut impl runnel_core::commit::CommitControlPort,
    path: &str,
    timeout: Duration,
) -> Result<(), CheckFailed> {
    store
        .read(path, timeout)
        .map(|_| ())
        .map_err(|_| CheckFailed)
}

impl ControlProbe for ControlStore {
    fn read(&mut self, path: &str, timeout: Duration) -> Result<(), CheckFailed> {
        match self.target.as_ref().ok_or(CheckFailed)? {
            ControlTarget::Connection {
                connection,
                configured_bucket,
            } => {
                let loaded = super::load_selected_connection(Some(connection.as_path()))
                    .map_err(|_| CheckFailed)?;
                let mut secrets = runnel_runtime::composition::LazySecrets::default();
                let request = runnel_core::destinations::ControlRequest {
                    loaded: &loaded,
                    secrets: &mut secrets,
                    configured_bucket: configured_bucket.clone(),
                    access: runnel_core::destinations::ControlAccess::ReadOnly,
                };
                match runnel_core::destinations::open_control(request) {
                    // A control store not yet initialized by a first run holds no pointer yet.
                    Ok(None) => Ok(()),
                    Ok(Some(mut store)) => read_pointer(&mut store, path, timeout),
                    Err(_) => Err(CheckFailed),
                }
            }
            #[cfg(all(test, feature = "localfs"))]
            ControlTarget::Directory(directory) => {
                let mut store = runnel_local::LocalObjectStore::new(directory.clone())
                    .map_err(|_| CheckFailed)?;
                read_pointer(&mut store, path, timeout)
            }
        }
    }
}

/// Locate the service Connection whose registered contract opens the control store.
pub(super) fn control_target(
    loaded: &runnel_core::ValidatedConfiguration,
    args: &super::ServeArgs,
) -> Option<ControlTarget> {
    if !runnel_core::destinations::supports_control_store(&loaded.destination_type) {
        return None;
    }
    let configured_bucket = std::env::var("RUNNEL_CONTROL_BUCKET").ok();
    super::super::destination_control_bucket(&loaded.destination_type, configured_bucket.clone())
        .ok()?;
    let connection = args.connection.clone()?;
    Some(ControlTarget::Connection {
        connection,
        configured_bucket,
    })
}

#[cfg(test)]
#[path = "../../../tests/unit/commands/serve/readiness_tests.rs"]
mod tests;

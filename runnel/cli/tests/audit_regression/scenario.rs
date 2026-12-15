//! One scenario of the battery: a directory with the documents of a pipeline, its own
//! loopback source, its own fake Cloud Storage when the destination is `gcs`, and the `runnel`
//! binary run in it. It replaces the shell harness.
//!
//! No real cloud: the child's environment is cleared; `HOME` is an empty directory, the Google
//! and AWS credential variables name files that do not exist, the metadata server is a closed
//! port, and the GCS client is bound to the loopback endpoint of the fake.

use super::fake_gcs::FakeGcs;
use super::recon::{Recon, Store, reconcile};
use super::source::{MockSource, Phase};
use serde_json::Value;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

static NEXT: AtomicUsize = AtomicUsize::new(0);

pub const BUCKET: &str = "audit-battery";

/// The port the fixture documents name; a scenario replaces it by the port of its source.
const FIXTURE_HOST: &str = "127.0.0.1:18081";

/// How long after the death of a run its 90 s lease (plus 2 s of tolerated clock skew) is
/// surely over. The first harness waited 100 s.
const LEASE_WAIT: Duration = Duration::from_secs(100);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Backend {
    /// The `local` destination: a directory.
    Local,
    /// The `gcs` destination in the `staging` layout, on the fake.
    Gcs,
}

pub const BACKENDS: [Backend; 2] = [Backend::Local, Backend::Gcs];

/// The documents of a pipeline, under `tests/fixtures/audit-battery/`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fixture {
    /// The native manifest: incremental, append.
    Native,
    /// The same source as an Airbyte low-code manifest, converted by the importer before it runs.
    #[cfg_attr(not(feature = "airbyte-import"), allow(dead_code))]
    Airbyte,
    /// Full refresh with overwrite, bearer token from `FASE1_SECRET`.
    Bearer,
    /// Full refresh with overwrite, API key in the URL from `FASE1_SECRET`.
    UrlKey,
}

impl Fixture {
    fn dir(self) -> &'static str {
        match self {
            Self::Native => "native",
            Self::Airbyte => "airbyte",
            Self::Bearer => "bearer",
            Self::UrlKey => "urlkey",
        }
    }
}

/// The result of one finished `runnel` invocation.
#[derive(Debug)]
pub struct Outcome {
    pub exit: Option<i32>,
    pub stdout: String,
    pub stderr: String,
}

impl Outcome {
    /// The JSON result on stdout, or `Null` when there is none.
    pub fn json(&self) -> Value {
        serde_json::from_str(self.stdout.trim()).unwrap_or(Value::Null)
    }

    pub fn status(&self) -> String {
        self.json()["status"].as_str().unwrap_or("").to_owned()
    }

    pub fn reused(&self) -> bool {
        self.json()["reused"].as_bool().unwrap_or(false)
    }

    /// The run found nothing new: it committed nothing and released its lease.
    pub fn idle(&self) -> bool {
        self.json()["idle"].as_bool().unwrap_or(false)
    }

    /// The records of the outputs the result lists.
    pub fn records(&self) -> u64 {
        self.json()["outputs"]
            .as_array()
            .map(|outputs| {
                outputs
                    .iter()
                    .map(|output| output["records"].as_u64().unwrap_or(0))
                    .sum()
            })
            .unwrap_or(0)
    }

    #[cfg_attr(not(feature = "airbyte-import"), allow(dead_code))]
    pub fn output_objects(&self) -> usize {
        self.json()["outputs"].as_array().map_or(0, Vec::len)
    }

    /// Every error code and diagnostic of the invocation: `error_code` and `code` of the result,
    /// and `code`, `error_code` and `diagnostic` of each JSON line on stderr.
    pub fn codes(&self) -> Vec<String> {
        let mut codes = Vec::new();
        let mut push = |value: &Value| {
            if let Some(code) = value.as_str()
                && !codes.iter().any(|known| known == code)
            {
                codes.push(code.to_owned());
            }
        };
        let result = self.json();
        push(&result["error_code"]);
        // A failed `--json` run prints its error document on stdout: the code, and the codes of
        // the diagnostics it carries.
        push(&result["code"]);
        for diagnostic in result["diagnostics"].as_array().into_iter().flatten() {
            push(&diagnostic["code"]);
        }
        for line in self.stderr.lines() {
            if let Ok(event) = serde_json::from_str::<Value>(line) {
                push(&event["code"]);
                push(&event["error_code"]);
                push(&event["diagnostic"]);
            }
        }
        codes
    }

    pub fn has_code(&self, code: &str) -> bool {
        self.codes().iter().any(|known| known == code)
    }

    /// Assert a succeeded run that executed (not a reused result) and return it.
    #[track_caller]
    pub fn assert_succeeded(&self, context: &str) -> &Self {
        assert_eq!(self.exit, Some(0), "{context}: {self:?}");
        assert_eq!(self.status(), "succeeded", "{context}: {self:?}");
        self
    }

    /// Assert the exit code of a run refused because another holds the pipeline (75) and its code.
    #[track_caller]
    pub fn assert_retry_later(&self, code: &str, context: &str) -> &Self {
        assert_eq!(self.exit, Some(75), "{context}: {self:?}");
        assert!(self.has_code(code), "{context}: no {code}: {self:?}");
        self
    }

    /// Assert the exit code of a failed run (3) and one of its codes.
    #[track_caller]
    pub fn assert_failed_with(&self, code: &str, context: &str) -> &Self {
        assert_eq!(self.exit, Some(3), "{context}: {self:?}");
        assert!(self.has_code(code), "{context}: no {code}: {self:?}");
        self
    }
}

/// A `runnel` process still running, with its output going to files of the scenario.
pub struct Running {
    child: Child,
    stdout: PathBuf,
    stderr: PathBuf,
    /// When the process was killed, for the wait of its lease.
    pub killed_at: Option<Instant>,
}

impl Running {
    fn signal(&self, signal: nix::sys::signal::Signal) {
        let pid = nix::unistd::Pid::from_raw(self.child.id() as i32);
        nix::sys::signal::kill(pid, signal).expect("signal the run");
    }

    /// Suspend the process (SIGSTOP): a writer that stops while it holds the lease.
    pub fn suspend(&self) {
        self.signal(nix::sys::signal::Signal::SIGSTOP);
    }

    /// Resume a suspended process (SIGCONT).
    #[allow(dead_code)]
    pub fn resume(&self) {
        self.signal(nix::sys::signal::Signal::SIGCONT);
    }

    /// Kill the process (SIGKILL) and reap it.
    pub fn kill(&mut self) {
        self.child.kill().expect("kill the run");
        self.child.wait().expect("reap the run");
        self.killed_at = Some(Instant::now());
    }

    /// True when the process has already ended.
    pub fn ended(&mut self) -> bool {
        self.child.try_wait().expect("poll the run").is_some()
    }

    /// Wait for the process and return its outcome.
    pub fn finish(mut self) -> Outcome {
        let status = self.child.wait().expect("wait for the run");
        Outcome {
            exit: status.code(),
            stdout: std::fs::read_to_string(&self.stdout).unwrap_or_default(),
            stderr: std::fs::read_to_string(&self.stderr).unwrap_or_default(),
        }
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

pub struct Scenario {
    #[cfg_attr(not(feature = "airbyte-import"), allow(dead_code))]
    pub name: String,
    pub dir: PathBuf,
    pub backend: Backend,
    pub pipeline: String,
    pub source: MockSource,
    pub gcs: Option<FakeGcs>,
    /// The loopback endpoint of an external Cloud Storage server (the floci-gcp emulator) that
    /// stands in for the fake: set by [`Scenario::on_emulator`], `None` otherwise.
    external: Option<String>,
    /// The destination prefix in the bucket (`gcs`) or the directory of the store (`local`).
    prefix: String,
    /// The id of the bundle's manifest, set by [`Scenario::install`].
    manifest: String,
    spawned: AtomicUsize,
}

/// The bundle of a fixture: `pipelines/pipeline.yaml` and `manifests/<id>/manifest.yaml`.
fn fixture_bundle(fixture: Fixture) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/audit-battery")
        .join(fixture.dir())
}

fn read_text(path: &Path) -> String {
    std::fs::read_to_string(path).unwrap_or_else(|error| panic!("{}: {error}", path.display()))
}

impl Scenario {
    /// A scenario named `name` on `backend` with the documents of `fixture`.
    pub fn new(name: &str, backend: Backend, fixture: Fixture) -> Self {
        Self::with_destination(name, backend, fixture, &[])
    }

    /// The same, with `extra` lines appended to the destination document.
    pub fn with_destination(
        name: &str,
        backend: Backend,
        fixture: Fixture,
        extra: &[&str],
    ) -> Self {
        Self::build(name, backend, fixture, extra, None)
    }

    /// A `gcs` scenario against the Cloud Storage emulator at `endpoint` instead of the fake. Its
    /// destination prefix is unique to the scenario and its objects are removed when it ends. The
    /// fake's fault rules and request log do not exist here, so only scenarios that need neither
    /// can use it.
    pub fn on_emulator(name: &str, endpoint: &str, fixture: Fixture) -> Self {
        ensure_emulator_bucket(endpoint);
        Self::build(name, Backend::Gcs, fixture, &[], Some(endpoint.to_owned()))
    }

    fn build(
        name: &str,
        backend: Backend,
        fixture: Fixture,
        extra: &[&str],
        external: Option<String>,
    ) -> Self {
        let dir = scenario_dir(name);
        let source = MockSource::start();
        let gcs = (backend == Backend::Gcs && external.is_none()).then(FakeGcs::start);
        let prefix = match external {
            Some(_) => format!(
                "{name}-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ),
            None => name.to_owned(),
        };
        let mut scenario = Self {
            name: name.to_owned(),
            dir,
            backend,
            pipeline: String::new(),
            manifest: String::new(),
            source,
            gcs,
            external,
            prefix,
            spawned: AtomicUsize::new(0),
        };
        scenario.install(fixture);
        scenario.write_destination(extra);
        scenario
    }

    /// The manifest of the scenario's bundle, beside its `pipelines` folder.
    pub fn manifest_path(&self) -> PathBuf {
        self.dir
            .join("../manifests")
            .join(&self.manifest)
            .join("manifest.yaml")
    }

    /// Copy the manifest and the Pipeline of `fixture`, pointed at this scenario's source. The
    /// fixture's Pipeline has no destination block: [`Scenario::write_destination`] adds it.
    pub fn install(&mut self, fixture: Fixture) {
        let host = format!("127.0.0.1:{}", self.source.port());
        let bundle = fixture_bundle(fixture);
        let manifests: Vec<_> = std::fs::read_dir(bundle.join("manifests"))
            .unwrap()
            .flatten()
            .collect();
        assert_eq!(manifests.len(), 1, "a fixture bundle has one manifest");
        self.manifest = manifests[0].file_name().to_string_lossy().into_owned();
        let manifest = self.manifest_path();
        std::fs::create_dir_all(manifest.parent().unwrap()).unwrap();
        let manifest_text =
            read_text(&manifests[0].path().join("manifest.yaml")).replace(FIXTURE_HOST, &host);
        // The Airbyte fixture is importer input: what runs is the manifest the importer makes.
        let manifest_text = if fixture == Fixture::Airbyte {
            crate::native::native_text(&manifest_text)
        } else {
            manifest_text
        };
        std::fs::write(&manifest, manifest_text).unwrap();
        let mut text =
            read_text(&bundle.join("pipelines/pipeline.yaml")).replace(FIXTURE_HOST, &host);
        // The prefix below the bucket is the pipeline's, in its `output` block.
        if self.backend == Backend::Gcs {
            assert!(
                text.contains("output:\n"),
                "the fixture has an output block"
            );
            text = text.replacen(
                "output:\n",
                &format!("output:\n  prefix: {}\n", self.prefix),
                1,
            );
        }
        self.pipeline = text
            .lines()
            .find_map(|line| line.strip_prefix("id: "))
            .expect("a pipeline id")
            .trim()
            .to_owned();
        std::fs::write(self.dir.join("pipeline.yaml"), text).unwrap();
    }

    /// Adds the destination block of the backend to the Pipeline; each line of `extra` is one
    /// more value of its configuration.
    fn write_destination(&self, extra: &[&str]) {
        let mut text = String::from("destination:\n");
        match self.backend {
            Backend::Local => text.push_str("  manifest: local\n  config:\n    path: data\n"),
            Backend::Gcs => text.push_str(&format!(
                "  manifest: gcs\n  config:\n    bucket: {BUCKET}\n"
            )),
        }
        text.push_str("    format: parquet\n");
        for line in extra {
            text.push_str("    ");
            text.push_str(line);
            text.push('\n');
        }
        self.edit("pipeline.yaml", "streams:\n", &format!("{text}streams:\n"));
    }

    /// Replace `from` by `to` in `document` (`pipeline.yaml`, or `manifest.yaml` for the
    /// manifest of the bundle); panics when `from` is not there.
    pub fn edit(&self, document: &str, from: &str, to: &str) {
        let path = match document {
            "manifest.yaml" => self.manifest_path(),
            _ => self.dir.join(document),
        };
        let text = std::fs::read_to_string(&path).unwrap();
        assert!(text.contains(from), "{document} has no {from:?}");
        std::fs::write(path, text.replacen(from, to, 1)).unwrap();
    }

    /// Point the pipeline at another prefix of the `gcs` bucket.
    pub fn set_prefix(&mut self, prefix: &str) {
        self.edit(
            "pipeline.yaml",
            &format!("  prefix: {}\n", self.prefix),
            &format!("  prefix: {prefix}\n"),
        );
        self.prefix = prefix.to_owned();
    }

    pub fn prefix(&self) -> &str {
        &self.prefix
    }

    pub fn fake(&self) -> &FakeGcs {
        self.gcs.as_ref().expect("a gcs scenario")
    }

    /// The `runnel` command in the scenario directory, with the isolated environment.
    pub fn command(&self, envs: &[(&str, &str)]) -> Command {
        let mut command = isolated_command(&self.dir);
        if let Some(fake) = &self.gcs {
            command.env("RUNNEL_GCS_LOOPBACK_ENDPOINT", fake.endpoint());
        }
        if let Some(endpoint) = &self.external {
            command.env("RUNNEL_GCS_LOOPBACK_ENDPOINT", endpoint);
        }
        for (name, value) in envs {
            command.env(name, value);
        }
        command
    }

    /// Run `runnel` with exactly `args` and wait for it.
    pub fn exec(&self, envs: &[(&str, &str)], args: &[&str]) -> Outcome {
        let output = self
            .command(envs)
            .args(args)
            .stdin(Stdio::null())
            .output()
            .expect("run runnel");
        Outcome {
            exit: output.status.code(),
            stdout: String::from_utf8_lossy(&output.stdout).into_owned(),
            stderr: String::from_utf8_lossy(&output.stderr).into_owned(),
        }
    }

    fn prepare_run_args(&self, args: &[&str]) -> Vec<String> {
        let mut limits = Vec::new();
        let mut resources = Vec::new();
        let mut rest = Vec::new();
        let mut idx = 0;
        while idx < args.len() {
            let arg = args[idx];
            let (flag, inline_val) = match arg.split_once('=') {
                Some((f, v)) => (f, Some(v)),
                None => (arg, None),
            };
            let limit_key = match flag {
                "--max-requests" => Some("max_requests"),
                "--max-pages" => Some("max_pages"),
                "--max-records" => Some("max_records"),
                "--max-response-bytes" => Some("max_response_bytes"),
                "--max-total-bytes" => Some("max_total_bytes"),
                "--max-partitions" => Some("max_partitions"),
                "--max-retries" => Some("max_retries"),
                "--max-retry-delay-seconds" => Some("max_retry_delay_seconds"),
                "--deadline-seconds" => Some("deadline_seconds"),
                _ => None,
            };
            let resource_key = match flag {
                "--batch-records" => Some("batch_records"),
                "--batch-bytes" => Some("batch_bytes"),
                "--record-bytes" => Some("record_bytes"),
                "--parent-cache-bytes" => Some("parent_cache_bytes"),
                _ => None,
            };
            if let Some(key) = limit_key {
                let val = inline_val.unwrap_or_else(|| {
                    idx += 1;
                    args[idx]
                });
                limits.push((key, val));
            } else if let Some(key) = resource_key {
                let val = inline_val.unwrap_or_else(|| {
                    idx += 1;
                    args[idx]
                });
                resources.push((key, val));
            } else {
                rest.push(arg.to_owned());
            }
            idx += 1;
        }
        let pipeline_file = if limits.is_empty() && resources.is_empty() {
            "pipeline.yaml".to_owned()
        } else {
            let n = self.spawned.fetch_add(1, Ordering::Relaxed);
            let name = format!("pipeline-run-{n}.yaml");
            let mut text = std::fs::read_to_string(self.dir.join("pipeline.yaml"))
                .expect("read pipeline.yaml");
            if !text.ends_with('\n') {
                text.push('\n');
            }
            if !limits.is_empty() {
                text.push_str("limits:\n");
                for (k, v) in limits {
                    text.push_str(&format!("  {k}: {v}\n"));
                }
            }
            if !resources.is_empty() {
                text.push_str("resources:\n");
                for (k, v) in resources {
                    text.push_str(&format!("  {k}: {v}\n"));
                }
            }
            std::fs::write(self.dir.join(&name), text).expect("write per-run pipeline");
            name
        };
        let mut all = vec![
            "run".to_owned(),
            "--pipeline".to_owned(),
            pipeline_file,
            "--json".to_owned(),
        ];
        all.extend(rest);
        all
    }

    /// `runnel run --pipeline pipeline.yaml --json` plus `args`.
    pub fn run(&self, args: &[&str]) -> Outcome {
        let prepared = self.prepare_run_args(args);
        let refs: Vec<&str> = prepared.iter().map(String::as_str).collect();
        self.exec(&[], &refs)
    }

    /// The same with extra environment variables.
    pub fn run_env(&self, envs: &[(&str, &str)], args: &[&str]) -> Outcome {
        let prepared = self.prepare_run_args(args);
        let refs: Vec<&str> = prepared.iter().map(String::as_str).collect();
        self.exec(envs, &refs)
    }

    /// `runnel run` with idempotency key `key`.
    pub fn run_key(&self, key: &str) -> Outcome {
        self.run(&["--idempotency-key", key])
    }

    /// Start `runnel run` plus `args` and return while it runs.
    pub fn spawn(&self, args: &[&str]) -> Running {
        let prepared = self.prepare_run_args(args);
        let n = self.spawned.fetch_add(1, Ordering::Relaxed);
        let stdout = self.dir.join(format!("spawned-{n}.out"));
        let stderr = self.dir.join(format!("spawned-{n}.err"));
        let child = self
            .command(&[])
            .args(&prepared)
            .stdin(Stdio::null())
            .stdout(std::fs::File::create(&stdout).unwrap())
            .stderr(std::fs::File::create(&stderr).unwrap())
            .spawn()
            .expect("start runnel");
        Running {
            child,
            stdout,
            stderr,
            killed_at: None,
        }
    }

    pub fn spawn_key(&self, key: &str) -> Running {
        self.spawn(&["--idempotency-key", key])
    }

    /// The directory of the `local` destination.
    pub fn local_store(&self) -> PathBuf {
        self.dir.join("data")
    }

    /// The objects of the destination as they are now.
    pub fn store(&self) -> Store {
        match (&self.gcs, &self.external) {
            (Some(fake), _) => Store::gcs(fake.objects(BUCKET), &self.prefix),
            (None, Some(endpoint)) => {
                Store::gcs(emulator_objects(endpoint, &self.prefix), &self.prefix)
            }
            (None, None) => Store::local(&self.local_store()),
        }
    }

    /// Reconcile the destination against the rows of `expected`.
    pub fn recon(&self, expected: Phase) -> Recon {
        reconcile(&self.store(), &self.pipeline, expected)
    }

    /// Prepare the common starting point of the failure scenarios: phase A committed with key
    /// `lote-1` (25 rows, cursor 2026-01-26), then the source moves to phase B.
    pub fn commit_phase_a_then_b(&self) {
        self.source.set_phase(Phase::A);
        self.run_key("lote-1").assert_succeeded("the phase A run");
        let recon = self.recon(Phase::A);
        recon.assert_no_loss("phase A");
        assert_eq!(
            (recon.rows, recon.cursor.as_deref()),
            (25, Some("2026-01-26"))
        );
        self.source.set_phase(Phase::B);
    }
}

impl Drop for Scenario {
    fn drop(&mut self) {
        if let Some(endpoint) = &self.external {
            remove_emulator_objects(endpoint, &self.prefix);
        }
        // A failed scenario keeps its directory for diagnosis.
        if !std::thread::panicking() {
            let _ = std::fs::remove_dir_all(&self.dir);
        }
    }
}

/// The `runnel` command run in `dir` with a cleared environment that can reach no cloud: `HOME`
/// is `dir/home`, the Google and AWS credential variables name a file that does not exist and
/// the metadata server is a closed port. Only the loader path variables pass through.
pub fn isolated_command(dir: &Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_runnel"));
    command.current_dir(dir).env_clear();
    for name in [
        "PATH",
        "TMPDIR",
        "DYLD_LIBRARY_PATH",
        "DYLD_FALLBACK_LIBRARY_PATH",
        "LD_LIBRARY_PATH",
    ] {
        if let Some(value) = std::env::var_os(name) {
            command.env(name, value);
        }
    }
    let home = dir.join("home");
    let nowhere = home.join("missing.json");
    command
        .env("HOME", &home)
        .env("XDG_CONFIG_HOME", home.join(".config"))
        .env("CLOUDSDK_CONFIG", home.join("gcloud"))
        .env("GOOGLE_APPLICATION_CREDENTIALS", &nowhere)
        .env("GCE_METADATA_HOST", "127.0.0.1:9")
        .env("NO_GCE_CHECK", "true")
        .env("AWS_SHARED_CREDENTIALS_FILE", &nowhere)
        .env("AWS_CONFIG_FILE", &nowhere)
        .env("AWS_EC2_METADATA_DISABLED", "true");
    command
}

/// A new empty directory for one scenario, with the `home` the isolated command points at.
pub fn scenario_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "runnel-battery-{name}-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = std::fs::remove_dir_all(&dir);
    // The scenario directory is the `pipelines` folder of a bundle, so that the Pipeline
    // finds `manifests/<id>/manifest.yaml` beside it.
    let dir = dir.join("pipelines");
    std::fs::create_dir_all(dir.join("home")).unwrap();
    dir.canonicalize().unwrap()
}

/// Sleep until the lease of a run that died at `since` is over.
pub fn wait_lease_expiry(since: Instant) {
    let end = since + LEASE_WAIT;
    let now = Instant::now();
    if end > now {
        std::thread::sleep(end - now);
    }
}

/// Wait until `condition` holds; false when it did not within `timeout`.
pub fn wait_until(timeout: Duration, mut condition: impl FnMut() -> bool) -> bool {
    let end = Instant::now() + timeout;
    while Instant::now() < end {
        if condition() {
            return true;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    false
}

const EMULATOR_TIMEOUT: Duration = Duration::from_secs(60);

/// One HTTP/1.1 request to the emulator at `endpoint` (`http://127.0.0.1:<port>`) and the status
/// code of its answer. Only the status matters to the setup, so no HTTP client is needed.
pub fn emulator_request(endpoint: &str, method: &str, path: &str, body: &str) -> u16 {
    use std::io::{Read, Write};
    let host = endpoint.strip_prefix("http://").expect("an http endpoint");
    let mut stream = std::net::TcpStream::connect(host).expect("connect to the emulator");
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    write!(
        stream,
        "{method} {path} HTTP/1.1\r\nHost: {host}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
    .unwrap();
    let mut answer = String::new();
    let _ = stream.read_to_string(&mut answer);
    answer
        .split_whitespace()
        .nth(1)
        .and_then(|code| code.parse().ok())
        .expect("an HTTP status line")
}

/// Create the shared bucket of the battery in the emulator; one that exists already is kept.
fn ensure_emulator_bucket(endpoint: &str) {
    let status = emulator_request(
        endpoint,
        "POST",
        "/storage/v1/b?project=runnel-test",
        &format!("{{\"name\":\"{BUCKET}\"}}"),
    );
    assert!(
        status == 200 || status == 409,
        "creating the bucket answered {status}"
    );
}

/// Every object of the battery's bucket under `prefix` in the emulator: name, generation and body,
/// read through the real client.
fn emulator_objects(endpoint: &str, prefix: &str) -> BTreeMap<String, (i64, Vec<u8>)> {
    use runnel_gcs_client::{GoogleStorageClient, StorageClient};
    let mut client = GoogleStorageClient::loopback(endpoint).expect("a loopback client");
    client
        .list_sized_objects(BUCKET, &format!("{prefix}/"), usize::MAX, EMULATOR_TIMEOUT)
        .expect("list the objects of the destination")
        .into_iter()
        .map(|object| {
            let body = client
                .read_generation(
                    BUCKET,
                    &object.path,
                    object.generation,
                    64 << 20,
                    EMULATOR_TIMEOUT,
                )
                .expect("read a listed object")
                .unwrap_or_else(|| panic!("{} is listed but gone", object.path));
            (object.path, (object.generation as i64, body))
        })
        .collect()
}

/// Remove the objects a scenario left under `prefix`, so that the shared bucket does not grow.
fn remove_emulator_objects(endpoint: &str, prefix: &str) {
    use runnel_gcs_client::{GoogleStorageClient, StorageClient};
    let Ok(mut client) = GoogleStorageClient::loopback(endpoint) else {
        return;
    };
    if let Ok(listed) =
        client.list_sized_objects(BUCKET, &format!("{prefix}/"), usize::MAX, EMULATOR_TIMEOUT)
    {
        for object in listed {
            let _ =
                client.delete_generation(BUCKET, &object.path, object.generation, EMULATOR_TIMEOUT);
        }
    }
}

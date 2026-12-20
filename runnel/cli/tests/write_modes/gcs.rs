//! The `gcs` destination in the write-mode suite, once for each file format its manifest lists, over
//! a real Cloud Storage client and the floci-gcp emulator, through the shipped `runnel` binary.
//!
//! The formats come from `destinations/gcs/manifest.yaml` (`formats`), the list the product itself
//! keeps: a format added there is run by every scenario below without a change to this file, and a
//! format this file cannot read back fails with the one place to extend (`read_format`).
//!
//! Guarantee class: `Atomic`. One conditional write of the commit pointer (`if-generation-match`)
//! makes the verified objects and the state visible together. A run stops before its commit through
//! `RUNNEL_TEST_ABORT_AT=after_upload`, which kills the process after its first staged upload, as a
//! crashed instance would die. The dead run still holds the lease of the pointer, so the resume is
//! a separate test that waits for it (`full_gcs_resumes_after_a_crash`).
//!
//! Every test is `#[ignore]`d and returns early, printing `: skipped, `, unless
//! `RUNNEL_TEST_FLOCI_GCP` is set, as the other emulator proofs do. The `gcs-emulator` job of the
//! Gate sets it (`.github/workflows/gate.yml`, which pins how many tests ran) and so does
//! `dev/scripts/test-gcs-emulator.sh`. The emulator is a third-party implementation: a pass shows
//! that the one contract holds over the store's protocol against a server Runnel did not write, and
//! says nothing about Google's service.
//!
//! One bucket for each format of each test and one prefix for each pair and scenario, so that
//! scenarios running side by side share nothing but the emulator.

use std::io::{Read, Write};
use std::net::TcpStream;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use runnel_core::commit::{
    CommitControlPort, ObjectRef, PreparedCommitRecord, ViewCursor, pointer_path,
    read_view_increment,
};
use runnel_core::execution::DestinationFormat;
use runnel_core::mapping::OutputIdentity;
use runnel_gcs::GcsObjectStore;
use runnel_gcs_client::GoogleStorageClient;
use serde_json::Value;

use crate::driver::{self, Workspace};
use crate::suite::{
    GuaranteeClass, Harness, PAIRS, PIPELINE_ID, Pair, RunReport, RunRequest, STREAM, Seen, Source,
    resume_after_crash, run_scenario,
};

const TIMEOUT: Duration = Duration::from_secs(30);
/// How long a run that died holds the lease of the commit pointer, and a little more.
const LEASE_WAIT: Duration = Duration::from_secs(100);
/// The variable that points a `runnel` process at a loopback endpoint instead of Cloud Storage.
const LOOPBACK_ENDPOINT: &str = "RUNNEL_GCS_LOOPBACK_ENDPOINT";

static NEXT: AtomicUsize = AtomicUsize::new(0);

/// The endpoint of the emulator, or `None` (and a line that the script counts as a skip) when the
/// test was not started with one.
fn emulator(test: &str) -> Option<String> {
    if std::env::var_os("RUNNEL_TEST_FLOCI_GCP").is_none() {
        eprintln!("{test}: skipped, no floci-gcp emulator");
        return None;
    }
    Some(
        std::env::var("RUNNEL_FLOCI_GCP_ENDPOINT")
            .unwrap_or_else(|_| "http://127.0.0.1:4588".to_owned()),
    )
}

/// A bucket of its own on the emulator.
fn create_bucket(endpoint: &str) -> String {
    let millis = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("the clock is after 1970")
        .as_millis();
    let name = format!(
        "wm-gcs-{}-{millis}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    );
    let authority = endpoint.trim_start_matches("http://").trim_end_matches('/');
    let body = format!(r#"{{"name":"{name}"}}"#);
    let mut socket = TcpStream::connect(authority).expect("connect floci-gcp");
    socket
        .set_read_timeout(Some(TIMEOUT))
        .expect("read timeout");
    socket
        .set_write_timeout(Some(TIMEOUT))
        .expect("write timeout");
    write!(
        socket,
        "POST /storage/v1/b?project=test HTTP/1.1\r\nHost: {authority}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
    .expect("send the bucket request");
    let mut answer = String::new();
    socket
        .read_to_string(&mut answer)
        .expect("read the bucket answer");
    assert!(answer.starts_with("HTTP/1.1 200"), "{answer}");
    name
}

/// The file formats of the manifest of `gcs`.
fn manifest_formats() -> Vec<String> {
    let entry = runnel_core::destinations::catalog_entry("gcs").expect("the manifest of `gcs`");
    entry.manifest["formats"]
        .as_array()
        .expect("`formats` of destinations/gcs/manifest.yaml")
        .iter()
        .map(|format| format.as_str().expect("a format name").to_owned())
        .collect()
}

/// The decoder of a format name of the manifest.
fn read_format(name: &str) -> DestinationFormat {
    match name {
        "avro" => DestinationFormat::Avro,
        "parquet" => DestinationFormat::Parquet,
        "csv" => DestinationFormat::Csv,
        "orc" => DestinationFormat::Orc,
        "jsonl" => DestinationFormat::Jsonl,
        other => panic!(
            "the write-mode suite cannot read back the `{other}` format that destinations/gcs/manifest.yaml lists: add it to `read_format` in runnel/cli/tests/write_modes/gcs.rs"
        ),
    }
}

struct Gcs {
    format: String,
    endpoint: String,
    bucket: String,
    /// The prefix of the pair being run: its control records and parts lie under it.
    prefix: String,
    workspace: Option<Workspace>,
}

impl Gcs {
    fn new(format: &str, endpoint: &str) -> Self {
        Self {
            format: format.to_owned(),
            endpoint: endpoint.to_owned(),
            bucket: create_bucket(endpoint),
            prefix: String::new(),
            workspace: None,
        }
    }

    fn workspace(&self) -> &Workspace {
        self.workspace.as_ref().expect("begin was called")
    }

    /// The `type:` lines of the destination document.
    fn fields(&self) -> String {
        format!(
            "type: gcs\nbucket: {}\nprefix: {}\nformat: {}\n",
            self.bucket, self.prefix, self.format
        )
    }

    /// A store over the bucket and prefix of the pair, as a reader of the destination opens it.
    fn store(&self) -> GcsObjectStore {
        GcsObjectStore::new(
            self.bucket.clone(),
            GoogleStorageClient::loopback(&self.endpoint).expect("loopback gcs"),
        )
        .in_prefix(&self.prefix)
    }
}

/// The identity the part `object` was written under: the one the commit record of its run names
/// for the stream that holds the part, `fallback` (the view's) when the part is not found there.
fn written_under<S: CommitControlPort>(
    store: &mut S,
    object: &ObjectRef,
    fallback: &OutputIdentity,
) -> OutputIdentity {
    let names: Vec<&str> = object.path.split('/').collect();
    let Some([_, pipeline, run, attempt]) = names
        .windows(4)
        .find(|window| window[0] == "staging")
        .map(|window| <[&str; 4]>::try_from(window).expect("four names"))
    else {
        return fallback.clone();
    };
    let Ok(Some(stored)) = store.read(&format!("commits/{pipeline}/{run}/{attempt}.json"), TIMEOUT)
    else {
        return fallback.clone();
    };
    let Ok(record) = serde_json::from_slice::<PreparedCommitRecord>(&stored.bytes) else {
        return fallback.clone();
    };
    record
        .streams
        .iter()
        .find(|stream| {
            stream
                .objects
                .iter()
                .chain(&stream.kept_objects)
                .any(|held| held.path == object.path)
        })
        .map_or_else(|| fallback.clone(), |stream| stream.identity.clone())
}

/// Every row of the stream's committed view in a store, decoded as `runnel-view` decodes it.
fn view_rows<S: CommitControlPort>(store: &mut S, format: DestinationFormat) -> Vec<Value> {
    let key = serde_json::to_string(&(None::<&str>, STREAM)).expect("stream key");
    let mut rows = Vec::new();
    let _: Option<_> = read_view_increment(
        store,
        PIPELINE_ID,
        &key,
        TIMEOUT,
        None::<&ViewCursor>,
        |store, view_identity, batch: &[ObjectRef]| {
            for object in batch {
                // A part is read under the identity it was written under: after a column was
                // added, the parts of the earlier runs lack it.
                let identity = written_under(store, object, view_identity);
                let identity = &identity;
                let schema = runnel_core::commit::read_schema_document(
                    store,
                    PIPELINE_ID,
                    &identity.schema,
                    TIMEOUT,
                )
                .map_err(|e| format!("{e:?}"))?
                .ok_or("no schema document")?;
                let bytes = store
                    .read_output(object, 64 << 20, TIMEOUT)
                    .map_err(|e| format!("{e:?}"))?;
                rows.extend(
                    runnel_formats::decode_committed_records(
                        format,
                        &bytes,
                        &schema,
                        identity,
                        64 << 20,
                        1_000_000,
                        512 << 20,
                    )
                    .map_err(|e| format!("{e:?}"))?,
                );
            }
            Ok::<(), String>(())
        },
        |e| format!("{e:?}"),
    )
    .expect("read the committed view");
    rows
}

impl Harness for Gcs {
    fn destination(&self) -> &'static str {
        "gcs"
    }

    fn label(&self) -> String {
        format!("gcs/{}", self.format)
    }

    fn class(&self) -> GuaranteeClass {
        GuaranteeClass::Atomic
    }

    fn begin(&mut self, pair: Pair, source: &Source) {
        self.prefix = format!(
            "wm-{}-{}",
            pair.name().replace('_', "-"),
            NEXT.fetch_add(1, Ordering::Relaxed)
        );
        self.workspace = Some(
            Workspace::new(&format!("gcs-{}", self.format), pair, source)
                .with_env(LOOPBACK_ENDPOINT, &self.endpoint),
        );
    }

    fn run(&mut self, request: &RunRequest) -> RunReport {
        self.workspace().run(&self.fields(), request)
    }

    fn stop_before_commit(&mut self, request: &RunRequest, _source: &Source) -> RunReport {
        self.workspace()
            .run_aborted_after_upload(&self.fields(), request)
    }

    fn view(&mut self) -> Vec<Seen> {
        let mut store = self.store();
        view_rows(&mut store, read_format(&self.format))
            .iter()
            .map(|row| Seen {
                id: driver::integer(&row["id"]),
                name: driver::text(&row["name"]).expect("a row has a name"),
                region: driver::text(&row["region"]),
            })
            .collect()
    }

    fn committed_cursors(&mut self) -> Value {
        let mut store = self.store();
        let Some(object) = store
            .read(&pointer_path(PIPELINE_ID), TIMEOUT)
            .expect("read the pointer")
        else {
            return Value::Null;
        };
        let pointer: Value = serde_json::from_slice(&object.bytes).expect("the pointer is JSON");
        pointer["cursor_states"].clone()
    }

    fn resume_wait(&self) -> Duration {
        LEASE_WAIT
    }

    /// `append_deduped` merges the whole view on every run unless `incremental_merge` is set
    /// (`destinations/gcs/manifest.yaml`), so a run that read nothing publishes the two rows of
    /// the view again, unchanged, and says so in its outputs.
    fn republishes_deduplicated_view(&self) -> bool {
        true
    }
}

/// One harness for each format of the manifest, each over a bucket of its own.
fn harnesses(endpoint: &str) -> Vec<Gcs> {
    manifest_formats()
        .iter()
        .map(|format| Gcs::new(format, endpoint))
        .collect()
}

/// Runs the scenario `name` once for every format of the manifest.
pub fn run_named(name: &str) {
    let Some(endpoint) = emulator(name) else {
        return;
    };
    let formats = harnesses(&endpoint);
    assert!(!formats.is_empty(), "the manifest of `gcs` lists no format");
    for mut harness in formats {
        run_scenario(&mut harness, name);
    }
}

/// The scenarios of the suite as emulator tests, and the guard that this module lists all of them.
macro_rules! emulator_scenario_tests {
    ($($name:ident),+ $(,)?) => {
        $(
            #[test]
            #[ignore = "needs the floci-gcp emulator"]
            fn $name() {
                run_named(stringify!($name));
            }
        )+

        /// The scenarios this module runs.
        const TESTED: &[&str] = &[$(stringify!($name)),+];

        #[test]
        fn every_scenario_of_the_suite_has_a_test_in_every_module() {
            assert_eq!(
                TESTED.to_vec(),
                crate::suite::scenario_names(),
                "list every scenario of dev/test-fixtures/src/write_modes.rs, in its order"
            );
        }
    };
}

emulator_scenario_tests!(
    first_run,
    rerun_with_the_same_run_key,
    rerun_with_the_same_data,
    rerun_with_changed_data,
    crash_before_commit,
    dedup_key_and_winner,
    schema_drift_addition,
    empty_run,
);

/// The resume half of `crash_before_commit`: the run that died holds the lease of the commit
/// pointer for about ninety seconds, then its run key completes the run once. One thread for each
/// pair and format, so the wait is shared.
#[test]
#[ignore = "needs the floci-gcp emulator and waits for the 90 s lease of the killed run"]
fn full_gcs_resumes_after_a_crash() {
    let Some(endpoint) = emulator("full_gcs_resumes_after_a_crash") else {
        return;
    };
    let mut handles = Vec::new();
    for format in manifest_formats() {
        for pair in PAIRS {
            let (format, endpoint) = (format.clone(), endpoint.clone());
            handles.push(std::thread::spawn(move || {
                resume_after_crash(&mut Gcs::new(&format, &endpoint), pair);
            }));
        }
    }
    for handle in handles {
        handle.join().expect("a resume after a crash");
    }
}

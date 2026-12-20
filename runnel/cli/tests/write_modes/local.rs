//! The `local` destination in the write-mode suite, once for each file format its manifest lists.
//!
//! The formats come from `destinations/local/manifest.yaml` (`formats`), the list the product itself
//! keeps: a format added there is run by every scenario below without a change to this file, and a
//! format this file cannot read back fails with the one place to extend (`read_format`).
//!
//! Guarantee class: `Atomic`. One conditional write of the commit pointer makes the verified objects
//! and the state visible together. A run stops before its commit through
//! `RUNNEL_TEST_ABORT_AT=after_upload`, which kills the process after its first staged upload, as a
//! crashed instance would die. The dead run still holds the lease of the pointer, so the resume is
//! a separate test of the full profile that waits for it (`full_local_resumes_after_a_crash`).

use std::path::{Path, PathBuf};
use std::time::Duration;

use runnel_core::commit::{
    CommitControlPort, ObjectRef, PreparedCommitRecord, ViewCursor, read_view_increment,
};
use runnel_core::execution::DestinationFormat;
use runnel_core::mapping::OutputIdentity;
use runnel_local::LocalObjectStore;
use serde_json::Value;

use crate::driver::{self, Workspace};
use crate::suite::{
    GuaranteeClass, Harness, PAIRS, PIPELINE_ID, Pair, RunReport, RunRequest, STREAM, Seen, Source,
    resume_after_crash, run_scenario,
};

const TIMEOUT: Duration = Duration::from_secs(30);
/// How long a run that died holds the lease of the commit pointer, and a little more.
const LEASE_WAIT: Duration = Duration::from_secs(100);

/// The file formats of the manifest of `local`.
fn manifest_formats() -> Vec<String> {
    let entry = runnel_core::destinations::catalog_entry("local").expect("the manifest of `local`");
    entry.manifest["formats"]
        .as_array()
        .expect("`formats` of destinations/local/manifest.yaml")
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
            "the write-mode suite cannot read back the `{other}` format that destinations/local/manifest.yaml lists: add it to `read_format` in runnel/cli/tests/write_modes/local.rs"
        ),
    }
}

struct Local {
    format: String,
    workspace: Option<Workspace>,
    store: PathBuf,
}

impl Local {
    fn new(format: &str) -> Self {
        Self {
            format: format.to_owned(),
            workspace: None,
            store: PathBuf::new(),
        }
    }

    fn workspace(&self) -> &Workspace {
        self.workspace.as_ref().expect("begin was called")
    }

    /// The `type:` lines of the destination document.
    fn fields(&self) -> String {
        format!(
            "type: local\npath: {}\nformat: {}\n",
            self.store.display(),
            self.format
        )
    }
}

/// The identity the part `object` was written under: the one the commit record of its run names
/// for the stream that holds the part, `fallback` (the view's) when the part is not found there.
fn written_under(
    store: &mut LocalObjectStore,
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

/// Every row of the stream's committed view in a local store, decoded as `runnel-view` decodes it.
fn view_rows(root: &Path, format: DestinationFormat) -> Vec<Value> {
    let mut store = LocalObjectStore::open_existing(root.to_owned()).expect("open the store");
    let key = serde_json::to_string(&(None::<&str>, STREAM)).expect("stream key");
    let mut rows = Vec::new();
    let _: Option<_> = read_view_increment(
        &mut store,
        PIPELINE_ID,
        &key,
        TIMEOUT,
        None::<&ViewCursor>,
        |store, view_identity, batch: &[ObjectRef]| {
            for object in batch {
                // A part is read under the identity it was written under: after a column was
                // added, the parts of the earlier runs lack it, and only a Parquet object is
                // decoded under the identity of the newer view.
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

impl Harness for Local {
    fn destination(&self) -> &'static str {
        "local"
    }

    fn label(&self) -> String {
        format!("local/{}", self.format)
    }

    fn class(&self) -> GuaranteeClass {
        GuaranteeClass::Atomic
    }

    fn begin(&mut self, pair: Pair, source: &Source) {
        let workspace = Workspace::new(&format!("local-{}", self.format), pair, source);
        self.store = workspace.dir.join("store");
        self.workspace = Some(workspace);
    }

    fn run(&mut self, request: &RunRequest) -> RunReport {
        self.workspace().run(&self.fields(), request)
    }

    fn stop_before_commit(&mut self, request: &RunRequest, _source: &Source) -> RunReport {
        self.workspace()
            .run_aborted_after_upload(&self.fields(), request)
    }

    fn view(&mut self) -> Vec<Seen> {
        view_rows(&self.store, read_format(&self.format))
            .iter()
            .map(|row| Seen {
                id: driver::integer(&row["id"]),
                name: driver::text(&row["name"]).expect("a row has a name"),
                region: driver::text(&row["region"]),
            })
            .collect()
    }

    fn committed_cursors(&mut self) -> Value {
        let mut store =
            LocalObjectStore::open_existing(self.store.clone()).expect("open the store");
        let Some(object) = store
            .read(&runnel_core::commit::pointer_path(PIPELINE_ID), TIMEOUT)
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
    /// (`destinations/local/manifest.yaml`), so a run that read nothing publishes the two rows of
    /// the view again, unchanged, and says so in its outputs.
    fn republishes_deduplicated_view(&self) -> bool {
        true
    }
}

fn harnesses() -> Vec<Local> {
    manifest_formats()
        .iter()
        .map(|format| Local::new(format))
        .collect()
}

/// Runs the scenario `name` once for every format of the manifest.
pub fn run_named(name: &str) {
    let formats = harnesses();
    assert!(
        !formats.is_empty(),
        "the manifest of `local` lists no format"
    );
    for mut harness in formats {
        run_scenario(&mut harness, name);
    }
}

scenario_tests!(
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
#[ignore = "full profile: waits for the 90 s lease of the killed run"]
fn full_local_resumes_after_a_crash() {
    let mut handles = Vec::new();
    for format in manifest_formats() {
        for pair in PAIRS {
            let format = format.clone();
            handles.push(std::thread::spawn(move || {
                resume_after_crash(&mut Local::new(&format), pair);
            }));
        }
    }
    for handle in handles {
        handle.join().expect("a resume after a crash");
    }
}

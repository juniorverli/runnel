//! The files collector over REAL committed parts. The parts are written by the production record
//! sink (`ConfiguredRecordSink`) from the output schema a loaded Connection document gives a
//! `files` stream, in both formats, and the references are read by the production column readers
//! (`runnel_formats::string_column_values`), as `runnel-ops gc --files` reads them. Cloud Storage is
//! the in-memory fake; the clock is the `now` argument and the update time the fake stores.
//!
//! The story: run 1 lands `a` and `b` and commits rows that name them. Run 2 dies after landing
//! `c` and reusing `a` (it staged a part, which no pointer names). Run 3 dies after landing `d`;
//! run 4 reuses `d` days later and dies too.
use super::*;
use crate::flat_parts::tests::{BUCKET, Store, T, commit_as};
use runnel_core::ValidatedConfiguration;
use runnel_core::commit::{CommitControlPort, parse_pointer_object, pointer_path};
use runnel_core::execution::{DestinationConfig, RecordSink};
use runnel_formats::{BatchLimits, ConfiguredRecordSink, string_column_values};
use serde_json::{Value, json};
use sha2::Digest;
use std::path::PathBuf;

const CONNECTION: &str = "survey-memos-example";
const FIXTURE: &str = "../../../runnel/core/tests/fixtures/raw-files";
const FIXTURE_FILES: [&str; 2] = [
    "manifests/memos/manifest.yaml",
    "connections/survey-memos-example/connection.yaml",
];
const FILE_PATH: &str = runnel_core::mapping::file_columns::FILE_PATH_COLUMN;
const FILE_SHA256: &str = runnel_core::mapping::file_columns::FILE_SHA256_COLUMN;
const MAX_PART_BYTES: usize = 1 << 20;
/// The seven day floor of the collector, in days.
const FLOOR_DAYS: i64 = 7;

static CASE: AtomicUsize = AtomicUsize::new(0);

/// The loaded documents of the fixture connection with a GCS destination in `format`, and the
/// directory they were copied to.
struct Documents {
    loaded: ValidatedConfiguration,
    directory: PathBuf,
}

impl Drop for Documents {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.directory);
    }
}

fn documents(format: &str) -> Documents {
    crate::register_gcs().expect("GCS destination registration");
    let directory = std::env::temp_dir().join(format!(
        "runnel-gcs-files-real-{}-{}",
        std::process::id(),
        CASE.fetch_add(1, Ordering::SeqCst)
    ));
    std::fs::create_dir_all(&directory).unwrap();
    let source = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join(FIXTURE);
    for name in FIXTURE_FILES {
        let target = directory.join(name);
        std::fs::create_dir_all(target.parent().unwrap()).unwrap();
        std::fs::copy(source.join(name), target).unwrap();
    }
    // The manifest of the fixture is in the Airbyte format: the importer converts it to the
    // Runnel manifest the connection names.
    crate::fixture_native::nativize_as(&directory.join(FIXTURE_FILES[0]), "memos");
    // The destination block names the bucket and the format of the case, and the prefix below the
    // bucket is the connection's.
    let path = directory.join(FIXTURE_FILES[1]);
    let connection = std::fs::read_to_string(&path).unwrap();
    assert!(connection.contains("    bucket: replace-with-your-bucket\n    format: parquet\n"));
    assert!(connection.contains("  prefix: survey_memos/\n"));
    std::fs::write(
        &path,
        connection
            .replace(
                "    bucket: replace-with-your-bucket\n    format: parquet\n",
                &format!("    bucket: {BUCKET}\n    format: {format}\n"),
            )
            .replace("  prefix: survey_memos/\n", "  prefix: pre/\n"),
    )
    .unwrap();
    let loaded = runnel_core::load_connection(&path, runnel_core::LoadScope::All, None)
        .unwrap_or_else(|failure| panic!("the fixture must load: {failure:?}"));
    Documents { loaded, directory }
}

/// One committed-or-not world: the fake bucket and the loaded documents of one format.
struct World {
    store: Store,
    documents: Documents,
    start: DateTime<Utc>,
}

fn world(format: &str) -> World {
    World {
        store: crate::flat_parts::tests::store().in_prefix("pre"),
        documents: documents(format),
        start: "2026-01-01T00:00:00Z".parse().unwrap(),
    }
}

impl World {
    fn destination(&self) -> &DestinationConfig {
        self.documents.loaded.plan.destination().unwrap()
    }

    fn raw_name(&self) -> String {
        self.documents
            .loaded
            .file_raw_names()
            .into_values()
            .next()
            .unwrap()
    }

    fn pointer_key(&self) -> String {
        self.documents
            .loaded
            .file_raw_names()
            .into_keys()
            .next()
            .unwrap()
    }

    fn object_name(&self, file: &str) -> String {
        format!(
            "pre/raw/{}/_files/{}/{file}",
            self.documents.loaded.raw_path(),
            self.raw_name()
        )
    }

    fn uri(&self, file: &str) -> String {
        format!("gs://{BUCKET}/{}", self.object_name(file))
    }

    fn body(file: &str) -> Vec<u8> {
        format!("audio-bytes-of-{file}").into_bytes()
    }

    /// Land `file` as a run does, last updated `days` after the start.
    fn land(&mut self, file: &str, days: i64) {
        let name = self.object_name(file);
        ObjectPort::put(&mut self.store, &name, Self::body(file), T).unwrap();
        self.touch(file, days);
    }

    /// A reuse patches the metadata of the object: its update time becomes the reuse time.
    fn touch(&self, file: &str, days: i64) {
        self.store
            .client()
            .fake()
            .updated_at
            .insert(self.object_name(file), self.at(days));
    }

    fn at(&self, days: i64) -> DateTime<Utc> {
        self.start + chrono::Duration::days(days)
    }

    fn exists(&self, file: &str) -> bool {
        self.store
            .client()
            .fake()
            .output
            .contains_key(&format!("{BUCKET}/{}", self.object_name(file)))
    }

    /// The row of a record whose file the run landed (`stored`) or found in place (`reused`).
    fn row(&self, id: &str, file: &str, status: &str) -> Value {
        let body = Self::body(file);
        json!({
            "id": id,
            "surveyId": format!("conv-{id}"),
            "_runnel_raw_id": format!("raw-{id}-{status}"),
            "_runnel_extracted_at": self.start.to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
            "_runnel_loaded_at": self.start.to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
            "_runnel_metadata_json": "{}",
            "_runnel_data_json": "{}",
            "_runnel_generation_id": null,
            FILE_PATH: self.uri(file),
            "_runnel_file_generation": null,
            "_runnel_file_bytes": body.len(),
            FILE_SHA256: hex::encode(sha2::Sha256::digest(&body)),
            "_runnel_file_content_type": "audio/ogg",
            "_runnel_file_status": status,
            "_runnel_file_reason": null,
            "_runnel_file_http_status": null,
        })
    }

    /// Stage a part with the production sink: the rows are encoded in the destination format.
    fn stage(&self, run: &str, rows: &[Value]) -> ObjectRef {
        let data = GcsObjectStore::new(BUCKET.to_owned(), self.store.client().clone());
        let mut sink = ConfiguredRecordSink::new(
            data,
            self.destination(),
            CONNECTION.to_owned(),
            run.to_owned(),
            "a".to_owned(),
            BatchLimits {
                records: 1_000,
                bytes: MAX_PART_BYTES,
                upload_timeout: T,
            },
        )
        .unwrap();
        sink.page(0, rows)
            .expect("the rows fit the output schema of the stream");
        let staged = ConfiguredRecordSink::finish(sink).unwrap().objects;
        assert_eq!(staged.len(), 1);
        staged.into_iter().next().unwrap().object_ref()
    }

    fn commit(&mut self, run: &str, rows: &[Value]) {
        let part = self.stage(run, rows);
        let key = self.pointer_key();
        commit_as(&mut self.store, CONNECTION, &key, run, vec![part], false);
    }

    fn collect(&mut self, now_days: i64, delete: bool) -> FilesGarbage {
        let streams = [FlatStream {
            key: self.pointer_key(),
            dir: self.raw_name(),
            empty_part: None,
        }];
        let selected = self
            .documents
            .loaded
            .raw_names()
            .into_keys()
            .collect::<Vec<_>>();
        let raw_path = self.documents.loaded.raw_path();
        let reader =
            |name: &str, bytes: &[u8]| string_column_values(name, bytes, FILE_PATH).map_err(|_| ());
        let target = FilesTarget {
            connection_id: CONNECTION,
            prefix: "pre",
            raw_path: &raw_path,
            file_streams: &streams,
            selected_keys: &selected,
        };
        let options = FilesGcOptions {
            min_age: MIN_AGE,
            delete,
            timeout: BUDGET,
            max_listed_objects: 1_000,
            cancellation: None,
            read_paths: &reader,
        };
        self.store
            .collect_file_garbage(target, self.at(now_days), &options)
            .unwrap()
    }

    /// Every row of the committed view as `(path, sha256)`, read with the production readers.
    fn committed_rows(&mut self) -> Vec<(String, String)> {
        let observed = CommitControlPort::read(&mut self.store, &pointer_path(CONNECTION), T)
            .unwrap()
            .unwrap();
        let pointer = parse_pointer_object(&observed).unwrap();
        let mut rows = Vec::new();
        for view in pointer.streams.values() {
            for object in &view.objects {
                let bytes = self
                    .store
                    .read_output(object, MAX_PART_BYTES, T)
                    .expect("a committed part stays readable");
                let paths = string_column_values(&object.path, &bytes, FILE_PATH).unwrap();
                let digests = string_column_values(&object.path, &bytes, FILE_SHA256).unwrap();
                assert_eq!(paths.len(), digests.len());
                rows.extend(paths.into_iter().zip(digests));
            }
        }
        rows
    }

    /// Every committed row still resolves: its object exists and holds the bytes it names.
    fn assert_rows_resolve(&mut self) {
        let rows = self.committed_rows();
        assert!(!rows.is_empty());
        for (path, sha256) in rows {
            let name = path.strip_prefix(&format!("gs://{BUCKET}/")).unwrap();
            let stored = self
                .store
                .client()
                .fake()
                .output
                .get(&format!("{BUCKET}/{name}"))
                .unwrap_or_else(|| panic!("the row names {path}, which is gone"))
                .bytes
                .clone();
            assert_eq!(hex::encode(sha2::Sha256::digest(&stored)), sha256, "{path}");
        }
    }
}

fn found(report: &FilesGarbage) -> Vec<String> {
    let mut names = report
        .found
        .iter()
        .map(|object| object.path.rsplit('/').next().unwrap().to_owned())
        .collect::<Vec<_>>();
    names.sort();
    names
}

fn deleted(report: &FilesGarbage) -> Vec<String> {
    let mut names = report
        .deleted
        .iter()
        .map(|object| object.path.rsplit('/').next().unwrap().to_owned())
        .collect::<Vec<_>>();
    names.sort();
    names
}

/// Run the whole story in one format.
fn orphans_of_real_parts(format: &str) {
    let mut world = world(format);
    // Run 1 commits `a` and `b`.
    world.land("a", 0);
    world.land("b", 0);
    let rows = [
        world.row("r1", "a", "stored"),
        world.row("r2", "b", "stored"),
    ];
    world.commit("run-1", &rows);
    // Run 2 lands `c`, finds `a` in place and touches it, stages its part and dies before the
    // commit: the part is in the bucket and no pointer names it.
    world.land("c", 1);
    world.touch("a", 1);
    let rows = [
        world.row("r1", "a", "reused"),
        world.row("r3", "c", "stored"),
    ];
    world.stage("run-2", &rows);
    // Run 3 lands `d` and dies; run 4 finds it in place on day 6, touches it and dies as well.
    world.land("d", 0);
    world.touch("d", 6);

    // Before the floor nothing is old enough, whatever the references say.
    let report = world.collect(FLOOR_DAYS - 1, true);
    assert_eq!(report.listed, 4);
    assert!(
        report.deleted.is_empty() && report.found.is_empty(),
        "{report:?}"
    );
    for file in ["a", "b", "c", "d"] {
        assert!(world.exists(file), "{file}");
    }

    // Past the floor: `c` is old and named by no committed row. `a` and `b` are old and
    // referenced by run 1. `d` was touched on day 6, so it is only 3 days old.
    let now = FLOOR_DAYS + 2;
    let report = world.collect(now, false);
    assert_eq!(found(&report), ["c"], "a dry run lists the orphan");
    assert!(world.exists("c"), "a dry run deletes nothing");
    let report = world.collect(now, true);
    assert_eq!(deleted(&report), ["c"]);
    assert!(
        report.skipped.is_empty() && report.failed.is_empty(),
        "{report:?}"
    );
    assert!(!world.exists("c"));
    for file in ["a", "b", "d"] {
        assert!(world.exists(file), "{file} stays");
    }
    world.assert_rows_resolve();

    // `d` ages out on its own once its last touch is past the floor.
    let report = world.collect(6 + FLOOR_DAYS + 1, true);
    assert_eq!(deleted(&report), ["d"]);
    assert!(world.exists("a") && world.exists("b"));
    world.assert_rows_resolve();
    assert_eq!(world.committed_rows().len(), 2);
}

#[test]
fn real_parquet_parts_keep_references_and_release_orphans_past_the_floor() {
    orphans_of_real_parts("parquet");
}

#[test]
fn real_avro_parts_keep_references_and_release_orphans_past_the_floor() {
    orphans_of_real_parts("avro");
}

/// A reuse in a committing run is a reference: the part of run 2 names `c`, and once it commits
/// the file stays however old it is.
#[test]
fn a_file_a_later_commit_names_is_kept_when_it_is_old() {
    for format in ["parquet", "avro"] {
        let mut world = world(format);
        world.land("a", 0);
        let rows = [world.row("r1", "a", "stored")];
        world.commit("run-1", &rows);
        world.land("c", 1);
        let rows = [
            world.row("r3", "c", "stored"),
            world.row("r1", "a", "reused"),
        ];
        world.commit("run-2", &rows);
        let report = world.collect(30, true);
        assert!(
            report.deleted.is_empty() && report.found.is_empty(),
            "{format}: {report:?}"
        );
        assert_eq!(world.committed_rows().len(), 3, "{format}");
        world.assert_rows_resolve();
    }
}

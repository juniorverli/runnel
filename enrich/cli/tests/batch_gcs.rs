//! The batch blobs of a GCS destination, offline: the input file of a job and its output file go
//! through `GcsBlobs` and the real `GoogleStorageClient`, bound to a fake Cloud Storage on loopback
//! (`common/gcs-client/tests/support/fake_gcs.rs`, the fake of the `runnel-gcs-client` tests). The
//! provider is the fake Vertex on loopback, which reads the input from, and writes the output to,
//! the same fake bucket by `gs://` URI. The control records stay in a local destination: the
//! loopback client reaches the control API over gRPC, which the fake does not speak.

#[path = "../../../providers/gcp/gcs-client/tests/support/fake_gcs.rs"]
mod fake_gcs;
#[path = "support/fake_vertex.rs"]
mod fake_vertex;
#[path = "support/fixture.rs"]
mod fixture;
#[path = "support/responder.rs"]
mod responder;

use runnel_core::destinations::DestinationStore;
use std::sync::{Arc, Mutex};

use chrono::{DateTime, Duration as Seconds, Utc};
use fake_gcs::{BUCKET, FakeGcs, State};
use fixture::{CONTENT_TYPE, Ops, PATH, SHA256, SIZE, STATUS, Settings, World};
use responder::{BatchScript, ObjectIo, OutputFault, Script};
use runnel_core::commit::hidden_area::hidden_root;
use runnel_core::execution::{DeduplicationProgress, ExecutionError};
use runnel_enrich::{CacheKey, Executor, ResultCache, RunOptions};
use runnel_enrich_cli::batch::blobs::{Blobs, GcsBlobs};
use runnel_enrich_cli::batch::records::JobPhase;
use runnel_enrich_cli::batch::{BatchStage, BatchStore, Step, Waiting};
use runnel_enrich_cli::store::{ProcessStores, ResultStore};
use runnel_enrich_cli::validate::{ValidateArgs, check};
use serde_json::json;

const CONNECTION: &str = "surveys-gcs";
const TABLE: &str = "memo_enrichment";
const CADENCE: &str = "    poll_interval_seconds: 10\n    submit_interval_seconds: 60\n";
const INPUT_FOLDER: &str = "_runnel/control/enrich/surveys-gcs/batch/input/";
const OUTPUT_FOLDER: &str = "_runnel/control/enrich/surveys-gcs/batch/output/";

struct Quiet;

impl DeduplicationProgress for Quiet {
    fn checkpoint(&mut self) -> Result<(), ExecutionError> {
        Ok(())
    }

    fn bound_write_timeout(
        &mut self,
        requested: std::time::Duration,
    ) -> Result<std::time::Duration, ExecutionError> {
        Ok(requested)
    }
}

/// The objects of the fake bucket as the provider reaches them: by `gs://` URI.
struct Bucket(Arc<Mutex<State>>);

impl Bucket {
    fn name(uri: &str) -> String {
        uri.strip_prefix(&format!("gs://{BUCKET}/"))
            .unwrap_or_else(|| panic!("a URI of the fake bucket: {uri}"))
            .to_owned()
    }
}

impl ObjectIo for Bucket {
    fn read(&self, uri: &str) -> Option<Vec<u8>> {
        self.0.lock().unwrap().body(&Self::name(uri))
    }

    fn write(&self, uri: &str, bytes: &[u8]) {
        self.0.lock().unwrap().insert(&Self::name(uri), bytes);
    }
}

struct Rig {
    world: World,
    vertex: fake_vertex::FakeVertex,
    gcs: FakeGcs,
    batch: Arc<Mutex<BatchScript>>,
    valid: runnel_enrich_cli::validate::Valid,
    results: Arc<ResultStore<DestinationStore>>,
    store: Arc<BatchStore>,
    stage: BatchStage,
    executor: Executor,
}

fn at(seconds: i64) -> DateTime<Utc> {
    DateTime::parse_from_rfc3339("2026-11-21T10:00:00Z")
        .unwrap()
        .with_timezone(&Utc)
        + Seconds::seconds(seconds)
}

fn rig(name: &str) -> Rig {
    let world = World::new(name);
    let gcs = FakeGcs::start();
    let script = Script::default();
    let batch = script.batch.clone();
    {
        let mut script = batch.lock().unwrap();
        script.running_polls = 0;
        script.objects = Some(Arc::new(Bucket(gcs.state.clone())));
    }
    let (vertex, _) = responder::start(script);
    let mut settings = Settings::new(CONNECTION, &vertex.endpoint);
    settings.ops = Ops::TranscriptOnly;
    settings.mode = Box::leak(format!("  mode: batch\n  batch:\n{CADENCE}").into_boxed_str());
    let connection = world.write_connection(&settings);
    let valid = check(&ValidateArgs {
        connection: Some(connection),
        ..ValidateArgs::default()
    })
    .unwrap_or_else(|failure| panic!("a valid connection: {failure:?}"));
    let results = Arc::new(ResultStore::new(
        ProcessStores::open_document("local", b"{}", world.destination().to_str().unwrap(), "")
            .unwrap(),
        "",
    ));
    let store = Arc::new(BatchStore::new(
        Arc::clone(&results),
        Arc::new(GcsBlobs::new(BUCKET, gcs.client())),
        CONNECTION,
        &hidden_root(""),
    ));
    let executor = Executor::new(
        &valid.block,
        TABLE,
        runnel_enrich_cli::run::tables(&valid)[TABLE]
            .operations
            .clone(),
        RunOptions::new(CONNECTION, "2026-11-21T10:00:00Z"),
    )
    .expect("an executor");
    let stage = BatchStage::new(
        valid.block.batch.expect("batch mode"),
        Arc::clone(&store),
        runnel_enrich_cli::models::batch_port(&valid.block).expect("a port"),
        Arc::clone(&results) as Arc<dyn ResultCache>,
    );
    Rig {
        world,
        vertex,
        gcs,
        batch,
        valid,
        results,
        store,
        stage,
        executor,
    }
}

impl Rig {
    fn items(&self, count: usize) -> Vec<runnel_enrich::ExecItem> {
        let rows: Vec<serde_json::Value> = (0..count)
            .map(|index| {
                let id = format!("r{index:02}");
                let file = self.world.audio_file(&id);
                json!({
                    "survey_id": format!("conv-{id}"),
                    "memo_id": id,
                    PATH: format!("file://{}", file.display()),
                    SHA256: format!("{index:064x}"),
                    CONTENT_TYPE: "audio/wav",
                    SIZE: 1000,
                    STATUS: "stored",
                })
            })
            .collect();
        runnel_enrich_cli::plans::window(
            &self.valid.block,
            &self.valid.block.outputs[0],
            &rows,
            true,
            &Default::default(),
            std::path::Path::new("."),
            chrono::Utc::now(),
        )
        .unwrap_or_else(|_| panic!("a window"))
        .items
    }

    fn advance(
        &self,
        items: &[runnel_enrich::ExecItem],
        seconds: i64,
    ) -> Result<Step, ExecutionError> {
        self.stage
            .advance(TABLE, &self.executor, items, at(seconds), &mut Quiet)
    }

    fn waiting(&self, items: &[runnel_enrich::ExecItem], seconds: i64) -> Waiting {
        match self.advance(items, seconds).expect("a step") {
            Step::Waiting(waiting) => waiting,
            Step::Ready(_) => panic!("the window is ready, it should wait"),
        }
    }

    fn names(&self) -> Vec<String> {
        self.gcs.state.lock().unwrap().names()
    }

    fn named(&self, folder: &str) -> Vec<String> {
        self.names()
            .into_iter()
            .filter(|name| name.starts_with(folder))
            .collect()
    }

    fn creates(&self) -> usize {
        self.vertex
            .seen()
            .iter()
            .filter(|seen| seen.method == "POST" && seen.path.contains("/batchPredictionJobs"))
            .count()
    }

    fn failures(&self, items: &[runnel_enrich::ExecItem]) -> usize {
        let calls = self
            .executor
            .pending_calls(items, self.results.as_ref())
            .unwrap();
        calls
            .iter()
            .filter(|call| self.store.failure(&call.call_key()).unwrap().is_some())
            .count()
    }
}

#[test]
fn a_batch_runs_end_to_end_through_the_fake_bucket() {
    let rig = rig("gcs-e2e");
    let items = rig.items(3);
    let planned = rig
        .executor
        .pending_calls(&items, rig.results.as_ref())
        .unwrap();
    assert_eq!(planned.len(), 3);
    let waiting = rig.waiting(&items, 0);
    assert!(waiting.submitted.is_some(), "{waiting:?}");

    // The input is one create-only object under the control area, a line per call.
    let inputs = rig.named(INPUT_FOLDER);
    assert_eq!(inputs.len(), 1, "{:?}", rig.names());
    let input = rig.gcs.state.lock().unwrap().body(&inputs[0]).unwrap();
    assert_eq!(String::from_utf8(input).unwrap().lines().count(), 3);
    {
        let state = rig.gcs.state.lock().unwrap();
        let uploads: Vec<_> = state
            .requests
            .iter()
            .filter(|(method, query, _)| method == "POST" && query.contains_key("uploadType"))
            .collect();
        assert!(!uploads.is_empty());
        assert!(
            uploads.iter().all(
                |(_, query, _)| query.get("ifGenerationMatch").map(String::as_str) == Some("0")
            ),
            "{uploads:?}"
        );
    }
    // The job points at the bucket: the input object and the output folder, by `gs://` URI.
    let create = rig
        .vertex
        .seen()
        .into_iter()
        .find(|seen| seen.method == "POST")
        .expect("a create call");
    assert_eq!(
        create.body["inputConfig"]["gcsSource"]["uris"][0],
        format!("gs://{BUCKET}/{}", inputs[0])
    );
    let prefix = create.body["outputConfig"]["gcsDestination"]["outputUriPrefix"]
        .as_str()
        .unwrap();
    assert!(
        prefix.starts_with(&format!("gs://{BUCKET}/{OUTPUT_FOLDER}")),
        "{prefix}"
    );

    // The fake Vertex wrote the output into the bucket, and the run collects it from there.
    let Step::Ready(spend) = rig.advance(&items, 10).unwrap() else {
        panic!("the job answered, the window is ready");
    };
    assert_eq!(spend.operations["transcript"].calls, 3);
    let outputs = rig.named(OUTPUT_FOLDER);
    assert_eq!(outputs.len(), 1, "{:?}", rig.names());
    assert!(outputs[0].ends_with("/predictions.jsonl"), "{outputs:?}");
    for call in &planned {
        let key = CacheKey {
            operation: call.cache_key.operation.clone(),
            result_id: call.cache_key.result_id.clone(),
        };
        assert!(rig.results.get(&key).unwrap().is_some(), "{key:?}");
    }
    assert_eq!(rig.failures(&items), 0);
    assert!(rig.gcs.state.lock().unwrap().fail_uploads.is_empty());
}

#[test]
fn a_failed_upload_submits_no_job_and_the_next_attempt_uploads_it() {
    let rig = rig("gcs-retry");
    rig.gcs.state.lock().unwrap().fail_uploads = vec![403];
    let items = rig.items(2);
    assert!(rig.advance(&items, 0).is_err(), "the upload failed");
    assert_eq!(rig.creates(), 0, "no job without its input");
    assert!(rig.named(INPUT_FOLDER).is_empty());
    assert!(rig.store.jobs().unwrap().is_empty(), "no record either");
    // The next run uploads the input and creates the job, once.
    let waiting = rig.waiting(&items, 0);
    assert!(waiting.submitted.is_some(), "{waiting:?}");
    assert_eq!(rig.creates(), 1);
    assert_eq!(rig.named(INPUT_FOLDER).len(), 1);
    assert_eq!(rig.store.jobs().unwrap().len(), 1);
}

#[test]
fn an_upload_that_found_its_object_is_a_retry_only_when_the_size_is_the_same() {
    let gcs = FakeGcs::start();
    let blobs = GcsBlobs::new(BUCKET, gcs.client());
    let name = "_runnel/control/enrich/c/batch/input/a.jsonl";
    blobs.put(name, b"one\ntwo\n").unwrap();
    // The same content again is the retry of a write whose answer was lost.
    blobs.put(name, b"one\ntwo\n").unwrap();
    // The create-only write left the first object as it was.
    assert_eq!(gcs.state.lock().unwrap().body(name).unwrap(), b"one\ntwo\n");
    assert!(blobs.put(name, b"other content\n").is_err());
    assert_eq!(gcs.state.lock().unwrap().body(name).unwrap(), b"one\ntwo\n");
}

#[test]
fn the_objects_are_listed_read_and_named_by_uri() {
    let gcs = FakeGcs::start();
    let blobs = GcsBlobs::new(BUCKET, gcs.client());
    {
        let mut state = gcs.state.lock().unwrap();
        state.insert("batch/output/b/p/predictions.jsonl", b"b\n");
        state.insert("batch/output/a/p/predictions.jsonl", b"a\n");
        state.insert("batch/outputs/a.jsonl", b"sibling\n");
    }
    assert_eq!(
        blobs.list("batch/output/").unwrap(),
        [
            "batch/output/a/p/predictions.jsonl",
            "batch/output/b/p/predictions.jsonl"
        ]
    );
    assert!(blobs.list("batch/none/").unwrap().is_empty());
    assert_eq!(
        blobs
            .read("batch/output/a/p/predictions.jsonl", 100)
            .unwrap()
            .unwrap(),
        b"a\n"
    );
    assert_eq!(blobs.read("batch/output/c.jsonl", 100).unwrap(), None);
    // A longer name that starts with the wanted one is not the object.
    assert_eq!(blobs.read("batch/output", 100).unwrap(), None);
    assert!(blobs.read("batch/output/a/p/predictions.jsonl", 1).is_err());
    let uri = blobs.uri("batch/output/a/");
    assert_eq!(uri, format!("gs://{BUCKET}/batch/output/a/"));
    assert_eq!(blobs.name_of(&uri).as_deref(), Some("batch/output/a/"));
    for outside in [
        "gs://other-bucket/batch/x".to_owned(),
        format!("gs://{BUCKET}/../x"),
        format!("gs://{BUCKET}/a/../../x"),
        format!("gs://{BUCKET}/"),
        "file:///etc/passwd".to_owned(),
    ] {
        assert_eq!(blobs.name_of(&outside), None, "{outside}");
    }
}

#[test]
fn a_job_that_succeeded_without_an_output_object_fails_and_is_submitted_again() {
    let rig = rig("gcs-missing");
    rig.batch.lock().unwrap().output_fault = OutputFault::Missing;
    let items = rig.items(2);
    rig.waiting(&items, 0);
    // The poll finds the job done and no output in the bucket: the job failed.
    let again = rig.waiting(&items, 60);
    assert!(again.submitted.is_some(), "{again:?}");
    assert!(rig.named(OUTPUT_FOLDER).is_empty(), "{:?}", rig.names());
    let jobs: Vec<_> = rig
        .store
        .jobs()
        .unwrap()
        .into_iter()
        .map(|(job, _)| job)
        .collect();
    let failed: Vec<_> = jobs
        .iter()
        .filter(|job| job.phase == JobPhase::Failed)
        .collect();
    assert_eq!(failed.len(), 1, "{jobs:?}");
    assert_eq!(failed[0].error.as_deref(), Some("output_missing"));
    assert_eq!(rig.failures(&items), 0, "no call was blamed for it");
}

#[test]
fn an_output_with_a_partial_last_line_answers_the_whole_lines_and_fails_the_rest() {
    let rig = rig("gcs-partial");
    rig.batch.lock().unwrap().output_fault = OutputFault::PartialLastLine;
    let items = rig.items(3);
    rig.waiting(&items, 0);
    let Step::Ready(spend) = rig.advance(&items, 10).unwrap() else {
        panic!("the job answered, the window is ready");
    };
    assert_eq!(spend.operations["transcript"].calls, 2, "{spend:?}");
    // The cut line is a call the job did not answer: recorded as failed, not asked again.
    assert_eq!(rig.failures(&items), 1);
    assert_eq!(
        rig.executor
            .pending_calls(&items, rig.results.as_ref())
            .unwrap()
            .len(),
        1
    );
}

#[test]
fn a_line_that_is_not_json_is_skipped_and_the_others_are_answered() {
    let rig = rig("gcs-garbage");
    rig.batch.lock().unwrap().output_fault = OutputFault::GarbageLine;
    let items = rig.items(3);
    rig.waiting(&items, 0);
    let Step::Ready(spend) = rig.advance(&items, 10).unwrap() else {
        panic!("the job answered, the window is ready");
    };
    assert_eq!(spend.operations["transcript"].calls, 3, "{spend:?}");
    assert_eq!(rig.failures(&items), 0);
}

#[test]
fn nothing_leaves_loopback() {
    let rig = rig("gcs-loopback");
    let items = rig.items(2);
    rig.waiting(&items, 0);
    assert!(matches!(rig.advance(&items, 10).unwrap(), Step::Ready(_)));
    // Both fakes are on a literal loopback address, and every request reached the one it names.
    for endpoint in [rig.gcs.endpoint(), rig.vertex.endpoint.as_str()] {
        assert_eq!(
            runnel_gcp_auth::loopback_endpoint(endpoint).as_deref(),
            Some(endpoint),
            "{endpoint}"
        );
    }
    let state = rig.gcs.state.lock().unwrap();
    assert!(!state.hosts.is_empty());
    assert!(
        state
            .hosts
            .iter()
            .all(|host| host.split(':').next() == Some("127.0.0.1")),
        "{:?}",
        state.hosts
    );
    // The job names the bucket by `gs://` URI and the provider never fetches a URL of its own.
    assert!(
        rig.vertex
            .seen()
            .iter()
            .all(|seen| seen.path.starts_with('/'))
    );
    // The loopback factory takes only a loopback endpoint: the real one is never a fallback.
    for endpoint in [
        "https://storage.googleapis.com",
        "http://storage.googleapis.com",
        "http://10.0.0.1:4443",
        "http://example.com",
    ] {
        assert!(
            runnel_runtime::composition::gcs_client_from(Some(endpoint)).is_err(),
            "{endpoint}"
        );
    }
}

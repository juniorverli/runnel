use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrow::array::RecordBatch;
use arrow::datatypes::{DataType, Field, Schema};
use runnel_core::commit::hidden_area::hidden_root;
use runnel_core::execution::{DeduplicationProgress, ExecutionError};
use runnel_enrich::{
    CacheError, CacheKey, CachedResult, EnrichBlock, Model, ModelError, ModelErrorKind,
    ModelRequest, ModelResponse, ResultCache, TokenCount,
};
use runnel_runtime::derived::output::OutputSpec;
use runnel_runtime::derived::run::{OutputProducer, Relations};
use serde_json::json;

use super::*;
use crate::batch::blobs::LocalBlobs;
use crate::batch::port::{BatchPort, JobHandle, JobSpec, JobStatus};
use crate::batch::{BatchStage, BatchStore};
use crate::store::{ProcessStores, ResultStore};
use crate::validate::{ValidateArgs, check};

struct SlowCache {
    delay: Duration,
    hit: Option<CachedResult>,
    checkpoints: Arc<AtomicUsize>,
    seen_during_get: Mutex<Vec<usize>>,
}

impl ResultCache for SlowCache {
    fn get(&self, _: &CacheKey) -> Result<Option<CachedResult>, CacheError> {
        std::thread::sleep(self.delay);
        self.seen_during_get
            .lock()
            .unwrap()
            .push(self.checkpoints.load(AtomicOrdering::SeqCst));
        Ok(self.hit.clone())
    }

    fn put(&self, _: &CacheKey, _: &CachedResult) -> Result<(), CacheError> {
        Ok(())
    }
}

struct CountingProgress {
    checkpoints: Arc<AtomicUsize>,
}

impl DeduplicationProgress for CountingProgress {
    fn checkpoint(&mut self) -> Result<(), ExecutionError> {
        self.checkpoints.fetch_add(1, AtomicOrdering::SeqCst);
        Ok(())
    }

    fn bound_write_timeout(&mut self, requested: Duration) -> Result<Duration, ExecutionError> {
        Ok(requested)
    }
}

struct StubBatchPort {
    delay: Duration,
    checkpoints: Arc<AtomicUsize>,
    seen_during_create: Arc<AtomicUsize>,
}

impl BatchPort for StubBatchPort {
    fn create(&mut self, _: &JobSpec<'_>) -> Result<JobHandle, ModelError> {
        std::thread::sleep(self.delay);
        self.seen_during_create.store(
            self.checkpoints.load(AtomicOrdering::SeqCst),
            AtomicOrdering::SeqCst,
        );
        Ok(JobHandle {
            name: "projects/example-project/locations/us-central1/batchPredictionJobs/1".to_owned(),
        })
    }

    fn find(&mut self, _: &str) -> Result<Option<JobHandle>, ModelError> {
        Ok(None)
    }

    fn status(&mut self, _: &JobHandle) -> Result<JobStatus, ModelError> {
        Err(ModelError::new(ModelErrorKind::InvalidRequest))
    }

    fn input_line(&self, _: &ModelRequest, _: &str) -> Result<String, ModelError> {
        Ok("{\"request\":{}}".to_owned())
    }

    fn line_key(&self, _: &Value) -> Option<String> {
        None
    }

    fn answer(&self, _: &Value, _: &Value) -> Result<ModelResponse, ModelError> {
        Err(ModelError::new(ModelErrorKind::InvalidRequest))
    }
}

struct UnusedModel;

impl Model for UnusedModel {
    fn generate(&mut self, _: &ModelRequest) -> Result<ModelResponse, ModelError> {
        Err(ModelError::new(ModelErrorKind::InvalidRequest))
    }

    fn count_tokens(&mut self, _: &ModelRequest) -> Result<TokenCount, ModelError> {
        Err(ModelError::new(ModelErrorKind::InvalidRequest))
    }
}

fn fixture_dir(name: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("enrich-enrich-{name}-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn analysis_documents(dir: &std::path::Path, mode: &str) -> std::path::PathBuf {
    let dest = dir.join("dest");
    std::fs::create_dir_all(&dest).unwrap();
    // A bundle: the view manifest under `manifests/`, the Connection under `connections/`.
    std::fs::create_dir_all(dir.join("manifests/view")).unwrap();
    std::fs::create_dir_all(dir.join("connections")).unwrap();
    std::fs::write(
        dir.join("manifests/view/manifest.yaml"),
        format!(
            "api_version: runnel/v1\nkind: runnel-view\norigin:\n  connection_id: origin\n  path: {}\n  format: parquet\nstreams:\n  - name: survey_memos\n",
            dest.display()
        ),
    )
    .unwrap();
    let destination = dest.display().to_string();
    let batch = if mode == "batch" {
        "  mode: batch\n  batch:\n    submit_interval_seconds: 60\n    poll_interval_seconds: 10\n    min_items: 1\n    max_wait_seconds: 60\n"
    } else {
        ""
    };
    let connection = dir.join("connections/connection.yaml");
    std::fs::write(
        &connection,
        format!(
            r#"api_version: runnel/v1
kind: connection
id: surveys-test
source:
  manifest: view
destination:
  manifest: local
  config:
    path: {destination}
    format: parquet
streams:
  - name: survey_memos
    sync_mode: incremental
enrich:
  stream: survey_memos
{batch}  model:
    provider: vertex
    project: example-project
    location: us-central1
    name: gemini-2.5-flash
    thinking_budget: 0
  budget:
    max_tokens: 1000000000
  outputs:
    memo_analysis:
      primary_key: [memo_id]
      operations:
        analysis:
          kind: analysis
          from: audio
          automatic: [summary]
output:
  write_mode: append_deduped
  schema: {{type: object}}
  stream_schemas:
    memo_analysis:
      type: object
      required: [memo_id, _runnel_enrich_status]
      properties:
        memo_id: {{type: string}}
        analysis_summary: {{type: [string, "null"]}}
        _runnel_enrich_status: {{type: string}}
        _runnel_enrich_errors_json: {{type: string}}
        _runnel_enrich_enriched_at: {{type: string, format: date-time}}
"#
        ),
    )
    .unwrap();
    connection
}

fn input_relations(count: usize) -> Relations {
    let schema = Arc::new(Schema::new(vec![
        Field::new("memo_id", DataType::Utf8, false),
        Field::new("_runnel_file_path", DataType::Utf8, false),
        Field::new("_runnel_file_sha256", DataType::Utf8, false),
        Field::new("_runnel_file_content_type", DataType::Utf8, false),
        Field::new("_runnel_file_bytes", DataType::Int64, false),
        Field::new("_runnel_file_status", DataType::Utf8, false),
    ]));
    let ids: Vec<String> = (0..count).map(|i| format!("r{i:02}")).collect();
    let paths: Vec<String> = (0..count)
        .map(|i| format!("gs://example-bucket/r{i:02}.webm"))
        .collect();
    let shas: Vec<String> = (0..count).map(|i| format!("{i:064x}")).collect();
    let types = vec!["audio/webm"; count];
    let bytes = vec![1024i64; count];
    let statuses = vec!["stored"; count];
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(arrow::array::StringArray::from(ids)),
            Arc::new(arrow::array::StringArray::from(paths)),
            Arc::new(arrow::array::StringArray::from(shas)),
            Arc::new(arrow::array::StringArray::from(types)),
            Arc::new(arrow::array::Int64Array::from(bytes)),
            Arc::new(arrow::array::StringArray::from(statuses)),
        ],
    )
    .unwrap();
    Relations::from([("survey_memos".to_owned(), vec![batch])])
}

fn output_spec(block: &EnrichBlock, table: &str, schema: Value) -> OutputSpec {
    OutputSpec {
        table: table.to_owned(),
        sql: String::new(),
        primary_key: block.outputs[0].primary_key.clone(),
        order_by: None,
        schema,
    }
}

#[test]
fn batch_stage_renews_lease_during_slow_cache_lookup_and_submit() {
    let dir = fixture_dir("batch-lease");
    let connection = analysis_documents(&dir, "batch");
    let valid = check(&ValidateArgs {
        connection: Some(connection),
        ..ValidateArgs::default()
    })
    .unwrap();
    let checkpoints = Arc::new(AtomicUsize::new(0));
    let seen_during_create = Arc::new(AtomicUsize::new(0));
    let cache = Arc::new(SlowCache {
        delay: Duration::from_millis(80),
        hit: None,
        checkpoints: Arc::clone(&checkpoints),
        seen_during_get: Mutex::new(Vec::new()),
    });
    let dest = dir.join("dest");
    let results = Arc::new(ResultStore::new(
        ProcessStores::open_document("local", b"{}", dest.to_str().unwrap(), "").unwrap(),
        "",
    ));
    let store = Arc::new(BatchStore::new(
        Arc::clone(&results),
        Arc::new(LocalBlobs::new(&dest)),
        "surveys-test",
        &hidden_root(""),
    ));
    let stage = Arc::new(BatchStage::new(
        valid.block.batch.unwrap(),
        store,
        Box::new(StubBatchPort {
            delay: Duration::from_millis(180),
            checkpoints: Arc::clone(&checkpoints),
            seen_during_create: Arc::clone(&seen_during_create),
        }),
        cache.clone(),
    ));
    let models: Arc<ModelFactory> = Arc::new(|| Box::new(UnusedModel));
    let waiting = SharedWaiting::default();
    let mut producer = EnrichProducer::new(
        valid.block.clone(),
        "surveys-test".to_owned(),
        crate::run::tables(&valid),
        cache.clone(),
        models,
        SharedTotals::default(),
    )
    .with_batch(stage, waiting.clone());
    let spec = output_spec(
        &valid.block,
        "memo_analysis",
        json!({
            "type": "object",
            "required": ["memo_id", "_runnel_enrich_status"],
            "properties": {
                "memo_id": {"type": "string"},
                "analysis_summary": {"type": ["string", "null"]},
                "_runnel_enrich_status": {"type": "string"},
                "_runnel_enrich_errors_json": {"type": "string"},
                "_runnel_enrich_enriched_at": {"type": "string", "format": "date-time"}
            }
        }),
    );
    producer.prepare(std::slice::from_ref(&spec)).unwrap();
    let mut progress = CountingProgress {
        checkpoints: Arc::clone(&checkpoints),
    };
    let result = producer.produce_supervised(
        &input_relations(4),
        &spec,
        Duration::from_secs(10),
        &mut progress,
    );
    assert!(matches!(result, Err(ExecutionError::Configuration)));
    assert!(waiting.get().is_some());
    let seen = cache.seen_during_get.lock().unwrap();
    // 4 calls * 80 ms = 320 ms (> 6 * 50 ms ticks); later calls must see checkpoints advancing.
    assert!(
        seen.last().copied().unwrap_or(0) >= 3,
        "lease checkpoints must fire during batch pending_calls lookup, saw {seen:?}"
    );
    assert!(
        seen_during_create.load(AtomicOrdering::SeqCst) > seen.last().copied().unwrap_or(0),
        "lease checkpoints must fire during batch job create"
    );
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn backfill_renews_lease_during_slow_cache_lookup() {
    let dir = fixture_dir("backfill-lease");
    let connection = analysis_documents(&dir, "online");
    let valid = check(&ValidateArgs {
        connection: Some(connection),
        ..ValidateArgs::default()
    })
    .unwrap();
    let unit_digest = crate::run::tables(&valid)["memo_analysis"].operations[0]
        .digest
        .clone();
    // Build a valid cached hit so analysis_needs_call returns false for all rows and execute() is skipped.
    let units =
        runnel_enrich::analysis_units(&valid.block.model, &valid.block.outputs[0].operations[0])
            .unwrap();
    let _ = unit_digest;
    let checkpoints = Arc::new(AtomicUsize::new(0));
    let cache = Arc::new(SlowCache {
        delay: Duration::from_millis(80),
        hit: Some(CachedResult {
            output: json!({
                "digest": units[0].digest,
                "stored_at": "2026-11-22T00:00:00Z",
                "values": {"summary": "done"},
            }),
            model_version: "gemini-2.5-flash".to_owned(),
            usage: runnel_enrich::Usage::default(),
            cost_usd: 0.0,
        }),
        checkpoints: Arc::clone(&checkpoints),
        seen_during_get: Mutex::new(Vec::new()),
    });
    let models: Arc<ModelFactory> = Arc::new(|| Box::new(UnusedModel));
    let mut producer = EnrichProducer::new(
        valid.block.clone(),
        "surveys-test".to_owned(),
        crate::run::tables(&valid),
        cache.clone(),
        models,
        SharedTotals::default(),
    );
    producer.backfill = Some(vec!["summary".to_owned()]);
    let spec = output_spec(
        &valid.block,
        "memo_analysis",
        json!({
            "type": "object",
            "required": ["memo_id", "_runnel_enrich_status"],
            "properties": {
                "memo_id": {"type": "string"},
                "analysis_summary": {"type": ["string", "null"]},
                "_runnel_enrich_status": {"type": "string"},
                "_runnel_enrich_errors_json": {"type": "string"},
                "_runnel_enrich_enriched_at": {"type": "string", "format": "date-time"}
            }
        }),
    );
    producer.prepare(std::slice::from_ref(&spec)).unwrap();
    let mut progress = CountingProgress {
        checkpoints: Arc::clone(&checkpoints),
    };
    let batches = producer
        .produce_supervised(
            &input_relations(4),
            &spec,
            Duration::from_secs(10),
            &mut progress,
        )
        .unwrap();
    assert!(batches.is_empty());
    let seen = cache.seen_during_get.lock().unwrap();
    assert!(
        seen.last().copied().unwrap_or(0) >= 3,
        "lease checkpoints must fire during backfill cache lookup, saw {seen:?}"
    );
    std::fs::remove_dir_all(dir).unwrap();
}

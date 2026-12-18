//! The world of a run test: an origin pipeline committed to a local directory (its rows carry the
//! landed audio's columns), an enrich pipeline over it with a local destination, and the `runnel-enrich`
//! binary. Everything is a file in a directory of the test; the model is the fake Vertex.
#![allow(dead_code)]

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::sync::Once;
use std::time::Duration;

use chrono::{DateTime, Utc};
use runnel_core::commit::{self, LeasePolicy, TerminalStatus};
use runnel_core::execution::{
    Clock, ExecutionError, HttpPort, HttpRequest, HttpResponse, Limits, NeverCancelled,
};
use runnel_formats::{BatchLimits, ConfiguredRecordSink};
use runnel_local::LocalObjectStore;
use runnel_runtime::derived::run::NoSecrets;
use serde_json::{Value, json};

pub const ORIGIN_PIPELINE: &str = "origin-survey_memos";
const MAX_BYTES: usize = 2 * 1024 * 1024;
const TIMEOUT: Duration = Duration::from_secs(5);

/// The audio columns of the origin rows: the names the block's `audio` setting defaults to.
pub const PATH: &str = "_runnel_file_path";
pub const SHA256: &str = "_runnel_file_sha256";
pub const CONTENT_TYPE: &str = "_runnel_file_content_type";
pub const SIZE: &str = "_runnel_file_bytes";
pub const STATUS: &str = "_runnel_file_status";

/// One memo of the origin.
#[derive(Clone)]
pub struct Memo {
    pub id: String,
    pub status: &'static str,
    /// The start of the call, as the origin's `started_at` column (RFC 3339), when it has one.
    pub started_at: Option<String>,
}

impl Memo {
    pub fn stored(id: &str) -> Self {
        Self {
            id: id.to_owned(),
            status: "stored",
            started_at: None,
        }
    }

    pub fn failed(id: &str) -> Self {
        Self {
            id: id.to_owned(),
            status: "failed",
            started_at: None,
        }
    }

    /// The same memo, started at `at`.
    pub fn started(mut self, at: &str) -> Self {
        self.started_at = Some(at.to_owned());
        self
    }
}

/// Which operations the pipeline has.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Ops {
    /// Transcription, summary, sentiment and a manual classification: four calls a row.
    Full,
    /// Transcription only: one call a row.
    TranscriptOnly,
    /// Transcription, summary, sentiment and a smart classification whose taxonomy file does not
    /// exist: the run waits for a taxonomy.
    SmartWaiting,
    /// Transcription and a summary: the calls a smart pipeline reads its texts from.
    Summaries,
    /// Transcription, a summary and a smart classification of the summary: the taxonomy is the file
    /// `taxonomies/growth-topic.yaml`, which does not exist until one is approved.
    Smart,
}

/// How the taxonomy-version column of the waiting classification is declared in the stream schema.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum VersionColumn {
    /// `{type: string}`, as the earlier fixtures declare it.
    Plain,
    /// `{type: string, nullable: true}`, what the stub writer of `taxonomy approve` writes.
    Nullable,
    /// `{type: [string, "null"]}`, what `runnel-enrich describe` prints.
    Union,
}

/// The settings a test changes in the pipeline.
#[derive(Clone)]
pub struct Settings {
    pub pipeline_id: String,
    pub endpoint: String,
    pub ops: Ops,
    /// `budget.max_tokens` with `period: day`. Every stage declares one, as `runnel-enrich validate`
    /// requires; the default is far above what a test spends.
    pub max_tokens: Option<u64>,
    /// `budget.period`, as the document spells it.
    pub period: Option<&'static str>,
    /// `limits.max_calls_per_run`.
    pub max_calls_per_run: Option<u64>,
    /// `limits.max_items_per_run`.
    pub max_items_per_run: Option<u64>,
    /// The `drift:` line of the smart classification, as a YAML flow mapping.
    pub drift: Option<&'static str>,
    pub max_concurrency: u32,
    pub max_attempts: u32,
    pub version_column: VersionColumn,
    /// A complete JSON schema for the table, in place of the generated properties.
    pub stream_schema: Option<Value>,
    /// The `on_version_change` of the smart classification, as YAML.
    pub on_version_change: &'static str,
    /// Lines of the stage that set the mode and the `batch` cadence, as YAML (indented two spaces,
    /// each line ending in a newline).
    pub mode: &'static str,
    /// The `destination:` block of the pipeline, as YAML ending in a newline, in place of the
    /// local directory the fixture writes by default.
    pub destination: Option<String>,
}

impl Settings {
    pub fn new(pipeline_id: &str, endpoint: &str) -> Self {
        Self {
            pipeline_id: pipeline_id.to_owned(),
            endpoint: endpoint.to_owned(),
            ops: Ops::Full,
            max_tokens: Some(1_000_000_000),
            period: Some("day"),
            max_calls_per_run: None,
            max_items_per_run: None,
            drift: None,
            max_concurrency: 2,
            max_attempts: 1,
            version_column: VersionColumn::Plain,
            stream_schema: None,
            on_version_change: "new_items_only",
            mode: "",
            destination: None,
        }
    }
}

pub struct World {
    pub dir: PathBuf,
}

impl World {
    pub fn new(name: &str) -> Self {
        // The module path keeps two test files that name a world alike apart: each of them
        // includes this file as a module of its own in the one test process.
        let bundle = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!(
            "enrich-run-{}-{name}",
            module_path!().replace("::", "-")
        ));
        let _ = std::fs::remove_dir_all(&bundle);
        // The directory of the test is the `pipelines` folder of a bundle, so that a Pipeline
        // in it finds `manifests/<id>/manifest.yaml` beside the folder.
        let dir = bundle.join("pipelines");
        std::fs::create_dir_all(dir.join("audio")).expect("create the test directory");
        Self { dir }
    }

    /// Writes the manifest `id` of the bundle.
    pub fn write_manifest(&self, id: &str, text: &str) {
        let dir = self.dir.join("../manifests").join(id);
        std::fs::create_dir_all(&dir).expect("create the manifest directory");
        std::fs::write(dir.join("manifest.yaml"), text).expect("write the manifest");
    }

    pub fn origin(&self) -> PathBuf {
        self.dir.join("origin")
    }

    pub fn destination(&self) -> PathBuf {
        self.dir.join("derived")
    }

    pub fn pipeline_file(&self, id: &str) -> PathBuf {
        self.dir.join(format!("{id}.yaml"))
    }

    pub fn audio_file(&self, id: &str) -> PathBuf {
        let path = self.dir.join("audio").join(format!("{id}.wav"));
        if !path.exists() {
            std::fs::write(&path, format!("RIFF-audio-of-{id}")).expect("write the audio");
        }
        path
    }

    /// The origin commits `rows` as its next view object, with the real object writer and the local
    /// destination.
    pub fn publish_origin(&self, run: &str, survey_memos: &[Memo]) {
        register();
        let rows: Vec<Value> = survey_memos
            .iter()
            .map(|memo| {
                let file = self.audio_file(&memo.id);
                let bytes = std::fs::read(&file).expect("read the audio");
                let mut row = json!({
                    "survey_id": format!("conv-{}", memo.id),
                    "memo_id": memo.id,
                    PATH: format!("file://{}", file.display()),
                    SHA256: runnel_core::digest::sha256_hex(&bytes),
                    CONTENT_TYPE: "audio/wav",
                    SIZE: bytes.len(),
                    STATUS: memo.status,
                });
                if let Some(started) = &memo.started_at {
                    row["started_at"] = json!(started);
                }
                row
            })
            .collect();
        let schema = origin_schema();
        let dir = self.dir.join("origin-documents");
        std::fs::create_dir_all(&dir).expect("create the origin documents");
        self.write_manifest(
            "origin-source",
            &json!({
                "api_version": "runnel/v1",
                "kind": "manifest",
                "id": "origin-source",
                "version": "0.1.0",
                "config_schema": {"type": "object", "additionalProperties": false, "properties": {}},
                "base_url": "https://api.example.com/",
                "auth": {"type": "none"},
                "check": {"stream_names": ["survey_memos"]},
                "streams": [{
                    "name": "survey_memos",
                    "path": "survey_memos",
                    "method": "GET",
                    "records_path": ["records"],
                    "schema": schema,
                }],
            })
            .to_string(),
        );
        let documents = [(
            "pipeline.json",
            json!({
                "api_version": "runnel/v1",
                "kind": "pipeline",
                "id": ORIGIN_PIPELINE,
                "source": {"manifest": "origin-source"},
                "destination": {
                    "manifest": "local",
                    "config": {
                        "path": self.origin().display().to_string(),
                        "format": "parquet",
                    },
                },
                "streams": [{"name": "survey_memos", "sync_mode": "full_refresh"}],
                "output": {
                    "write_mode": "append",
                    "schema": schema,
                },
            }),
        )];
        for (file, document) in &documents {
            std::fs::write(dir.join(file), document.to_string()).expect("write the document");
        }
        let origin = runnel_core::load_pipeline(
            &dir.join("pipeline.json"),
            runnel_core::LoadScope::All,
            None,
        )
        .unwrap_or_else(|error| panic!("the origin does not load: {error:?}"));
        let mut store = LocalObjectStore::new(self.origin()).expect("the origin store");
        let output = LocalObjectStore::new(self.origin()).expect("the origin store");
        let selected: Vec<usize> = origin
            .plan
            .selected_stream_descriptors()
            .iter()
            .map(|stream| stream.source_index)
            .collect();
        let run_id = uuid::Uuid::new_v5(&uuid::Uuid::NAMESPACE_URL, run.as_bytes()).to_string();
        let limits = Limits {
            records: rows.len().max(64),
            ..limits()
        };
        let (manifest, _) = commit::run_object_with_ports(
            &origin,
            &run_id,
            "attempt",
            "worker",
            &limits,
            |destination| {
                ConfiguredRecordSink::new_for_selection(
                    output,
                    destination,
                    ORIGIN_PIPELINE.to_owned(),
                    run_id.clone(),
                    "attempt".to_owned(),
                    BatchLimits {
                        records: 64,
                        bytes: MAX_BYTES,
                        upload_timeout: TIMEOUT,
                    },
                    &selected,
                )
            },
            &mut store,
            &mut Records { rows },
            &mut NoSecrets,
            &mut FixedTime,
            &NeverCancelled,
            lease_policy(),
        )
        .expect("the origin run starts");
        assert_eq!(manifest.status, TerminalStatus::Succeeded, "{manifest:?}");
    }

    /// Writes the documents of an enrich pipeline over the origin and returns its file.
    pub fn write_pipeline(&self, settings: &Settings) -> PathBuf {
        let id = &settings.pipeline_id;
        self.write_manifest(
            "origin-view",
            &format!(
                "api_version: runnel/v1\nkind: runnel-view\norigin:\n  pipeline_id: {ORIGIN_PIPELINE}\n  path: {}\n  format: parquet\nstreams:\n  - name: survey_memos\n",
                self.origin().display()
            ),
        );
        let destination = self.destination().display().to_string();
        let caps: Vec<String> = [
            settings
                .max_tokens
                .map(|tokens| format!("    max_tokens: {tokens}\n")),
            settings
                .period
                .map(|period| format!("    period: {period}\n")),
        ]
        .into_iter()
        .flatten()
        .collect();
        let budget = if caps.is_empty() {
            String::new()
        } else {
            format!("  budget:\n{}", caps.concat())
        };
        let sizes: Vec<String> = [
            settings
                .max_calls_per_run
                .map(|calls| format!("    max_calls_per_run: {calls}\n")),
            settings
                .max_items_per_run
                .map(|items| format!("    max_items_per_run: {items}\n")),
        ]
        .into_iter()
        .flatten()
        .collect();
        let budget = if sizes.is_empty() {
            budget
        } else {
            format!("{budget}  limits:\n{}", sizes.concat())
        };
        let version_property = match settings.version_column {
            VersionColumn::Plain => "{type: string}",
            VersionColumn::Nullable => "{type: string, nullable: true}",
            VersionColumn::Union => "{type: [string, \"null\"]}",
        };
        let (operations, properties, required) = match settings.ops {
            Ops::Full => (
                FULL_OPERATIONS.to_owned(),
                format!("{BASE_PROPERTIES}{FULL_PROPERTIES}"),
                "[survey_id, memo_id, _runnel_enrich_status, visit_reason_taxonomy_version]",
            ),
            Ops::Summaries => (
                SUMMARY_OPERATIONS.to_owned(),
                format!(
                    "{BASE_PROPERTIES}        transcript: {{type: string}}\n        summary: {{type: string}}\n"
                ),
                "[survey_id, memo_id, _runnel_enrich_status]",
            ),
            Ops::Smart => (
                SMART_OPERATIONS
                    .replace("ON_VERSION_CHANGE", settings.on_version_change)
                    .replace(
                        "DRIFT_LINE",
                        &settings
                            .drift
                            .map(|drift| format!("          drift: {drift}\n"))
                            .unwrap_or_default(),
                    ),
                format!("{BASE_PROPERTIES}{SMART_PROPERTIES}"),
                "[survey_id, memo_id, _runnel_enrich_status, growth_topic_taxonomy_version]",
            ),
            Ops::TranscriptOnly => (
                TRANSCRIPT_OPERATIONS.to_owned(),
                format!("{BASE_PROPERTIES}        transcript: {{type: string}}\n"),
                "[survey_id, memo_id, _runnel_enrich_status]",
            ),
            Ops::SmartWaiting => (
                SMART_WAITING_OPERATIONS.to_owned(),
                format!(
                    "{BASE_PROPERTIES}{SMART_WAITING_PROPERTIES}        growth_topic_taxonomy_version: {version_property}\n"
                ),
                "[survey_id, memo_id, _runnel_enrich_status, growth_topic_taxonomy_version]",
            ),
        };
        let schema = match &settings.stream_schema {
            Some(schema) => format!("      schema: {schema}\n"),
            None => format!(
                "      schema:\n        type: object\n        required: {required}\n        properties:\n{}",
                shifted(&properties, 2)
            ),
        };
        let destination = settings.destination.clone().unwrap_or_else(|| {
            format!("destination:\n  manifest: local\n  config:\n    path: {destination}\n    format: parquet\n")
        });
        // The stage's keys, written one level up and shifted under the stage id below.
        let stage = format!(
            "{mode}  model:
    provider: vertex
    project: example-project
    location: us-central1
    name: example-model
    thinking_budget: 0
    endpoint: {endpoint}
    pricing:
      input_text: 0.30
      input_audio: 1.00
      output: 2.50
  rate:
    max_concurrency: {concurrency}
    requests_per_minute: 6000
    tokens_per_minute: 100000000
    max_attempts: {attempts}
    request_timeout_seconds: 20
{budget}  outputs:
    memo_enrichment:
      primary_key: [survey_id, memo_id]
      order_by: _runnel_enrich_enriched_at
      operations:
{operations}{schema}",
            mode = settings.mode,
            endpoint = settings.endpoint,
            concurrency = settings.max_concurrency,
            attempts = settings.max_attempts,
        );
        let text = format!(
            "api_version: runnel/v1
kind: pipeline
id: {id}
source:
  manifest: origin-view
{destination}streams:
  - name: survey_memos
    sync_mode: incremental
enrich:
  {id}:
    input: {{stream: survey_memos}}
{}",
            shifted(&stage, 2)
        );
        let file = self.pipeline_file(id);
        std::fs::write(&file, text).expect("write the pipeline");
        file
    }

    /// `runnel-enrich <args> --pipeline <file>` in this world.
    pub fn enrich(&self, args: &[&str], pipeline: &Path) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_runnel-enrich"));
        command
            .args(args)
            .arg("--pipeline")
            .arg(pipeline)
            .env_remove("RUNNEL_PIPELINE_CONFIG_SHA256")
            .env_remove("RUNNEL_ENRICH_LOG_LEVEL")
            .current_dir(&self.dir)
            .stdin(Stdio::null());
        command
    }

    /// Runs `runnel-enrich run --json` and returns its result with the exit code.
    pub fn run(&self, pipeline: &Path, key: &str) -> (Option<i32>, Value, String) {
        let output = self
            .enrich(&["run", "--json", "--idempotency-key", key], pipeline)
            .output()
            .expect("run runnel-enrich");
        parsed(output)
    }
}

/// `text` with every line that is not blank indented `by` more spaces.
fn shifted(text: &str, by: usize) -> String {
    let pad = " ".repeat(by);
    text.split_inclusive('\n')
        .map(|line| {
            if line.trim().is_empty() {
                line.to_owned()
            } else {
                format!("{pad}{line}")
            }
        })
        .collect()
}

/// The exit code, the JSON result (`Null` when there is none) and the standard error.
pub fn parsed(output: Output) -> (Option<i32>, Value, String) {
    let stdout = String::from_utf8_lossy(&output.stdout).into_owned();
    let result = stdout
        .lines()
        .rev()
        .find_map(|line| serde_json::from_str::<Value>(line).ok())
        .unwrap_or(Value::Null);
    (
        output.status.code(),
        result,
        String::from_utf8_lossy(&output.stderr).into_owned(),
    )
}

const BASE_PROPERTIES: &str = "        survey_id: {type: string}
        memo_id: {type: string}
        _runnel_enrich_status: {type: string}
        _runnel_enrich_errors_json: {type: string}
        _runnel_enrich_cost_usd: {type: number}
        _runnel_enrich_enriched_at: {type: string, format: date-time}
";

const FULL_PROPERTIES: &str = "        _runnel_file_path: {type: string}
        transcript: {type: string}
        summary: {type: string}
        sentiment: {type: string}
        sentiment_score: {type: number}
        visit_reason: {type: string}
        visit_reason_taxonomy_version: {type: string}
";

const SMART_WAITING_PROPERTIES: &str = "        transcript: {type: string}
        summary: {type: string}
        sentiment: {type: string}
        sentiment_score: {type: number}
        growth_topic: {type: string}
        growth_topic_confidence: {type: number}
        growth_topic_rationale: {type: string}
        growth_topic_other_suggestion: {type: string}
";

const SMART_PROPERTIES: &str = "        _runnel_file_path: {type: string}
        transcript: {type: string}
        summary: {type: string}
        growth_topic: {type: string, nullable: true}
        growth_topic_taxonomy_version: {type: string, nullable: true}
";

const SMART_OPERATIONS: &str = "        transcript:
          kind: transcription
        summary:
          kind: summary
          from: transcript
        growth_topic:
          kind: classification
          from: summary
          taxonomy: {file: taxonomies/growth-topic.yaml}
          propose: {sample_size: 8, max_labels: 6, seed: 7}
          on_version_change: ON_VERSION_CHANGE
DRIFT_LINE";

const SUMMARY_OPERATIONS: &str = "        transcript:
          kind: transcription
        summary:
          kind: summary
          from: transcript
";

const SMART_WAITING_OPERATIONS: &str = "        transcript:
          kind: transcription
        summary:
          kind: summary
          from: transcript
        sentiment:
          kind: sentiment
          from: transcript
        growth_topic:
          kind: classification
          from: transcript
          taxonomy: {file: taxonomies/growth-topic.yaml}
";

const TRANSCRIPT_OPERATIONS: &str = "        transcript:
          kind: transcription
";

const FULL_OPERATIONS: &str = "        transcript:
          kind: transcription
        summary:
          kind: summary
          from: transcript
        sentiment:
          kind: sentiment
          from: transcript
        visit_reason:
          kind: classification
          from: transcript
          taxonomy: {name: survey-reason, version: 1}
          labels:
            - id: catalogue_question
              description: Questions about a catalogue record.
            - id: cabinet_issue
              description: Cabinet or drawer breakdown.
";

pub fn origin_schema() -> Value {
    json!({"type": "object", "properties": {
        "survey_id": {"type": "string"},
        "memo_id": {"type": "string"},
        PATH: {"type": "string"},
        SHA256: {"type": "string"},
        CONTENT_TYPE: {"type": "string"},
        SIZE: {"type": "integer"},
        STATUS: {"type": "string"},
        "started_at": {"type": "string"},
    }, "required": ["memo_id"]})
}

fn limits() -> Limits {
    Limits {
        requests: 32,
        pages: 32,
        records: 64,
        response_bytes: MAX_BYTES,
        total_bytes: MAX_BYTES,
        retries: 0,
        ..Limits::default()
    }
}

fn lease_policy() -> LeasePolicy {
    LeasePolicy::new(
        Duration::from_secs(30),
        Duration::from_secs(5),
        Duration::from_secs(1),
        Duration::from_secs(300),
        Duration::from_secs(10),
    )
    .expect("a lease policy")
}

static REGISTER: Once = Once::new();

fn register() {
    REGISTER.call_once(|| {
        runnel_local::register_local().expect("the local destination registers");
    });
}

/// The origin's HTTP source: one endpoint that answers with the rows of the test.
struct Records {
    rows: Vec<Value>,
}

impl HttpPort for Records {
    fn send(
        &mut self,
        request: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        assert_eq!(
            request.url.split('?').next(),
            Some("https://api.example.com/survey_memos")
        );
        Ok(HttpResponse {
            status: 200,
            headers: BTreeMap::new(),
            body: serde_json::to_vec(&json!({"records": self.rows})).expect("rows serialize"),
        })
    }
}

struct FixedTime;

impl Clock for FixedTime {
    fn now(&self) -> DateTime<Utc> {
        DateTime::parse_from_rfc3339("2026-01-10T12:00:00Z")
            .expect("a time")
            .with_timezone(&Utc)
    }

    fn elapsed(&self) -> Duration {
        Duration::ZERO
    }

    fn sleep(&mut self, _: Duration) {
        panic!("the origin fixture must not retry")
    }

    fn fork_for_worker(&self) -> Option<Box<dyn Clock + Send>> {
        Some(Box::new(FixedTime))
    }
}

/// The binary `name` of `package`, built beside the test binary when it is not there. The chain test
/// runs it as a child process: the enrichment tool links no transform code.
pub fn sibling_binary(package: &str, name: &str) -> PathBuf {
    let enrich = PathBuf::from(env!("CARGO_BIN_EXE_runnel-enrich"));
    let directory = enrich.parent().expect("the binary directory");
    let binary = directory.join(format!("{name}{}", std::env::consts::EXE_SUFFIX));
    if !binary.exists() {
        let target = directory.parent().expect("the target directory");
        let cargo = std::env::var("CARGO").unwrap_or_else(|_| "cargo".to_owned());
        let status = Command::new(cargo)
            .args(["build", "--locked", "-p", package, "--bin", name])
            .arg("--target-dir")
            .arg(target)
            .status()
            .expect("run cargo build");
        assert!(status.success(), "cargo build -p {package} failed");
    }
    binary
}

/// Every row of the stream's committed view in the local directory `root`, as `runnel-view` decodes
/// it.
pub fn view_rows(root: &Path, pipeline: &str, stream: &str) -> Vec<Value> {
    use runnel_core::commit::{CommitControlPort, ObjectRef, ViewCursor, read_view_increment};
    use runnel_core::execution::DestinationFormat;
    let mut store = LocalObjectStore::open_existing(root.to_owned()).expect("open the store");
    let key = serde_json::to_string(&(None::<&str>, stream)).expect("a stream key");
    let mut rows = Vec::new();
    let _: Option<_> = read_view_increment(
        &mut store,
        pipeline,
        &key,
        TIMEOUT,
        None::<&ViewCursor>,
        |store, identity, batch: &[ObjectRef]| {
            let schema = runnel_core::commit::read_schema_document(
                store,
                pipeline,
                &identity.schema,
                TIMEOUT,
            )
            .map_err(|e| format!("{e:?}"))?
            .ok_or("no schema document")?;
            for object in batch {
                let bytes = store
                    .read_output(object, 64 << 20, TIMEOUT)
                    .map_err(|e| format!("{e:?}"))?;
                rows.extend(
                    runnel_formats::decode_committed_records(
                        DestinationFormat::Parquet,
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
    .expect("read the view");
    rows
}

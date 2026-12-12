//! A fake Vertex that answers like the model would: from the response schema of each request.
//! It counts what it receives, can fail a share of the calls, and can be slow, so a test can stop
//! a run while its calls are in flight.
#![allow(dead_code)]

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{Value, json};

use super::fake_vertex::{FakeVertex, Reply, Seen};

pub const AUDIO_TOKENS: u64 = 800;
pub const INPUT_TOKENS: u64 = 1000;
pub const OUTPUT_TOKENS: u64 = 100;
pub const MODEL_VERSION: &str = "fake-model-001";

/// What the fake does besides answering.
#[derive(Clone, Default)]
pub struct Script {
    /// Answers this status to every `generateContent` call, when set.
    pub fail_status: Arc<AtomicUsize>,
    /// Waits this long before each answer.
    pub delay: Duration,
    /// Answers 503 once this many `generateContent` calls came before (0 means never).
    pub fail_after: usize,
    /// How the fake answers the batch prediction job endpoints.
    pub batch: Arc<Mutex<BatchScript>>,
}

/// Where the job input and output live when they are not local files: the objects a `gs://` URI
/// names, read and written the way the provider would reach them.
pub trait ObjectIo: Send + Sync {
    fn read(&self, uri: &str) -> Option<Vec<u8>>;
    fn write(&self, uri: &str, bytes: &[u8]);
}

/// What is wrong with the output file of a job that succeeded.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum OutputFault {
    #[default]
    None,
    /// The job reports success but wrote no output file.
    Missing,
    /// The last line stops in the middle, as a write cut short.
    PartialLastLine,
    /// A line in the middle is not JSON.
    GarbageLine,
}

/// How a batch prediction job of the fake ends.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BatchOutcome {
    Succeed,
    Fail,
    Expire,
}

/// The script of the batch job endpoints. The fake runs a job like Vertex does, in states: a `get`
/// answers `JOB_STATE_RUNNING` for the first `running_polls` times, then the job's outcome.
#[derive(Debug)]
pub struct BatchScript {
    pub running_polls: usize,
    /// The outcome of each job in the order it is created; the last one repeats.
    pub outcomes: Vec<BatchOutcome>,
    /// Operations whose lines the job answers with an error status.
    pub error_operations: Vec<String>,
    /// Operations whose lines the job leaves out of its output.
    pub omit_operations: Vec<String>,
    /// Creates answer 503 while this is set.
    pub fail_creates: bool,
    /// A create that succeeds at the provider but whose answer is lost: the job exists and the
    /// create call fails with 503, once.
    pub lose_next_create_answer: bool,
    /// The output lists the answers last request first, as a provider that does not keep order.
    pub reverse_output: bool,
    /// Reads the input and writes the output through this store when set; local files otherwise.
    pub objects: Option<Arc<dyn ObjectIo>>,
    pub output_fault: OutputFault,
}

impl std::fmt::Debug for dyn ObjectIo {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("ObjectIo")
    }
}

impl Default for BatchScript {
    fn default() -> Self {
        Self {
            running_polls: 1,
            outcomes: vec![BatchOutcome::Succeed],
            error_operations: Vec::new(),
            omit_operations: Vec::new(),
            fail_creates: false,
            lose_next_create_answer: false,
            reverse_output: false,
            objects: None,
            output_fault: OutputFault::None,
        }
    }
}

struct FakeJob {
    id: usize,
    display_name: String,
    input_uri: String,
    output_prefix: String,
    outcome: BatchOutcome,
    polls: usize,
}

const PARENT: &str = "projects/example-project/locations/us-central1";

fn job_json(job: &FakeJob, state: &str, output_dir: Option<String>) -> Value {
    let mut value = json!({
        "name": format!("{PARENT}/batchPredictionJobs/{}", job.id),
        "displayName": job.display_name,
        "state": state,
    });
    if let Some(dir) = output_dir {
        value["outputInfo"] = json!({"gcsOutputDirectory": dir});
    }
    value
}

fn local_path(uri: &str) -> std::path::PathBuf {
    std::path::PathBuf::from(uri.strip_prefix("file://").expect("a file URI"))
}

/// Writes the output a succeeded job leaves: one line per request, answered like `generateContent`
/// answers it (or with an error status, or left out), in a folder below the output prefix.
fn write_output(job: &FakeJob, script: &BatchScript) -> String {
    let input = match &script.objects {
        Some(objects) => String::from_utf8(objects.read(&job.input_uri).expect("the job input"))
            .expect("a UTF-8 input"),
        None => std::fs::read_to_string(local_path(&job.input_uri)).expect("the job input"),
    };
    let mut lines = String::new();
    let mut input_lines: Vec<&str> = input.lines().collect();
    if script.reverse_output {
        input_lines.reverse();
    }
    for line in input_lines {
        let request: Value = serde_json::from_str(line).expect("an input line");
        let request = request["request"].clone();
        let operation = request["labels"]["enrich_op"].as_str().unwrap_or_default();
        if script.omit_operations.iter().any(|op| op == operation) {
            continue;
        }
        let out = if script.error_operations.iter().any(|op| op == operation) {
            json!({"status": "internal error", "request": request})
        } else {
            let reply = answer(&Seen {
                method: "POST".to_owned(),
                path: "/x:generateContent".to_owned(),
                authorized: true,
                content_type: None,
                body: request.clone(),
            });
            let response: Value = serde_json::from_str(&reply.body).expect("an answer");
            json!({"status": "", "processed_time": "2026-11-21T10:00:00Z",
                "request": request, "response": response})
        };
        lines.push_str(&out.to_string());
        lines.push('\n');
    }
    match script.output_fault {
        OutputFault::None | OutputFault::Missing => {}
        OutputFault::PartialLastLine => {
            let cut = lines.trim_end().len() - 20;
            lines.truncate(cut);
        }
        OutputFault::GarbageLine => {
            let mut all: Vec<&str> = lines.lines().collect();
            all.insert(1, "{this is not json");
            lines = all.join("\n") + "\n";
        }
    }
    let folder = format!("{}prediction-model-2026", job.output_prefix);
    if script.output_fault == OutputFault::Missing {
        return folder;
    }
    match &script.objects {
        Some(objects) => objects.write(&format!("{folder}/predictions.jsonl"), lines.as_bytes()),
        None => {
            let dir = local_path(&folder);
            std::fs::create_dir_all(&dir).expect("the output folder");
            std::fs::write(dir.join("predictions.jsonl"), lines).expect("the output file");
        }
    }
    folder
}

/// The batch job endpoints: create, list by display name, get.
fn batch_reply(seen: &Seen, jobs: &mut Vec<FakeJob>, script: &mut BatchScript) -> Reply {
    let path = seen.path.split('?').next().unwrap_or_default();
    let not_found = || Reply {
        status: 404,
        body: "{}".to_owned(),
        headers: Vec::new(),
    };
    if seen.method == "POST" {
        if script.fail_creates {
            return Reply {
                status: 503,
                body: "{}".to_owned(),
                headers: Vec::new(),
            };
        }
        let body = &seen.body;
        let id = jobs.len() + 1;
        let outcome = script
            .outcomes
            .get(id - 1)
            .or(script.outcomes.last())
            .copied()
            .unwrap_or(BatchOutcome::Succeed);
        let job = FakeJob {
            id,
            display_name: body["displayName"].as_str().unwrap_or_default().to_owned(),
            input_uri: body["inputConfig"]["gcsSource"]["uris"][0]
                .as_str()
                .unwrap_or_default()
                .to_owned(),
            output_prefix: body["outputConfig"]["gcsDestination"]["outputUriPrefix"]
                .as_str()
                .unwrap_or_default()
                .to_owned(),
            outcome,
            polls: 0,
        };
        let reply = Reply::json(job_json(&job, "JOB_STATE_PENDING", None));
        jobs.push(job);
        if script.lose_next_create_answer {
            script.lose_next_create_answer = false;
            return Reply {
                status: 503,
                body: "{}".to_owned(),
                headers: Vec::new(),
            };
        }
        return reply;
    }
    if path.ends_with("/batchPredictionJobs") {
        let wanted = seen
            .path
            .split("display_name%3D%22")
            .nth(1)
            .and_then(|rest| rest.split("%22").next())
            .unwrap_or_default()
            .to_owned();
        let found: Vec<Value> = jobs
            .iter()
            .filter(|job| job.display_name == wanted)
            .map(|job| job_json(job, "JOB_STATE_PENDING", None))
            .collect();
        return Reply::json(json!({ "batchPredictionJobs": found }));
    }
    let Some(id) = path
        .rsplit('/')
        .next()
        .and_then(|id| id.parse::<usize>().ok())
    else {
        return not_found();
    };
    let Some(job) = jobs.iter_mut().find(|job| job.id == id) else {
        return not_found();
    };
    job.polls += 1;
    if job.polls <= script.running_polls {
        return Reply::json(job_json(job, "JOB_STATE_RUNNING", None));
    }
    Reply::json(match job.outcome {
        BatchOutcome::Succeed => {
            let folder = write_output(job, script);
            job_json(job, "JOB_STATE_SUCCEEDED", Some(folder))
        }
        BatchOutcome::Fail => job_json(job, "JOB_STATE_FAILED", None),
        BatchOutcome::Expire => job_json(job, "JOB_STATE_EXPIRED", None),
    })
}

fn fabricate(schema: &Value, name: &str, tag: &str) -> Value {
    match schema["type"].as_str() {
        Some("OBJECT") => {
            let mut out = serde_json::Map::new();
            for (property, inner) in schema["properties"].as_object().into_iter().flatten() {
                out.insert(property.clone(), fabricate(inner, property, tag));
            }
            Value::Object(out)
        }
        Some("ARRAY") => match schema["items"]["enum"].as_array() {
            Some(options) => json!([options[0]]),
            None => json!([]),
        },
        Some("STRING") => match schema["enum"].as_array() {
            Some(options) => options[0].clone(),
            None => json!(format!("{name} of {tag}")),
        },
        Some("NUMBER") => json!(0.5),
        Some("INTEGER") => json!(3),
        Some("BOOLEAN") => json!(true),
        _ => Value::Null,
    }
}

/// What names the item a request is about: the audio object or the text it reads.
fn tag(request: &Value) -> String {
    let part = &request["contents"][0]["parts"][0];
    part["fileData"]["fileUri"]
        .as_str()
        .or_else(|| part["text"].as_str())
        .map(str::to_owned)
        .unwrap_or_else(|| {
            part["inlineData"]["data"]
                .as_str()
                .unwrap_or("inline")
                .chars()
                .take(24)
                .collect()
        })
}

fn has_audio(request: &Value) -> bool {
    let part = &request["contents"][0]["parts"][0];
    part.get("fileData").is_some() || part.get("inlineData").is_some()
}

fn details(audio: bool) -> Value {
    if audio {
        json!([{"modality":"TEXT","tokenCount":INPUT_TOKENS - AUDIO_TOKENS},{"modality":"AUDIO","tokenCount":AUDIO_TOKENS}])
    } else {
        json!([{"modality":"TEXT","tokenCount":INPUT_TOKENS}])
    }
}

pub fn answer(seen: &Seen) -> Reply {
    let audio = has_audio(&seen.body);
    if seen.path.ends_with(":countTokens") {
        return Reply::json(
            json!({"totalTokens": INPUT_TOKENS, "promptTokensDetails": details(audio)}),
        );
    }
    let schema = &seen.body["generationConfig"]["responseSchema"];
    let output = fabricate(schema, "", &tag(&seen.body));
    Reply::json(json!({
        "candidates":[{"content":{"parts":[{"text": output.to_string()}]},"finishReason":"STOP"}],
        "modelVersion": MODEL_VERSION,
        "usageMetadata":{"promptTokenCount":INPUT_TOKENS,"candidatesTokenCount":OUTPUT_TOKENS,
            "promptTokensDetails": details(audio)}
    }))
}

/// A fake that answers every call, scripted by `script`.
pub fn start(script: Script) -> (FakeVertex, Arc<AtomicUsize>) {
    let generated = Arc::new(AtomicUsize::new(0));
    let counter = generated.clone();
    let mut jobs: Vec<FakeJob> = Vec::new();
    let fake = FakeVertex::start_with(Box::new(move |seen: &Seen, _| {
        if seen.path.contains("/batchPredictionJobs") {
            let mut batch = script.batch.lock().expect("batch script");
            return batch_reply(seen, &mut jobs, &mut batch);
        }
        if !script.delay.is_zero() {
            std::thread::sleep(script.delay);
        }
        if seen.path.ends_with(":generateContent") {
            let before = counter.fetch_add(1, Ordering::SeqCst);
            let status = script.fail_status.load(Ordering::SeqCst);
            if status != 0 {
                return Reply {
                    status: status as u16,
                    body: "{}".to_owned(),
                    headers: Vec::new(),
                };
            }
            if script.fail_after != 0 && before >= script.fail_after {
                return Reply {
                    status: 503,
                    body: "{}".to_owned(),
                    headers: Vec::new(),
                };
            }
        }
        answer(seen)
    }));
    (fake, generated)
}

/// The `generateContent` requests a fake saw.
pub fn generate_calls(fake: &FakeVertex) -> usize {
    fake.seen()
        .iter()
        .filter(|seen| seen.path.ends_with(":generateContent"))
        .count()
}

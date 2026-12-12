//! Independent, hand-authored request/record/state contracts. This suite is deliberately
//! separate from corpus smoke, whose responses are inferred from each manifest.
use chrono::{DateTime, Utc};
use runnel_core::execution::{
    Clock, ExecutionError, HttpPort, HttpRequest, HttpResponse, HttpTransportOptions, Limits,
    RecordSink, SecretPort, SecretValue, SourceHttpAction,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    path::PathBuf,
    sync::atomic::{AtomicUsize, Ordering},
    time::Duration,
};

const FIXTURE: &[u8] = include_bytes!("../replays/semantic-v2-cdk-7.45.0.json");
const CDK_COMMIT: &str = "fd9e6c221f30e7b513428f22db87331275459799";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Suite {
    format: String,
    cdk_version: String,
    cdk_commit: String,
    reference_kind: String,
    references: Vec<String>,
    cases: Vec<Case>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Case {
    id: String,
    contract: String,
    source: Value,
    sync_mode: String,
    #[serde(default)]
    checkpoint_sink: bool,
    runs: Vec<Read>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Read {
    input_state: Option<Value>,
    #[serde(default)]
    resume_from_previous_state: bool,
    #[serde(default)]
    resume_from_checkpoint: bool,
    exchanges: Vec<Exchange>,
    records: Vec<Value>,
    durable_records: Option<Vec<Value>>,
    state: Option<Value>,
    error_status: Option<u16>,
    checkpoints: Vec<Value>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Exchange {
    request: ExpectedRequest,
    response: Value,
    status: Option<u16>,
}
#[derive(Clone, Deserialize, Serialize, PartialEq)]
#[serde(deny_unknown_fields)]
struct ExpectedRequest {
    method: String,
    path: String,
    query: Vec<[String; 2]>,
    headers: BTreeMap<String, String>,
    #[serde(default)]
    body_json: Option<Value>,
    #[serde(default)]
    body_form: Option<Vec<[String; 2]>>,
    /// Fixture metadata at the core boundary, not an observation of network timing.
    #[serde(default, skip_serializing_if = "ExpectedTransport::is_default")]
    transport: ExpectedTransport,
}

#[derive(Clone, Default, Deserialize, Serialize, PartialEq)]
#[serde(deny_unknown_fields)]
struct ExpectedTransport {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    connect_timeout: Option<Duration>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    read_timeout: Option<Duration>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    tcp_keepalive: Option<bool>,
}

impl ExpectedTransport {
    fn is_default(&self) -> bool {
        *self == Self::default()
    }
}

impl From<HttpTransportOptions> for ExpectedTransport {
    fn from(options: HttpTransportOptions) -> Self {
        Self {
            connect_timeout: options.connect_timeout,
            read_timeout: options.read_timeout,
            tcp_keepalive: options.tcp_keepalive,
        }
    }
}

#[derive(Serialize)]
pub struct SuiteReport {
    pub format: &'static str,
    pub fixture_sha256: String,
    pub cdk_version: String,
    pub cdk_commit: String,
    pub reference_kind: String,
    pub references: Vec<String>,
    pub passed: bool,
    pub cases: Vec<CaseReport>,
}
#[derive(Serialize)]
pub struct CaseReport {
    pub id: String,
    pub passed: bool,
    pub error: Option<String>,
    pub reads: Vec<ReadEvidence>,
}
#[derive(Serialize)]
pub struct ReadEvidence {
    requests: usize,
    records: usize,
    checkpoints: usize,
    requests_sha256: String,
    records_sha256: String,
    state_sha256: String,
    checkpoints_sha256: String,
}

fn digest(value: &impl Serialize) -> String {
    runnel_core::digest::sha256_hex(serde_json::to_vec(value).expect("fixture serializes"))
}

struct Replay<'a> {
    exchanges: &'a [Exchange],
    observed: Vec<ExpectedRequest>,
    mismatch: Option<String>,
}

/// This port observes headers supplied by the core, before the network transport adds its
/// own Host/Content-Length/User-Agent headers. Names are case-insensitive; values are exact.
/// Reject ambiguous differently cased duplicates rather than silently keeping the last one.
fn normalized_headers(headers: &BTreeMap<String, String>) -> Option<BTreeMap<String, String>> {
    let mut normalized = BTreeMap::new();
    for (name, value) in headers {
        if normalized
            .insert(name.to_ascii_lowercase(), value.clone())
            .is_some()
        {
            return None;
        }
    }
    Some(normalized)
}

impl HttpPort for Replay<'_> {
    // Replay matches declared options as metadata. It does not implement socket timing.
    fn supports_transport_options(&self, options: &HttpTransportOptions) -> bool {
        options.validate()
    }

    fn send(
        &mut self,
        request: &HttpRequest,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        let parsed = url::Url::parse(&request.url).map_err(|_| ExecutionError::Http)?;
        let headers = normalized_headers(&request.headers);
        let mut actual = ExpectedRequest {
            method: request.method.as_str().to_owned(),
            path: parsed.path().to_owned(),
            query: parsed
                .query_pairs()
                .map(|(key, value)| [key.into_owned(), value.into_owned()])
                .collect(),
            body_json: None,
            body_form: None,
            headers: headers.clone().unwrap_or_default(),
            transport: request.transport.into(),
        };
        actual.query.sort();
        if let Some(body) = &request.body {
            if actual
                .headers
                .get("content-type")
                .is_some_and(|v| v.starts_with("application/x-www-form-urlencoded"))
            {
                let mut pairs = url::form_urlencoded::parse(body)
                    .map(|(key, value)| [key.into_owned(), value.into_owned()])
                    .collect::<Vec<_>>();
                pairs.sort();
                actual.body_form = Some(pairs);
            } else {
                actual.body_json = Some(
                    serde_json::from_slice(body).unwrap_or(Value::String("invalid-json".into())),
                );
            }
        }
        let index = self.observed.len();
        self.observed.push(actual.clone());
        let expected = self.exchanges.get(index);
        let matches = expected.is_some_and(|exchange| {
            let mut expected = exchange.request.clone();
            expected.query.sort();
            if let Some(pairs) = &mut expected.body_form {
                pairs.sort();
            }
            let expected_headers = normalized_headers(&expected.headers);
            expected.headers = expected_headers.clone().unwrap_or_default();
            headers.is_some() && expected_headers.is_some() && expected == actual
        });
        if !matches
            || parsed.origin().ascii_serialization() != "https://api.example.invalid"
            || timeout.is_zero()
        {
            self.mismatch.get_or_insert_with(|| {
                format!(
                    "request {} differs in method, origin, path, query, headers, body or transport options (or is unexpected)",
                    index + 1
                )
            });
            return Err(ExecutionError::Http);
        }
        let exchange = expected.expect("matched an exchange");
        let body = serde_json::to_vec(&exchange.response).expect("fixture serializes");
        if body.len() > max_bytes {
            return Err(ExecutionError::Budget);
        }
        Ok(HttpResponse {
            status: exchange.status.unwrap_or(200),
            headers: BTreeMap::new(),
            body,
        })
    }
}

struct NoSecrets;
impl SecretPort for NoSecrets {
    fn access(&mut self, _: &str, _: Duration) -> Result<SecretValue, ExecutionError> {
        Err(ExecutionError::Secret)
    }
}
struct Time(Duration);
impl Clock for Time {
    fn now(&self) -> DateTime<Utc> {
        "2026-09-28T12:00:00Z"
            .parse::<DateTime<Utc>>()
            .expect("fixture clock")
            + chrono::Duration::from_std(self.0).expect("bounded clock")
    }
    fn elapsed(&self) -> Duration {
        self.0
    }
    fn sleep(&mut self, duration: Duration) {
        self.0 += duration;
    }
}
struct Sink {
    checkpoint_sink: bool,
    records: Vec<Value>,
    checkpoints: Vec<Value>,
    checkpoint_file: PathBuf,
}

#[derive(Serialize, Deserialize)]
struct CheckpointArtifact {
    checkpoint: runnel_core::commit::CursorCheckpoint,
    records: Vec<Value>,
}
impl RecordSink for Sink {
    fn page(&mut self, _: usize, records: &[Value]) -> Result<(), ExecutionError> {
        self.records.extend_from_slice(records);
        Ok(())
    }
    fn wants_checkpoints(&self) -> bool {
        self.checkpoint_sink
    }
    fn checkpoint(
        &mut self,
        _: usize,
        checkpoint: &runnel_core::commit::CursorCheckpoint,
        _: Option<u64>,
    ) -> Result<Option<u64>, ExecutionError> {
        // Persist only from the actual successful checkpoint callback. A new invocation
        // reopens this artifact; emitted records from a later failed page cannot advance it.
        let artifact = CheckpointArtifact {
            checkpoint: checkpoint.clone(),
            records: self.records.clone(),
        };
        let bytes = serde_json::to_vec(&artifact).map_err(|_| ExecutionError::Sink)?;
        let temporary = self.checkpoint_file.with_extension("pending");
        std::fs::write(&temporary, bytes)
            .and_then(|()| std::fs::rename(&temporary, &self.checkpoint_file))
            .map_err(|_| ExecutionError::Sink)?;
        self.checkpoints.push(checkpoint.value.clone());
        Ok(None)
    }
}

struct Scratch(PathBuf);
impl Scratch {
    fn new() -> Result<Self, String> {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "runnel-semantic-replay-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir(&path)
            .map_err(|_| "cannot create replay scratch directory".to_owned())?;
        Ok(Self(path))
    }
}
impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn run_case(case: &Case, evidence: &mut Vec<ReadEvidence>) -> Result<(), String> {
    if case.contract.is_empty() || case.runs.is_empty() {
        return Err("case has no contract or reads".into());
    }
    let scratch = Scratch::new()?;
    let source = scratch.0.join("source.json");
    // The cases are written in the Airbyte declarative format, which Runnel runs only after the
    // importer converts it: the replay reads the converted manifest.
    let native = runnel_core::native_manifest::import_airbyte(
        case.source.clone(),
        "independent-replay-source",
        None,
    )
    .map_err(|error| format!("replay source does not convert: {error:?}"))?;
    std::fs::write(
        &source,
        serde_json::to_vec(&native).expect("fixture serializes"),
    )
    .map_err(|_| "cannot write replay source".to_owned())?;
    let connection = json!({"id":"independent-replay", "streams":[{"name":"items","sync_mode":case.sync_mode}], "config":{}, "secrets":{}});
    let configuration = runnel_core::load_source_execution(&source, connection)
        .map_err(|error| format!("replay source rejected: {error}"))?;
    let limits = Limits {
        retries: 0,
        requests: 32,
        pages: 32,
        partitions: 32,
        ..Limits::default()
    };
    let mut previous_state = None;
    let checkpoint_file = scratch.0.join("checkpoint.json");
    for (number, read) in case.runs.iter().enumerate() {
        let input = if read.resume_from_checkpoint {
            let bytes = std::fs::read(&checkpoint_file)
                .map_err(|_| "missing persisted checkpoint".to_owned())?;
            let artifact: CheckpointArtifact = serde_json::from_slice(&bytes)
                .map_err(|_| "invalid persisted checkpoint".to_owned())?;
            Some(artifact.checkpoint.value)
        } else if read.resume_from_previous_state {
            previous_state.clone()
        } else {
            read.input_state.clone()
        };
        if input != read.input_state {
            return Err(format!(
                "read {} restart state differs from independently expected input",
                number + 1
            ));
        }
        let states = input
            .map(|state| BTreeMap::from([(0, state)]))
            .unwrap_or_default();
        let mut replay = Replay {
            exchanges: &read.exchanges,
            observed: Vec::new(),
            mismatch: None,
        };
        let mut sink = Sink {
            checkpoint_sink: case.checkpoint_sink,
            records: Vec::new(),
            checkpoints: Vec::new(),
            checkpoint_file: checkpoint_file.clone(),
        };
        let result = configuration.plan.execute_from_state(
            &mut replay,
            &mut NoSecrets,
            &mut Time(Duration::ZERO),
            &mut sink,
            &limits,
            states,
        );
        let (state, error_status) = match &result {
            Ok(outcome) => (outcome.next_cursor_states.get(&0).cloned(), None),
            Err(error) => {
                let status = error
                    .source_http_diagnostic()
                    .filter(|d| d.action == SourceHttpAction::Fail && d.attempts == 1)
                    .and_then(|d| d.status);
                if status.is_none() && replay.mismatch.is_none() {
                    return Err(format!(
                        "read {} unexpected execution failure: {error}",
                        number + 1
                    ));
                }
                (None, status)
            }
        };
        evidence.push(ReadEvidence {
            requests: replay.observed.len(),
            records: sink.records.len(),
            checkpoints: sink.checkpoints.len(),
            requests_sha256: digest(&replay.observed),
            records_sha256: digest(&sink.records),
            state_sha256: digest(&state),
            checkpoints_sha256: digest(&sink.checkpoints),
        });
        if let Some(mismatch) = replay.mismatch {
            return Err(format!("read {}: {mismatch}", number + 1));
        }
        if replay.observed.len() != read.exchanges.len() {
            return Err(format!(
                "read {} did not consume every expected request",
                number + 1
            ));
        }
        if sink.records != read.records {
            return Err(format!(
                "read {} records differ (including order or duplicates)",
                number + 1
            ));
        }
        if state != read.state
            || error_status != read.error_status
            || result.is_err() != read.error_status.is_some()
        {
            return Err(format!("read {} terminal state/error differs", number + 1));
        }
        if sink.checkpoints != read.checkpoints {
            return Err(format!("read {} checkpoint sequence differs", number + 1));
        }
        if let Some(expected) = &read.durable_records {
            let artifact: CheckpointArtifact = serde_json::from_slice(
                &std::fs::read(&checkpoint_file)
                    .map_err(|_| "missing persisted record checkpoint".to_owned())?,
            )
            .map_err(|_| "invalid persisted record checkpoint".to_owned())?;
            if &artifact.records != expected {
                return Err(format!(
                    "read {} persisted records crossed an incomplete window",
                    number + 1
                ));
            }
        }
        previous_state = state;
    }
    Ok(())
}

pub fn run() -> SuiteReport {
    let suite: Suite = serde_json::from_slice(FIXTURE).expect("checked-in replay schema");
    assert_eq!(suite.format, "runnel-semantic-replays/1");
    assert_eq!(suite.cdk_version, runnel_core::PINNED_AIRBYTE_CDK_VERSION);
    assert_eq!(suite.cdk_commit, CDK_COMMIT);
    let cases = suite
        .cases
        .iter()
        .map(|case| {
            let mut reads = Vec::new();
            let error = run_case(case, &mut reads).err();
            CaseReport {
                id: case.id.clone(),
                passed: error.is_none(),
                error,
                reads,
            }
        })
        .collect::<Vec<_>>();
    SuiteReport {
        format: "runnel-semantic-replay-results/1",
        fixture_sha256: runnel_core::digest::sha256_hex(FIXTURE),
        cdk_version: suite.cdk_version,
        cdk_commit: suite.cdk_commit,
        reference_kind: suite.reference_kind,
        references: suite.references,
        passed: !cases.is_empty() && cases.iter().all(|case| case.passed),
        cases,
    }
}

#[cfg(test)]
#[path = "../tests/unit/replay/tests.rs"]
mod tests;

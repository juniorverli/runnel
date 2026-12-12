#![cfg(all(feature = "http", feature = "gcs"))]

//! `partition_retry` through the object commit path: the owed set rides in the child's committed
//! cursor state, so it is published by the same pointer CAS as the rows. A run that fails publishes
//! neither, and only the run that holds the connection's lease reads an owed partition: a second run
//! that starts meanwhile is refused before any request.

#[path = "unit/tests.rs"]
#[allow(dead_code)]
mod support;

use chrono::{DateTime, Utc};
use runnel_core::{
    commit::{self, CommitControlPort, LeasePolicy, TerminalStatus},
    execution::{
        Clock, ExecutionError, HttpPort, HttpRequest, HttpResponse, Limits, NeverCancelled,
        SecretPort, SecretValue, safe_url,
    },
    partition_retry::{decode_owed, owed_state_key},
};
use runnel_formats::{BatchLimits, ConfiguredRecordSink};
use serde_json::{Value, json};
use std::{collections::BTreeMap, time::Duration};
use support::{FixtureDir, Store};

// The shared support module checks this constant against the BigQuery adapter by crate path, as
// the other tests that include it do.
#[allow(dead_code)]
const BIGQUERY_COMMIT_PREFIX: &str = "bigquery-commits";

const CONNECTION: &str = "survey-memos-retry-commit";
const STREAM: &str = "[null,\"survey_memos\"]";
const START: &str = "2026-11-21T12:00:00Z";
const TIMEOUT: Duration = Duration::from_secs(5);
const MAX_BYTES: usize = 2 * 1024 * 1024;

// The shared support module calls this by crate path.
// The same signature as the binary's `register_destinations`, so the shared support module
// (`tests/unit/tests.rs`) compiles against either one.
fn register_destinations() -> Result<(), &'static str> {
    runnel_gcs::register_gcs().unwrap();
    Ok(())
}

fn source_manifest() -> Value {
    // A 404 answers an empty page; no other failure is retried.
    let retry = json!({"max_attempts": 1, "rules": [{"action": "ignore", "http_codes": [404]}]});
    let parent = json!({
        "name": "ended_surveys",
        "path": "surveys",
        "method": "GET",
        "primary_key": ["surveyId"],
        "records_path": ["surveys"],
        "incremental": {
            "cursor_field": "surveyEnd",
            "format": "%Y-%m-%dT%H:%M:%SZ",
            "start": "{{ config['start_date'] }}",
            "start_param": "ended_after",
            "inject_into": "request_parameter"
        },
        "retry": retry.clone(),
        "schema": {"type": "object"}
    });
    let survey_memos = json!({
        "name": "survey_memos",
        "path": "surveys/{{ stream_partition.survey_id }}/survey_memos",
        "method": "GET",
        "primary_key": [["surveyId"], ["id"]],
        "records_path": [],
        "incremental": {
            "cursor_field": "startTime",
            "format": "%Y-%m-%dT%H:%M:%SZ",
            "start": "{{ config['start_date'] }}"
        },
        "partitions": {"resolve": {
            "parent_stream": "ended_surveys",
            "parent_key": "surveyId",
            "param": "survey_id",
            "inject_into": "path",
            "incremental_dependency": true
        }},
        "transformations": {"filter": "{{ record.get('memoState') == 'READY' }}"},
        "retry": retry,
        "schema": {
            "type": "object", "additionalProperties": true, "required": ["id", "surveyId"],
            "properties": {"id": {"type": "string"}, "surveyId": {"type": "string"}, "startTime": {"type": "string"}}
        }
    });
    json!({
        "api_version": "runnel/v1",
        "kind": "manifest",
        "id": "survey-api",
        "version": "0.1.0",
        "base_url": "https://api.example.invalid/",
        "config_schema": {
            "type": "object", "additionalProperties": false, "required": ["start_date"],
            "properties": {"start_date": {"type": "string"}}
        },
        "check": {"stream_names": ["survey_memos"]},
        "parent_streams": [parent],
        "streams": [survey_memos]
    })
}

fn load(dir: &FixtureDir) -> runnel_core::ValidatedConfiguration {
    load_configuration(dir, false, 100)
}

fn load_configuration(
    dir: &FixtureDir,
    checkpoint: bool,
    pace: usize,
) -> runnel_core::ValidatedConfiguration {
    load_configuration_with(dir, checkpoint, pace, |_, _| {})
        .unwrap_or_else(|error| panic!("the retry fixture must load: {error:?}"))
}

fn load_configuration_with(
    dir: &FixtureDir,
    checkpoint: bool,
    pace: usize,
    customize: impl FnOnce(&mut Value, &mut String),
) -> Result<runnel_core::ValidatedConfiguration, runnel_core::ValidationFailure> {
    let mut manifest = source_manifest();
    let output = if checkpoint {
        let stream = &mut manifest["streams"][0];
        stream["transformations"]["add_fields"] =
            json!({"surveyId": "{{ stream_partition.survey_id }}"});
        let parent = &mut manifest["parent_streams"][0];
        let cursor = &mut parent["incremental"];
        cursor["step"] = json!("{{ config.get('parent_step', 'PT4H') }}");
        cursor["granularity"] = json!("PT1S");
        cursor["end"] = json!({
            "template": "{{ config.get('end_date') or now_utc().strftime('%Y-%m-%dT%H:%M:%SZ') }}"
        });
        cursor["end_param"] = json!("ended_before");
        manifest["config_schema"]["properties"]["parent_step"] = json!({"type":"string"});
        manifest["config_schema"]["properties"]["end_date"] = json!({"type":"string"});
        // The rate is a number in the manifest: a native `api_budget` rate is not a template over
        // the connection's config, so a slower pace is a different literal.
        manifest["api_budget"] = json!({
            "policies": [{"type": "moving_window", "matchers": [],
                "rates": [{"limit": pace, "window": "PT1M"}]}]
        });
        "source_identity: test-source\ncommit_granularity: window\n"
    } else {
        ""
    };
    let tuning = if checkpoint {
        let step = if pace < 100 { "PT3H" } else { "PT4H" };
        format!("  parent_step: {step}\n")
    } else {
        String::new()
    };
    let date_partitioning = if checkpoint {
        "date_partitioning: {source_path: [startTime], source_type: date-time}\n"
    } else {
        ""
    };
    let mut connection = format!(
        "id: {CONNECTION}\n{output}streams:\n- name: survey_memos\n  sync_mode: incremental\n  partition_retry: {{retention: PT24H, max_retries_per_run: 10}}\nconfig:\n  start_date: '2026-11-21T00:00:00Z'\n{tuning}"
    );
    customize(&mut manifest, &mut connection);
    let source = dir.write("source.json", &manifest.to_string());
    let connection = dir.write("connection.yaml", &connection);
    let destination = dir.write(
        "destination.yaml",
        &format!(
            r#"
type: gcs
bucket: example-bucket
prefix: fixture/survey_memos/
format: parquet
write_mode: append
{date_partitioning}schema:
  type: object
  additionalProperties: true
  required: [id, surveyId]
  properties:
    id: {{type: string}}
    surveyId: {{type: string}}
    startTime: {{type: string}}
"#
        ),
    );
    support::load_files(&source, &connection, &destination)
}

struct Time(DateTime<Utc>, Duration);
impl Clock for Time {
    fn now(&self) -> DateTime<Utc> {
        self.0 + chrono::Duration::from_std(self.1).unwrap()
    }
    fn elapsed(&self) -> Duration {
        self.1
    }
    fn sleep(&mut self, delay: Duration) {
        self.1 += delay;
    }
}

fn at(minutes: i64) -> Time {
    Time(
        DateTime::parse_from_rfc3339(START)
            .unwrap()
            .with_timezone(&Utc)
            + chrono::Duration::minutes(minutes),
        Duration::ZERO,
    )
}

struct Secrets;
impl SecretPort for Secrets {
    fn access(&mut self, _: &str, _: Duration) -> Result<SecretValue, ExecutionError> {
        Err(ExecutionError::Secret)
    }
}

/// What a survey's survey_memos answer.
#[derive(Clone, Copy)]
enum Answer {
    Preparing,
    Ready,
    Refused,
    Deadline,
}

/// The API: two surveys ended before the first run, and each one's survey_memos as scripted.
/// With `nested`, the first request for `c1`'s survey_memos starts a second run on the same store
/// before it answers, as a run that overlaps this one would.
struct Api<'a> {
    answers: BTreeMap<&'static str, Answer>,
    requests: Vec<String>,
    parent_floors: Vec<String>,
    pending_parent_window: bool,
    ignore_second_page_of: Option<&'static str>,
    nested: Option<(&'a runnel_core::ValidatedConfiguration, Store, i64)>,
    nested_result: Option<(String, Vec<String>)>,
}

impl<'a> Api<'a> {
    fn new(c1: Answer) -> Self {
        Self {
            answers: BTreeMap::from([("c1", c1), ("c2", Answer::Ready)]),
            requests: Vec::new(),
            parent_floors: Vec::new(),
            pending_parent_window: false,
            ignore_second_page_of: None,
            nested: None,
            nested_result: None,
        }
    }
}

fn reply(status: u16, body: Option<Value>) -> HttpResponse {
    HttpResponse {
        status,
        headers: BTreeMap::new(),
        body: body.map_or_else(Vec::new, |body| serde_json::to_vec(&body).unwrap()),
    }
}

impl HttpPort for Api<'_> {
    fn send(
        &mut self,
        request: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        let url = safe_url(&request.url).unwrap();
        let path = url.path().to_owned();
        self.requests.push(path.clone());
        if path == "/surveys" {
            let after = url
                .query_pairs()
                .find(|(key, _)| key == "ended_after")
                .map(|(_, value)| value.into_owned())
                .unwrap();
            self.parent_floors.push(after.clone());
            if self.pending_parent_window && after == "2026-11-21T04:00:00Z" {
                return Ok(reply(202, None));
            }
            let before = url
                .query_pairs()
                .find(|(key, _)| key == "ended_before")
                .map(|(_, value)| value.into_owned());
            let surveys = if before.is_some() {
                vec![
                    ("c0", "2026-11-21T01:00:00Z"),
                    ("c1", "2026-11-21T02:00:00Z"),
                    ("c2", "2026-11-21T05:00:00Z"),
                    ("c3", "2026-11-21T06:00:00Z"),
                    ("c4", "2026-11-21T10:00:00Z"),
                    ("c5", "2026-11-21T12:03:00Z"),
                ]
            } else {
                vec![
                    ("c1", "2026-11-21T11:40:00Z"),
                    ("c2", "2026-11-21T11:41:00Z"),
                ]
            }
            .into_iter()
            .filter(|(_, end)| {
                *end > after.as_str() && before.as_deref().is_none_or(|before| *end <= before)
            })
            .map(|(id, end)| json!({"surveyId": id, "surveyEnd": end}))
            .collect::<Vec<_>>();
            return Ok(reply(200, Some(json!({"surveys": surveys}))));
        }
        let survey = path
            .strip_prefix("/surveys/")
            .and_then(|rest| rest.strip_suffix("/survey_memos"))
            .unwrap();
        if survey == "c1"
            && let Some((loaded, store, minutes)) = self.nested.take()
        {
            let mut overlapping = Api::new(Answer::Ready);
            let mut store = store;
            let result = run(loaded, &mut store, "overlapping", &mut overlapping, minutes);
            let code = result.err().map_or_else(
                || "succeeded".to_owned(),
                |failure| failure.safe_code().to_owned(),
            );
            self.nested_result = Some((code, overlapping.requests));
        }
        if url
            .query_pairs()
            .any(|(key, value)| key == "page" && value == "2")
        {
            return Ok(if self.ignore_second_page_of == Some(survey) {
                reply(404, None)
            } else {
                reply(200, Some(json!([])))
            });
        }
        let memo = format!("r{}", survey.trim_start_matches('c'));
        Ok(
            match self.answers.get(survey).copied().unwrap_or(Answer::Ready) {
                Answer::Deadline => return Err(ExecutionError::Deadline),
                Answer::Preparing => reply(202, None),
                Answer::Refused => reply(400, Some(json!({"error": "refused"}))),
                Answer::Ready => reply(
                    200,
                    Some(json!([{"id": memo, "surveyId": survey,
                    "memoState": "READY", "startTime": "2026-11-21T11:00:00Z"}])),
                ),
            },
        )
    }
}

fn run(
    loaded: &runnel_core::ValidatedConfiguration,
    store: &mut Store,
    run_id: &str,
    http: &mut Api<'_>,
    minutes: i64,
) -> Result<(commit::RunManifest, bool), commit::RunFailure> {
    run_with_requests(loaded, store, run_id, http, minutes, 32)
}

fn run_with_requests(
    loaded: &runnel_core::ValidatedConfiguration,
    store: &mut Store,
    run_id: &str,
    http: &mut Api<'_>,
    minutes: i64,
    requests: usize,
) -> Result<(commit::RunManifest, bool), commit::RunFailure> {
    let objects = store.clone();
    commit::run_object_with_ports(
        loaded,
        run_id,
        "attempt",
        run_id,
        &Limits {
            requests,
            pages: 32,
            records: 64,
            response_bytes: MAX_BYTES,
            total_bytes: MAX_BYTES,
            retries: 1,
            elapsed: Duration::from_secs(120),
            ..Limits::default()
        },
        |destination| {
            let selected = loaded
                .plan
                .selected_stream_descriptors()
                .iter()
                .map(|stream| stream.source_index)
                .collect::<Vec<_>>();
            ConfiguredRecordSink::new_for_selection(
                objects,
                destination,
                CONNECTION.into(),
                run_id.into(),
                "attempt".into(),
                BatchLimits {
                    records: 1,
                    bytes: MAX_BYTES,
                    upload_timeout: TIMEOUT,
                },
                &selected,
            )?
            .with_checkpoints(loaded.commit_granularity == runnel_core::CommitGranularity::Window)
        },
        store,
        http,
        &mut Secrets,
        &mut at(minutes),
        &NeverCancelled,
        LeasePolicy::new(
            Duration::from_secs(30),
            Duration::from_secs(5),
            Duration::from_secs(1),
            Duration::from_secs(300),
            Duration::from_secs(10),
        )
        .unwrap(),
    )
}

fn succeeded(
    result: Result<(commit::RunManifest, bool), commit::RunFailure>,
) -> commit::RunManifest {
    let (manifest, reused) = result.expect("the run completes");
    assert!(!reused);
    assert_eq!(manifest.status, TerminalStatus::Succeeded, "{manifest:?}");
    manifest
}

fn pointer(store: &mut Store) -> commit::CommitPointer {
    let object = store
        .read(
            &format!("connections/{CONNECTION}/commit-pointer.json"),
            TIMEOUT,
        )
        .unwrap()
        .unwrap();
    commit::decode_pointer(&object.bytes).unwrap()
}

/// The surveys the committed owed set holds.
fn owed(store: &mut Store) -> Vec<String> {
    let pointer = pointer(store);
    let state = &pointer.cursor_states[STREAM].value;
    state
        .get(owed_state_key(STREAM))
        .map(|value| {
            decode_owed(value)
                .unwrap()
                .into_iter()
                .map(|entry| entry.partition["survey_id"].as_str().unwrap().to_owned())
                .collect()
        })
        .unwrap_or_default()
}

/// The ids of the committed rows, in order of commit.
fn rows(store: &mut Store) -> Vec<String> {
    let Some(view) = commit::resolve_stream_view(store, CONNECTION, STREAM, TIMEOUT).unwrap()
    else {
        return Vec::new();
    };
    let mut ids = Vec::new();
    for object in view.objects {
        let bytes = store.read_output(&object, MAX_BYTES, TIMEOUT).unwrap();
        for row in runnel_formats::decode_parquet_records(&bytes, MAX_BYTES, 64).unwrap() {
            ids.push(row["id"].as_str().unwrap().to_owned());
        }
    }
    ids.sort();
    ids
}

fn retries(manifest: &commit::RunManifest) -> Value {
    serde_json::to_value(&manifest.partition_retries[STREAM]).unwrap()
}

#[test]
fn the_owed_set_is_published_with_the_rows_and_a_failed_run_publishes_neither() {
    let dir = FixtureDir::new();
    let loaded = load(&dir);
    let mut store = Store::default();

    let first = succeeded(run(
        &loaded,
        &mut store,
        "first",
        &mut Api::new(Answer::Preparing),
        0,
    ));
    assert_eq!(rows(&mut store), ["r2"]);
    assert_eq!(owed(&mut store), ["c1"]);
    assert_eq!(retries(&first)["owed"], 1);
    assert_eq!(retries(&first)["pending"], 1);
    let committed = pointer(&mut store);

    // The retry of c1 is refused: the run fails, and the pointer keeps the rows and the set.
    let mut refused = Api::new(Answer::Refused);
    let result = run(&loaded, &mut store, "refused", &mut refused, 2);
    assert_eq!(commit::run_outcome_state(&result).0, "failed");
    assert!(
        refused
            .requests
            .contains(&"/surveys/c1/survey_memos".to_owned())
    );
    let after_failure = pointer(&mut store);
    assert_eq!(after_failure.cursor_states, committed.cursor_states);
    assert_eq!(after_failure.streams, committed.streams);
    assert_eq!(owed(&mut store), ["c1"]);

    // The next run lands c1 and empties the set, in one commit.
    let landed = succeeded(run(
        &loaded,
        &mut store,
        "landed",
        &mut Api::new(Answer::Ready),
        3,
    ));
    assert_eq!(rows(&mut store), ["r1", "r2"]);
    assert!(owed(&mut store).is_empty());
    assert_eq!(retries(&landed)["landed_late"], 1);
    assert_eq!(retries(&landed)["pending"], 0);

    // And no later run asks for c1 again.
    let mut later = Api::new(Answer::Ready);
    let idle = succeeded(run(&loaded, &mut store, "later", &mut later, 30));
    assert_eq!(later.requests, ["/surveys"]);
    assert!(idle.partition_retries.is_empty());
    assert_eq!(rows(&mut store), ["r1", "r2"]);
}

#[test]
fn a_run_that_overlaps_the_retry_is_refused_before_any_request() {
    let dir = FixtureDir::new();
    let loaded = load(&dir);
    let mut store = Store::default();
    succeeded(run(
        &loaded,
        &mut store,
        "first",
        &mut Api::new(Answer::Preparing),
        0,
    ));
    assert_eq!(owed(&mut store), ["c1"]);

    let mut retrying = Api::new(Answer::Ready);
    retrying.nested = Some((&loaded, store.clone(), 2));
    succeeded(run(&loaded, &mut store, "retrying", &mut retrying, 2));
    let (code, requests) = retrying.nested_result.expect("the overlapping run ran");
    assert_eq!(code, "connection_active");
    assert!(requests.is_empty(), "the overlapping run sent {requests:?}");
    assert_eq!(rows(&mut store), ["r1", "r2"]);
    assert!(owed(&mut store).is_empty());
}

#[test]
fn child_checkpoint_keeps_completed_date_parts_and_owed_state_on_failure_and_resumes() {
    let dir = FixtureDir::new();
    let loaded = load_configuration(&dir, true, 100);
    let mut store = Store::default();
    let mut api = Api::new(Answer::Preparing);
    api.answers.insert("c3", Answer::Refused);
    let result = run(&loaded, &mut store, "interrupted", &mut api, 0);
    assert_eq!(commit::run_outcome_state(&result).0, "failed");
    assert_eq!(rows(&mut store), ["r0"]);
    assert_eq!(owed(&mut store), ["c1"]);
    let state = pointer(&mut store).cursor_states[STREAM].value.clone();
    assert!(
        state
            .as_object()
            .unwrap()
            .values()
            .any(|value| value == "2026-11-21T03:59:59Z")
    );

    // The same connection resumes under a lower rate, then switches to reading only new data.
    let slower = load_configuration(&dir, true, 60);
    assert_eq!(loaded.plan.output_identity(), slower.plan.output_identity());
    let mut api = Api::new(Answer::Ready);
    let caught_up = succeeded(run(&slower, &mut store, "catch-up", &mut api, 2));
    assert_eq!(api.parent_floors[0], "2026-11-21T03:59:59Z");
    assert!(!caught_up.windows_remaining);
    assert!(!caught_up.checkpoint_outputs.is_empty());
    assert!(
        caught_up
            .checkpoint_outputs
            .iter()
            .all(|object| object.uri.contains("/partition_date=2026-11-21/"))
    );
    assert_eq!(rows(&mut store), ["r0", "r1", "r2", "r3", "r4"]);
    assert!(owed(&mut store).is_empty());

    let mut api = Api::new(Answer::Ready);
    let live = succeeded(run(&loaded, &mut store, "live", &mut api, 4));
    assert_eq!(api.parent_floors, ["2026-11-21T12:02:00Z"]);
    assert!(!live.windows_remaining);
    assert_eq!(rows(&mut store), ["r0", "r1", "r2", "r3", "r4", "r5"]);
}

#[test]
fn hitting_a_run_limit_keeps_only_complete_parent_windows() {
    let dir = FixtureDir::new();
    let loaded = load_configuration(&dir, true, 100);
    for (requests, deadline) in [(5, false), (32, true)] {
        let mut store = Store::default();
        let mut api = Api::new(Answer::Preparing);
        if deadline {
            api.answers.insert("c3", Answer::Deadline);
        }
        let paused = succeeded(run_with_requests(
            &loaded, &mut store, "limited", &mut api, 0, requests,
        ));
        assert!(paused.windows_remaining);
        assert_eq!(rows(&mut store), ["r0"]);
        assert_eq!(owed(&mut store), ["c1"]);

        let mut api = Api::new(Answer::Ready);
        succeeded(run(&loaded, &mut store, "resumed", &mut api, 2));
        assert_eq!(api.parent_floors[0], "2026-11-21T03:59:59Z");
        assert_eq!(rows(&mut store), ["r0", "r1", "r2", "r3", "r4"]);
    }
}

#[test]
fn an_incomplete_parent_response_cannot_advance_the_child_checkpoint() {
    let dir = FixtureDir::new();
    let loaded = load_configuration(&dir, true, 100);
    let mut store = Store::default();
    let mut api = Api::new(Answer::Preparing);
    api.pending_parent_window = true;
    let result = run(&loaded, &mut store, "incomplete-parent", &mut api, 0);
    assert_eq!(commit::run_outcome_state(&result).0, "failed");
    assert_eq!(rows(&mut store), ["r0"]);
    assert_eq!(owed(&mut store), ["c1"]);
    assert_eq!(
        api.parent_floors,
        ["2026-11-21T00:00:00Z", "2026-11-21T04:00:00Z"]
    );
}

#[test]
fn data_integrity_multi_stream_window_commit_is_refused_before_extraction() {
    let dir = FixtureDir::new();
    let result = load_configuration_with(&dir, true, 100, |manifest, connection| {
        let mut other = manifest["streams"][0].clone();
        other["name"] = json!("other");
        manifest["streams"].as_array_mut().unwrap().insert(0, other);
        *connection = connection.replace(
            "streams:\n",
            "streams:\n- name: other\n  sync_mode: incremental\n",
        );
    });
    let error = result
        .err()
        .expect("window commits require a single selected stream");
    assert!(
        error
            .0
            .iter()
            .any(|diagnostic| diagnostic.code == "RNL-COMMIT-GRANULARITY-INVALID")
    );
}

#[test]
fn data_integrity_ignored_child_page_cannot_advance_parent_floor() {
    let dir = FixtureDir::new();
    let loaded = load_configuration_with(&dir, true, 100, |manifest, connection| {
        manifest["streams"][0]["pagination"] = json!({
            "type": "page_number", "page_size": 1, "page_param": "page", "start_page": 1
        });
        *connection = connection
            .lines()
            .filter(|line| !line.contains("partition_retry"))
            .collect::<Vec<_>>()
            .join("\n");
    })
    .unwrap();
    let mut store = Store::default();
    let mut api = Api::new(Answer::Ready);
    api.ignore_second_page_of = Some("c2");
    let result = run(&loaded, &mut store, "incomplete-child", &mut api, 0);
    assert_eq!(commit::run_outcome_state(&result).0, "failed");
    assert_eq!(rows(&mut store), ["r0", "r1"]);
    let mut api = Api::new(Answer::Ready);
    succeeded(run(&loaded, &mut store, "retry-child", &mut api, 0));
    assert_eq!(api.parent_floors[0], "2026-11-21T03:59:59Z");
    assert_eq!(rows(&mut store), ["r0", "r1", "r2", "r3", "r4"]);
}

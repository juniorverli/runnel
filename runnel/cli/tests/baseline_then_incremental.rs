#![cfg(all(feature = "http", feature = "gcs"))]

//! A full-refresh baseline run followed by incremental runs that append, keeping
//! history intact and resuming cleanly after an interrupted run.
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
};
use runnel_formats::{BatchLimits, ConfiguredRecordSink};
use serde_json::{Value, json};
use std::{collections::BTreeMap, time::Duration};
use support::{FixtureDir, Store};

const CONNECTION: &str = "orders-history-handoff";
const STREAM: &str = "[null,\"order_details\"]";
const TIMEOUT: Duration = Duration::from_secs(5);
const MAX_BYTES: usize = 2 * 1024 * 1024;

// The shared support module calls these two items by crate path.
// The same signature as the binary's `register_destinations`, so the shared support module
// (`tests/unit/tests.rs`) compiles against either one.
fn register_destinations() -> Result<(), &'static str> {
    runnel_gcs::register_gcs().unwrap();
    Ok(())
}
fn register_rules() {
    use runnel_core::secrets::{Segment, SlashPathSyntax, register_syntax};
    const SECRET_MANAGER: SlashPathSyntax = SlashPathSyntax::new(
        "secret-manager",
        &[
            Segment::Literal("projects"),
            Segment::Any,
            Segment::Literal("secrets"),
            Segment::Any,
            Segment::Literal("versions"),
            Segment::Any,
        ],
        Some(1),
    );
    register_syntax(std::sync::Arc::new(SECRET_MANAGER));
}

/// A native manifest: `order_details` reads one detail request for each order the `orders`
/// listing names. The connection chooses `full_refresh` or `incremental` for it. Turning the
/// incremental read on in the config (`order_details_incremental`) derives `details_start_date`
/// from `start_date` with `config_normalization`, and that date is where the cursors start.
fn source_manifest() -> Value {
    let auth = json!({
        "type": "api_key",
        "header": "Authorization",
        "token": "Token {{ config['api_key'] }}"
    });
    let cursor = json!({
        "cursor_field": "updated_at",
        "format": "%Y-%m-%dT%H:%M:%S.%fZ",
        "read_formats": ["%Y-%m-%dT%H:%M:%SZ", "%Y-%m-%dT%H:%M:%S.%fZ"],
        // A full refresh reads no cursor, but the manifest loads either way: without the derived
        // date the cursors start at the epoch.
        "start": {"template": "{{ config.get('details_start_date', '1970-01-01T00:00:00Z') }}"},
        "lookback": "{{ config.get('lookback_window', 'P2D') }}"
    });
    let mut parent_cursor = cursor.clone();
    parent_cursor["start_param"] = json!("updated_since");
    parent_cursor["inject_into"] = json!("request_parameter");
    let orders = json!({
        "name": "orders",
        "path": "orders",
        "method": "GET",
        "params": {"per_page": "100", "sort": "asc"},
        "auth": auth.clone(),
        "incremental": parent_cursor,
        "pagination": {
            "type": "cursor",
            "expression": "{{ response.get('next_cursor') }}",
            "stop_condition": "{{ not response.get('next_cursor') }}",
            "inject_into": "request_parameter",
            "param": "start_cursor"
        },
        "records_path": ["records"],
        "schema": {"type": "object", "additionalProperties": true}
    });
    let order_details = json!({
        "name": "order_details",
        "path": "orders/{{ stream_partition['id'] }}",
        "method": "GET",
        "primary_key": [["id"]],
        "auth": auth,
        "incremental": cursor,
        "partitions": {"resolve": {
            "parent_stream": "orders",
            "parent_key": "id",
            "param": "id",
            "inject_into": "path",
            "incremental_dependency": true
        }},
        "records_path": [],
        "schema": {
            "type": "object",
            "additionalProperties": true,
            "required": ["id", "updated_at"],
            "properties": {"id": {"type": "integer"}, "updated_at": {"type": "string"}}
        }
    });
    json!({
        "api_version": "runnel/v1",
        "kind": "manifest",
        "id": "orders-api",
        "version": "0.1.0",
        "base_url": "https://api.example.invalid/v1/",
        "config_schema": {
            "type": "object",
            "additionalProperties": false,
            "required": ["api_key"],
            "properties": {
                "api_key": {"type": "string", "secret": true},
                "start_date": {"type": "string", "format": "date-time"},
                "lookback_window": {"type": "string", "default": "P2D"},
                "order_details_incremental": {"type": "boolean", "default": false},
                "details_start_date": {"type": "string"}
            }
        },
        "config_normalization": [{
            "add_fields": {"details_start_date": "{{ config.get('start_date', '') }}"},
            "when": "{{ config.get('order_details_incremental', False) }}"
        }],
        "check": {"stream_names": ["orders"]},
        "streams": [orders, order_details]
    })
}

fn load(dir: &FixtureDir, incremental: bool) -> runnel_core::ValidatedConfiguration {
    load_with_options(dir, incremental, "updated_at", "")
}

fn load_with_options(
    dir: &FixtureDir,
    incremental: bool,
    cursor: &str,
    selection: &str,
) -> runnel_core::ValidatedConfiguration {
    load_in_mode(dir, incremental, cursor, selection, "append")
}

fn load_in_mode(
    dir: &FixtureDir,
    incremental: bool,
    cursor: &str,
    selection: &str,
    write_mode: &str,
) -> runnel_core::ValidatedConfiguration {
    let mut manifest = source_manifest();
    manifest["streams"][1]["incremental"]["cursor_field"] = json!(cursor);
    if !incremental {
        // The baseline of a stream that had no key: the key is declared when the incremental
        // read is switched on, as `details_start_date` is.
        manifest["streams"][1]
            .as_object_mut()
            .unwrap()
            .remove("primary_key");
    }
    let source = dir.write("source.json", &manifest.to_string());
    let (mode, config) = if incremental {
        (
            "incremental",
            "  order_details_incremental: true\n  start_date: '1970-01-01T00:00:00Z'\n  lookback_window: P2D\n",
        )
    } else {
        ("full_refresh", "  {}\n")
    };
    let connection = dir.write(
        if incremental {
            "incremental.yaml"
        } else {
            "baseline.yaml"
        },
        &format!(
            "id: {CONNECTION}\nstreams:\n- name: order_details\n  sync_mode: {mode}\n{selection}config:\n{config}secrets:\n  api_key: projects/12345/secrets/example-api-key/versions/latest\n"
        ),
    );
    let destination = dir.write(
        "destination.yaml",
        &r#"
type: gcs
bucket: example-bucket
prefix: fixture/orders/
format: parquet
write_mode: WRITE_MODE
date_partitioning:
  source_path: [updated_at]
  source_type: date-time
  fallback_invalid: true
schema:
  type: object
  additionalProperties: true
  required: [id, updated_at]
  properties:
    id: {type: integer}
    updated_at: {type: string, format: date-time}
"#
        .replace("WRITE_MODE", write_mode),
    );
    support::load_files(&source, &connection, &destination)
        .unwrap_or_else(|error| panic!("neutral baseline/incremental fixture must load: {error:?}"))
}

#[derive(Default)]
struct Time(Duration);
impl Clock for Time {
    fn now(&self) -> DateTime<Utc> {
        DateTime::parse_from_rfc3339("2026-11-05T00:00:00Z")
            .unwrap()
            .with_timezone(&Utc)
            + chrono::Duration::from_std(self.0).unwrap()
    }
    fn elapsed(&self) -> Duration {
        self.0
    }
    fn sleep(&mut self, delay: Duration) {
        self.0 += delay;
    }
}

struct Secrets;
impl SecretPort for Secrets {
    fn access(&mut self, reference: &str, _: Duration) -> Result<SecretValue, ExecutionError> {
        let (secret, _) = reference.rsplit_once("/versions/").unwrap();
        Ok(SecretValue {
            version: format!("{secret}/versions/1"),
            value: "fixture-secret".into(),
        })
    }
}

#[derive(Clone, Copy)]
enum Phase {
    Baseline,
    Initial,
    Interrupted,
    Resume,
}

struct OrdersApi {
    phase: Phase,
    listings: usize,
    details: Vec<u32>,
}

impl OrdersApi {
    fn new(phase: Phase) -> Self {
        Self {
            phase,
            listings: 0,
            details: vec![],
        }
    }

    fn records(&self) -> Vec<Value> {
        match self.phase {
            Phase::Baseline | Phase::Initial => vec![
                json!({"id":101,"updated_at":"2010-01-01T00:00:00Z","name":"historical"}),
                json!({"id":102,"updated_at":"2026-10-15T00:00:00Z","name":"baseline"}),
            ],
            Phase::Interrupted | Phase::Resume => vec![
                json!({"id":102,"updated_at":"2026-10-16T00:00:00Z","name":"updated"}),
                json!({"id":103,"updated_at":"2026-10-19T00:00:00Z","name":"new"}),
            ],
        }
    }
}

impl HttpPort for OrdersApi {
    fn send(
        &mut self,
        request: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        let url = safe_url(&request.url).unwrap();
        let pairs: Vec<_> = url.query_pairs().into_owned().collect();
        let query: BTreeMap<_, _> = pairs.iter().cloned().collect();
        assert_eq!(pairs.len(), query.len());
        let records = self.records();
        let body = if url.path() == "/v1/orders" {
            self.listings += 1;
            assert_eq!(query.get("per_page").map(String::as_str), Some("100"));
            match self.phase {
                Phase::Baseline | Phase::Initial | Phase::Interrupted | Phase::Resume => {
                    // The listing is one stream of the manifest and carries its own cursor, so a
                    // full refresh of the detail stream lists with the cursor at its start, the
                    // epoch: a native manifest cannot drop the cursor of a parent by mode.
                    let expected = if matches!(self.phase, Phase::Baseline | Phase::Initial) {
                        "1970-01-01T00:00:00.000000Z"
                    } else {
                        "2026-10-13T00:00:00.000000Z"
                    };
                    assert_eq!(
                        query.get("updated_since").map(String::as_str),
                        Some(expected)
                    );
                    assert_eq!(query.get("sort").map(String::as_str), Some("asc"));
                }
            }
            if let Some(cursor) = query.get("start_cursor") {
                assert_eq!(cursor, "next");
                json!({"records":[records[1].clone()]})
            } else {
                json!({"records":[records[0].clone()],"next_cursor":"next"})
            }
        } else {
            assert!(query.is_empty());
            let id: u32 = url
                .path()
                .strip_prefix("/v1/orders/")
                .unwrap()
                .parse()
                .unwrap();
            self.details.push(id);
            if matches!(self.phase, Phase::Interrupted) && id == 103 {
                return Ok(HttpResponse {
                    status: 400,
                    headers: BTreeMap::new(),
                    body: br#"{"error":"interrupted detail run"}"#.to_vec(),
                });
            }
            records
                .into_iter()
                .find(|record| record["id"] == id)
                .unwrap()
        };
        Ok(HttpResponse {
            status: 200,
            headers: BTreeMap::new(),
            body: serde_json::to_vec(&body).unwrap(),
        })
    }
}

fn execute_run(
    loaded: &runnel_core::ValidatedConfiguration,
    store: &mut Store,
    run_id: &str,
    http: &mut OrdersApi,
) -> Result<(commit::RunManifest, bool), commit::RunFailure> {
    let objects = store.clone();
    commit::run_object_with_ports(
        loaded,
        run_id,
        "attempt",
        "worker",
        &Limits {
            requests: 32,
            pages: 32,
            records: 64,
            response_bytes: MAX_BYTES,
            total_bytes: MAX_BYTES,
            retries: 1,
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
            )
        },
        store,
        http,
        &mut Secrets,
        &mut Time::default(),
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

fn run(
    loaded: &runnel_core::ValidatedConfiguration,
    store: &mut Store,
    run_id: &str,
    http: &mut OrdersApi,
) {
    let (manifest, reused) =
        execute_run(loaded, store, run_id, http).expect("object run must complete");
    assert!(!reused);
    assert_eq!(manifest.status, TerminalStatus::Succeeded, "{manifest:?}");
    let expected = if matches!(http.phase, Phase::Resume) {
        vec![102, 103]
    } else {
        vec![101, 102]
    };
    assert_eq!((http.listings, &http.details), (2, &expected));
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

/// The committed cursor timestamps of the stream, sorted. The keys are opaque partition hashes.
fn cursor_dates(pointer: &commit::CommitPointer) -> Vec<String> {
    let mut dates: Vec<String> = pointer.cursor_states[STREAM]
        .value
        .as_object()
        .unwrap()
        .values()
        .map(|value| value.as_str().unwrap().to_owned())
        .collect();
    dates.sort();
    dates
}

fn rows(store: &mut Store) -> Vec<(i64, String)> {
    let view = commit::resolve_stream_view(store, CONNECTION, STREAM, TIMEOUT)
        .unwrap()
        .unwrap();
    let mut rows = Vec::new();
    for object in view.objects {
        let bytes = store.read_output(&object, MAX_BYTES, TIMEOUT).unwrap();
        for row in runnel_formats::decode_parquet_records(&bytes, MAX_BYTES, 64).unwrap() {
            let updated = row["updated_at"].as_str().unwrap();
            assert!(
                object
                    .path
                    .contains(&format!("/partition_date={}/", &updated[..10]))
            );
            let payload: Value =
                serde_json::from_str(row["_runnel_data_json"].as_str().unwrap()).unwrap();
            rows.push((
                row["id"].as_i64().unwrap(),
                payload["name"].as_str().unwrap().to_owned(),
            ));
        }
    }
    rows.sort();
    rows
}

#[test]
fn full_refresh_baseline_survives_incremental_append_interruption_and_resume() {
    register_rules();
    let dir = FixtureDir::new();
    let baseline = load(&dir, false);
    let incremental = load(&dir, true);
    assert_eq!(baseline.output_identity, incremental.output_identity);

    let mut store = Store::default();
    let mut first = OrdersApi::new(Phase::Baseline);
    run(&baseline, &mut store, "baseline", &mut first);
    assert!(!pointer(&mut store).cursor_states.contains_key(STREAM));
    let (_, definition) = commit::read_stream_definition(&mut store, CONNECTION, STREAM, TIMEOUT)
        .unwrap()
        .unwrap();
    assert!(definition.primary_key.is_empty());
    assert_eq!(
        rows(&mut store),
        vec![(101, "historical".into()), (102, "baseline".into())]
    );

    let mut initial = OrdersApi::new(Phase::Initial);
    run(&incremental, &mut store, "initial", &mut initial);
    let (_, definition) = commit::read_stream_definition(&mut store, CONNECTION, STREAM, TIMEOUT)
        .unwrap()
        .unwrap();
    assert_eq!(definition.primary_key, [vec!["id".to_owned()]]);
    let initial_pointer = pointer(&mut store);
    assert!(initial_pointer.cursor_states.contains_key(STREAM));
    assert_eq!(
        cursor_dates(&initial_pointer),
        [
            "2010-01-01T00:00:00Z",
            "2026-10-15T00:00:00Z",
            "2026-10-15T00:00:00Z"
        ]
    );
    assert_eq!(
        rows(&mut store),
        vec![
            (101, "historical".into()),
            (101, "historical".into()),
            (102, "baseline".into()),
            (102, "baseline".into()),
        ]
    );

    let mut interrupted = OrdersApi::new(Phase::Interrupted);
    let failed = execute_run(&incremental, &mut store, "interrupted", &mut interrupted);
    assert_eq!(commit::run_outcome_state(&failed).0, "failed");
    assert_eq!(
        (interrupted.listings, interrupted.details),
        (2, vec![102, 103])
    );
    let after_interruption = pointer(&mut store);
    assert_eq!(after_interruption.streams, initial_pointer.streams);
    assert_eq!(
        after_interruption.cursor_states,
        initial_pointer.cursor_states
    );
    assert_eq!(
        rows(&mut store),
        vec![
            (101, "historical".into()),
            (101, "historical".into()),
            (102, "baseline".into()),
            (102, "baseline".into()),
        ]
    );

    let mut resume = OrdersApi::new(Phase::Resume);
    run(&incremental, &mut store, "resume", &mut resume);
    let resumed_pointer = pointer(&mut store);
    // Orders 101 and 102 keep their own cursors, 103 is new, and the listing cursor moved on.
    assert_eq!(
        cursor_dates(&resumed_pointer),
        [
            "2010-01-01T00:00:00Z",
            "2026-10-16T00:00:00Z",
            "2026-10-19T00:00:00Z",
            "2026-10-19T00:00:00Z"
        ]
    );
    assert_eq!(
        rows(&mut store),
        vec![
            (101, "historical".into()),
            (101, "historical".into()),
            (102, "baseline".into()),
            (102, "baseline".into()),
            (102, "updated".into()),
            (103, "new".into()),
        ]
    );
    let changed = load_with_options(&dir, true, "created_at", "");
    assert_cursor_refusal(
        &mut store,
        &changed,
        "change-after-handoff",
        "created_at (datetime)",
    );
}

#[test]
fn a_recorded_incremental_cursor_cannot_be_changed() {
    register_rules();
    let dir = FixtureDir::new();
    let incremental = load(&dir, true);
    let changed = load_with_options(&dir, true, "created_at", "");
    let mut store = Store::default();
    run(
        &incremental,
        &mut store,
        "seed-incremental",
        &mut OrdersApi::new(Phase::Initial),
    );
    assert_cursor_refusal(
        &mut store,
        &changed,
        "change-cursor",
        "created_at (datetime)",
    );
}

/// A full refresh after incremental runs is a re-baseline, not a cursor change: it commits in
/// each write mode that does not need a key. An append leaves the cursor state as it was, and an
/// incremental run after it is still held to the cursor the stream recorded.
#[test]
fn a_full_refresh_after_incremental_runs_commits_in_every_keyless_write_mode() {
    register_rules();
    for write_mode in ["append", "overwrite"] {
        let dir = FixtureDir::new();
        let incremental = load(&dir, true);
        let mut store = Store::default();
        run(
            &incremental,
            &mut store,
            "seed-incremental",
            &mut OrdersApi::new(Phase::Initial),
        );
        let cursors = pointer(&mut store).cursor_states;
        let rebaseline = load_in_mode(&dir, false, "updated_at", "", write_mode);
        let (manifest, _) = execute_run(
            &rebaseline,
            &mut store,
            "rebaseline",
            &mut OrdersApi::new(Phase::Baseline),
        )
        .unwrap_or_else(|failure| panic!("{write_mode}: {failure:?}"));
        assert_eq!(
            manifest.status,
            TerminalStatus::Succeeded,
            "{write_mode}: {manifest:?}"
        );
        if write_mode == "append" {
            // An append keeps the cursor state, and the next incremental run is held to it.
            assert_eq!(pointer(&mut store).cursor_states, cursors, "{write_mode}");
            let changed = load_in_mode(&dir, true, "created_at", "", "append");
            assert_cursor_refusal(
                &mut store,
                &changed,
                "change-after-rebaseline",
                "created_at (datetime)",
            );
        } else {
            // An overwrite replaces the committed state, cursor included.
            assert!(pointer(&mut store).cursor_states.is_empty(), "{write_mode}");
        }
    }
}

fn assert_cursor_refusal(
    store: &mut Store,
    plan: &runnel_core::ValidatedConfiguration,
    run_id: &str,
    new: &str,
) {
    let before = pointer(store);
    let mut http = OrdersApi::new(Phase::Initial);
    let result = execute_run(plan, store, run_id, &mut http);
    assert_eq!(
        commit::run_outcome_state(&result),
        ("failed", Some("RNL-SCHEMA-DRIFT-BREAKING")),
        "{result:?}"
    );
    assert_eq!((http.listings, http.details.len()), (0, 0));
    let record = pointer(store)
        .terminal_outcomes
        .into_iter()
        .find(|outcome| outcome.path == format!("outcomes/{CONNECTION}/{run_id}/attempt.json"))
        .unwrap();
    let json: Value =
        serde_json::from_slice(&store.read(&record.path, TIMEOUT).unwrap().unwrap().bytes).unwrap();
    assert_eq!(json["safe_error_code"], "RNL-SCHEMA-DRIFT-BREAKING");
    let change = &json["step_failure"]["schema_changes"][0];
    assert_eq!(change["code"], "RNL-SCHEMA-DRIFT-BREAKING");
    assert_eq!(change["class"], "breaking");
    assert_eq!(change["field"], "cursor");
    assert_eq!(change["old_type"], "updated_at (datetime)");
    assert_eq!(change["new_type"], new);
    assert_eq!(change["outcome"], "refused");
    let (manifest, _) = result.expect("a refused run has a materialized terminal record");
    let output = runnel_runtime::result::run_result_value_with(&manifest, false, None, |_| None);
    assert_eq!(output["code"], "RNL-SCHEMA-DRIFT-BREAKING");
    assert_eq!(output["schema_changes"][0], *change);
    let after = pointer(store);
    assert_eq!(after.streams, before.streams);
    assert_eq!(after.cursor_states, before.cursor_states);
}

#[test]
fn a_quality_refusal_keeps_its_code_and_observations_in_the_run_record() {
    register_rules();
    let dir = FixtureDir::new();
    let plan = load_with_options(
        &dir,
        false,
        "updated_at",
        "  quality:\n    min_records: {count: 3}\n",
    );
    let mut store = Store::default();
    let result = execute_run(
        &plan,
        &mut store,
        "quality-refused",
        &mut OrdersApi::new(Phase::Baseline),
    );
    assert_eq!(
        commit::run_outcome_state(&result),
        ("failed", Some("RNL-QUALITY-CHECK-FAILED"))
    );
    let manifest =
        commit::materialize_run_manifest(&mut store, CONNECTION, "quality-refused", TIMEOUT)
            .unwrap();
    assert_eq!(
        manifest.safe_error_code.as_deref(),
        Some("RNL-QUALITY-CHECK-FAILED")
    );
    let quality = runnel_core::quality::QualityRecord::read(
        &mut store,
        CONNECTION,
        "quality-refused",
        &manifest.attempt_id,
        TIMEOUT,
    )
    .unwrap();
    let quality = serde_json::to_value(quality).unwrap();
    assert_eq!(quality["outcome"], "stopped");
    assert_eq!(quality["report"]["results"][0]["observed"]["records"], 2);
}

//! The shipped `gtfs-realtime` source reads a recorded snapshot: the feed is one protobuf
//! message, its entities are the records, and a snapshot that has not been replaced writes
//! nothing. The bodies are synthetic: they are written as JSON here and encoded through the
//! shipped descriptor, so no recording of a publisher's feed is kept.
//!
//! The descriptor `sources/gtfs-realtime/<version>/gtfs-realtime.pb` is built by
//! `sources/gtfs-realtime/build-descriptor.sh`; this test needs it.
mod common;

use runnel_core::execution::{
    Clock, ExecutionError, HttpMethod, HttpPort, HttpRequest, HttpResponse, Limits, RecordSink,
    SecretPort, SecretValue,
};
use serde_json::{Value, json};
use std::{collections::BTreeMap, path::Path, time::Duration};

const VEHICLES_URL: &str = "https://feeds.example.com/vehicle-positions";

struct FixedClock;
impl Clock for FixedClock {
    fn now(&self) -> chrono::DateTime<chrono::Utc> {
        chrono::DateTime::parse_from_rfc3339("2026-10-01T10:00:00Z")
            .unwrap()
            .with_timezone(&chrono::Utc)
    }
    fn elapsed(&self) -> Duration {
        Duration::ZERO
    }
    fn sleep(&mut self, _: Duration) {}
}

struct NoSecrets;
impl SecretPort for NoSecrets {
    fn access(&mut self, _: &str, _: Duration) -> Result<SecretValue, ExecutionError> {
        panic!("a feed without an API key reads no secret")
    }
}

/// Answers every request with one snapshot, the way a publisher does until it replaces it.
struct Publisher {
    body: Vec<u8>,
    requests: usize,
}

impl HttpPort for Publisher {
    fn send(
        &mut self,
        request: &HttpRequest,
        _max_bytes: usize,
        _timeout: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        self.requests += 1;
        assert_eq!(request.method, HttpMethod::Get);
        assert_eq!(request.url, VEHICLES_URL);
        assert!(
            !request
                .headers
                .keys()
                .any(|name| name.eq_ignore_ascii_case("x-api-key")),
            "auth_mode none sends no key"
        );
        Ok(HttpResponse {
            status: 200,
            headers: BTreeMap::new(),
            body: self.body.clone(),
        })
    }
}

#[derive(Default)]
struct Records(Vec<Value>);

impl RecordSink for Records {
    fn page(&mut self, stream_index: usize, records: &[Value]) -> Result<(), ExecutionError> {
        assert_eq!(stream_index, 0);
        self.0.extend_from_slice(records);
        Ok(())
    }
}

/// The newest published version of the source, read from the index: a literal here would keep
/// the run on the first version after a newer one ships.
fn newest_version() -> String {
    let index: Value = serde_json::from_slice(
        &std::fs::read(Path::new(env!("CARGO_MANIFEST_DIR")).join("../../sources/index.json"))
            .expect("sources/index.json is readable"),
    )
    .expect("sources/index.json is JSON");
    let number = |version: &str| -> Vec<u64> {
        version
            .split('.')
            .map(|part| part.parse().expect("a version is numbers"))
            .collect()
    };
    index["sources"]["gtfs-realtime"]["versions"]
        .as_array()
        .expect("the index lists versions of gtfs-realtime")
        .iter()
        .filter_map(|entry| entry["version"].as_str())
        .max_by_key(|version| number(version))
        .expect("the index lists a version of gtfs-realtime")
        .to_owned()
}

fn shipped() -> std::path::PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../sources/gtfs-realtime")
        .join(newest_version())
}

fn descriptor() -> Vec<u8> {
    std::fs::read(shipped().join("gtfs-realtime.pb"))
        .expect("gtfs-realtime.pb is missing: run sources/gtfs-realtime/build-descriptor.sh")
}

/// One snapshot of the vehicle positions feed, taken at `taken_at`.
fn snapshot(taken_at: u64) -> Vec<u8> {
    common::protobuf_descriptor::body(
        &descriptor(),
        "transit_realtime.FeedMessage",
        json!({
            "header": {"gtfs_realtime_version": "2.0", "timestamp": taken_at},
            "entity": [
                {"id": "bus-1", "vehicle": {
                    "timestamp": taken_at - 5,
                    "position": {"latitude": 51.5, "longitude": -0.125}
                }},
                {"id": "bus-2", "vehicle": {"timestamp": taken_at - 9}}
            ]
        }),
    )
}

/// A project that holds the shipped manifest and its descriptor, and a pipeline to it.
fn project() -> std::path::PathBuf {
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join("gtfs-realtime-source");
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(dir.join("manifests/gtfs-realtime")).unwrap();
    std::fs::create_dir_all(dir.join("pipelines")).unwrap();
    for file in ["manifest.yaml", "gtfs-realtime.pb"] {
        std::fs::copy(
            shipped().join(file),
            dir.join("manifests/gtfs-realtime").join(file),
        )
        .unwrap();
    }
    std::fs::write(
        dir.join("pipelines/pipeline.json"),
        serde_json::to_vec_pretty(&json!({
            "api_version": "runnel/v1", "kind": "pipeline", "id": "transit",
            "source": {"manifest": "gtfs-realtime", "config": {
                "vehicle_positions_url": VEHICLES_URL,
                "trip_updates_url": "https://feeds.example.com/trip-updates",
                "alerts_url": "https://feeds.example.com/alerts"
            }},
            "destination": {
                "manifest": "gcs", "config": {"bucket": "example-bucket", "format": "parquet"}
            },
            "streams": [{"name": "vehicle_positions", "sync_mode": "incremental"}],
            "output": {"prefix": "transit/", "write_mode": "append"}
        }))
        .unwrap(),
    )
    .unwrap();
    dir.join("pipelines/pipeline.json")
}

/// The record each row carries, as the source produced it.
fn data(row: &Value) -> Value {
    serde_json::from_str(row["_runnel_record_json"].as_str().unwrap()).unwrap()
}

#[test]
fn a_snapshot_is_read_once_and_a_snapshot_not_replaced_writes_nothing() {
    common::register_objects();
    let configuration = runnel_core::load_pipeline(&project(), runnel_core::LoadScope::All, None)
        .expect("the shipped source and its descriptor load");
    let plan = &configuration.plan;
    let taken_at = 1_700_000_000_u64;

    // The first run reads both entities and carries the header time into each.
    let mut http = Publisher {
        body: snapshot(taken_at),
        requests: 0,
    };
    let mut sink = Records::default();
    let first = plan
        .execute_from_state(
            &mut http,
            &mut NoSecrets,
            &mut FixedClock,
            &mut sink,
            &Limits::default(),
            BTreeMap::new(),
        )
        .expect("the snapshot is read");
    assert_eq!(http.requests, 1);
    assert_eq!(first.report.records, 2);
    let first_rows: Vec<Value> = sink.0.iter().map(data).collect();
    assert_eq!(first_rows[0]["id"], "bus-1");
    assert_eq!(first_rows[0]["snapshot_time"], taken_at);
    assert_eq!(first_rows[0]["vehicle"]["timestamp"], taken_at - 5);
    assert_eq!(first_rows[0]["vehicle"]["position"]["latitude"], 51.5);
    assert_eq!(first_rows[1]["id"], "bus-2");
    assert_eq!(first_rows[1]["snapshot_time"], taken_at);
    let state = first
        .next_cursor_states
        .get(&0)
        .expect("the run proposes a cursor")
        .clone();
    assert!(state.to_string().contains(&taken_at.to_string()), "{state}");

    // The publisher has not replaced the snapshot: the next pull writes nothing.
    let mut sink = Records::default();
    let again = plan
        .execute_from_state(
            &mut http,
            &mut NoSecrets,
            &mut FixedClock,
            &mut sink,
            &Limits::default(),
            BTreeMap::from([(0, state.clone())]),
        )
        .expect("the same snapshot is read again");
    assert_eq!(http.requests, 2);
    assert_eq!(again.report.records, 0);
    assert!(sink.0.is_empty());

    // The publisher replaced it: both entities are new.
    http.body = snapshot(taken_at + 30);
    let mut sink = Records::default();
    let next = plan
        .execute_from_state(
            &mut http,
            &mut NoSecrets,
            &mut FixedClock,
            &mut sink,
            &Limits::default(),
            BTreeMap::from([(0, state)]),
        )
        .expect("the new snapshot is read");
    assert_eq!(next.report.records, 2);
    assert_eq!(data(&sink.0[0])["snapshot_time"], taken_at + 30);
}

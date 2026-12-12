//! Three child streams sharing one parent with a two-run incremental resume,
//! start-bounded full-refresh children, and composite primary key admission.
#[path = "../../../dev/test-fixtures/src/connection.rs"]
mod fixture_connection;

mod common;

use chrono::{DateTime, Utc};
use runnel_core::{
    SourceExecutionConfiguration,
    execution::{
        Clock, ExecutionError, HttpPort, HttpRequest, HttpResponse, Limits, RecordSink, SecretPort,
        SecretValue, SyncMode,
    },
    load_source_execution,
};
use serde_json::{Value, json};
use std::{collections::BTreeMap, path::PathBuf, time::Duration};

const START: &str = "2026-10-01T00:00:00.000000Z";
const PARENT_TOKEN: &str = "parent-token";
const CHILD_TOKEN: &str = "child-token";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    Item,
    Note,
    Shipment,
}

impl Kind {
    fn name(self) -> &'static str {
        match self {
            Self::Item => "order_items",
            Self::Note => "order_notes",
            Self::Shipment => "order_shipments",
        }
    }

    fn parent(self) -> &'static str {
        "orders"
    }

    fn route(self) -> &'static str {
        match self {
            Self::Item => "items",
            Self::Note => "notes",
            Self::Shipment => "shipments",
        }
    }

    fn keys(self) -> Vec<Vec<String>> {
        match self {
            Self::Item | Self::Shipment => vec![vec!["order_id".into()], vec!["id".into()]],
            Self::Note => vec![vec!["id".into()]],
        }
    }

    fn row(self, parent: u32, id: u32, at: &str) -> Value {
        let id = match self {
            Self::Note => parent * 100 + id,
            Self::Item | Self::Shipment => id,
        };
        let mut record = json!({"id":id,"updated_at":at,"unlisted":{"keep":[true,null,"raw"]}});
        match self {
            Self::Item | Self::Shipment => record["order_id"] = json!(parent),
            Self::Note => {}
        }
        record
    }
}

const KINDS: [Kind; 3] = [Kind::Item, Kind::Note, Kind::Shipment];

struct TempFixture(PathBuf);

static NEXT_FIXTURE: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

impl TempFixture {
    fn new(start: bool) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "runnel-shared-parent-child-{}-{}",
            std::process::id(),
            NEXT_FIXTURE.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(
            dir.join("source.json"),
            serde_json::to_vec(&source_manifest(start)).unwrap(),
        )
        .unwrap();
        Self(dir)
    }

    fn source_path(&self) -> PathBuf {
        self.0.join("source.json")
    }
}

impl Drop for TempFixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// The manifest a connection reads. With a `start_date` in its config the parent and the
/// children are incremental, keyed and typed, and send a sort order; without one they are plain
/// full-refresh streams with no key and an open schema. A native manifest has no conditional
/// component mapping, so each case is its own manifest and the connection's config picks one.
fn source_manifest(start: bool) -> Value {
    let paginated = |name: &str, path: &str| {
        json!({
            "name": name,
            "path": path,
            "params": {"per_page": "100"},
            "records_path": ["records"],
            "pagination": {"type": "cursor", "cursor_path": ["next_cursor"], "param": "start_cursor"},
            "schema": {"type": "object", "additionalProperties": true}
        })
    };
    let cursor = json!({
        "cursor_field": "updated_at",
        "format": "%Y-%m-%dT%H:%M:%S.%fZ",
        "read_formats": ["%Y-%m-%dT%H:%M:%SZ", "%Y-%m-%dT%H:%M:%S.%fZ"],
        "start": {"datetime": "{{ config.get('start_date') }}", "format": "%Y-%m-%dT%H:%M:%SZ"},
        "lookback": "{{ config.get('lookback_window', 'P2D') }}",
        "start_param": "updated_since"
    });
    let composite_schema = json!({
        "type": "object",
        "additionalProperties": true,
        "required": ["order_id", "id", "updated_at"],
        "properties": {
            "order_id": {"type": "integer"},
            "id": {"type": "integer"},
            "updated_at": {"type": "string"}
        }
    });
    let single_schema = json!({
        "type": "object",
        "additionalProperties": true,
        "required": ["id", "updated_at"],
        "properties": {
            "id": {"type": "integer"},
            "updated_at": {"type": "string"}
        }
    });
    // The listing every child reads as its hidden parent: no cursor, no sort. It is declared
    // once, so the three children share one scan of it.
    let hidden_parent = paginated("orders_listing", "orders");
    let mut parent = paginated("orders", "orders");
    if start {
        parent["primary_key"] = json!([["id"]]);
        parent["incremental"] = cursor.clone();
        parent["params"]["sort"] = json!("asc");
        parent["schema"] = single_schema.clone();
    }
    let mut streams = vec![parent];
    for (name, path, keys, schema) in [
        (
            "order_items",
            "orders/{{ stream_partition['order_id'] }}/items",
            json!([["order_id"], ["id"]]),
            &composite_schema,
        ),
        (
            "order_notes",
            "orders/{{ stream_partition['order_id'] }}/notes",
            json!([["id"]]),
            &single_schema,
        ),
        (
            "order_shipments",
            "orders/{{ stream_partition['order_id'] }}/shipments",
            json!([["order_id"], ["id"]]),
            &composite_schema,
        ),
    ] {
        let mut child = paginated(name, path);
        child["partitions"] = json!({"resolve": {
            "parent_stream": "orders_listing",
            "parent_key": "id",
            "param": "order_id",
            "inject_into": "path",
            "incremental_dependency": false
        }});
        if start {
            child["primary_key"] = keys;
            child["incremental"] = cursor.clone();
            child["params"]["sort"] = json!("asc");
            child["schema"] = schema.clone();
        }
        streams.push(child);
    }
    json!({
        "api_version": "runnel/v1",
        "kind": "manifest",
        "id": "shared-parent-child-test",
        "version": "0.1.0",
        "base_url": "https://api.example.invalid/v1/",
        "config_schema": {
            "type": "object",
            "additionalProperties": false,
            "required": ["api_key"],
            "properties": {
                "api_key": {"type": "string", "secret": true},
                "start_date": {"type": "string", "format": "date-time"},
                "lookback_window": {"type": "string", "default": "P2D"}
            }
        },
        "auth": {"type": "api_key", "token": "{{ config['api_key'] }}", "header": "Authorization", "prefix": "Token "},
        "check": {"stream_names": ["orders"]},
        "parent_streams": [hidden_parent],
        "streams": streams
    })
}

fn connection(kind: Kind, start: bool, select_parent: bool) -> Value {
    let mut streams = vec![
        json!({"name":kind.name(),"sync_mode":if start {"incremental"} else {"full_refresh"}}),
    ];
    if select_parent {
        streams.push(json!({"name":kind.parent(),"sync_mode":"incremental"}));
    }
    json!({
        "id": "shared-parent-child-test",
        "streams": streams,
        "config": if start {
            json!({"start_date":"2026-10-01T00:00:00Z","lookback_window":"P2D"})
        } else {
            json!({})
        },
        "secrets": {
            "api_key": "projects/12345/secrets/test-api-key/versions/latest"
        }
    })
}

fn combined_connection() -> Value {
    json!({
        "id": "shared-parent-child-combined",
        "streams": [
            {"name": "order_items", "sync_mode": "incremental"},
            {"name": "order_notes", "sync_mode": "incremental"},
            {"name": "order_shipments", "sync_mode": "incremental"}
        ],
        "config": {
            "start_date": "2026-10-01T00:00:00Z",
            "lookback_window": "P2D"
        },
        "secrets": {
            "api_key": "projects/12345/secrets/test-api-key/versions/latest"
        }
    })
}

/// The connection of the three children with the schema each is written with, and the
/// destination settings they are written to.
fn combined_documents() -> (Value, Value) {
    let composite = json!({
        "type": "object",
        "additionalProperties": true,
        "required": ["order_id", "id", "updated_at"],
        "properties": {
            "order_id": {"type": "integer"},
            "id": {"type": "integer"},
            "updated_at": {"type": "string", "format": "date-time"}
        }
    });
    let single = json!({
        "type": "object",
        "additionalProperties": true,
        "required": ["id", "updated_at"],
        "properties": {
            "id": {"type": "integer"},
            "updated_at": {"type": "string", "format": "date-time"}
        }
    });
    let mut connection = combined_connection();
    for (index, schema) in [&composite, &single, &composite].into_iter().enumerate() {
        connection["streams"][index]["schema"] = schema.clone();
    }
    let destination = json!({
        "type": "gcs",
        "bucket": "example-bucket",
        "prefix": "orders-children/",
        "format": "parquet",
        "write_mode": "append_deduped",
        "schema": single
    });
    (connection, destination)
}

fn load(connection: Value) -> SourceExecutionConfiguration {
    // Pinning a secret needs the reference syntax; every test that executes must register it
    // itself because tests of one process run in any order.
    common::register_objects();
    let fixture = TempFixture::new(connection["config"].get("start_date").is_some());
    load_source_execution(&fixture.source_path(), connection).unwrap()
}

fn index(loaded: &SourceExecutionConfiguration, name: &str) -> usize {
    loaded
        .plan
        .discover_streams()
        .iter()
        .position(|s| s.name == name)
        .unwrap()
}

#[derive(Default)]
struct Time(Duration);
impl Clock for Time {
    fn now(&self) -> DateTime<Utc> {
        DateTime::parse_from_rfc3339("2026-10-30T00:00:00Z")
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
    fn access(&mut self, resource: &str, _: Duration) -> Result<SecretValue, ExecutionError> {
        let (secret, _) = resource.rsplit_once("/versions/").unwrap();
        Ok(SecretValue {
            version: format!("{secret}/versions/1"),
            value: "synthetic".into(),
        })
    }
}

#[derive(Default)]
struct Rows(BTreeMap<usize, Vec<Value>>);
impl RecordSink for Rows {
    fn page(&mut self, stream: usize, rows: &[Value]) -> Result<(), ExecutionError> {
        self.0.entry(stream).or_default().extend_from_slice(rows);
        Ok(())
    }
}

#[derive(Clone, Copy, Debug)]
enum Phase {
    First,
    Second,
    Empty,
    Absent,
    Return,
    Failure,
    Full,
    BoundedFull,
}

struct ChildFixture {
    kind: Kind,
    phase: Phase,
    cursor_shift_days: i64,
    filtered_parent: usize,
    parent_pages: usize,
    child_requests: BTreeMap<u32, usize>,
    emitted: Vec<Value>,
}

impl ChildFixture {
    fn new(kind: Kind, phase: Phase) -> Self {
        Self {
            kind,
            phase,
            cursor_shift_days: 0,
            filtered_parent: 0,
            parent_pages: 0,
            child_requests: BTreeMap::new(),
            emitted: Vec::new(),
        }
    }

    fn parents(&self) -> Vec<u32> {
        match self.phase {
            Phase::First | Phase::Full | Phase::BoundedFull => vec![101, 102],
            Phase::Absent => vec![101, 103],
            _ => vec![101, 102, 103],
        }
    }

    fn shifted_timestamp(&self, timestamp: &str) -> String {
        if self.cursor_shift_days == 0 {
            return timestamp.to_owned();
        }
        let at = DateTime::parse_from_rfc3339(timestamp).unwrap()
            + chrono::Duration::days(self.cursor_shift_days);
        let format = if timestamp.contains('.') {
            "%Y-%m-%dT%H:%M:%S%.6fZ"
        } else {
            "%Y-%m-%dT%H:%M:%SZ"
        };
        at.format(format).to_string()
    }

    fn bound(&self, parent: u32) -> String {
        let initial = matches!(
            (self.phase, parent),
            (Phase::First | Phase::BoundedFull, _) | (Phase::Second, 103)
        );
        let value = match (self.phase, parent) {
            (Phase::First | Phase::BoundedFull, _) => START,
            (Phase::Second, 101) => "2026-10-18T00:00:00.000000Z",
            (Phase::Second, 102) => "2026-10-23T00:00:00.000000Z",
            (Phase::Second, 103) => START,
            (Phase::Empty | Phase::Absent, 101) => "2026-10-24T00:00:00.000000Z",
            (Phase::Empty | Phase::Absent, 102) => "2026-10-25T00:00:00.000000Z",
            (Phase::Empty | Phase::Absent, 103) => "2026-10-02T00:00:00.000000Z",
            (Phase::Return | Phase::Failure, 101) => "2026-10-26T00:00:00.000000Z",
            (Phase::Return | Phase::Failure, 102) => "2026-10-25T00:00:00.000000Z",
            (Phase::Return | Phase::Failure, 103) => "2026-10-02T00:00:00.000000Z",
            _ => panic!("unexpected bound for {:?} {parent}", self.phase),
        };
        if initial {
            value.to_owned()
        } else {
            self.shifted_timestamp(value)
        }
    }

    fn check_scans(&self, selected_parent: bool) {
        assert_eq!(
            self.filtered_parent,
            usize::from(selected_parent),
            "{:?} {:?}",
            self.kind,
            self.phase
        );
        assert_eq!(
            self.parent_pages, 2,
            "the hidden active-parent index must be fully paginated"
        );
        assert_eq!(
            self.child_requests.keys().copied().collect::<Vec<_>>(),
            self.parents()
        );
    }
}

fn reply(status: u16, body: Value) -> HttpResponse {
    HttpResponse {
        status,
        headers: BTreeMap::new(),
        body: serde_json::to_vec(&body).unwrap(),
    }
}

impl HttpPort for ChildFixture {
    fn send(
        &mut self,
        request: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        let url = url::Url::parse(&request.url).unwrap();
        let q: BTreeMap<String, String> = url.query_pairs().into_owned().collect();
        assert_eq!(q.get("per_page").map(String::as_str), Some("100"));
        let root_path = format!("/v1/{}", self.kind.parent());
        if url.path() == root_path {
            if q.contains_key("updated_since") {
                self.filtered_parent += 1;
                assert_eq!(q["updated_since"], "2026-10-27T00:00:00.000000Z");
                assert_eq!(q["sort"], "asc");
                return Ok(reply(200, json!({"records":[]})));
            }
            assert!(!q.contains_key("sort"));
            self.parent_pages += 1;
            let parents = self.parents();
            return if !q.contains_key("start_cursor") {
                Ok(reply(
                    200,
                    json!({"records":[{"id":parents[0]}],"next_cursor":PARENT_TOKEN}),
                ))
            } else {
                assert_eq!(q["start_cursor"], PARENT_TOKEN);
                Ok(reply(
                    200,
                    json!({"records":parents[1..].iter().map(|id| json!({"id":id})).collect::<Vec<_>>()}),
                ))
            };
        }
        let parts: Vec<_> = url.path().trim_start_matches('/').split('/').collect();
        assert_eq!(parts.len(), 4, "{}", url.path());
        assert_eq!(parts[0], "v1");
        assert_eq!(parts[1], self.kind.parent());
        assert_eq!(parts[3], self.kind.route());
        let parent: u32 = parts[2].parse().unwrap();
        assert!(self.parents().contains(&parent));
        *self.child_requests.entry(parent).or_default() += 1;
        if matches!(self.phase, Phase::Full) {
            assert!(!q.contains_key("updated_since"));
            assert!(!q.contains_key("sort"));
        } else {
            assert_eq!(q["updated_since"], self.bound(parent));
            assert_eq!(q["sort"], "asc");
        }
        let second = q.contains_key("start_cursor");
        if second {
            assert_eq!(q["start_cursor"], CHILD_TOKEN);
        }
        if matches!(self.phase, Phase::Failure) && parent == 101 && second {
            return Ok(reply(400, json!({"error":"synthetic later page failure"})));
        }
        let row = |id, at| self.kind.row(parent, id, &self.shifted_timestamp(at));
        let (rows, more) = match (self.phase, parent, second) {
            (Phase::First, 101, false) => (vec![row(9, "2026-10-20T00:00:00Z")], true),
            (Phase::First, 101, true) => (vec![row(10, "2026-10-20T00:00:00Z")], false),
            (Phase::First, 102, false) => (vec![row(9, "2026-10-25T00:00:00Z")], false),
            (Phase::Second, 101, false) => (
                vec![
                    row(9, "2026-10-18T00:00:00Z"),
                    row(11, "2026-10-19T00:00:00Z"),
                ],
                true,
            ),
            (Phase::Second, 101, true) => (
                vec![
                    row(10, "2026-10-20T00:00:00Z"),
                    row(12, "2026-10-26T00:00:00Z"),
                ],
                false,
            ),
            (Phase::Second, 102, false) => (
                vec![
                    row(9, "2026-10-25T00:00:00Z"),
                    row(13, "2026-10-27T00:00:00Z"),
                ],
                false,
            ),
            (Phase::Second, 103, false) => (vec![row(9, "2026-10-04T00:00:00Z")], false),
            (Phase::Absent, 101, false) => (vec![row(12, "2026-10-28T00:00:00Z")], false),
            (Phase::Failure, 101, false) => (vec![row(12, "2026-10-29T00:00:00Z")], true),
            (Phase::Full, _, false) => (vec![json!({"id":parent,"raw":true})], false),
            (Phase::BoundedFull, _, false) => (vec![row(9, "2026-10-20T00:00:00Z")], false),
            (_, _, false) => (vec![], false),
            _ => panic!("unexpected page {:?}, {parent}, {second}", self.phase),
        };
        self.emitted.extend(rows.clone());
        Ok(reply(
            200,
            if more {
                json!({"records":rows,"next_cursor":CHILD_TOKEN})
            } else {
                json!({"records":rows})
            },
        ))
    }
}

fn read(
    loaded: &SourceExecutionConfiguration,
    http: &mut impl HttpPort,
    states: BTreeMap<usize, Value>,
) -> (BTreeMap<usize, Value>, Rows) {
    let mut rows = Rows::default();
    let outcome = loaded
        .plan
        .execute_from_state(
            http,
            &mut Secrets,
            &mut Time::default(),
            &mut rows,
            &Limits::default(),
            states,
        )
        .unwrap();
    (outcome.next_cursor_states, rows)
}

/// The saved cursor timestamps of one stream, sorted. The keys are opaque partition hashes.
fn cursor_values(state: &Value) -> Vec<String> {
    let mut values: Vec<String> = state
        .as_object()
        .unwrap()
        .values()
        .map(|value| value.as_str().unwrap().to_owned())
        .collect();
    values.sort();
    values
}

fn advance(state: &mut BTreeMap<usize, Value>, candidates: BTreeMap<usize, Value>) {
    state.extend(candidates);
}

/// Dispatch the same fixture logic to all three selected child streams. The shared
/// `/v1/orders` parent endpoint is served by the items fixture and must be reused
/// by both notes and shipments without re-paging the parent.
struct CombinedOrders {
    items: ChildFixture,
    notes: ChildFixture,
    shipments: ChildFixture,
}

impl CombinedOrders {
    fn new(phase: Phase) -> Self {
        let mut notes = ChildFixture::new(Kind::Note, phase);
        let mut shipments = ChildFixture::new(Kind::Shipment, phase);
        notes.cursor_shift_days = 1;
        shipments.cursor_shift_days = 2;
        Self {
            items: ChildFixture::new(Kind::Item, phase),
            notes,
            shipments,
        }
    }

    fn fixture(&self, kind: Kind) -> &ChildFixture {
        match kind {
            Kind::Item => &self.items,
            Kind::Note => &self.notes,
            Kind::Shipment => &self.shipments,
        }
    }

    fn check_scans(&self, expected_parents: &[u32]) {
        assert_eq!(
            self.items.parent_pages, 2,
            "shared orders parent is paged once for all three children"
        );
        assert_eq!(
            self.notes.parent_pages, 0,
            "order_notes reuses the shared orders parent scan"
        );
        assert_eq!(
            self.shipments.parent_pages, 0,
            "order_shipments reuses the shared orders parent scan"
        );
        for kind in KINDS {
            let fixture = self.fixture(kind);
            assert_eq!(fixture.filtered_parent, 0);
            assert_eq!(
                fixture.child_requests.keys().copied().collect::<Vec<_>>(),
                expected_parents.to_vec()
            );
            assert_eq!(
                fixture.child_requests.get(&101),
                Some(&2),
                "{kind:?} must request the tied second page"
            );
            assert_eq!(fixture.child_requests.get(&102), Some(&1));
            if expected_parents.contains(&103) {
                assert_eq!(fixture.child_requests.get(&103), Some(&1));
            }
        }
    }
}

impl HttpPort for CombinedOrders {
    fn send(
        &mut self,
        request: &HttpRequest,
        stream: usize,
        timeout: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        let url = url::Url::parse(&request.url).unwrap();
        let route = url.path();
        if route == "/v1/orders" || route.ends_with("/items") {
            self.items.send(request, stream, timeout)
        } else if route.starts_with("/v1/orders/") && route.ends_with("/notes") {
            self.notes.send(request, stream, timeout)
        } else if route.starts_with("/v1/orders/") && route.ends_with("/shipments") {
            self.shipments.send(request, stream, timeout)
        } else {
            panic!("unexpected combined route {route}");
        }
    }
}

fn combined_expected_rows(fixture: &ChildFixture, phase: Phase) -> Vec<Value> {
    let row = |parent, id, at| fixture.kind.row(parent, id, &fixture.shifted_timestamp(at));
    match phase {
        Phase::First => vec![
            row(101, 9, "2026-10-20T00:00:00Z"),
            row(101, 10, "2026-10-20T00:00:00Z"),
            row(102, 9, "2026-10-25T00:00:00Z"),
        ],
        Phase::Second => vec![
            row(101, 9, "2026-10-18T00:00:00Z"),
            row(101, 11, "2026-10-19T00:00:00Z"),
            row(101, 10, "2026-10-20T00:00:00Z"),
            row(101, 12, "2026-10-26T00:00:00Z"),
            row(102, 9, "2026-10-25T00:00:00Z"),
            row(102, 13, "2026-10-27T00:00:00Z"),
            row(103, 9, "2026-10-04T00:00:00Z"),
        ],
        _ => panic!("combined expected rows only model two incremental runs"),
    }
}

fn assert_combined_rows_and_cursors(
    loaded: &SourceExecutionConfiguration,
    http: &CombinedOrders,
    rows: &Rows,
    states: &BTreeMap<usize, Value>,
    phase: Phase,
) {
    for kind in KINDS {
        let fixture = http.fixture(kind);
        let stream = index(loaded, kind.name());
        assert_eq!(
            rows.0[&stream],
            combined_expected_rows(fixture, phase),
            "{kind:?}"
        );
        let mut actual = states[&stream]
            .as_object()
            .unwrap()
            .values()
            .map(|value| value.as_str().unwrap().to_owned())
            .collect::<Vec<_>>();
        let dates = match phase {
            Phase::First => vec!["2026-10-20T00:00:00Z", "2026-10-25T00:00:00Z"],
            Phase::Second => vec![
                "2026-10-26T00:00:00Z",
                "2026-10-27T00:00:00Z",
                "2026-10-04T00:00:00Z",
            ],
            _ => unreachable!(),
        };
        let mut expected = dates
            .into_iter()
            .map(|date| fixture.shifted_timestamp(date))
            .collect::<Vec<_>>();
        actual.sort();
        expected.sort();
        assert_eq!(
            actual, expected,
            "independent partition cursors for {kind:?}"
        );
    }
}

#[test]
fn three_children_share_one_parent_and_resume_independently() {
    let loaded = load(combined_connection());
    assert_eq!(loaded.plan.selected_stream_keys().len(), 3);

    let mut first = CombinedOrders::new(Phase::First);
    let (first_state, first_rows) = read(&loaded, &mut first, BTreeMap::new());
    first.check_scans(&[101, 102]);
    assert_combined_rows_and_cursors(&loaded, &first, &first_rows, &first_state, Phase::First);

    let mut second = CombinedOrders::new(Phase::Second);
    let (second_state, second_rows) = read(&loaded, &mut second, first_state);
    second.check_scans(&[101, 102, 103]);
    assert_combined_rows_and_cursors(&loaded, &second, &second_rows, &second_state, Phase::Second);
}

#[test]
fn children_resume_by_parent_and_keep_raw_records() {
    for kind in KINDS {
        let loaded = load(connection(kind, true, true));
        let child = index(&loaded, kind.name());
        let parent = index(&loaded, kind.parent());
        let discovered = loaded.plan.discover_streams();
        let descriptor = &discovered[child];
        assert!(
            descriptor
                .supported_sync_modes
                .contains(&SyncMode::Incremental)
        );
        assert_eq!(descriptor.primary_key, kind.keys());
        assert_eq!(descriptor.cursor_field.as_deref(), Some("updated_at"));
        let source_schema = descriptor.json_schema.as_ref().unwrap();
        let validator = jsonschema::validator_for(source_schema).unwrap();
        let valid = kind.row(101, 9, "2026-10-20T00:00:00Z");
        assert!(validator.is_valid(&valid));
        for key in kind
            .keys()
            .into_iter()
            .map(|path| path[0].clone())
            .chain(std::iter::once("updated_at".to_string()))
        {
            let mut missing = valid.clone();
            missing.as_object_mut().unwrap().remove(&key);
            assert!(!validator.is_valid(&missing));
        }
        let mut state = BTreeMap::from([(parent, json!("2026-10-29T00:00:00Z"))]);

        let mut first = ChildFixture::new(kind, Phase::First);
        let (next, rows) = read(&loaded, &mut first, state.clone());
        first.check_scans(true);
        assert_eq!(
            rows.0[&child],
            vec![
                kind.row(101, 9, "2026-10-20T00:00:00Z"),
                kind.row(101, 10, "2026-10-20T00:00:00Z"),
                kind.row(102, 9, "2026-10-25T00:00:00Z"),
            ]
        );
        assert_eq!(first.child_requests.get(&101), Some(&2));
        assert_eq!(
            cursor_values(&next[&child]),
            ["2026-10-20T00:00:00Z", "2026-10-25T00:00:00Z"],
            "one cursor per parent after the first run"
        );
        if !matches!(kind, Kind::Note) {
            assert_eq!(rows.0[&child][0]["id"], rows.0[&child][2]["id"]);
        }
        advance(&mut state, next);

        let mut second = ChildFixture::new(kind, Phase::Second);
        let (next, rows) = read(&loaded, &mut second, state.clone());
        second.check_scans(true);
        assert_eq!(rows.0[&child], second.emitted);
        assert_eq!(
            cursor_values(&next[&child]),
            [
                "2026-10-04T00:00:00Z",
                "2026-10-26T00:00:00Z",
                "2026-10-27T00:00:00Z"
            ],
            "each parent advances on its own, and parent 103 is new"
        );
        assert!(
            rows.0[&child]
                .iter()
                .all(|row| row.get("_runnel_parent_id").is_none()),
            "the engine delivers raw records without its own parent marker"
        );
        advance(&mut state, next);

        let mut empty = ChildFixture::new(kind, Phase::Empty);
        let (next, rows) = read(&loaded, &mut empty, state.clone());
        empty.check_scans(true);
        assert!(rows.0.values().all(Vec::is_empty));
        assert!(!next.contains_key(&child));

        let mut absent = ChildFixture::new(kind, Phase::Absent);
        let (next, _) = read(&loaded, &mut absent, state.clone());
        absent.check_scans(true);
        advance(&mut state, next);

        let mut returned = ChildFixture::new(kind, Phase::Return);
        let (next, _) = read(&loaded, &mut returned, state.clone());
        returned.check_scans(true);
        assert!(!next.contains_key(&child));

        // The second page of parent 101 answers 400. The run fails with no outcome, so nothing
        // is committed: the caller keeps `state`, and the fixture checks that the failed run
        // still asked for the same bound as the run before it.
        let mut failure = ChildFixture::new(kind, Phase::Failure);
        let error = loaded
            .plan
            .execute_from_state(
                &mut failure,
                &mut Secrets,
                &mut Time::default(),
                &mut Rows::default(),
                &Limits::default(),
                state.clone(),
            )
            .err()
            .expect("later-page HTTP failure must abort extraction");
        match error {
            ExecutionError::SourceHttp(diagnostic) => {
                assert_eq!(diagnostic.status, Some(400));
                assert_eq!(diagnostic.attempts, 1, "a 400 is not retried");
            }
            other => panic!("expected the 400 as a source failure, got {other:?}"),
        }
        assert_eq!(failure.child_requests.get(&101), Some(&2));
        assert_eq!(failure.parent_pages, 2);

        // The same plan then replays from the saved state exactly as before the failure.
        let mut replay = ChildFixture::new(kind, Phase::Return);
        let (next, rows) = read(&loaded, &mut replay, state.clone());
        replay.check_scans(true);
        assert!(rows.0.values().all(Vec::is_empty));
        assert!(!next.contains_key(&child));
    }
}

#[test]
fn no_start_keeps_unkeyed_full_refresh_and_unfiltered_child_requests() {
    for kind in KINDS {
        let loaded = load(connection(kind, false, false));
        let child = index(&loaded, kind.name());
        let discovered = loaded.plan.discover_streams();
        let stream = &discovered[child];
        assert_eq!(stream.primary_key, Vec::<Vec<String>>::new());
        assert!(!stream.supported_sync_modes.contains(&SyncMode::Incremental));
        assert_eq!(
            stream.json_schema.as_ref().unwrap(),
            &json!({"type":"object","additionalProperties":true})
        );
        let mut http = ChildFixture::new(kind, Phase::Full);
        let (state, rows) = read(&loaded, &mut http, BTreeMap::new());
        http.check_scans(false);
        assert!(state.is_empty());
        assert_eq!(rows.0[&child], http.emitted);
    }
}

#[test]
fn with_start_full_refresh_bounds_children_but_still_pages_all_parents() {
    for kind in KINDS {
        let mut config = connection(kind, true, false);
        config["streams"][0]["sync_mode"] = json!("full_refresh");
        let loaded = load(config);
        let child = index(&loaded, kind.name());
        let mut http = ChildFixture::new(kind, Phase::BoundedFull);
        let (state, rows) = read(&loaded, &mut http, BTreeMap::new());
        http.check_scans(false);
        assert!(
            state.is_empty(),
            "full refresh does not persist incremental state"
        );
        assert_eq!(rows.0[&child], http.emitted);
        assert_eq!(
            rows.0[&child],
            vec![
                kind.row(101, 9, "2026-10-20T00:00:00Z"),
                kind.row(102, 9, "2026-10-20T00:00:00Z"),
            ]
        );
    }
}

#[test]
fn child_destination_admits_composite_keys_and_requires_each_typed_field() {
    use runnel_core::mapping::Mapper;
    common::register_objects();
    let fixture = TempFixture::new(true);
    let connection_path = fixture.0.join("connection.json");
    let destination_path = fixture.0.join("destination.json");
    let (connection, destination) = combined_documents();
    std::fs::write(&connection_path, serde_json::to_vec(&connection).unwrap()).unwrap();
    std::fs::write(&destination_path, serde_json::to_vec(&destination).unwrap()).unwrap();

    let loaded =
        fixture_connection::load(&fixture.source_path(), &connection_path, &destination_path)
            .unwrap();
    assert_eq!(loaded.report.selected_streams, 3);
    let discovered = loaded.plan.discover_streams();
    for stream in loaded.plan.selected_stream_descriptors() {
        let name = &discovered[stream.source_index].name;
        let kind = KINDS
            .into_iter()
            .find(|kind| kind.name() == name.as_str())
            .unwrap();
        assert_eq!(stream.primary_key_paths, kind.keys());
        assert_eq!(stream.cursor_field.as_deref(), Some("updated_at"));
    }
    for kind in KINDS {
        let schema = connection["streams"]
            .as_array()
            .unwrap()
            .iter()
            .find(|stream| stream["name"] == kind.name())
            .map(|stream| &stream["schema"])
            .unwrap();
        let mapper = Mapper::compile(schema, "parquet").unwrap();
        let record = kind.row(101, 9, "2026-10-20T00:00:00Z");
        let mapped = mapper.map_record(0, 0, &record).unwrap();
        let raw: Value =
            serde_json::from_str(mapped["_runnel_data_json"].as_str().unwrap()).unwrap();
        assert_eq!(raw, json!({"unlisted":{"keep":[true,null,"raw"]}}));
        assert_eq!(mapped["id"], record["id"]);
        assert_eq!(mapped["updated_at"], record["updated_at"]);
        for path in kind.keys() {
            assert_eq!(mapped[&path[0]], record[&path[0]]);
        }
        for key in kind
            .keys()
            .into_iter()
            .map(|path| path[0].clone())
            .chain(std::iter::once("updated_at".to_string()))
        {
            let mut missing = record.clone();
            missing.as_object_mut().unwrap().remove(&key);
            assert!(
                mapper.map_record(0, 0, &missing).is_err(),
                "{} missing {key}",
                kind.name()
            );
            let mut wrong = record.clone();
            wrong[&key] = if key == "updated_at" {
                json!(5)
            } else {
                json!("not-an-integer")
            };
            assert!(
                mapper.map_record(0, 0, &wrong).is_err(),
                "{} wrong type for {key}",
                kind.name()
            );
        }
    }
}

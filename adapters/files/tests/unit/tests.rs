use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

use arrow::array::{Array, DictionaryArray, Int32Array, Int64Array, LargeStringArray, StringArray};
use arrow::datatypes::{DataType, Field, Int32Type, Schema};
use chrono::{DateTime, Utc};
use parquet::arrow::ArrowWriter;
use runnel_core::commit::{CommitError, StagedListing};
use runnel_core::execution::{
    Clock, ExecutionError, HttpPort, HttpRequest, HttpResponse, LeaseSupervisor, Limits,
    MAX_SOURCE_JOB_RECORD_BYTES, Mode, RecordSink, SecretPort, SecretValue,
    SelectedStreamDescriptor,
};

use super::cursor::{MAX_SHARDS, ObjectId, shard, shard_count};
use super::*;

const GS: &[&str] = &["gs"];

// ---- documents --------------------------------------------------------------------------------

fn document() -> Value {
    json!({
        "api_version": "runnel/v1", "kind": "files",
        "format": "parquet",
        "streams": [
            {"name": "orders", "path": "gs://raw-bucket/exports/orders/", "primary_key": ["order_id"]},
            {"name": "customers", "path": "gs://raw-bucket/exports/customers/"},
        ],
    })
}

fn refusal(document: &Value) -> (&'static str, String) {
    let error = compile_document(document, GS).expect_err("refused");
    (error.code, error.path)
}

#[test]
fn a_document_declares_parquet_streams_by_prefix() {
    let plan = compile_document(&document(), GS).expect("valid");
    assert_eq!(plan.streams.len(), 2);
    assert_eq!(plan.streams[0].name, "orders");
    assert_eq!(plan.streams[0].primary_key, [vec!["order_id".to_owned()]]);
    assert!(plan.streams[1].primary_key.is_empty());
    assert_eq!(
        plan.streams[0].cursor_kind,
        Some(SourceCursorKind::SyncToken)
    );
    let streams = stream_plans(&plan.adapter_plan).expect("plan");
    assert_eq!(
        streams[0],
        StreamPlan {
            name: "orders".into(),
            scheme: "gs".into(),
            bucket: "raw-bucket".into(),
            prefix: "exports/orders/".into(),
            format: Format::Parquet,
            options: FormatOptions::default(),
            columns: None,
        }
    );
}

#[test]
fn an_unsupported_format_is_refused_offline() {
    for format in [
        json!("xml"),
        json!("xls"),
        json!("protobuf"),
        json!(null),
        json!(1),
    ] {
        let mut document = document();
        document["format"] = format.clone();
        assert_eq!(
            refusal(&document),
            ("RNL-FILES-FORMAT-UNSUPPORTED", "/format".to_owned()),
            "{format}"
        );
    }
    let mut missing = document();
    missing.as_object_mut().unwrap().remove("format");
    assert_eq!(refusal(&missing).0, "RNL-FILES-FORMAT-UNSUPPORTED");
}

#[test]
fn a_bad_uri_is_refused_offline_with_its_pointer() {
    let with_path = |path: &str| {
        let mut document = document();
        document["streams"][1]["path"] = json!(path);
        refusal(&document)
    };
    assert_eq!(
        with_path("gs://raw-bucket/exports/customers"),
        ("RNL-FILES-PATH-INVALID", "/streams/1/path".to_owned())
    );
    assert_eq!(
        with_path("gs://key:secret@raw-bucket/exports/customers/").0,
        "RNL-FILES-PATH-CREDENTIALS"
    );
    assert_eq!(
        with_path("gs://raw-bucket/exports/customers/?X-Goog-Credential=x").0,
        "RNL-FILES-PATH-CREDENTIALS"
    );
    assert_eq!(
        with_path("s3://raw-bucket/exports/customers/").0,
        "RNL-FILES-SCHEME-UNSUPPORTED"
    );
    assert_eq!(
        with_path("gs://raw-bucket/exports/"),
        ("RNL-FILES-PATH-OVERLAP", "/streams/1/path".to_owned())
    );
    assert_eq!(
        with_path("gs://raw-bucket/exports/orders/2026/").0,
        "RNL-FILES-PATH-OVERLAP"
    );
    // Another bucket, or a sibling prefix, does not overlap.
    assert!(
        compile_document(
            &json!({"api_version": "runnel/v1", "kind": "files", "format": "parquet", "streams": [
                {"name": "a", "path": "gs://raw-bucket/exports/orders/"},
                {"name": "b", "path": "gs://raw-bucket/exports/orders_old/"},
                {"name": "c", "path": "gs://other-bucket/exports/orders/"},
            ]}),
            GS
        )
        .is_ok()
    );
}

#[test]
fn an_invalid_document_is_refused_with_a_stable_code() {
    let cases = [
        (json!([]), "RNL-FILES-SOURCE-INVALID"),
        (
            json!({"api_version": "runnel/v1", "kind": "runnel-view", "format": "parquet", "streams": []}),
            "RNL-FILES-SOURCE-INVALID",
        ),
        (
            json!({"api_version": "runnel/v1", "kind": "files", "format": "parquet", "streams": [], "extra": 1}),
            "RNL-FILES-FIELD-UNKNOWN",
        ),
        (
            json!({"api_version": "runnel/v1", "kind": "files", "format": "parquet", "streams": []}),
            "RNL-FILES-STREAMS-INVALID",
        ),
        (
            json!({"api_version": "runnel/v1", "kind": "files", "format": "parquet", "streams": [{"path": "gs://bucket/a/"}]}),
            "RNL-FILES-STREAM-INVALID",
        ),
        (
            json!({"api_version": "runnel/v1", "kind": "files", "format": "parquet", "streams": [{"name": "a"}]}),
            "RNL-FILES-PATH-INVALID",
        ),
        (
            json!({"api_version": "runnel/v1", "kind": "files", "format": "parquet", "streams": [{"name": "a", "path": "gs://bucket/a/", "glob": "*"}]}),
            "RNL-FILES-FIELD-UNKNOWN",
        ),
        (
            json!({"api_version": "runnel/v1", "kind": "files", "format": "parquet", "streams": [{"name": "a", "path": "gs://bucket/a/", "primary_key": []}]}),
            "RNL-FILES-STREAM-INVALID",
        ),
        (
            json!({"api_version": "runnel/v1", "kind": "files", "format": "parquet", "streams": [{"name": "a", "path": "gs://bucket/a/", "primary_key": ["id", "id"]}]}),
            "RNL-FILES-STREAM-INVALID",
        ),
        (
            json!({"api_version": "runnel/v1", "kind": "files", "format": "parquet", "streams": [
            {"name": "a", "path": "gs://bucket/a/"}, {"name": "a", "path": "gs://bucket/b/"}]}),
            "RNL-FILES-STREAM-DUPLICATE",
        ),
    ];
    for (document, code) in cases {
        assert_eq!(refusal(&document).0, code, "{document}");
    }
}

// ---- the cursor -------------------------------------------------------------------------------

/// The source-job records of one pipeline, and every compare-and-swap made on them.
#[derive(Default)]
struct Lease {
    records: BTreeMap<String, (u64, Vec<u8>)>,
    generation: u64,
    writes: usize,
    largest: usize,
    /// Every effect asks just before the renewal point: the plain bound leaves a millisecond.
    at_renewal_point: bool,
}

impl LeaseSupervisor for Lease {
    fn before_effect(&mut self, _now: DateTime<Utc>) -> Result<(), ExecutionError> {
        Ok(())
    }
    fn bound_timeout(
        &self,
        _now: DateTime<Utc>,
        timeout: std::time::Duration,
    ) -> Result<std::time::Duration, ExecutionError> {
        if self.at_renewal_point {
            return Ok(timeout.min(std::time::Duration::from_millis(1)));
        }
        Ok(timeout)
    }
    fn bound_effect_timeout(
        &self,
        _now: DateTime<Utc>,
        timeout: std::time::Duration,
    ) -> Result<std::time::Duration, ExecutionError> {
        Ok(timeout)
    }
    fn record_secret_versions(
        &mut self,
        _pins: &BTreeMap<String, String>,
        _now: DateTime<Utc>,
    ) -> Result<(), ExecutionError> {
        Ok(())
    }
    fn read_source_job_record(
        &mut self,
        key: &str,
        _now: DateTime<Utc>,
        _timeout: std::time::Duration,
    ) -> Result<Option<(u64, Vec<u8>)>, ExecutionError> {
        Ok(self.records.get(key).cloned())
    }
    fn compare_and_swap_source_job_record(
        &mut self,
        key: &str,
        expected: Option<u64>,
        bytes: Vec<u8>,
        _now: DateTime<Utc>,
        _timeout: std::time::Duration,
    ) -> Result<u64, ExecutionError> {
        assert!(bytes.len() <= MAX_SOURCE_JOB_RECORD_BYTES);
        if self.records.get(key).map(|(generation, _)| *generation) != expected {
            return Err(ExecutionError::SourceJobControl);
        }
        self.generation += 1;
        self.writes += 1;
        self.largest = self.largest.max(bytes.len());
        self.records
            .insert(key.to_owned(), (self.generation, bytes));
        Ok(self.generation)
    }
}

fn now() -> DateTime<Utc> {
    DateTime::parse_from_rfc3339("2026-11-20T10:00:00Z")
        .unwrap()
        .with_timezone(&Utc)
}

fn ids(range: std::ops::Range<u64>) -> BTreeSet<ObjectId> {
    range
        .map(|n| object_id(&format!("exports/part-{n}.parquet"), n + 1))
        .collect()
}

#[test]
fn an_object_rewritten_under_its_name_has_another_identity() {
    assert_eq!(object_id("a.parquet", 7), object_id("a.parquet", 7));
    assert_ne!(object_id("a.parquet", 7), object_id("a.parquet", 8));
    assert_ne!(object_id("a.parquet", 7), object_id("b.parquet", 7));
}

#[test]
fn the_shard_count_grows_with_the_set_up_to_its_bound() {
    assert_eq!(shard_count(0), 1);
    assert_eq!(shard_count(1_024), 1);
    assert_eq!(shard_count(1_025), 2);
    assert_eq!(shard_count(40_000), 64);
    assert_eq!(shard_count(MAX_LISTED_OBJECTS), MAX_SHARDS);
    assert_eq!(shard_count(usize::MAX / 2), MAX_SHARDS);
}

#[test]
fn the_largest_set_fits_its_records_and_its_token_stays_a_valid_sync_token() {
    let set = ids(0..MAX_LISTED_OBJECTS as u64);
    let mut lease = Lease::default();
    let token = Records::new(&mut lease, "orders", now())
        .write(&set, Some(b"schema"), None)
        .expect("the largest set fits");
    assert_eq!(token.shards.len(), MAX_SHARDS);
    assert!(runnel_core::commit::sync_token_state_is_valid(
        &token.state()
    ));
    // A second version of every shard still fits each record beside the first.
    let bigger: BTreeSet<_> = ids(1..MAX_LISTED_OBJECTS as u64 + 1);
    let next = Records::new(&mut lease, "orders", now())
        .write(&bigger, Some(b"schema"), Some(&token))
        .expect("two versions fit");
    assert!(lease.largest <= MAX_SOURCE_JOB_RECORD_BYTES);
    assert_eq!(
        Records::new(&mut lease, "orders", now())
            .read_set(&next)
            .unwrap(),
        bigger
    );
    assert_eq!(
        Records::new(&mut lease, "orders", now())
            .read_set(&token)
            .unwrap(),
        set,
        "the committed version is kept beside the new one"
    );
    assert!(shard(&set).iter().all(|bytes| bytes.len() / 16 < 1_500));
}

#[test]
fn a_version_too_large_for_its_record_is_refused_with_the_prefix_code() {
    let mut lease = Lease::default();
    let error = Records::new(&mut lease, "orders", now())
        .write_raw_for_test(&vec![7_u8; 50_000])
        .expect_err("a version over a record");
    assert_eq!(error, ExecutionError::Budget);
    assert_eq!(
        take_refusal().map(|refusal| refusal.code),
        Some("RNL-FILES-PREFIX-TOO-LARGE")
    );
    assert_eq!(lease.writes, 0);
}

#[test]
fn a_run_that_never_commits_leaves_the_committed_version_readable_and_the_next_write_drops_it() {
    let mut lease = Lease::default();
    let first = Records::new(&mut lease, "orders", now())
        .write(&ids(0..3), None, None)
        .unwrap();
    // A failed run wrote its version, and its token was never committed.
    let _lost = Records::new(&mut lease, "orders", now())
        .write(&ids(0..4), None, Some(&first))
        .unwrap();
    assert_eq!(
        Records::new(&mut lease, "orders", now())
            .read_set(&first)
            .unwrap(),
        ids(0..3)
    );
    // The next run writes beside the committed version only.
    let next = Records::new(&mut lease, "orders", now())
        .write(&ids(0..5), None, Some(&first))
        .unwrap();
    let (_, bytes) = lease.records.values().next().unwrap().clone();
    let record: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(record["versions"].as_object().unwrap().len(), 2);
    assert!(record["versions"].get(&first.shards[0]).is_some());
    assert!(record["versions"].get(&next.shards[0]).is_some());
    // Writing a version the record already holds writes nothing.
    let writes = lease.writes;
    Records::new(&mut lease, "orders", now())
        .write(&ids(0..5), None, Some(&first))
        .unwrap();
    assert_eq!(lease.writes, writes);
}

#[test]
fn a_corrupt_or_unknown_cursor_is_refused_with_its_own_error() {
    let mut lease = Lease::default();
    let token = Records::new(&mut lease, "orders", now())
        .write(&ids(0..3), None, None)
        .unwrap();
    for state in [
        json!({"state_type": "sync_token", "token": "x"}),
        json!({"state_type": "sync_token", "token": "{\"v\":2,\"objects\":3,\"shards\":[]}"}),
        json!({"state_type": "sync_token"}),
    ] {
        assert_eq!(
            Token::parse(&state),
            Err(ExecutionError::SourceCursorInvalid)
        );
    }
    assert_eq!(Token::parse(&token.state()).unwrap(), token);
    let mut missing = token.clone();
    missing.shards[0] = "0".repeat(64);
    assert_eq!(
        Records::new(&mut lease, "orders", now()).read_set(&missing),
        Err(ExecutionError::SourceCursorInvalid)
    );
    let mut miscounted = token;
    miscounted.objects = 4;
    assert_eq!(
        Records::new(&mut lease, "orders", now()).read_set(&miscounted),
        Err(ExecutionError::SourceCursorInvalid)
    );
}

// ---- decoding ---------------------------------------------------------------------------------

pub(crate) fn parquet(batch: &RecordBatch) -> Vec<u8> {
    let mut bytes = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut bytes, batch.schema(), None).unwrap();
    writer.write(batch).unwrap();
    writer.close().unwrap();
    bytes
}

fn orders(ids: &[i64], names: &[&str]) -> RecordBatch {
    RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("order_id", DataType::Int64, false),
            Field::new("customer", DataType::Utf8, false),
        ])),
        vec![
            Arc::new(Int64Array::from(ids.to_vec())),
            Arc::new(StringArray::from(names.to_vec())),
        ],
    )
    .unwrap()
}

fn budget() -> DecodeBudget {
    DecodeBudget {
        max_bytes: 1 << 20,
        max_records: 1_000,
        memory_bytes: 64 << 20,
    }
}

#[test]
fn writers_that_spell_a_column_differently_give_one_stream_schema() {
    let plain = orders(&[1, 2], &["a", "b"]);
    let (schema, batches) = decode::decode(parquet(&plain), None, budget()).unwrap();
    assert!(schema.fields().iter().all(|field| !field.is_nullable()));
    assert_eq!(batches[0].num_rows(), 2);
    // Columns in another order, a large string and a dictionary: the same stream.
    let keys = Int32Array::from(vec![0, 1]);
    let values = Arc::new(StringArray::from(vec!["c", "d"]));
    let other = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new(
                "customer",
                DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
                true,
            ),
            Field::new("order_id", DataType::Int64, true),
        ])),
        vec![
            Arc::new(DictionaryArray::<Int32Type>::try_new(keys, values).unwrap()),
            Arc::new(Int64Array::from(vec![3, 4])),
        ],
    )
    .unwrap();
    let (same, batches) = decode::decode(parquet(&other), Some(&schema), budget()).unwrap();
    assert_eq!(same, schema);
    assert_eq!(batches[0].schema(), schema);
    let large = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("order_id", DataType::Int64, true),
            Field::new("customer", DataType::LargeUtf8, true),
        ])),
        vec![
            Arc::new(Int64Array::from(vec![5])),
            Arc::new(LargeStringArray::from(vec!["e"])),
        ],
    )
    .unwrap();
    let (_, batches) = decode::decode(parquet(&large), Some(&schema), budget()).unwrap();
    assert_eq!(batches[0].column(1).data_type(), &DataType::Utf8);
}

#[test]
fn an_object_with_other_columns_is_a_mismatch_that_names_the_column() {
    let (schema, _) = decode::decode(parquet(&orders(&[1], &["a"])), None, budget()).unwrap();
    let renamed = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("order_id", DataType::Utf8, false),
            Field::new("customer", DataType::Utf8, false),
        ])),
        vec![
            Arc::new(StringArray::from(vec!["1"])),
            Arc::new(StringArray::from(vec!["a"])),
        ],
    )
    .unwrap();
    match decode::decode(parquet(&renamed), Some(&schema), budget()) {
        Err(DecodeError::Mismatch(difference)) => {
            assert!(difference.contains("order_id"), "{difference}");
        }
        other => panic!("expected a mismatch, got {other:?}"),
    }
}

#[test]
fn a_null_in_a_column_the_first_object_declares_required_is_a_mismatch() {
    let (schema, _) = decode::decode(parquet(&orders(&[1], &["a"])), None, budget()).unwrap();
    let optional = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("order_id", DataType::Int64, true),
            Field::new("customer", DataType::Utf8, true),
        ])),
        vec![
            Arc::new(Int64Array::from(vec![Some(2), Some(3)])),
            Arc::new(StringArray::from(vec![Some("b"), None])),
        ],
    )
    .unwrap();
    match decode::decode(parquet(&optional), Some(&schema), budget()) {
        Err(DecodeError::Mismatch(difference)) => {
            assert!(difference.contains("customer"), "{difference}")
        }
        other => panic!("expected a mismatch, got {other:?}"),
    }
    // Optional, but with no null: the same stream.
    let full = RecordBatch::try_new(
        optional.schema(),
        vec![
            Arc::new(Int64Array::from(vec![Some(2)])),
            Arc::new(StringArray::from(vec![Some("b")])),
        ],
    )
    .unwrap();
    assert!(decode::decode(parquet(&full), Some(&schema), budget()).is_ok());
}

#[test]
fn an_object_over_its_budget_or_not_parquet_is_refused() {
    let bytes = parquet(&orders(&[1, 2, 3], &["a", "b", "c"]));
    let rows = DecodeBudget {
        max_records: 2,
        ..budget()
    };
    assert_eq!(
        decode::decode(bytes.clone(), None, rows).err(),
        Some(DecodeError::Budget)
    );
    let size = DecodeBudget {
        max_bytes: 10,
        ..budget()
    };
    assert_eq!(
        decode::decode(bytes.clone(), None, size).err(),
        Some(DecodeError::Budget)
    );
    let memory = DecodeBudget {
        memory_bytes: 16,
        ..budget()
    };
    assert_eq!(
        decode::decode(bytes, None, memory).err(),
        Some(DecodeError::Budget)
    );
    assert_eq!(
        decode::decode(b"not parquet".to_vec(), None, budget()).err(),
        Some(DecodeError::Unreadable)
    );
}

#[test]
fn a_stream_schema_round_trips_through_its_record_bytes() {
    let (schema, _) = decode::decode(parquet(&orders(&[1], &["a"])), None, budget()).unwrap();
    let bytes = decode::schema_bytes(&schema).unwrap();
    assert_eq!(decode::schema_from_bytes(&bytes).unwrap(), schema);
}

// ---- runs -------------------------------------------------------------------------------------

/// An in-memory bucket: each name's current generation, update time and bytes.
/// Each name's generation, update time and bytes, and the last generation given.
type Names = (BTreeMap<String, (u64, DateTime<Utc>, Vec<u8>)>, u64);

#[derive(Clone, Default)]
pub(crate) struct Bucket(Arc<Mutex<Names>>);

impl Bucket {
    pub(crate) fn put(&self, name: &str, updated_at: &str, bytes: Vec<u8>) -> u64 {
        let mut state = self.0.lock().unwrap();
        state.1 += 1;
        let generation = state.1;
        let at = DateTime::parse_from_rfc3339(updated_at)
            .unwrap()
            .with_timezone(&Utc);
        state.0.insert(name.to_owned(), (generation, at, bytes));
        generation
    }
}

thread_local! {
    /// The shortest timeout a store call completes in: a shorter one fails, as a real call does.
    static CALL_TIME: std::cell::Cell<Duration> = const { std::cell::Cell::new(Duration::ZERO) };
}

fn in_time(timeout: Duration) -> Result<(), CommitError> {
    if timeout < CALL_TIME.with(std::cell::Cell::get) {
        return Err(CommitError::StoreFailure);
    }
    Ok(())
}

impl SourceObjectStore for Bucket {
    fn list(
        &mut self,
        prefix: &str,
        max_objects: usize,
        timeout: Duration,
    ) -> Result<Vec<StagedListing>, CommitError> {
        in_time(timeout)?;
        let state = self.0.lock().unwrap();
        let listed: Vec<_> = state
            .0
            .iter()
            .filter(|(name, _)| name.starts_with(prefix))
            .map(|(name, (generation, updated_at, data))| StagedListing {
                path: name.clone(),
                generation: *generation,
                updated_at: *updated_at,
                bytes: data.len() as u64,
            })
            .collect();
        if listed.len() > max_objects {
            return Err(CommitError::StagingLimitExceeded);
        }
        Ok(listed)
    }

    fn read_generation(
        &mut self,
        name: &str,
        generation: u64,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<Option<Vec<u8>>, CommitError> {
        in_time(timeout)?;
        let state = self.0.lock().unwrap();
        match state.0.get(name) {
            Some((current, _, bytes)) if *current == generation => {
                if bytes.len() > max_bytes {
                    return Err(CommitError::ViewMaterializationLimitExceeded);
                }
                Ok(Some(bytes.clone()))
            }
            _ => Ok(None),
        }
    }
}

/// The batches a run handed over, by stream.
#[derive(Default)]
struct Typed(BTreeMap<usize, Vec<RecordBatch>>);

impl RecordSink for Typed {
    fn page(&mut self, _: usize, _: &[Value]) -> Result<(), ExecutionError> {
        panic!("a files source delivers typed pages only")
    }
    fn wants_idle_origin_schema(&self) -> bool {
        true
    }
    fn typed_page(
        &mut self,
        stream: usize,
        page: &dyn std::any::Any,
    ) -> Result<bool, ExecutionError> {
        let batch = page.downcast_ref::<RecordBatch>().expect("an Arrow batch");
        self.0.entry(stream).or_default().push(batch.clone());
        Ok(true)
    }
}

struct Fixed;

impl Clock for Fixed {
    fn now(&self) -> DateTime<Utc> {
        now()
    }
    fn elapsed(&self) -> Duration {
        Duration::ZERO
    }
    fn sleep(&mut self, _: Duration) {}
}

struct NoHttp;

impl HttpPort for NoHttp {
    fn send(
        &mut self,
        _: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        Err(ExecutionError::Http)
    }
}

struct NoSecrets;

impl SecretPort for NoSecrets {
    fn access(&mut self, _: &str, _: Duration) -> Result<SecretValue, ExecutionError> {
        Err(ExecutionError::Secret)
    }
}

fn one_stream() -> SourceDocumentPlan {
    compile_document(
        &json!({"api_version": "runnel/v1", "kind": "files", "format": "parquet", "streams": [
            {"name": "orders", "path": "gs://raw-bucket/exports/"}]}),
        GS,
    )
    .unwrap()
}

/// One run over `bucket` from `state`: the order ids it read, and its cursor candidate.
fn run(
    bucket: &Bucket,
    lease: &mut Lease,
    state: Option<&Value>,
    limits: &Limits,
) -> Result<(Vec<i64>, Option<Value>, Typed), ExecutionError> {
    run_plan(&one_stream(), bucket, lease, state, limits)
}

/// [`run`] of the stream `orders` as `plan` compiled it.
fn run_plan(
    plan: &SourceDocumentPlan,
    bucket: &Bucket,
    lease: &mut Lease,
    state: Option<&Value>,
    limits: &Limits,
) -> Result<(Vec<i64>, Option<Value>, Typed), ExecutionError> {
    let bucket = bucket.clone();
    let open: StoreOpener = Arc::new(move |scheme: &str, name: &str| {
        assert_eq!((scheme, name), ("gs", "raw-bucket"));
        Ok(Box::new(bucket.clone()) as Box<dyn SourceObjectStore>)
    });
    let mut sink = Typed::default();
    let outcome = execute(
        &open,
        SourceRunContext {
            config: &Map::new(),
            secret_references: &BTreeMap::new(),
            selected_streams: vec![SelectedStreamDescriptor {
                source_index: 0,
                stream_key: "[null,\"orders\"]".into(),
                source_mode: SyncMode::Incremental,
                primary_key_paths: Vec::new(),
                cursor_field: None,
            }],
            adapter_plan: Some(&plan.adapter_plan),
            committed_cursor_states: state
                .map(|state| BTreeMap::from([(0, state.clone())]))
                .unwrap_or_default(),
            limits,
            mode: Mode::Extract,
            allow_incremental: true,
            pins: &BTreeMap::new(),
            http: &mut NoHttp,
            secrets: &mut NoSecrets,
            clock: &mut Fixed,
            sink: &mut sink,
            lease_supervisor: Some(lease),
            cancellation: None,
        },
    )?;
    let ids = sink
        .0
        .get(&0)
        .into_iter()
        .flatten()
        .flat_map(|batch| {
            let column = batch.column_by_name("order_id").unwrap();
            let column = column.as_any().downcast_ref::<Int64Array>().unwrap();
            (0..column.len())
                .map(|row| column.value(row))
                .collect::<Vec<_>>()
        })
        .collect();
    Ok((ids, outcome.next_cursor_states.get(&0).cloned(), sink))
}

fn limits() -> Limits {
    Limits {
        records: 1_000,
        total_bytes: 1 << 20,
        ..Limits::default()
    }
}

#[test]
fn each_run_reads_only_the_objects_its_cursor_has_not_consumed() {
    let bucket = Bucket::default();
    let mut lease = Lease::default();
    bucket.put(
        "exports/a.parquet",
        "2026-11-20T01:00:00Z",
        parquet(&orders(&[1, 2], &["a", "b"])),
    );
    bucket.put(
        "exports/b.parquet",
        "2026-11-20T02:00:00Z",
        parquet(&orders(&[3], &["c"])),
    );
    bucket.put("exports/_SUCCESS", "2026-11-20T02:00:00Z", Vec::new());
    let (first, state, _) = run(&bucket, &mut lease, None, &limits()).unwrap();
    assert_eq!(first, [1, 2, 3]);
    let state = state.expect("a cursor");

    bucket.put(
        "exports/c.parquet",
        "2026-11-20T03:00:00Z",
        parquet(&orders(&[4], &["d"])),
    );
    let (second, next, _) = run(&bucket, &mut lease, Some(&state), &limits()).unwrap();
    assert_eq!(second, [4]);
    let next = next.expect("a cursor");

    // Nothing new: no row, no candidate, and the stream's columns are announced for an empty relation.
    let (idle, none, sink) = run(&bucket, &mut lease, Some(&next), &limits()).unwrap();
    assert!(idle.is_empty());
    assert!(none.is_none());
    assert_eq!(sink.0[&0].len(), 1);
    assert_eq!(sink.0[&0][0].num_rows(), 0);
    assert_eq!(sink.0[&0][0].schema().field(0).name(), "order_id");
}

/// A run of many objects meets the lease's renewal point with some read: that read gets its own
/// time, not the sliver left before the point, so the run does not fail there.
#[test]
fn a_read_at_the_renewal_point_gets_its_own_time() {
    let bucket = Bucket::default();
    let mut lease = Lease {
        at_renewal_point: true,
        ..Lease::default()
    };
    bucket.put(
        "exports/a.parquet",
        "2026-11-20T01:00:00Z",
        parquet(&orders(&[1, 2], &["a", "b"])),
    );
    CALL_TIME.with(|time| time.set(Duration::from_millis(100)));
    let result = run(&bucket, &mut lease, None, &limits());
    CALL_TIME.with(|time| time.set(Duration::ZERO));
    let (ids, state, _) = result.expect("the run reads past the renewal point");
    assert_eq!(ids, [1, 2]);
    assert!(state.is_some());
}

/// A store failure names the step it happened in, so `execution_failed` never stands alone.
#[test]
fn a_store_failure_notes_its_step() {
    let bucket = Bucket::default();
    let mut lease = Lease::default();
    bucket.put(
        "exports/a.parquet",
        "2026-11-20T01:00:00Z",
        parquet(&orders(&[1], &["a"])),
    );
    let _ = runnel_core::sources::failure::take_failure();
    CALL_TIME.with(|time| time.set(Duration::MAX));
    let result = run(&bucket, &mut lease, None, &limits());
    CALL_TIME.with(|time| time.set(Duration::ZERO));
    assert_eq!(result.err(), Some(ExecutionError::Sink));
    let noted = runnel_core::sources::failure::take_failure().expect("a noted step");
    assert_eq!(
        (noted.component, noted.step, noted.code.as_str()),
        ("files", "list", "RNL-EXECUTION-SINK")
    );
}

#[test]
fn a_rewritten_object_is_read_again_and_a_deleted_one_leaves_the_set() {
    let bucket = Bucket::default();
    let mut lease = Lease::default();
    bucket.put(
        "exports/a.parquet",
        "2026-11-20T01:00:00Z",
        parquet(&orders(&[1], &["a"])),
    );
    bucket.put(
        "exports/b.parquet",
        "2026-11-20T02:00:00Z",
        parquet(&orders(&[2], &["b"])),
    );
    let (_, state, _) = run(&bucket, &mut lease, None, &limits()).unwrap();
    bucket.put(
        "exports/a.parquet",
        "2026-11-20T03:00:00Z",
        parquet(&orders(&[1], &["a2"])),
    );
    bucket.0.lock().unwrap().0.remove("exports/b.parquet");
    let (again, next, _) = run(&bucket, &mut lease, state.as_ref(), &limits()).unwrap();
    assert_eq!(again, [1]);
    let token = Token::parse(next.as_ref().unwrap()).unwrap();
    assert_eq!(token.objects, 1, "the deleted object left the set");
}

#[test]
fn an_object_that_appears_in_the_past_of_the_order_is_still_read() {
    let bucket = Bucket::default();
    let mut lease = Lease::default();
    bucket.put(
        "exports/b.parquet",
        "2026-11-20T05:00:00Z",
        parquet(&orders(&[2], &["b"])),
    );
    let (_, state, _) = run(&bucket, &mut lease, None, &limits()).unwrap();
    // Written after the run, with an update time and a name before everything already consumed.
    bucket.put(
        "exports/a.parquet",
        "2026-11-19T00:00:00Z",
        parquet(&orders(&[1], &["a"])),
    );
    let (late, _, _) = run(&bucket, &mut lease, state.as_ref(), &limits()).unwrap();
    assert_eq!(late, [1]);
}

#[test]
fn objects_are_read_in_update_time_then_name_order() {
    let bucket = Bucket::default();
    let mut lease = Lease::default();
    bucket.put(
        "exports/z.parquet",
        "2026-11-20T01:00:00Z",
        parquet(&orders(&[1], &["a"])),
    );
    bucket.put(
        "exports/b.parquet",
        "2026-11-20T02:00:00Z",
        parquet(&orders(&[3], &["c"])),
    );
    bucket.put(
        "exports/a.parquet",
        "2026-11-20T02:00:00Z",
        parquet(&orders(&[2], &["b"])),
    );
    let (ids, _, _) = run(&bucket, &mut lease, None, &limits()).unwrap();
    assert_eq!(ids, [1, 2, 3]);
}

#[test]
fn a_run_whose_candidate_is_not_committed_reads_the_same_objects_again() {
    let bucket = Bucket::default();
    let mut lease = Lease::default();
    bucket.put(
        "exports/a.parquet",
        "2026-11-20T01:00:00Z",
        parquet(&orders(&[1], &["a"])),
    );
    let (_, state, _) = run(&bucket, &mut lease, None, &limits()).unwrap();
    bucket.put(
        "exports/b.parquet",
        "2026-11-20T02:00:00Z",
        parquet(&orders(&[2], &["b"])),
    );
    // This run's commit fails: its candidate is dropped and the committed state stays.
    let (lost, _, _) = run(&bucket, &mut lease, state.as_ref(), &limits()).unwrap();
    let (retry, _, _) = run(&bucket, &mut lease, state.as_ref(), &limits()).unwrap();
    assert_eq!(lost, [2]);
    assert_eq!(retry, lost);
}

#[test]
fn a_mismatched_object_stops_the_run_naming_the_object() {
    let bucket = Bucket::default();
    let mut lease = Lease::default();
    bucket.put(
        "exports/a.parquet",
        "2026-11-20T01:00:00Z",
        parquet(&orders(&[1], &["a"])),
    );
    let other = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new(
            "order_id",
            DataType::Utf8,
            false,
        )])),
        vec![Arc::new(StringArray::from(vec!["2"]))],
    )
    .unwrap();
    bucket.put("exports/b.parquet", "2026-11-20T02:00:00Z", parquet(&other));
    let error = run(&bucket, &mut lease, None, &limits()).err();
    assert_eq!(error, Some(ExecutionError::SourceOriginMismatch));
    let refusal = take_refusal().expect("a refusal");
    assert_eq!(refusal.code, "RNL-FILES-SCHEMA-MISMATCH");
    assert_eq!(refusal.path, "/streams/0");
    let detail = refusal.detail.unwrap();
    assert!(detail.contains("exports/b.parquet"), "{detail}");
    assert!(detail.contains("order_id"), "{detail}");
    assert_eq!(lease.writes, 0, "nothing of the cursor was written");
}

#[test]
fn a_refusal_is_said_as_one_event_with_its_step_and_class_and_no_object_name() {
    let bucket = Bucket::default();
    {
        let mut state = bucket.0.lock().unwrap();
        for n in 0..=MAX_LISTED_OBJECTS {
            state.0.insert(
                format!("exports/secret-name-{n}.parquet"),
                (n as u64 + 1, now(), Vec::new()),
            );
        }
    }
    let mut lease = Lease::default();
    let (error, events) =
        runnel_core::object_failure::capture(|| run(&bucket, &mut lease, None, &limits()).err());
    assert_eq!(error, Some(ExecutionError::Budget));
    let _ = take_refusal();
    assert_eq!(events.len(), 1, "{events:?}");
    let event = &events[0];
    assert_eq!(event["severity"], "ERROR");
    assert_eq!(event["message"], "runnel_step_failed");
    assert_eq!(event["component"], "files");
    assert_eq!(event["step"], "list");
    assert_eq!(event["reason"], "limit");
    assert!(!event.to_string().contains("secret-name"), "{event}");
}

#[test]
fn a_prefix_over_the_listing_bound_is_refused_before_any_object_is_read() {
    let bucket = Bucket::default();
    {
        let mut state = bucket.0.lock().unwrap();
        for n in 0..=MAX_LISTED_OBJECTS {
            state.0.insert(
                format!("exports/{n}.parquet"),
                (n as u64 + 1, now(), Vec::new()),
            );
        }
    }
    let mut lease = Lease::default();
    let error = run(&bucket, &mut lease, None, &limits()).err();
    assert_eq!(error, Some(ExecutionError::Budget));
    assert_eq!(
        take_refusal().map(|refusal| refusal.code),
        Some("RNL-FILES-PREFIX-TOO-LARGE")
    );
}

#[test]
fn an_object_over_the_run_limits_is_refused_naming_it() {
    let bucket = Bucket::default();
    let mut lease = Lease::default();
    bucket.put(
        "exports/a.parquet",
        "2026-11-20T01:00:00Z",
        parquet(&orders(&[1, 2, 3], &["a", "b", "c"])),
    );
    let small = Limits {
        records: 2,
        ..limits()
    };
    assert_eq!(
        run(&bucket, &mut lease, None, &small).err(),
        Some(ExecutionError::Budget)
    );
    let refusal = take_refusal().unwrap();
    assert_eq!(refusal.code, "RNL-FILES-OBJECT-TOO-LARGE");
    assert!(refusal.detail.unwrap().contains("exports/a.parquet"));
}

#[path = "tests/declared.rs"]
mod declared;

//! What the streaming tests read back from a local destination to judge it against the output
//! contract (`docs/reference/output-contract.md`): the committed view of a stream as Avro parts, the
//! columns and types of each part, the contract version the part and the control store record, and
//! the control columns of every row.
//!
//! Three test files include this one (`streaming_source_run.rs`, `streaming_webhook_run.rs` and
//! `streaming_grpc_run.rs`), so that every streaming form is judged by the same code. The destination
//! writes Avro: its header carries the contract version and its schema carries the logical types.
use apache_avro::{Reader, Schema};
use runnel_core::commit::{
    CommitControlPort, DataVersion, output_contract_version_path, pointer_path, read_data_version,
    resolve_stream_view,
};
use runnel_core::output_contract::{
    CONTRACT_VERSION, CONTROL_COLUMNS, LogicalType, PAYLOAD, VERSION_METADATA_KEY, conformance,
};
use runnel_local::LocalObjectStore;
use serde_json::Value;
use std::{collections::BTreeSet, path::Path, time::Duration};

const TIMEOUT: Duration = Duration::from_secs(30);
const MAX_BYTES: usize = 64 << 20;
const MAX_ROWS: usize = 1_000_000;

/// The six `_runnel_*` columns of the contract, as the page of the contract writes them: the five
/// control columns and the column that holds the whole record.
pub const CONTRACT_COLUMNS: [&str; 6] = [
    "_runnel_raw_id",
    "_runnel_extracted_at",
    "_runnel_loaded_at",
    "_runnel_generation_id",
    "_runnel_metadata_json",
    "_runnel_record_json",
];

/// The key of a stream in the commit pointer and in the views: the namespace (none) and the name.
pub fn stream_key(stream: &str) -> String {
    serde_json::to_string(&(None::<&str>, stream)).expect("a stream key is JSON")
}

fn open(store_dir: &Path) -> LocalObjectStore {
    LocalObjectStore::open_existing(store_dir.to_path_buf()).expect("open the store")
}

/// The committed parts of the stream, oldest first, as stored.
pub fn view_parts(store_dir: &Path, pipeline: &str, stream_key: &str) -> Vec<Vec<u8>> {
    let mut store = open(store_dir);
    let view = resolve_stream_view(&mut store, pipeline, stream_key, TIMEOUT)
        .expect("resolve the committed view")
        .expect("the stream has a committed view");
    view.objects
        .iter()
        .map(|object| {
            store
                .read_output(object, MAX_BYTES, TIMEOUT)
                .expect("read a committed part")
        })
        .collect()
}

/// Every row of the committed view, decoded by name with its control columns.
pub fn view_rows(store_dir: &Path, pipeline: &str, stream_key: &str) -> Vec<Value> {
    view_parts(store_dir, pipeline, stream_key)
        .iter()
        .flat_map(|bytes| {
            runnel_formats::decode_avro_records(bytes, MAX_BYTES, MAX_ROWS)
                .expect("decode a committed part")
        })
        .collect()
}

/// The position the commit pointer holds for the stream: what the next connection resumes from.
pub fn committed_token(store_dir: &Path, pipeline: &str, stream_key: &str) -> Option<String> {
    let mut store = open(store_dir);
    let observed = store
        .read(&pointer_path(pipeline), TIMEOUT)
        .expect("read the commit pointer")?;
    let pointer: Value = serde_json::from_slice(&observed.bytes).expect("the pointer is JSON");
    pointer["cursor_states"][stream_key]["value"]["token"]
        .as_str()
        .map(str::to_owned)
}

/// The record a row holds in `_runnel_record_json`: the record as the source sent it.
pub fn payload(row: &Value) -> Value {
    serde_json::from_str(
        row["_runnel_record_json"]
            .as_str()
            .expect("the payload column is text"),
    )
    .expect("the payload column is JSON text")
}

/// The names of the columns of an Avro part, in the order the part writes them.
pub fn avro_columns(bytes: &[u8]) -> Vec<String> {
    let reader = Reader::new(bytes).expect("an Avro part");
    match reader.writer_schema() {
        Schema::Record(record) => record
            .fields
            .iter()
            .map(|field| field.name.clone())
            .collect(),
        other => panic!("the writer schema is a record, not {other:?}"),
    }
}

/// The branch of a column's schema that is not null: a nullable column is a union with null.
fn non_null(schema: &Schema) -> &Schema {
    match schema {
        Schema::Union(union) => union
            .variants()
            .iter()
            .find(|variant| !matches!(variant, Schema::Null))
            .expect("a union has a branch that is not null"),
        other => other,
    }
}

/// Judge one committed part: it records the contract version, and it holds the six columns of the
/// contract in the types of the contract.
fn check_part(bytes: &[u8]) {
    let reader = Reader::new(bytes).expect("an Avro part");
    let recorded = reader
        .user_metadata()
        .get(VERSION_METADATA_KEY)
        .map(|value| String::from_utf8(value.clone()).expect("the version is text"));
    assert_eq!(
        recorded,
        Some(CONTRACT_VERSION.to_string()),
        "a part records the contract version it was written under"
    );
    let Schema::Record(record) = reader.writer_schema() else {
        panic!("the writer schema is a record");
    };
    // The definition and this test's own list of names agree, so a rename of the definition is
    // noticed here as well as in the golden file of the contract.
    let mut expected: Vec<(&str, LogicalType)> = CONTROL_COLUMNS
        .iter()
        .map(|column| (column.name, column.logical_type))
        .collect();
    expected.push((PAYLOAD.name, PAYLOAD.logical_type));
    assert_eq!(
        expected
            .iter()
            .map(|(name, _)| *name)
            .collect::<BTreeSet<_>>(),
        CONTRACT_COLUMNS.into_iter().collect::<BTreeSet<_>>(),
        "the contract has the six columns the page names"
    );
    for (name, logical) in expected {
        let field = record
            .fields
            .iter()
            .find(|field| field.name == name)
            .unwrap_or_else(|| panic!("the part has no column {name}"));
        let found = non_null(&field.schema);
        let agrees = match logical {
            // Avro writes text and JSON text as `string`, an instant as `timestamp-micros`, and
            // an integer as `long` (the table of native types in the contract page).
            LogicalType::Text | LogicalType::Json => matches!(found, Schema::String),
            LogicalType::Timestamp => matches!(found, Schema::TimestampMicros),
            LogicalType::Integer => matches!(found, Schema::Long),
        };
        assert!(
            agrees,
            "{name} is {found:?} in the part, and the contract says {logical:?}"
        );
    }
}

/// Judge the rows of a stream against the output contract and return them: the version of the
/// data is the current one in the control store, and every committed part and row follows the
/// contract. The caller judges the records themselves.
pub fn assert_output_contract(store_dir: &Path, pipeline: &str, stream_key: &str) -> Vec<Value> {
    let mut store = open(store_dir);
    assert_eq!(
        read_data_version(&mut store, pipeline, TIMEOUT).expect("read the recorded version"),
        DataVersion::Version(CONTRACT_VERSION),
        "the control store records the current contract version"
    );
    let record = store
        .read(
            &output_contract_version_path(pipeline, CONTRACT_VERSION),
            TIMEOUT,
        )
        .expect("read the version record")
        .expect("the version record exists");
    let record: Value = serde_json::from_slice(&record.bytes).expect("the record is JSON");
    assert_eq!(record["version"], CONTRACT_VERSION);

    let parts = view_parts(store_dir, pipeline, stream_key);
    assert!(!parts.is_empty(), "the stream committed no part");
    for part in &parts {
        check_part(part);
    }
    let rows = view_rows(store_dir, pipeline, stream_key);
    assert!(!rows.is_empty(), "the stream committed no row");
    let mut raw_ids = BTreeSet::new();
    for row in &rows {
        for name in CONTRACT_COLUMNS {
            assert!(!row[name].is_null(), "{name} is null in {row}");
        }
        let raw_id = row["_runnel_raw_id"].as_str().expect("the raw id is text");
        uuid::Uuid::parse_str(raw_id).expect("the raw id is a UUID");
        assert!(raw_ids.insert(raw_id.to_owned()), "{raw_id} is in two rows");
        let instant = |name: &str| {
            chrono::DateTime::parse_from_rfc3339(
                row[name].as_str().expect("an instant is decoded as text"),
            )
            .unwrap_or_else(|error| panic!("{name} is not an instant: {error}"))
        };
        assert!(
            instant("_runnel_loaded_at") >= instant("_runnel_extracted_at"),
            "a row is loaded after it is extracted: {row}"
        );
        assert!(
            row["_runnel_generation_id"]
                .as_i64()
                .is_some_and(|generation| generation > 0),
            "the generation is a positive integer: {row}"
        );
        let meta: Value = serde_json::from_str(
            row["_runnel_metadata_json"]
                .as_str()
                .expect("the metadata column is text"),
        )
        .expect("the metadata column is JSON text");
        conformance::check_meta_shape(&meta).unwrap_or_else(|violation| panic!("{violation}"));
        assert_eq!(meta["origin_type"], "run", "{row}");
        assert!(
            meta["run_id"].as_str().is_some_and(|id| !id.is_empty()),
            "a row names the run that wrote it: {row}"
        );
        // The whole record, as JSON text, so that nothing a schema leaves out is lost.
        payload(row);
    }
    rows
}

//! Apache Iceberg v2 metadata for one snapshot of committed Parquet data files: the table metadata
//! document, the snapshot's manifest list, and one manifest listing every live data file.
//!
//! This module only encodes. The destination stores these objects and moves the table pointer
//! after the data objects are verified, through the fenced commit.
use super::parquet_encoding::iceberg_columns;
use apache_avro::{Codec, Schema, Writer, types::Value as AvroValue};
use runnel_core::execution::ExecutionError;
use serde_json::{Value, json};

/// One live Parquet data file of the table, as its committed object.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IcebergDataFile {
    pub path: String,
    pub record_count: i64,
    pub file_size_in_bytes: i64,
    /// The file's partition day, in days since 1970-01-01. `Some` exactly when the snapshot's spec
    /// is `Identity`.
    pub partition_day: Option<i32>,
}

/// The field ID of the one partition field Runnel writes. Iceberg numbers partition fields from 1000.
pub const PARTITION_FIELD_ID: i64 = 1000;

/// The partition spec of a snapshot's files. Runnel writes spec ID 0 only: either no partition, or
/// one `identity` field on a date column.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PartitionSpec<'a> {
    Unpartitioned,
    /// `identity` on the date column `name`, whose field ID in the table schema is `source_id`.
    Identity {
        name: &'a str,
        source_id: i64,
    },
}

impl PartitionSpec<'_> {
    /// The spec's fields, as the table metadata and the manifest header list them.
    pub fn fields(&self) -> Value {
        match self {
            Self::Unpartitioned => json!([]),
            Self::Identity { name, source_id } => json!([{
                "name": name,
                "transform": "identity",
                "source-id": source_id,
                "field-id": PARTITION_FIELD_ID,
            }]),
        }
    }

    /// The spec as the catalog takes it when it creates a table.
    pub fn spec_json(&self) -> Value {
        json!({"spec-id": 0, "fields": self.fields()})
    }

    /// The highest partition field ID: 999 when the spec has no field.
    pub fn last_partition_id(&self) -> i64 {
        match self {
            Self::Unpartitioned => 999,
            Self::Identity { .. } => PARTITION_FIELD_ID,
        }
    }
}

/// What one snapshot records. `files` are the data files this snapshot adds, and `carried` are the
/// manifests of the previous snapshot that it keeps. An overwrite lists every live file in `files`
/// and carries nothing; an append lists only its new files and carries the rest.
pub struct SnapshotSpec<'a> {
    pub table_uuid: &'a str,
    pub location: &'a str,
    pub json_schema: &'a Value,
    pub operation: &'a str,
    pub snapshot_id: i64,
    /// The snapshot `main` named before this one, or `None` for a table's first snapshot. Readers follow
    /// it for the table's history and for incremental reads between two snapshots.
    pub parent_snapshot_id: Option<i64>,
    pub sequence_number: i64,
    pub timestamp_ms: i64,
    /// The data files this snapshot adds. They go in one new manifest.
    pub files: &'a [IcebergDataFile],
    /// The previous snapshot's manifests, oldest first, kept by reference: their manifest files are
    /// not rewritten, and the manifest list lists them again with their files counted as existing.
    pub carried: &'a [ManifestListEntry],
    /// Properties added to the snapshot summary after the operation and the file and record totals.
    pub summary: Vec<(String, String)>,
    /// Tags this attempt's metadata object names, so a retry never collides with an object an
    /// earlier attempt left behind. Unreferenced objects are ignored by readers.
    pub attempt: &'a str,
    /// The schema version these data files and this snapshot use.
    pub schema_id: i64,
    /// The partition spec every file of the snapshot uses.
    pub partition: PartitionSpec<'a>,
}

/// The encoded objects of one snapshot, with their paths relative to the table location.
#[derive(Debug, PartialEq, Eq)]
pub struct EncodedSnapshot {
    pub manifest_path: String,
    pub manifest: Vec<u8>,
    pub manifest_list_path: String,
    pub manifest_list: Vec<u8>,
    /// The snapshot object as the catalog's `add-snapshot` update takes it.
    pub snapshot: Value,
    pub metadata_json: Vec<u8>,
}

const DATA_CONTENT: i32 = 0;
const EXISTING_STATUS: i32 = 0;
const ADDED_STATUS: i32 = 1;

/// One entry of a manifest list: a data manifest, with the files and rows it counts in the snapshot
/// that lists it. A snapshot's list names every manifest whose files are live in that snapshot.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ManifestListEntry {
    pub manifest_path: String,
    pub manifest_length: i64,
    pub partition_spec_id: i32,
    pub sequence_number: i64,
    pub min_sequence_number: i64,
    pub added_snapshot_id: i64,
    pub added_files_count: i32,
    pub existing_files_count: i32,
    pub deleted_files_count: i32,
    pub added_rows_count: i64,
    pub existing_rows_count: i64,
    pub deleted_rows_count: i64,
}

impl ManifestListEntry {
    /// The files this manifest holds live in the snapshot that lists it: added plus existing.
    pub fn live_files(&self) -> i64 {
        i64::from(self.added_files_count) + i64::from(self.existing_files_count)
    }

    /// The rows of those live files, or `None` when the sum does not fit in an `i64`.
    pub fn live_rows(&self) -> Option<i64> {
        self.added_rows_count.checked_add(self.existing_rows_count)
    }
}

/// Decodes a manifest list this module wrote. A list naming a delete manifest, another partition
/// spec or a deleted file is refused: the publication carries data manifests only. So is an entry
/// with a negative file or row count, or whose added and existing rows overflow an `i64`.
pub fn decode_manifest_list(bytes: &[u8]) -> Result<Vec<ManifestListEntry>, ExecutionError> {
    let reader = apache_avro::Reader::new(bytes).map_err(|_| ExecutionError::Configuration)?;
    reader
        .map(|value| {
            let value = value.map_err(|_| ExecutionError::Configuration)?;
            manifest_list_entry(&value)
        })
        .collect()
}

fn manifest_list_entry(value: &AvroValue) -> Result<ManifestListEntry, ExecutionError> {
    let invalid = || ExecutionError::Configuration;
    let AvroValue::Record(fields) = value else {
        return Err(invalid());
    };
    let field = |name: &str| {
        fields
            .iter()
            .find(|(key, _)| key == name)
            .map(|(_, value)| value)
            .ok_or_else(invalid)
    };
    let long = |name: &str| match field(name)? {
        AvroValue::Long(value) => Ok(*value),
        AvroValue::Int(value) => Ok(i64::from(*value)),
        _ => Err(invalid()),
    };
    let int = |name: &str| match field(name)? {
        AvroValue::Int(value) => Ok(*value),
        _ => Err(invalid()),
    };
    if int("content")? != DATA_CONTENT
        || int("partition_spec_id")? != 0
        || int("deleted_files_count")? != 0
        || long("deleted_rows_count")? != 0
    {
        return Err(invalid());
    }
    let manifest_path = match field("manifest_path")? {
        AvroValue::String(path) => path.clone(),
        _ => return Err(invalid()),
    };
    let entry = ManifestListEntry {
        manifest_path,
        manifest_length: long("manifest_length")?,
        partition_spec_id: int("partition_spec_id")?,
        sequence_number: long("sequence_number")?,
        min_sequence_number: long("min_sequence_number")?,
        added_snapshot_id: long("added_snapshot_id")?,
        added_files_count: int("added_files_count")?,
        existing_files_count: int("existing_files_count")?,
        deleted_files_count: int("deleted_files_count")?,
        added_rows_count: long("added_rows_count")?,
        existing_rows_count: long("existing_rows_count")?,
        deleted_rows_count: long("deleted_rows_count")?,
    };
    // A count below zero or a row total that overflows is a corrupt list, read as unreadable by the caller.
    if entry.added_files_count < 0
        || entry.existing_files_count < 0
        || entry.added_rows_count < 0
        || entry.existing_rows_count < 0
        || entry.live_rows().is_none()
    {
        return Err(invalid());
    }
    Ok(entry)
}

/// A live entry decoded from a data manifest, retaining the IDs needed to rewrite it as EXISTING.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DataManifestEntry {
    pub file: IcebergDataFile,
    pub snapshot_id: i64,
    pub sequence_number: i64,
    pub file_sequence_number: i64,
}

/// Decode unpartitioned data manifests written by Runnel. Deleted entries and unfamiliar
/// shapes are refused so a caller cannot silently publish an incomplete live set.
pub fn decode_data_manifest(bytes: &[u8]) -> Result<Vec<DataManifestEntry>, ExecutionError> {
    let reader = apache_avro::Reader::new(bytes).map_err(|_| ExecutionError::Configuration)?;
    reader.map(|entry| {
        let entry = entry.map_err(|_| ExecutionError::Configuration)?;
        // Rewriting an unfamiliar entry would silently discard fields such as file metrics.
        // Only the exact shape produced by our writer can be preserved by this decoder.
        let exact_fields = |value: &AvroValue, names: &[&str]| {
            matches!(value, AvroValue::Record(fields)
                if fields.len() == names.len()
                    && fields.iter().all(|(name, _)| names.contains(&name.as_str())))
        };
        if !exact_fields(&entry, &["status", "snapshot_id", "sequence_number", "file_sequence_number", "data_file"]) {
            return Err(ExecutionError::Configuration);
        }
        let field = |value: &AvroValue, name: &str| -> Result<AvroValue, ExecutionError> {
            match value {
                AvroValue::Record(fields) => fields.iter().find(|(key, _)| key == name)
                    .map(|(_, value)| value.clone()).ok_or(ExecutionError::Configuration),
                _ => Err(ExecutionError::Configuration),
            }
        };
        let long = |value: &AvroValue, name: &str| -> Result<i64, ExecutionError> {
            match field(value, name)? {
                AvroValue::Long(value) => Ok(value),
                _ => Err(ExecutionError::Configuration),
            }
        };
        if !matches!(field(&entry, "status")?, AvroValue::Int(0 | 1)) {
            return Err(ExecutionError::Configuration);
        }
        let data = field(&entry, "data_file")?;
        if !exact_fields(&data, &["content", "file_path", "file_format", "partition", "record_count", "file_size_in_bytes"]) {
            return Err(ExecutionError::Configuration);
        }
        if !matches!(field(&data, "content")?, AvroValue::Int(0))
            || !matches!(field(&data, "file_format")?, AvroValue::String(value) if value == "PARQUET")
            || !matches!(field(&data, "partition")?, AvroValue::Record(fields) if fields.is_empty())
        {
            return Err(ExecutionError::Configuration);
        }
        let path = match field(&data, "file_path")? {
            AvroValue::String(path) if !path.is_empty() => path,
            _ => return Err(ExecutionError::Configuration),
        };
        let record_count = long(&data, "record_count")?;
        let file_size_in_bytes = long(&data, "file_size_in_bytes")?;
        if record_count < 0 || file_size_in_bytes < 0 {
            return Err(ExecutionError::Configuration);
        }
        Ok(DataManifestEntry {
            file: IcebergDataFile { path, record_count, file_size_in_bytes, partition_day: None },
            snapshot_id: long(&entry, "snapshot_id")?,
            sequence_number: long(&entry, "sequence_number")?,
            file_sequence_number: long(&entry, "file_sequence_number")?,
        })
    }).collect()
}

/// The first reserved field ID of the `_runnel_*` control columns. The reserved block is
/// `RUNNEL_FIELD_ID_BASE` through `RUNNEL_FIELD_ID_END`, inclusive: 100 IDs, far above the IDs that
/// user columns take (they count up from 1), so no user column reaches it.
pub const RUNNEL_FIELD_ID_BASE: i64 = 1_000_000_000;
/// The last reserved field ID; see `RUNNEL_FIELD_ID_BASE`.
pub const RUNNEL_FIELD_ID_END: i64 = RUNNEL_FIELD_ID_BASE + 99;

/// The contract columns, with their fixed field IDs. An ID, once given to a name, stays with it
/// across versions, and an ID given up is never handed out again: `RUNNEL_FIELD_ID_BASE + 3` was
/// `_runnel_meta` under contract version 1 and is unused since the column became
/// `_runnel_metadata_json`, which takes a new one. The names are the contract's own.
const RUNNEL_FIELD_IDS: [(&str, i64); 6] = [
    (
        runnel_core::output_contract::RAW_ID_COLUMN,
        RUNNEL_FIELD_ID_BASE,
    ),
    (
        runnel_core::output_contract::GENERATION_ID_COLUMN,
        RUNNEL_FIELD_ID_BASE + 1,
    ),
    (
        runnel_core::output_contract::EXTRACTED_AT_COLUMN,
        RUNNEL_FIELD_ID_BASE + 2,
    ),
    (
        runnel_core::output_contract::META_COLUMN,
        RUNNEL_FIELD_ID_BASE + 4,
    ),
    (
        runnel_core::output_contract::PAYLOAD_COLUMN,
        RUNNEL_FIELD_ID_BASE + 5,
    ),
    (
        runnel_core::output_contract::LOADED_AT_COLUMN,
        RUNNEL_FIELD_ID_BASE + 6,
    ),
];

/// The reserved field ID of a `_runnel_*` control column, or `None` for any other name.
pub fn reserved_field_id(name: &str) -> Option<i64> {
    RUNNEL_FIELD_IDS
        .iter()
        .find(|(reserved, _)| *reserved == name)
        .map(|(_, id)| *id)
}

/// Iceberg field IDs by column name: the table's IDs for the columns it already has, the reserved ID
/// of each `_runnel_*` control column, and the next unused ID for each other new column. An ID that
/// was ever used is never handed out again, so a removed column's data stays readable under its own
/// ID. User columns never take an ID in the reserved block.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct IcebergFieldIds {
    ids: std::collections::BTreeMap<String, i64>,
    /// The highest user column ID handed out. A reserved ID never moves it.
    last: i64,
    /// The highest reserved ID handed out, or 0 when none.
    reserved_last: i64,
}

impl IcebergFieldIds {
    /// The IDs of a table's current schema, with its last column ID from the metadata.
    pub fn from_metadata(metadata: &Value) -> Self {
        let current = metadata
            .get("current-schema-id")
            .and_then(Value::as_i64)
            .unwrap_or(0);
        let fields = metadata
            .get("schemas")
            .and_then(Value::as_array)
            .and_then(|schemas| {
                schemas
                    .iter()
                    .find(|schema| schema.get("schema-id").and_then(Value::as_i64) == Some(current))
            })
            .and_then(|schema| schema.get("fields"))
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        let ids: std::collections::BTreeMap<String, i64> = fields
            .iter()
            .filter_map(|field| {
                Some((
                    field.get("name")?.as_str()?.to_owned(),
                    field.get("id")?.as_i64()?,
                ))
            })
            .collect();
        // The user counter is the highest user ID of any schema the table has held, or the recorded
        // last column ID when that is below the reserved block. A recorded ID in the block is a
        // reserved one and says nothing about user columns, so the schemas decide instead.
        let user_highest = metadata
            .get("schemas")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .flat_map(|schema| {
                schema
                    .get("fields")
                    .and_then(Value::as_array)
                    .into_iter()
                    .flatten()
            })
            .filter_map(|field| field.get("id").and_then(Value::as_i64))
            .filter(|id| !is_reserved_id(*id))
            .max()
            .unwrap_or(0);
        let recorded = metadata
            .get("last-column-id")
            .and_then(Value::as_i64)
            .filter(|id| *id < RUNNEL_FIELD_ID_BASE)
            .unwrap_or(0);
        let reserved_last = ids
            .values()
            .copied()
            .filter(|id| is_reserved_id(*id))
            .max()
            .unwrap_or(0);
        Self {
            ids,
            last: user_highest.max(recorded),
            reserved_last,
        }
    }

    /// The ID of `name`: its existing ID, its reserved ID when it is a `_runnel_*` control column, or
    /// the next unused ID that is outside the reserved block.
    pub fn assign(&mut self, name: &str) -> i64 {
        if let Some(id) = self.ids.get(name) {
            return *id;
        }
        let id = match reserved_field_id(name) {
            Some(id) => {
                self.reserved_last = self.reserved_last.max(id);
                id
            }
            None => {
                let mut next = self.last + 1;
                if is_reserved_id(next) {
                    next = RUNNEL_FIELD_ID_END + 1;
                }
                self.last = next;
                next
            }
        };
        self.ids.insert(name.to_owned(), id);
        id
    }

    /// The last column ID for `last-column-id`: the highest ID handed out, reserved or not, so it never
    /// falls below an ID the schema holds.
    pub fn last(&self) -> i64 {
        self.last.max(self.reserved_last)
    }
}

/// Whether `id` lies in the reserved block of the `_runnel_*` control columns.
fn is_reserved_id(id: i64) -> bool {
    (RUNNEL_FIELD_ID_BASE..=RUNNEL_FIELD_ID_END).contains(&id)
}

/// The Iceberg struct schema for `json_schema`, with field IDs from `ids`. Columns are visited in
/// the order the data files store them.
pub fn iceberg_schema_with_ids(
    json_schema: &Value,
    ids: &mut IcebergFieldIds,
) -> Result<Value, ExecutionError> {
    let columns = iceberg_columns(json_schema)?;
    let fields: Vec<Value> = columns
        .iter()
        .map(|(kind, required, name)| {
            json!({"id": ids.assign(name), "name": name, "required": required, "type": kind})
        })
        .collect();
    Ok(json!({"type": "struct", "schema-id": 0, "fields": fields}))
}

/// The Iceberg struct schema of the destination's columns: field IDs in order, with the reserved
/// IDs for `_runnel_*` columns, and `_runnel_data_json` last. The catalog takes this form when it creates
/// a table.
pub fn iceberg_schema(json_schema: &Value) -> Result<Value, ExecutionError> {
    iceberg_schema_with_ids(json_schema, &mut IcebergFieldIds::default())
}

/// The highest field ID of a struct schema, or 0 for a schema without fields.
fn highest_field_id(schema: &Value) -> i64 {
    schema
        .get("fields")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|field| field.get("id").and_then(Value::as_i64))
        .max()
        .unwrap_or(0)
}

/// Every file's partition day is present exactly when the spec is `Identity`. A file that disagrees
/// with the spec would sit in a partition the table does not declare, so the encoding refuses it.
fn check_partitions(spec: &SnapshotSpec<'_>) -> Result<(), ExecutionError> {
    let identity = matches!(spec.partition, PartitionSpec::Identity { .. });
    if spec
        .files
        .iter()
        .all(|file| file.partition_day.is_some() == identity)
    {
        Ok(())
    } else {
        Err(ExecutionError::Configuration)
    }
}

pub fn encode_snapshot(spec: &SnapshotSpec<'_>) -> Result<EncodedSnapshot, ExecutionError> {
    encode_snapshot_with_diff(spec, true, None)
}

/// [`encode_snapshot`] for diff publications that may omit an empty new-files manifest when
/// carried manifests already list the live set, and record deleted file/record totals.
pub fn encode_diff_snapshot(
    spec: &SnapshotSpec<'_>,
    deleted: Option<(i64, i64)>,
) -> Result<EncodedSnapshot, ExecutionError> {
    let include_added = !spec.files.is_empty() || spec.carried.is_empty();
    encode_snapshot_with_diff(spec, include_added, deleted)
}

/// Rewrite a subset of surviving entries from an unpartitioned manifest as `EXISTING` (`status = 0`),
/// preserving each entry's original snapshot ID and sequence numbers.
pub fn encode_existing_manifest(
    schema_id: i64,
    snapshot_id: i64,
    sequence_number: i64,
    attempt: &str,
    index: usize,
    location: &str,
    entries: &[DataManifestEntry],
) -> Result<(ManifestListEntry, String, Vec<u8>), ExecutionError> {
    if entries.is_empty() {
        return Err(ExecutionError::Configuration);
    }
    let bytes = write_data_manifest(
        PartitionSpec::Unpartitioned,
        schema_id,
        entries.iter().map(|entry| {
            (
                EXISTING_STATUS,
                entry.snapshot_id,
                entry.sequence_number,
                entry.file_sequence_number,
                &entry.file,
            )
        }),
    )?;
    let existing_files_count =
        i32::try_from(entries.len()).map_err(|_| ExecutionError::Configuration)?;
    let existing_rows_count = entries
        .iter()
        .try_fold(0_i64, |sum, entry| sum.checked_add(entry.file.record_count))
        .ok_or(ExecutionError::Configuration)?;
    let min_sequence_number = entries
        .iter()
        .map(|entry| entry.sequence_number)
        .min()
        .unwrap_or(sequence_number);
    let relative_path = format!("metadata/{snapshot_id}-{attempt}-r{index}.avro");
    let location = location.trim_end_matches('/');
    let list_entry = ManifestListEntry {
        manifest_path: format!("{location}/{relative_path}"),
        manifest_length: bytes.len() as i64,
        partition_spec_id: 0,
        sequence_number,
        min_sequence_number,
        added_snapshot_id: snapshot_id,
        added_files_count: 0,
        existing_files_count,
        deleted_files_count: 0,
        added_rows_count: 0,
        existing_rows_count,
        deleted_rows_count: 0,
    };
    Ok((list_entry, relative_path, bytes))
}

fn encode_snapshot_with_diff(
    spec: &SnapshotSpec<'_>,
    include_added: bool,
    deleted: Option<(i64, i64)>,
) -> Result<EncodedSnapshot, ExecutionError> {
    check_partitions(spec)?;
    let schema = iceberg_schema(spec.json_schema)?;
    let (manifest_path, manifest, added_entry) = if include_added {
        let path = format!("metadata/{}-{}-m0.avro", spec.snapshot_id, spec.attempt);
        let bytes = manifest_bytes(spec)?;
        let location = spec.location.trim_end_matches('/');
        let added_records: i64 = spec.files.iter().map(|file| file.record_count).sum();
        let entry = ManifestListEntry {
            manifest_path: format!("{location}/{path}"),
            manifest_length: bytes.len() as i64,
            partition_spec_id: 0,
            sequence_number: spec.sequence_number,
            min_sequence_number: spec.sequence_number,
            added_snapshot_id: spec.snapshot_id,
            added_files_count: i32::try_from(spec.files.len())
                .map_err(|_| ExecutionError::Configuration)?,
            existing_files_count: 0,
            deleted_files_count: 0,
            added_rows_count: added_records,
            existing_rows_count: 0,
            deleted_rows_count: 0,
        };
        (path, bytes, Some(entry))
    } else {
        (String::new(), Vec::new(), None)
    };
    let manifest_list_path = format!("metadata/snap-{}-{}.avro", spec.snapshot_id, spec.attempt);
    let location = spec.location.trim_end_matches('/');
    let manifest_list = manifest_list_bytes_with_entries(spec, added_entry.as_ref())?;
    let added_records: i64 = spec.files.iter().map(|file| file.record_count).sum();
    let added_files = spec.files.len() as i64;
    // The totals are the live set after this snapshot: the carried manifests' files and rows, and the
    // files and rows this snapshot adds.
    let carried_files: i64 = spec.carried.iter().map(ManifestListEntry::live_files).sum();
    let carried_records = spec
        .carried
        .iter()
        .try_fold(0_i64, |sum, entry| sum.checked_add(entry.live_rows()?))
        .ok_or(ExecutionError::Configuration)?;
    let total_records = carried_records
        .checked_add(added_records)
        .ok_or(ExecutionError::Configuration)?;
    let mut summary = serde_json::Map::new();
    for (key, value) in [
        ("operation", spec.operation.to_owned()),
        ("added-data-files", added_files.to_string()),
        ("added-records", added_records.to_string()),
        (
            "total-data-files",
            (carried_files + added_files).to_string(),
        ),
        ("total-records", total_records.to_string()),
    ] {
        summary.insert(key.to_owned(), Value::String(value));
    }
    if let Some((deleted_files, deleted_records)) = deleted.filter(|(files, _)| *files > 0) {
        summary.insert(
            "deleted-data-files".to_owned(),
            Value::String(deleted_files.to_string()),
        );
        summary.insert(
            "deleted-records".to_owned(),
            Value::String(deleted_records.to_string()),
        );
    }
    for (key, value) in &spec.summary {
        summary.insert(key.clone(), Value::String(value.clone()));
    }
    let mut snapshot = json!({
        "snapshot-id": spec.snapshot_id,
        "sequence-number": spec.sequence_number,
        "timestamp-ms": spec.timestamp_ms,
        "manifest-list": format!("{location}/{manifest_list_path}"),
        "summary": summary,
        "schema-id": spec.schema_id,
    });
    if let Some(parent) = spec.parent_snapshot_id {
        snapshot["parent-snapshot-id"] = json!(parent);
    }
    let metadata = json!({
        "format-version": 2,
        "table-uuid": spec.table_uuid,
        "location": location,
        "last-sequence-number": spec.sequence_number,
        "last-updated-ms": spec.timestamp_ms,
        "last-column-id": highest_field_id(&schema),
        "schemas": [schema],
        "current-schema-id": spec.schema_id,
        "partition-specs": [spec.partition.spec_json()],
        "default-spec-id": 0,
        "last-partition-id": spec.partition.last_partition_id(),
        "properties": {},
        "current-snapshot-id": spec.snapshot_id,
        "snapshots": [snapshot.clone()],
        "snapshot-log": [{"timestamp-ms": spec.timestamp_ms, "snapshot-id": spec.snapshot_id}],
        "metadata-log": [],
        "sort-orders": [{"order-id": 0, "fields": []}],
        "default-sort-order-id": 0,
    });
    let metadata_json = serde_json::to_vec(&metadata).map_err(|_| ExecutionError::Configuration)?;
    Ok(EncodedSnapshot {
        manifest_path,
        manifest,
        manifest_list_path,
        manifest_list,
        snapshot,
        metadata_json,
    })
}

/// One Parquet data file holding `records`, with Iceberg field IDs, as the Iceberg destination
/// writes it. Each record carries its columns and `_runnel_data_json`.
pub fn encode_iceberg_parquet(
    json_schema: &Value,
    records: &[Value],
) -> Result<Vec<u8>, ExecutionError> {
    let columns = super::parquet_encoding::iceberg_parquet_columns(json_schema)?;
    let batch = super::parquet_encoding::parquet_batch(&columns.schema, &columns.fields, records)?;
    let mut writer = parquet::arrow::ArrowWriter::try_new(Vec::new(), columns.schema.clone(), None)
        .map_err(|_| ExecutionError::Sink)?;
    writer.write(&batch).map_err(|_| ExecutionError::Sink)?;
    // Like the production writer, `into_inner` finalizes: it writes the footer and the row group.
    writer.into_inner().map_err(|_| ExecutionError::Sink)
}

/// The partition record's fields in a manifest entry: none, or the identity field as a nullable date.
fn partition_entry_fields(partition: PartitionSpec<'_>) -> Value {
    match partition {
        PartitionSpec::Unpartitioned => json!([]),
        PartitionSpec::Identity { name, .. } => json!([{
            "name": name,
            "type": ["null", {"type": "int", "logicalType": "date"}],
            "default": null,
            "field-id": PARTITION_FIELD_ID,
        }]),
    }
}

/// The partition struct's fields in the manifest header's `schema`: none, or the identity field.
fn partition_struct_fields(partition: PartitionSpec<'_>) -> Value {
    match partition {
        PartitionSpec::Unpartitioned => json!([]),
        PartitionSpec::Identity { name, .. } => json!([{
            "id": PARTITION_FIELD_ID,
            "name": name,
            "required": false,
            "type": "date",
        }]),
    }
}

/// The manifest entry schema of Iceberg v2, with its field IDs, for a data-file-only table.
fn manifest_entry_schema(partition: PartitionSpec<'_>) -> Value {
    json!({
        "type": "record",
        "name": "manifest_entry",
        "fields": [
            {"name": "status", "type": "int", "field-id": 0},
            {"name": "snapshot_id", "type": "long", "field-id": 1},
            {"name": "sequence_number", "type": "long", "field-id": 3},
            {"name": "file_sequence_number", "type": "long", "field-id": 4},
            {"name": "data_file", "field-id": 2, "type": {
                "type": "record",
                "name": "r2",
                "fields": [
                    {"name": "content", "type": "int", "field-id": 134},
                    {"name": "file_path", "type": "string", "field-id": 100},
                    {"name": "file_format", "type": "string", "field-id": 101},
                    {"name": "partition", "field-id": 102, "type": {
                        "type": "record", "name": "r102", "fields": partition_entry_fields(partition)}},
                    {"name": "record_count", "type": "long", "field-id": 103},
                    {"name": "file_size_in_bytes", "type": "long", "field-id": 104},
                ],
            }},
        ],
    })
}

/// The partition value of one file: the identity day as a nullable date, or an empty record.
fn partition_value(partition: PartitionSpec<'_>, file: &IcebergDataFile) -> AvroValue {
    match (partition, file.partition_day) {
        (PartitionSpec::Identity { name, .. }, Some(day)) => AvroValue::Record(vec![(
            name.to_owned(),
            AvroValue::Union(1, Box::new(AvroValue::Date(day))),
        )]),
        _ => AvroValue::Record(vec![]),
    }
}

fn manifest_bytes(spec: &SnapshotSpec<'_>) -> Result<Vec<u8>, ExecutionError> {
    write_data_manifest(
        spec.partition,
        spec.schema_id,
        spec.files.iter().map(|file| {
            (
                ADDED_STATUS,
                spec.snapshot_id,
                spec.sequence_number,
                spec.sequence_number,
                file,
            )
        }),
    )
}

fn iceberg_avro_writer(schema: &Schema) -> Result<Writer<'_, Vec<u8>>, ExecutionError> {
    // Apache Avro omits `avro.codec` for uncompressed files, and PyIceberg requires the key.
    Writer::with_codec(schema, Vec::new(), Codec::Deflate(Default::default()))
        .map_err(|_| ExecutionError::Configuration)
}

fn write_data_manifest<'a>(
    partition: PartitionSpec<'_>,
    schema_id: i64,
    entries: impl Iterator<Item = (i32, i64, i64, i64, &'a IcebergDataFile)>,
) -> Result<Vec<u8>, ExecutionError> {
    let entry_schema = manifest_entry_schema(partition);
    let avro = parse_schema(&entry_schema)?;
    let mut writer = iceberg_avro_writer(&avro)?;
    let struct_schema = json!({
        "type": "struct",
        "schema-id": schema_id,
        "fields": [
            {"id": 0, "name": "status", "required": true, "type": "int"},
            {"id": 1, "name": "snapshot_id", "required": false, "type": "long"},
            {"id": 3, "name": "sequence_number", "required": false, "type": "long"},
            {"id": 4, "name": "file_sequence_number", "required": false, "type": "long"},
            {"id": 2, "name": "data_file", "required": true, "type": {"type": "struct", "fields": [
                {"id": 134, "name": "content", "required": true, "type": "int"},
                {"id": 100, "name": "file_path", "required": true, "type": "string"},
                {"id": 101, "name": "file_format", "required": true, "type": "string"},
                {"id": 102, "name": "partition", "required": true, "type": {"type": "struct", "fields": partition_struct_fields(partition)}},
                {"id": 103, "name": "record_count", "required": true, "type": "long"},
                {"id": 104, "name": "file_size_in_bytes", "required": true, "type": "long"},
            ]}},
        ],
    });
    for key in [
        ("schema", struct_schema.to_string()),
        ("schema-id", schema_id.to_string()),
        ("partition-spec", partition.fields().to_string()),
        ("partition-spec-id", "0".to_string()),
        ("format-version", "2".to_string()),
        ("content", "data".to_string()),
    ] {
        writer
            .add_user_metadata(key.0.to_string(), key.1.as_bytes())
            .map_err(|_| ExecutionError::Configuration)?;
    }
    for (status, snapshot_id, sequence_number, file_sequence_number, file) in entries {
        writer
            .append_value(AvroValue::Record(vec![
                ("status".into(), AvroValue::Int(status)),
                ("snapshot_id".into(), AvroValue::Long(snapshot_id)),
                ("sequence_number".into(), AvroValue::Long(sequence_number)),
                (
                    "file_sequence_number".into(),
                    AvroValue::Long(file_sequence_number),
                ),
                (
                    "data_file".into(),
                    AvroValue::Record(vec![
                        ("content".into(), AvroValue::Int(DATA_CONTENT)),
                        ("file_path".into(), AvroValue::String(file.path.clone())),
                        ("file_format".into(), AvroValue::String("PARQUET".into())),
                        ("partition".into(), partition_value(partition, file)),
                        ("record_count".into(), AvroValue::Long(file.record_count)),
                        (
                            "file_size_in_bytes".into(),
                            AvroValue::Long(file.file_size_in_bytes),
                        ),
                    ]),
                ),
            ]))
            .map_err(|_| ExecutionError::Configuration)?;
    }
    writer
        .into_inner()
        .map_err(|_| ExecutionError::Configuration)
}

#[cfg_attr(not(test), allow(dead_code))]
fn manifest_list_bytes(
    spec: &SnapshotSpec<'_>,
    manifest_location: &str,
    manifest_length: usize,
) -> Result<Vec<u8>, ExecutionError> {
    let added_records: i64 = spec.files.iter().map(|file| file.record_count).sum();
    let added = ManifestListEntry {
        manifest_path: manifest_location.to_string(),
        manifest_length: manifest_length as i64,
        partition_spec_id: 0,
        sequence_number: spec.sequence_number,
        min_sequence_number: spec.sequence_number,
        added_snapshot_id: spec.snapshot_id,
        added_files_count: i32::try_from(spec.files.len())
            .map_err(|_| ExecutionError::Configuration)?,
        existing_files_count: 0,
        deleted_files_count: 0,
        added_rows_count: added_records,
        existing_rows_count: 0,
        deleted_rows_count: 0,
    };
    manifest_list_bytes_with_entries(spec, Some(&added))
}

fn manifest_list_bytes_with_entries(
    spec: &SnapshotSpec<'_>,
    added: Option<&ManifestListEntry>,
) -> Result<Vec<u8>, ExecutionError> {
    let list_schema = json!({
        "type": "record",
        "name": "manifest_file",
        "fields": [
            {"name": "manifest_path", "type": "string", "field-id": 500},
            {"name": "manifest_length", "type": "long", "field-id": 501},
            {"name": "partition_spec_id", "type": "int", "field-id": 502},
            {"name": "content", "type": "int", "field-id": 517},
            {"name": "sequence_number", "type": "long", "field-id": 515},
            {"name": "min_sequence_number", "type": "long", "field-id": 516},
            {"name": "added_snapshot_id", "type": "long", "field-id": 503},
            {"name": "added_files_count", "type": "int", "field-id": 504},
            {"name": "existing_files_count", "type": "int", "field-id": 505},
            {"name": "deleted_files_count", "type": "int", "field-id": 506},
            {"name": "added_rows_count", "type": "long", "field-id": 512},
            {"name": "existing_rows_count", "type": "long", "field-id": 513},
            {"name": "deleted_rows_count", "type": "long", "field-id": 514},
        ],
    });
    let avro = parse_schema(&list_schema)?;
    let mut writer = iceberg_avro_writer(&avro)?;
    let parent = spec
        .parent_snapshot_id
        .map(|parent| ("parent-snapshot-id", parent.to_string()));
    for (key, value) in [
        ("snapshot-id", spec.snapshot_id.to_string()),
        ("sequence-number", spec.sequence_number.to_string()),
        ("format-version", "2".to_string()),
    ]
    .into_iter()
    .chain(parent)
    {
        writer
            .add_user_metadata(key.to_string(), value.as_bytes())
            .map_err(|_| ExecutionError::Configuration)?;
    }
    // The carried manifests come first, in the previous list's order, then the new manifest. A carried
    // entry is written as it was: its manifest file is unchanged, so its counts (ADDED for the snapshot
    // that wrote the manifest) stay true to the file.
    for entry in spec.carried.iter().chain(added) {
        writer
            .append_value(manifest_list_record(entry))
            .map_err(|_| ExecutionError::Configuration)?;
    }
    writer
        .into_inner()
        .map_err(|_| ExecutionError::Configuration)
}

/// One manifest list entry as the list schema writes it, in the schema's field order.
fn manifest_list_record(entry: &ManifestListEntry) -> AvroValue {
    AvroValue::Record(vec![
        (
            "manifest_path".into(),
            AvroValue::String(entry.manifest_path.clone()),
        ),
        (
            "manifest_length".into(),
            AvroValue::Long(entry.manifest_length),
        ),
        (
            "partition_spec_id".into(),
            AvroValue::Int(entry.partition_spec_id),
        ),
        ("content".into(), AvroValue::Int(DATA_CONTENT)),
        (
            "sequence_number".into(),
            AvroValue::Long(entry.sequence_number),
        ),
        (
            "min_sequence_number".into(),
            AvroValue::Long(entry.min_sequence_number),
        ),
        (
            "added_snapshot_id".into(),
            AvroValue::Long(entry.added_snapshot_id),
        ),
        (
            "added_files_count".into(),
            AvroValue::Int(entry.added_files_count),
        ),
        (
            "existing_files_count".into(),
            AvroValue::Int(entry.existing_files_count),
        ),
        (
            "deleted_files_count".into(),
            AvroValue::Int(entry.deleted_files_count),
        ),
        (
            "added_rows_count".into(),
            AvroValue::Long(entry.added_rows_count),
        ),
        (
            "existing_rows_count".into(),
            AvroValue::Long(entry.existing_rows_count),
        ),
        (
            "deleted_rows_count".into(),
            AvroValue::Long(entry.deleted_rows_count),
        ),
    ])
}

fn parse_schema(value: &Value) -> Result<Schema, ExecutionError> {
    Schema::parse_str(&value.to_string()).map_err(|_| ExecutionError::Configuration)
}

#[cfg(test)]
#[path = "../tests/unit/iceberg/tests.rs"]
mod tests;

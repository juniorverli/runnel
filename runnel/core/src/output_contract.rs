//! The output contract: the one definition of the columns every destination delivers next to the
//! typed columns of a stream's schema.
//!
//! Every destination type and every file encoder takes the column names, their order, their
//! logical types and the derivation of their values from here. No destination crate names a
//! contract column itself (the repository's architecture test refuses a literal), so a change of the
//! contract is one change in this module, together with a new [`CONTRACT_VERSION`], the golden file
//! of that version under `runnel/core/tests/golden/output_contract/` and the page
//! `docs/reference/output-contract.md`. The test `output_contract_version` fails when any of the
//! three is missing.
//!
//! The contract has two parts. The *control columns* are on every row of every destination. The
//! *conditional columns* are on the rows of a stream that turns a feature on (file landing). The
//! prefix `_runnel_cdc_` is reserved for change capture: a source with `replication_method: cdc`
//! writes three fields into each record, [`CDC_OP_COLUMN`], [`CDC_CURSOR_COLUMN`] and
//! [`CDC_DELETED_AT_COLUMN`]. They are fields of the record, not columns the destination adds, and
//! a destination that stores the whole record keeps them in `_runnel_data_json`.
use crate::mapping::{MappingError, RecordContext};
use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use uuid::Uuid;

/// The version of the contract. It rises with every change to the definition in this module and
/// is written where a reader can find it: the `runnel.output_contract_version` key of Parquet and
/// Avro file metadata, and the `output_contract_version` row of a database destination's control
/// table.
pub const CONTRACT_VERSION: u32 = 2;

/// The key of the contract version in the metadata of Parquet and Avro files.
pub const VERSION_METADATA_KEY: &str = "runnel.output_contract_version";

/// The prefix of every column the writer adds, with no exception. The validation refuses only a
/// schema column named like the payload column or like a control column (see
/// `MetadataNames::all`); any other name with the prefix, such as a `_runnel_scope_*` window label,
/// is an ordinary column. A source field named `payload_json` or `_runnel_meta` (the names of
/// contract version 1) is an ordinary field now and keeps its name.
pub const COLUMN_PREFIX: &str = "_runnel_";

/// The prefix reserved for the fields of change capture. A schema column that takes it is
/// refused, so a source can add these fields to a record without a collision.
pub const RESERVED_CDC_PREFIX: &str = "_runnel_cdc_";

/// The field of a change capture record that says what happened to the row: `r` for a row of the
/// first snapshot, `c`, `u` or `d`.
pub const CDC_OP_COLUMN: &str = "_runnel_cdc_op";

/// The field of a change capture record that holds the position of the change in the source. It is
/// also the cursor field of the stream.
pub const CDC_CURSOR_COLUMN: &str = "_runnel_cdc_cursor";

/// The field of a change capture record that holds the time of a delete, and null on every other row.
pub const CDC_DELETED_AT_COLUMN: &str = "_runnel_cdc_deleted_at";

/// The column that holds the record as the source sent it: its lossless JSON text. It is the
/// Runnel column that keeps the fields a schema does not declare.
pub const PAYLOAD_COLUMN: &str = "_runnel_data_json";

/// The name of the payload column in contract version 1. Nothing writes it. Files written under
/// version 1 keep it, so a reader of a folder that holds old and new files reads both names.
pub const RETIRED_PAYLOAD_COLUMN: &str = "payload_json";

/// The name of the metadata column in contract version 1. Nothing writes it; see
/// [`RETIRED_PAYLOAD_COLUMN`].
pub const RETIRED_META_COLUMN: &str = "_runnel_meta";

/// The control column that identifies a row. See [`ControlValues::derive`].
pub const RAW_ID_COLUMN: &str = "_runnel_raw_id";

/// The control column that holds the time the source was read.
pub const EXTRACTED_AT_COLUMN: &str = "_runnel_extracted_at";

/// The control column that holds the row's load instant, recorded on the commit pointer.
///
/// What it is depends on the destination family (`docs/reference/output-contract.md`). A
/// database destination writes the load timestamp its sink takes from the reservation made before
/// the source is read, renewed only by a checkpoint inside the run. An object store destination
/// with the staged commit writes the instant the commit unit began. In both it is never earlier
/// than the row's `_runnel_extracted_at`, and a reader keeps the highest value it has seen as its
/// cursor and must not compare it against wall-clock time. It is not part of the raw id, so a
/// retry writes the value recorded for it.
pub const LOADED_AT_COLUMN: &str = "_runnel_loaded_at";

/// The control column that holds the generation counter of the stream.
pub const GENERATION_ID_COLUMN: &str = "_runnel_generation_id";

/// The control column that holds the JSON object described by [`META_FIELDS`].
pub const META_COLUMN: &str = "_runnel_metadata_json";

/// The logical type of a contract column. A destination stores each in its closest native type
/// and the page `docs/reference/output-contract.md` lists the native type per destination.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LogicalType {
    /// Text of a canonical UUID or any string.
    Text,
    /// An instant in UTC, at least millisecond precision.
    Timestamp,
    /// A signed 64-bit integer.
    Integer,
    /// A JSON value, stored as the destination's JSON type when that type keeps the value as it
    /// is, and as its JSON text where it has none or changes the value.
    Json,
}

impl LogicalType {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Text => "text",
            Self::Timestamp => "timestamp",
            Self::Integer => "integer",
            Self::Json => "json",
        }
    }
}

/// One column of the contract.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ContractColumn {
    pub name: &'static str,
    pub logical_type: LogicalType,
    /// A reader finds a null here in rows written before the column existed, so the column is
    /// nullable in every destination, whether or not a new row ever holds one.
    pub nullable: bool,
}

/// The control columns, in the order of the contract. A database destination adds them after
/// the typed columns and `_runnel_data_json`, in this order. Parquet and Avro name columns, and their
/// encoders keep their own documented order; a reader matches by name.
pub const CONTROL_COLUMNS: [ContractColumn; 5] = [
    ContractColumn {
        name: RAW_ID_COLUMN,
        logical_type: LogicalType::Text,
        nullable: true,
    },
    ContractColumn {
        name: EXTRACTED_AT_COLUMN,
        logical_type: LogicalType::Timestamp,
        nullable: true,
    },
    ContractColumn {
        name: LOADED_AT_COLUMN,
        logical_type: LogicalType::Timestamp,
        nullable: true,
    },
    ContractColumn {
        name: GENERATION_ID_COLUMN,
        logical_type: LogicalType::Integer,
        nullable: true,
    },
    ContractColumn {
        name: META_COLUMN,
        logical_type: LogicalType::Json,
        nullable: true,
    },
];

/// The column of the payload, with the same typing rule. A destination whose JSON type changes a
/// value (a number past a double, the order of keys) stores the JSON text instead, so the payload
/// is the record exactly as the source sent it.
pub const PAYLOAD: ContractColumn = ContractColumn {
    name: PAYLOAD_COLUMN,
    logical_type: LogicalType::Json,
    nullable: true,
};

/// The fields of the `_runnel_metadata_json` object, in key order. Fields are only added, and the
/// meaning of a field never changes. A suffix says what a value is: `_name` is an identifier taken
/// from the data, `_type` is a value from a closed set this module defines.
pub const META_FIELDS: [&str; 3] = ["field_changes", "origin_type", "run_id"];

/// The fields of one element of `field_changes`, in key order.
pub const FIELD_CHANGE_FIELDS: [&str; 3] = ["change_type", "field_name", "reason_type"];

/// The `origin_type` of a row written by a scheduled or manual run.
pub const ORIGIN_RUN: &str = "run";

/// The `origin_type` reserved for rows a repair writes. Nothing in this release writes it; readers
/// must accept it.
pub const ORIGIN_REPAIR: &str = "repair";

/// What Runnel did to a field. The set is closed: a value is added only with a new contract version.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ChangeType {
    /// The value was replaced by null.
    Nulled,
}

impl ChangeType {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Nulled => "nulled",
        }
    }
}

/// Why Runnel changed a field. The set is closed, as [`ChangeType`] is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReasonType {
    /// The value's JSON type is not the type of its column.
    TypeMismatch,
}

impl ReasonType {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::TypeMismatch => "type_mismatch",
        }
    }
}

/// Every [`ChangeType`], in the order the page lists them.
pub const CHANGE_TYPES: [ChangeType; 1] = [ChangeType::Nulled];

/// Every [`ReasonType`], in the order the page lists them.
pub const REASON_TYPES: [ReasonType; 1] = [ReasonType::TypeMismatch];

/// One element of `field_changes`: a change Runnel made to a source field of one row.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FieldChange {
    /// The source field.
    pub field_name: String,
    pub change_type: ChangeType,
    pub reason_type: ReasonType,
}

impl FieldChange {
    /// The element as the meta object holds it.
    pub fn to_value(&self) -> Value {
        json!({
            "change_type": self.change_type.as_str(),
            "field_name": self.field_name,
            "reason_type": self.reason_type.as_str(),
        })
    }
}

/// The columns a stream gets when it turns a feature on, in the order the feature adds them.
/// A row of a stream with file landing carries these.
pub const FILE_LANDING_COLUMNS: [&str; 8] = crate::mapping::file_columns::FILE_COLUMNS;

/// The column of a stream that lists several files per record: a JSON array as text, instead of
/// the single-file columns above. The name is reserved so a schema column cannot take it.
pub const FILES_COLUMN: &str = crate::mapping::file_columns::FILE_LIST_COLUMN;

/// The column an earlier build wrote into the final tables of the SQL destinations. It is not
/// part of the contract and nothing writes it: a table that has it keeps it, relaxed to nullable,
/// and a reader must not depend on it. Staging may hold a position of its own under a name of its
/// own; a final table never does.
pub const RETIRED_ORDINAL_COLUMN: &str = "_runnel_row_ordinal";

/// The lossless JSON text of a record: the value of `_runnel_data_json` and the seed of a content
/// identity. Object keys are in UTF-16 code unit order and number tokens are kept as written.
pub fn canonical_json(record: &Value) -> Result<String, serde_json::Error> {
    crate::mapping::lossless_json(record)
}

/// The prefix of the row columns Runnel Enrich writes into the output table of a stage
/// (`_runnel_enrich_status`, `_runnel_enrich_enriched_at`, ...). They are columns of the table's own
/// schema, not columns the writer adds, so they are the one exception to the reserved prefix.
pub const ENRICH_COLUMN_PREFIX: &str = "_runnel_enrich_";

/// Whether `name` may not be a column of a stream's own schema: it takes the prefix of the
/// columns the writer adds. Every contract column has the prefix, so the prefix is the whole rule,
/// except for the row columns of Runnel Enrich ([`ENRICH_COLUMN_PREFIX`]), which a stage's output
/// table declares itself.
pub fn is_reserved_column(name: &str) -> bool {
    name.starts_with(COLUMN_PREFIX) && !name.starts_with(ENRICH_COLUMN_PREFIX)
}

/// Whether `name` is a column the writer adds, whether control, payload or conditional.
pub fn is_contract_column(name: &str) -> bool {
    name == PAYLOAD_COLUMN
        || CONTROL_COLUMNS.iter().any(|column| column.name == name)
        || FILE_LANDING_COLUMNS.contains(&name)
        || name == FILES_COLUMN
}

/// The contract as a JSON document. The golden file of each version holds exactly this document;
/// a change to the definition changes it and fails the test until a new version is cut.
pub fn definition() -> Value {
    let column = |c: &ContractColumn| json!({"name": c.name, "type": c.logical_type.as_str(), "nullable": c.nullable});
    json!({
        "version": CONTRACT_VERSION,
        "version_metadata_key": VERSION_METADATA_KEY,
        "column_prefix": COLUMN_PREFIX,
        "reserved_prefixes": [RESERVED_CDC_PREFIX],
        "payload_column": column(&PAYLOAD),
        "control_columns": CONTROL_COLUMNS.iter().map(column).collect::<Vec<_>>(),
        "meta_fields": META_FIELDS,
        "field_change_fields": FIELD_CHANGE_FIELDS,
        "change_types": CHANGE_TYPES.iter().map(|t| t.as_str()).collect::<Vec<_>>(),
        "reason_types": REASON_TYPES.iter().map(|t| t.as_str()).collect::<Vec<_>>(),
        "origin_types": [ORIGIN_RUN, ORIGIN_REPAIR],
        "file_landing_columns": FILE_LANDING_COLUMNS,
        "reserved_columns": [FILES_COLUMN],
        "retired_columns": [RETIRED_ORDINAL_COLUMN, RETIRED_PAYLOAD_COLUMN, RETIRED_META_COLUMN],
        "identity": {
            "policy": IDENTITY_POLICY_VERSION,
            "namespace": IDENTITY_NAMESPACE.to_string(),
            "run_scoped": "uuid-v5(pipeline, run, stream, ordinal)",
            "content_scoped": "uuid-v5(pipeline, stream, canonical record)",
        },
    })
}

/// The seed version of the row identity. A persisted contract: changing it changes the raw id of
/// every row written afterwards.
pub const IDENTITY_POLICY_VERSION: &str = "runnel:record:v1";

/// The UUID v5 namespace of the row identity.
pub const IDENTITY_NAMESPACE: Uuid = Uuid::NAMESPACE_OID;

fn identity_policy() -> crate::mapping::record_metadata::RecordIdentityPolicy {
    crate::mapping::record_metadata::RecordIdentityPolicy {
        namespace: IDENTITY_NAMESPACE,
        version: IDENTITY_POLICY_VERSION,
    }
}

/// The record context of a destination that holds no reservation on a commit pointer: it
/// buffers the rows of a run in memory and writes them at the end, with no durable state of the
/// stream to take a generation or a load instant from, or with a control table that keeps
/// publication markers and no generation counter of its own. The destination fixes the load once, before the source is read, and every row of
/// the run takes its context from it. See "Records of a run that holds no reservation" in
/// `docs/reference/output-contract.md`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RunLoad {
    pipeline_id: String,
    run_id: String,
    attempt_id: String,
    extracted_at: DateTime<Utc>,
    loaded_at: DateTime<Utc>,
}

impl RunLoad {
    /// Fix the load of a run. `extracted_at` is the instant the run started and `loaded_at` the
    /// instant the destination began its load, read from the run's clock after the destination is
    /// configured and before the first record is encoded. A `loaded_at` earlier than
    /// `extracted_at` (a clock that stepped back) is raised to it, so a row is never loaded before
    /// it was extracted.
    pub fn new(
        pipeline_id: &str,
        run_id: &str,
        attempt_id: &str,
        extracted_at: DateTime<Utc>,
        loaded_at: DateTime<Utc>,
    ) -> Self {
        Self {
            pipeline_id: pipeline_id.to_owned(),
            run_id: run_id.to_owned(),
            attempt_id: attempt_id.to_owned(),
            extracted_at,
            loaded_at: loaded_at.max(extracted_at),
        }
    }

    /// The generation of a destination with no state of the stream. The high bits are the start
    /// instant of the run in Unix milliseconds. The low 20 bits are taken from a SHA-256 of the
    /// pipeline and run identifiers, so two different runs that start within one millisecond
    /// differ unless their 20-bit digests also match (about one in a million), and a retry of one
    /// run keeps the same low bits. The value is positive and fits a signed 64-bit integer.
    ///
    /// These destinations keep no durable counter, so the instant still comes from the run's
    /// wall clock. A clock that steps back between runs gives the later run a lower generation, and
    /// a retry of a run that reads the clock again gets a new instant. A reader must not take the
    /// generation as a strict order of runs; the record id is what drops repeats.
    pub fn start_generation(&self) -> i64 {
        const SUFFIX_BITS: u32 = 20;
        let digest = crate::digest::sha256_hex(format!("{}\0{}", self.pipeline_id, self.run_id));
        // The first five hex digits of the digest are 20 bits.
        let suffix = i64::from_str_radix(&digest[..5], 16).unwrap_or(0);
        let millis = self
            .extracted_at
            .timestamp_millis()
            .clamp(1, i64::MAX >> SUFFIX_BITS);
        (millis << SUFFIX_BITS) | suffix
    }

    /// The instant the run started: the value of `_runnel_extracted_at`.
    pub fn extracted_at(&self) -> DateTime<Utc> {
        self.extracted_at
    }

    /// The instant the destination began its load: the value of `_runnel_loaded_at`.
    pub fn loaded_at(&self) -> DateTime<Utc> {
        self.loaded_at
    }

    /// The context of one stream with the generation the destination chose for it. The
    /// `record_offset` is the number of rows an earlier checkpoint of this run already
    /// published; these destinations publish a run in one unit, so it is zero, and the position
    /// of a row is the `record_index` the caller passes in [`RowInput`].
    pub fn context(&self, stream_key: &str, generation_id: i64) -> RecordContext {
        RecordContext {
            pipeline_id: self.pipeline_id.clone(),
            stream_key: stream_key.to_owned(),
            record_offset: 0,
            generation_id,
            extracted_at: self.extracted_at,
            loaded_at: self.loaded_at,
            run_id: self.run_id.clone(),
            attempt_id: self.attempt_id.clone(),
        }
    }

    /// The context of one stream under [`Self::start_generation`].
    pub fn start_context(&self, stream_key: &str) -> RecordContext {
        self.context(stream_key, self.start_generation())
    }
}

/// What a row's control values are derived from.
#[derive(Clone, Copy, Debug)]
pub struct RowInput<'a> {
    /// The durable context of the stream, allocated under the pipeline's fenced lease. Without
    /// one (a caller with no durable run), the identity has no run and `generation_id` is null.
    pub context: Option<&'a RecordContext>,
    /// The position of the stream and of the row in this run. `record_index` is absolute: it
    /// includes the rows an earlier attempt of the run already published.
    pub stream_index: usize,
    pub record_index: usize,
    /// The row's lossless JSON text (the value of `_runnel_data_json`).
    pub canonical: &'a str,
    /// Identify the row by its content, so the same row has the same id in every run.
    pub content_identity: bool,
    /// The extraction time when there is no context.
    pub extracted_at: DateTime<Utc>,
    /// The changes the destination made to this row, or none.
    pub changes: &'a [FieldChange],
}

/// The values of the control columns of one row.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ControlValues {
    /// The value of `_runnel_data_json`: the lossless JSON text of the whole record.
    pub payload: String,
    pub raw_id: Uuid,
    pub extracted_at: DateTime<Utc>,
    /// The load instant of the context (see [`LOADED_AT_COLUMN`]); the extraction time when there
    /// is no context.
    pub loaded_at: DateTime<Utc>,
    pub generation_id: Option<i64>,
    /// The JSON text of the `_runnel_metadata_json` object, keys in UTF-16 code unit order.
    pub meta: String,
}

impl ControlValues {
    /// Derive the values. This is the only derivation: the mapper of the object destinations and
    /// every database sink call it.
    ///
    /// `raw_id` is a UUID v5. Run-scoped, its seed is the pipeline, the run, the stream and the
    /// row's absolute position, so a retried attempt of the same run that reads the same rows
    /// writes the same ids; the attempt, the generation and the clocks are not part of it.
    /// Content-scoped, its seed is the pipeline, the stream and the row's content.
    ///
    /// `extracted_at` and `generation_id` are the durable values of the context, which a retry
    /// keeps. `meta` is `{"field_changes": [...], "origin_type": "run", "run_id": "..."}`.
    pub fn derive(input: &RowInput<'_>) -> Result<Self, MappingError> {
        let invalid = |path: &str| {
            MappingError::new(
                "RNL-MAPPING-METADATA-INVALID",
                input.stream_index,
                input.record_index,
                path,
            )
        };
        if let Some(context) = input.context {
            crate::mapping::record_metadata::validate_context(context)
                .map_err(|_| invalid("/metadata"))?;
        }
        let raw_id = match input.context {
            Some(context) if input.content_identity => identity_policy().content_id(
                &context.pipeline_id,
                &context.stream_key,
                input.canonical,
            ),
            Some(context) => identity_policy().record_id(
                Some(&context.pipeline_id),
                &context.run_id,
                &context.stream_key,
                input.record_index,
            ),
            None => {
                let seed = format!(
                    "{}:{}:{}:{}",
                    input.stream_index,
                    input.record_index,
                    input.extracted_at.timestamp_millis(),
                    input.canonical
                );
                Uuid::new_v5(&IDENTITY_NAMESPACE, seed.as_bytes())
            }
        };
        let meta = json!({
            "field_changes": input.changes.iter().map(FieldChange::to_value).collect::<Vec<_>>(),
            "origin_type": ORIGIN_RUN,
            "run_id": input.context.map(|context| context.run_id.as_str()),
        });
        let meta = crate::mapping::lossless_json(&meta).map_err(|_| invalid("/metadata"))?;
        Ok(Self {
            payload: input.canonical.to_owned(),
            raw_id,
            extracted_at: input.context.map_or(input.extracted_at, |c| c.extracted_at),
            loaded_at: input.context.map_or(input.extracted_at, |c| c.loaded_at),
            generation_id: input.context.map(|context| context.generation_id),
            meta,
        })
    }

    /// The extraction time as the object destinations write it into a record.
    pub fn extracted_at_text(&self) -> String {
        self.extracted_at.to_rfc3339()
    }

    /// The commit unit's start as the object destinations write it into a record.
    pub fn loaded_at_text(&self) -> String {
        self.loaded_at.to_rfc3339()
    }

    /// The value of every control column, in the order of [`CONTROL_COLUMNS`]. A destination
    /// stores each cell by its logical type and never by its name, so a column added to the
    /// contract reaches every destination without a change to it.
    pub fn cells(&self) -> Vec<(ContractColumn, Cell)> {
        CONTROL_COLUMNS
            .iter()
            .map(|column| {
                let cell = match column.name {
                    RAW_ID_COLUMN => Cell::Text(self.raw_id.to_string()),
                    EXTRACTED_AT_COLUMN => Cell::Timestamp(self.extracted_at),
                    LOADED_AT_COLUMN => Cell::Timestamp(self.loaded_at),
                    GENERATION_ID_COLUMN => Cell::Integer(self.generation_id),
                    META_COLUMN => Cell::Json(self.meta.clone()),
                    other => unreachable!("control column {other} has no value"),
                };
                (*column, cell)
            })
            .collect()
    }
}

/// A control column's value, typed by [`LogicalType`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Cell {
    Text(String),
    Timestamp(DateTime<Utc>),
    /// Null when the row has no generation (a caller with no durable run).
    Integer(Option<i64>),
    /// The JSON text of an object.
    Json(String),
}

/// What every destination's conformance test checks, and the shared input it checks it with.
///
/// A destination runs [`records`] under [`schema`] through its own write path, reads the rows back
/// from its own storage, turns each into a [`NormalizedRow`] (its native types read as JSON
/// values and an instant in microseconds) and hands them to [`verify`]. The same function judges
/// every destination, so a destination cannot pass with columns, values or identities that
/// another one would fail.
pub mod conformance {
    use super::{
        CHANGE_TYPES, CONTROL_COLUMNS, ControlValues, EXTRACTED_AT_COLUMN, FIELD_CHANGE_FIELDS,
        GENERATION_ID_COLUMN, LOADED_AT_COLUMN, META_COLUMN, META_FIELDS, ORIGIN_REPAIR,
        ORIGIN_RUN, PAYLOAD_COLUMN, RAW_ID_COLUMN, REASON_TYPES, RowInput, canonical_json,
        is_contract_column,
    };
    use crate::mapping::RecordContext;
    use chrono::TimeZone;
    use serde_json::{Value, json};
    use std::collections::BTreeMap;

    /// The same records for every destination: the first has an undeclared field.
    pub fn records() -> Vec<Value> {
        vec![
            json!({"id": 1, "name": "first", "extra": {"nested": [1, 2]}}),
            json!({"id": 2, "name": "second"}),
            json!({"id": 3, "name": "third", "extra": "text"}),
        ]
    }

    /// The schema of the conformance stream: `id` and `name` are declared, `extra` is not.
    pub fn schema() -> Value {
        json!({
            "type": "object",
            "required": ["id"],
            "properties": {"id": {"type": "integer"}, "name": {"type": "string"}}
        })
    }

    /// A durable context for a test that has no run: fixed values, the first generation.
    pub fn context() -> RecordContext {
        RecordContext {
            pipeline_id: "conformance-pipeline".to_owned(),
            stream_key: "[null,\"conformance\"]".to_owned(),
            record_offset: 0,
            generation_id: 7,
            extracted_at: chrono::Utc
                .with_ymd_and_hms(2026, 11, 18, 10, 30, 0)
                .unwrap(),
            loaded_at: chrono::Utc
                .with_ymd_and_hms(2026, 11, 18, 10, 30, 0)
                .unwrap(),
            run_id: "conformance-run".to_owned(),
            attempt_id: "conformance-attempt-1".to_owned(),
        }
    }

    /// The control values of row `index` under [`context`].
    pub fn expected(index: usize, canonical: &str) -> ControlValues {
        let context = context();
        ControlValues::derive(&RowInput {
            context: Some(&context),
            stream_index: 0,
            record_index: index,
            canonical,
            content_identity: false,
            extracted_at: context.extracted_at,
            changes: &[],
        })
        .expect("the conformance context is valid")
    }

    /// What identifies the run that wrote the rows.
    #[derive(Clone, Debug)]
    pub struct RunFacts {
        pub pipeline_id: String,
        pub run_id: String,
        pub stream_key: String,
        /// The records in the order the source delivered them.
        pub records: Vec<Value>,
        /// Rows an earlier attempt of the same run already published.
        pub record_offset: u64,
        /// The instants the run lies between, in microseconds since the epoch, for the clocks.
        pub not_before_micros: i64,
        pub not_after_micros: i64,
    }

    /// One row read back from a destination, in no destination's native types.
    #[derive(Clone, Debug)]
    pub struct NormalizedRow {
        /// Every column of the row by name. JSON values: a number as a number, text as a
        /// string, a JSON column as the parsed value, null as null. Timestamps are integers in
        /// microseconds since the epoch.
        pub columns: BTreeMap<String, Value>,
    }

    /// Judge the rows a destination wrote for a run. `Err` names the first violation.
    pub fn verify(facts: &RunFacts, rows: &[NormalizedRow]) -> Result<(), String> {
        if rows.len() != facts.records.len() {
            return Err(format!(
                "{} rows for {} records",
                rows.len(),
                facts.records.len()
            ));
        }
        let first = rows.first().ok_or("no rows")?;
        for column in CONTROL_COLUMNS {
            for row in rows {
                if !row.columns.contains_key(column.name) {
                    return Err(format!("column {} is missing", column.name));
                }
            }
        }
        for row in rows {
            if !row.columns.contains_key(PAYLOAD_COLUMN) {
                return Err(format!("column {PAYLOAD_COLUMN} is missing"));
            }
            for name in row.columns.keys() {
                let declared = name == "id" || name == "name";
                if !declared && !is_contract_column(name) {
                    return Err(format!("unexpected column {name}"));
                }
            }
        }
        // One extraction instant and one generation per run and stream.
        let extracted = first.columns[EXTRACTED_AT_COLUMN]
            .as_i64()
            .ok_or("extracted_at is not a timestamp")?;
        let generation = first.columns[GENERATION_ID_COLUMN]
            .as_i64()
            .filter(|generation| *generation > 0)
            .ok_or("generation_id is not a positive integer")?;
        if extracted < facts.not_before_micros || extracted > facts.not_after_micros {
            return Err(format!("extracted_at {extracted} lies outside the run"));
        }
        // One commit unit: every row of it carries the same instant, never before extraction and
        // never after the run ended.
        let loaded = first.columns[LOADED_AT_COLUMN]
            .as_i64()
            .ok_or("loaded_at is not a timestamp")?;
        if loaded < extracted {
            return Err(format!("loaded_at {loaded} is earlier than extracted_at"));
        }
        if loaded > facts.not_after_micros {
            return Err(format!("loaded_at {loaded} lies after the run"));
        }
        let context = RecordContext {
            pipeline_id: facts.pipeline_id.clone(),
            stream_key: facts.stream_key.clone(),
            record_offset: facts.record_offset,
            generation_id: generation,
            extracted_at: chrono::DateTime::from_timestamp_micros(extracted)
                .ok_or("extracted_at out of range")?,
            loaded_at: chrono::DateTime::from_timestamp_micros(loaded)
                .ok_or("loaded_at out of range")?,
            run_id: facts.run_id.clone(),
            attempt_id: "conformance".to_owned(),
        };
        let offset = usize::try_from(facts.record_offset).map_err(|_| "offset")?;
        let mut seen = std::collections::BTreeSet::new();
        for (index, record) in facts.records.iter().enumerate() {
            let canonical = canonical_json(record).map_err(|error| error.to_string())?;
            let expected = ControlValues::derive(&RowInput {
                context: Some(&context),
                stream_index: 0,
                record_index: index + offset,
                canonical: &canonical,
                content_identity: false,
                extracted_at: context.extracted_at,
                changes: &[],
            })
            .map_err(|error| error.code().to_owned())?;
            let raw_id = expected.raw_id.to_string();
            let row = rows
                .iter()
                .find(|row| row.columns[RAW_ID_COLUMN] == json!(raw_id))
                .ok_or_else(|| format!("no row has the raw id of record {index}"))?;
            if !seen.insert(raw_id) {
                return Err("two records share a raw id".to_owned());
            }
            if row.columns[EXTRACTED_AT_COLUMN] != json!(extracted)
                || row.columns[LOADED_AT_COLUMN] != json!(loaded)
                || row.columns[GENERATION_ID_COLUMN] != json!(generation)
            {
                return Err(format!("record {index} has another instant or generation"));
            }
            let payload = &row.columns[PAYLOAD_COLUMN];
            if payload != record {
                return Err(format!("record {index} payload differs: {payload}"));
            }
            let expected_meta: Value =
                serde_json::from_str(&expected.meta).map_err(|error| error.to_string())?;
            if row.columns[META_COLUMN] != expected_meta {
                return Err(format!(
                    "record {index} meta differs: {}",
                    row.columns[META_COLUMN]
                ));
            }
            check_meta_shape(&row.columns[META_COLUMN])
                .map_err(|error| format!("record {index} meta: {error}"))?;
            for field in ["id", "name"] {
                if row.columns.get(field) != record.get(field).or(Some(&Value::Null)) {
                    return Err(format!("record {index} column {field} differs"));
                }
            }
        }
        Ok(())
    }

    /// The exact shape of the meta object: its key set, the closed sets of its values, and the key
    /// set of every element of `field_changes`.
    pub fn check_meta_shape(meta: &Value) -> Result<(), String> {
        let object = meta.as_object().ok_or("not an object")?;
        let mut keys: Vec<&str> = object.keys().map(String::as_str).collect();
        keys.sort_unstable();
        if keys != META_FIELDS {
            return Err(format!("keys are {keys:?}"));
        }
        if ![ORIGIN_RUN, ORIGIN_REPAIR].contains(&object["origin_type"].as_str().unwrap_or("")) {
            return Err("origin_type is outside its set".to_owned());
        }
        if !(object["run_id"].is_string() || object["run_id"].is_null()) {
            return Err("run_id is neither text nor null".to_owned());
        }
        let changes = object["field_changes"]
            .as_array()
            .ok_or("field_changes is not an array")?;
        for change in changes {
            let element = change.as_object().ok_or("a change is not an object")?;
            let mut keys: Vec<&str> = element.keys().map(String::as_str).collect();
            keys.sort_unstable();
            if keys != FIELD_CHANGE_FIELDS {
                return Err(format!("a change has keys {keys:?}"));
            }
            let within = |key: &str, set: Vec<&str>| {
                element[key]
                    .as_str()
                    .is_some_and(|value| set.contains(&value))
            };
            if !within(
                "change_type",
                CHANGE_TYPES.iter().map(|t| t.as_str()).collect(),
            ) || !within(
                "reason_type",
                REASON_TYPES.iter().map(|t| t.as_str()).collect(),
            ) || !element["field_name"].is_string()
            {
                return Err("a change is outside the closed sets".to_owned());
            }
        }
        Ok(())
    }

    /// The columns of a row as a map, for a destination that reads them by name.
    pub fn normalized(columns: impl IntoIterator<Item = (String, Value)>) -> NormalizedRow {
        NormalizedRow {
            columns: columns.into_iter().collect(),
        }
    }
}

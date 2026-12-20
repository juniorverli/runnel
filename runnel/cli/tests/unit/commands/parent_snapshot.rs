//! Read-only capture of parent partitions from one pinned committed object view.
//!
//! This is deliberately not a baseline runner or a provider snapshot. The caller must
//! separately prove that the view represents the intended complete parent extraction,
//! that its declaration and scope match the effective parent after resolving references,
//! filters, cursor and parameters, that source transformations did not alter projected
//! values, and that the parent has no parent-slice context. A mixed append view does not
//! meet that precondition; a matching stream name alone does not establish equivalence.
//! The caller must also bind the projection to the actual child router and its field name;
//! this capture does not contain a child configuration or prove that it is admissible.
//! No requests, control writes, SQL, or logging are performed here. Captured values and
//! object paths may be sensitive and must be handled as data, never as diagnostics.

use runnel_core::{
    commit::{self, CommitControlPort, CommitError, ObjectRef},
    execution::{DestinationFormat, retained_value_bytes},
    mapping::{Mapper, OutputIdentity},
};
use serde::Serialize;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    io,
    time::{Duration, Instant},
};

/// These are estimated retained-memory limits, not an RSS guarantee. Control-store reads and
/// view-segment decoding have their own existing bounds; the port cannot stream control reads.
pub(crate) struct SnapshotLimits {
    pub max_objects: usize,
    pub max_rows: usize,
    pub max_input_bytes: u64,
    pub max_object_bytes: usize,
    pub memory_bytes: usize,
    pub timeout: Duration,
}

/// `extra_fields` uses the router's parent-record paths; the captured name is the
/// dot-joined path, as in `stream_slice.extra_fields`. Missing payload fields stay absent.
/// Declared optional columns cannot preserve missing versus null and are rejected as extras.
pub(crate) struct SnapshotRequest<'a> {
    pub pipeline_id: &'a str,
    pub stream: &'a str,
    pub pointer_generation: u64,
    pub pointer_sha256: &'a str,
    pub output_identity: &'a OutputIdentity,
    pub format: DestinationFormat,
    pub parent_key: &'a str,
    pub extra_fields: &'a [Vec<String>],
    pub limits: SnapshotLimits,
}

/// Safe diagnostic categories only. They intentionally contain no source values or paths.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum SnapshotError {
    InvalidRequest,
    PointerUnavailable,
    PointerChanged,
    InvalidPointer,
    StreamUnavailable,
    SchemaUnavailable,
    UnsupportedSchema,
    InvalidObject,
    InvalidRecord,
    InvalidParentKey,
    DuplicateParentKey,
    LimitExceeded,
    DeadlineExceeded,
}

/// This data is intentionally not `Debug`: IDs and selected extras may be confidential.
#[derive(Serialize)]
pub(crate) struct ParentPartition {
    pub key: Value,
    pub extra_fields: BTreeMap<String, Value>,
}

/// The entire result is returned only after all refs, rows, duplicate keys and the final
/// pointer check succeed. An empty list means an empty committed view, not provider coverage.
#[derive(Serialize)]
pub(crate) struct ParentSnapshot {
    pub encoding_version: &'static str,
    pub pipeline_id: String,
    pub stream: String,
    pub pointer_generation: u64,
    pub pointer_sha256: String,
    pub output_identity: OutputIdentity,
    pub format: &'static str,
    pub parent_key: String,
    pub extra_fields: Vec<Vec<String>>,
    pub objects: Vec<ObjectRef>,
    pub input_bytes: u64,
    pub partitions: Vec<ParentPartition>,
}

pub(crate) struct CapturedSnapshot {
    pub snapshot: ParentSnapshot,
    /// SHA-256 of the UTF-8 serde_json encoding of `snapshot`, with this version's
    /// field order and ordered map keys. It is not an authorization token.
    pub sha256: String,
}

struct IndexedParent {
    identity: Vec<u8>,
    partition: ParentPartition,
}

fn remaining(started: Instant, timeout: Duration) -> Result<Duration, SnapshotError> {
    timeout
        .checked_sub(started.elapsed())
        .filter(|left| !left.is_zero())
        .ok_or(SnapshotError::DeadlineExceeded)
}

fn valid_request(request: &SnapshotRequest<'_>) -> bool {
    let limits = &request.limits;
    let mut names = std::collections::BTreeSet::new();
    commit::valid_segment(request.pipeline_id)
        && !request.stream.is_empty()
        && request.stream.len() <= 512
        && !request.stream.chars().any(char::is_control)
        && request.pointer_generation > 0
        && request.pointer_sha256.len() == 64
        && request
            .pointer_sha256
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        && !request.parent_key.is_empty()
        && request.parent_key.len() <= 512
        && !request.parent_key.chars().any(char::is_control)
        && request.extra_fields.len() <= 128
        && request.extra_fields.iter().all(|path| {
            !path.is_empty()
                && path.len() <= 32
                && path.iter().all(|part| {
                    !part.is_empty() && part.len() <= 512 && !part.chars().any(char::is_control)
                })
                && path.join(".") != "parent_slice"
                && names.insert(path.join("."))
        })
        && (1..=100_000).contains(&limits.max_objects)
        && (1..=1_000_000).contains(&limits.max_rows)
        && (1..=1_099_511_627_776).contains(&limits.max_input_bytes)
        && (1..=67_108_864).contains(&limits.max_object_bytes)
        && (16_777_216..=1_073_741_824).contains(&limits.memory_bytes)
        && limits.max_object_bytes <= limits.memory_bytes / 4
        && !limits.timeout.is_zero()
        && limits.timeout <= Duration::from_secs(86_400)
}

/// Verify the full mapper document even for a view containing zero objects. The same
/// mapper and physical-layout checks also run inside `decode_committed_records`.
fn verified_base<'a>(
    document: &'a Value,
    identity: &OutputIdentity,
    format: DestinationFormat,
) -> Result<&'a Value, SnapshotError> {
    use runnel_core::date_partitioning::DatePartitionPolicy;
    if runnel_core::mapping::schema_document_identity(document).as_deref()
        != Some(identity.schema.as_str())
    {
        return Err(SnapshotError::UnsupportedSchema);
    }
    let policy_document = if let Some(mode) = document.get("stream_write_mode") {
        let mode = mode
            .get("mode")
            .and_then(Value::as_str)
            .filter(|mode| commit::WriteMode::parse(mode).is_some())
            .ok_or(SnapshotError::UnsupportedSchema)?;
        let inner = document
            .get("base_output")
            .filter(|v| v.is_object())
            .ok_or(SnapshotError::UnsupportedSchema)?;
        if inner.get("stream_write_mode").is_some()
            || *document
                != serde_json::json!({
                    "mapping_policy": inner["mapping_policy"], "base_output": inner,
                    "stream_write_mode": {"policy":"runnel-stream-write-mode-v1", "mode":mode}
                })
        {
            return Err(SnapshotError::UnsupportedSchema);
        }
        inner
    } else {
        document
    };
    let partitioned = policy_document.get("date_partitioning").is_some();
    let base = if partitioned {
        policy_document
            .get("base_output")
            .ok_or(SnapshotError::UnsupportedSchema)?
    } else {
        policy_document
    };
    let format_name = match format {
        DestinationFormat::Avro => "avro",
        DestinationFormat::Parquet => "parquet",
        DestinationFormat::Csv => "csv",
        DestinationFormat::Orc => "orc",
        DestinationFormat::Jsonl => "jsonl",
    };
    let mapper = Mapper::compile_with_metadata(&base["schema"], format_name)
        .map_err(|_| SnapshotError::UnsupportedSchema)?;
    if mapper.identity_document() != base || mapper.identity().format != identity.format {
        return Err(SnapshotError::UnsupportedSchema);
    }
    if partitioned {
        let policy = &policy_document["date_partitioning"];
        let path = policy
            .get("source_path")
            .and_then(Value::as_array)
            .ok_or(SnapshotError::UnsupportedSchema)?;
        let source_type = policy
            .get("source_kind")
            .and_then(Value::as_str)
            .ok_or(SnapshotError::UnsupportedSchema)?;
        let fallback = match policy.get("null_invalid").and_then(Value::as_str) {
            Some("reject") => false,
            Some("durable_record_context_extracted_at_utc_day") => true,
            _ => return Err(SnapshotError::UnsupportedSchema),
        };
        let config = serde_json::json!({"source_path":path, "source_type":source_type, "fallback_invalid":fallback});
        let policy = DatePartitionPolicy::from_configuration(&config)
            .map_err(|_| SnapshotError::UnsupportedSchema)?;
        if policy.identity_document(&mapper) != *policy_document {
            return Err(SnapshotError::UnsupportedSchema);
        }
    } else if policy_document != base {
        return Err(SnapshotError::UnsupportedSchema);
    }
    Ok(base)
}

/// Only typed scalars which cannot be changed by the output mapper are admitted.
fn lossless_scalar_column(property: &Value) -> bool {
    let ty = &property["type"];
    let scalar = match ty {
        Value::String(s) => Some(s.as_str()),
        Value::Array(types) if types.len() == 2 && types.iter().any(|v| v == "null") => types
            .iter()
            .filter_map(Value::as_str)
            .find(|s| *s != "null"),
        _ => None,
    };
    matches!(scalar, Some("integer" | "string" | "boolean"))
        && !matches!(
            property.get("format").and_then(Value::as_str),
            Some("date" | "time" | "date-time")
        )
}

fn validate_projection(base: &Value, request: &SnapshotRequest<'_>) -> Result<(), SnapshotError> {
    let schema = &base["schema"];
    let properties = schema.get("properties").and_then(Value::as_object);
    if let Some(column) = properties.and_then(|p| p.get(request.parent_key))
        && !lossless_scalar_column(column)
    {
        return Err(SnapshotError::UnsupportedSchema);
    }
    for path in request.extra_fields {
        if let Some(column) = properties.and_then(|p| p.get(&path[0])) {
            let required = schema
                .get("required")
                .and_then(Value::as_array)
                .is_some_and(|items| {
                    items
                        .iter()
                        .any(|item| item.as_str() == Some(path[0].as_str()))
                });
            if path.len() != 1 || !required || !lossless_scalar_column(column) {
                return Err(SnapshotError::UnsupportedSchema);
            }
        }
    }
    Ok(())
}

/// The current router's canonical numeric encoding can coalesce adjacent integers outside
/// the exactly representable IEEE-754 integer range. Reject them and all floating numbers.
fn key_identity(key: &Value) -> Result<Vec<u8>, SnapshotError> {
    const MAX_EXACT_INTEGER: i64 = 9_007_199_254_740_991;
    match key {
        Value::Bool(_) | Value::String(_) => {}
        Value::Number(n) => {
            let integer = n
                .as_i64()
                .filter(|n| (-MAX_EXACT_INTEGER..=MAX_EXACT_INTEGER).contains(n))
                .ok_or(SnapshotError::InvalidParentKey)?;
            if n.to_string() != integer.to_string() {
                return Err(SnapshotError::InvalidParentKey);
            }
        }
        _ => return Err(SnapshotError::InvalidParentKey),
    }
    serde_json::to_vec(key).map_err(|_| SnapshotError::InvalidParentKey)
}

fn value_at<'a>(root: &'a Value, path: &[String]) -> Option<&'a Value> {
    path.iter()
        .try_fold(root, |value, part| value.as_object()?.get(part))
}

fn add_parent(
    row: &Value,
    base: &Value,
    request: &SnapshotRequest<'_>,
    entries: &mut Vec<IndexedParent>,
    retained: &mut usize,
) -> Result<(), SnapshotError> {
    let quarter = request.limits.memory_bytes / 4;
    let payload = row
        .get("_runnel_record_json")
        .and_then(Value::as_str)
        .ok_or(SnapshotError::InvalidRecord)?;
    // Parsing expands tiny JSON tokens into nodes and maps. Reject before parsing if its
    // conservative reservation exceeds the payload quarter, then charge retained values too.
    if payload.len().checked_mul(128).is_none_or(|n| n > quarter) {
        return Err(SnapshotError::LimitExceeded);
    }
    let payload = runnel_core::parse_strict_json(payload.as_bytes())
        .map_err(|_| SnapshotError::InvalidRecord)?;
    if !payload.is_object() || retained_value_bytes(&payload) > quarter {
        return Err(SnapshotError::InvalidRecord);
    }
    let properties = base["schema"].get("properties").and_then(Value::as_object);
    let declared = |name: &str| properties.is_some_and(|p| p.contains_key(name));
    let key = if declared(request.parent_key) {
        row.get(request.parent_key)
    } else {
        payload.get(request.parent_key)
    }
    .ok_or(SnapshotError::InvalidParentKey)?;
    let mut extras = Vec::with_capacity(request.extra_fields.len());
    let mut cost = retained_value_bytes(key).saturating_add(512);
    for path in request.extra_fields {
        let value = if declared(&path[0]) {
            row.get(&path[0])
        } else {
            value_at(&payload, path)
        };
        if let Some(value) = value {
            let name = path.join(".");
            cost = cost
                .checked_add(retained_value_bytes(value))
                .and_then(|n| n.checked_add(name.len() + 128))
                .ok_or(SnapshotError::LimitExceeded)?;
            extras.push((name, value));
        } else if declared(&path[0]) {
            return Err(SnapshotError::InvalidRecord);
        }
    }
    // Reserve for both the key and its encoded sort identity before cloning either.
    cost = cost
        .checked_add(retained_value_bytes(key).saturating_mul(2))
        .ok_or(SnapshotError::LimitExceeded)?;
    let new_retained = retained
        .checked_add(cost)
        .filter(|n| *n <= quarter)
        .ok_or(SnapshotError::LimitExceeded)?;
    let identity = key_identity(key)?;
    let partition = ParentPartition {
        key: key.clone(),
        extra_fields: extras
            .into_iter()
            .map(|(name, value)| (name, value.clone()))
            .collect(),
    };
    entries.push(IndexedParent {
        identity,
        partition,
    });
    *retained = new_retained;
    Ok(())
}

struct DigestWriter<'a>(&'a mut Sha256);
impl io::Write for DigestWriter<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0.update(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Capture one committed, generation-pinned view. Any failure discards all partial work.
pub(crate) fn capture<S: CommitControlPort>(
    store: &mut S,
    request: &SnapshotRequest<'_>,
) -> Result<CapturedSnapshot, SnapshotError> {
    if !valid_request(request) {
        return Err(SnapshotError::InvalidRequest);
    }
    let started = Instant::now();
    let timeout = request.limits.timeout;
    let path = commit::pointer_path(request.pipeline_id);
    let pointer = store
        .read(&path, remaining(started, timeout)?)
        .map_err(|_| SnapshotError::PointerUnavailable)?
        .ok_or(SnapshotError::PointerUnavailable)?;
    commit::check_pointer_object(&pointer).map_err(|_| SnapshotError::InvalidPointer)?;
    if pointer.generation != request.pointer_generation
        || hex::encode(Sha256::digest(&pointer.bytes)) != request.pointer_sha256
    {
        return Err(SnapshotError::PointerChanged);
    }
    if commit::decode_pointer(&pointer.bytes).is_err() {
        return Err(SnapshotError::InvalidPointer);
    }
    if let Some(namespace) = store.object_namespace() {
        commit::validate_object_namespace_pointer(&pointer.bytes, namespace)
            .map_err(|_| SnapshotError::InvalidPointer)?;
    }
    let mut entries = Vec::new();
    let mut objects = Vec::new();
    let mut input_bytes = 0_u64;
    let mut row_count = 0_usize;
    let mut retained = 0_usize;
    let mut schema = None;
    let mut failure = None;
    let result = commit::visit_stream_view_for_read(
        store,
        request.pipeline_id,
        request.stream,
        remaining(started, timeout)?,
        |store, identity, refs, history| {
            let mut scan = || -> Result<(), SnapshotError> {
                if identity != request.output_identity {
                    return Err(SnapshotError::UnsupportedSchema);
                }
                if schema.is_none() {
                    let document = commit::read_schema_document(
                        store,
                        request.pipeline_id,
                        &identity.schema,
                        history
                            .timeout(remaining(started, timeout)?)
                            .map_err(|_| SnapshotError::DeadlineExceeded)?,
                    )
                    .map_err(|_| SnapshotError::SchemaUnavailable)?
                    .ok_or(SnapshotError::SchemaUnavailable)?;
                    let base = verified_base(&document, identity, request.format)?;
                    validate_projection(base, request)?;
                    schema = Some(document);
                }
                let document = schema.as_ref().ok_or(SnapshotError::SchemaUnavailable)?;
                let base = verified_base(document, identity, request.format)?;
                for object in refs {
                    history
                        .check()
                        .map_err(|_| SnapshotError::DeadlineExceeded)?;
                    remaining(started, timeout)?;
                    if objects.len() >= request.limits.max_objects
                        || object.bytes > request.limits.max_object_bytes as u64
                    {
                        return Err(SnapshotError::LimitExceeded);
                    }
                    input_bytes = input_bytes
                        .checked_add(object.bytes)
                        .filter(|n| *n <= request.limits.max_input_bytes)
                        .ok_or(SnapshotError::LimitExceeded)?;
                    let object_rows = usize::try_from(object.records)
                        .map_err(|_| SnapshotError::LimitExceeded)?;
                    row_count = row_count
                        .checked_add(object_rows)
                        .filter(|n| *n <= request.limits.max_rows)
                        .ok_or(SnapshotError::LimitExceeded)?;
                    let ref_cost = object
                        .path
                        .len()
                        .saturating_add(object.sha256.len())
                        .saturating_add(256);
                    retained = retained
                        .checked_add(ref_cost)
                        .filter(|n| *n <= request.limits.memory_bytes / 4)
                        .ok_or(SnapshotError::LimitExceeded)?;
                    let bytes = store
                        .read_output(
                            object,
                            request.limits.max_object_bytes,
                            history
                                .timeout(remaining(started, timeout)?)
                                .map_err(|_| SnapshotError::DeadlineExceeded)?,
                        )
                        .map_err(|_| SnapshotError::InvalidObject)?;
                    if bytes.len() as u64 != object.bytes
                        || hex::encode(Sha256::digest(&bytes)) != object.sha256
                    {
                        return Err(SnapshotError::InvalidObject);
                    }
                    let rows = runnel_formats::decode_committed_records(
                        request.format,
                        &bytes,
                        document,
                        identity,
                        request.limits.max_object_bytes,
                        object_rows.max(1),
                        request.limits.memory_bytes / 4,
                    )
                    .map_err(|_| SnapshotError::InvalidObject)?;
                    if rows.len() != object_rows {
                        return Err(SnapshotError::InvalidObject);
                    }
                    for row in &rows {
                        remaining(started, timeout)?;
                        add_parent(row, base, request, &mut entries, &mut retained)?;
                    }
                    objects.push(object.clone());
                }
                Ok(())
            };
            if let Err(error) = scan() {
                failure = Some(error);
                return Err(CommitError::InvalidPreparedOutput);
            }
            Ok(())
        },
    );
    if let Some(error) = failure {
        return Err(error);
    }
    if !result.map_err(|_| SnapshotError::InvalidPointer)? {
        return Err(SnapshotError::StreamUnavailable);
    }
    if schema.is_none() {
        return Err(SnapshotError::SchemaUnavailable);
    }
    entries.sort_unstable_by(|a, b| a.identity.cmp(&b.identity));
    if entries
        .windows(2)
        .any(|pair| pair[0].identity == pair[1].identity)
    {
        return Err(SnapshotError::DuplicateParentKey);
    }
    remaining(started, timeout)?;
    let after = store
        .read(&path, remaining(started, timeout)?)
        .map_err(|_| SnapshotError::PointerUnavailable)?
        .ok_or(SnapshotError::PointerChanged)?;
    if after != pointer {
        return Err(SnapshotError::PointerChanged);
    }
    let snapshot = ParentSnapshot {
        encoding_version: "runnel-parent-snapshot-v1:json-scalar-byte-order",
        pipeline_id: request.pipeline_id.to_owned(),
        stream: request.stream.to_owned(),
        pointer_generation: pointer.generation,
        pointer_sha256: request.pointer_sha256.to_owned(),
        output_identity: request.output_identity.clone(),
        format: match request.format {
            DestinationFormat::Avro => "avro",
            DestinationFormat::Parquet => "parquet",
            DestinationFormat::Csv => "csv",
            DestinationFormat::Orc => "orc",
            DestinationFormat::Jsonl => "jsonl",
        },
        parent_key: request.parent_key.to_owned(),
        extra_fields: request.extra_fields.to_vec(),
        objects,
        input_bytes,
        partitions: entries.into_iter().map(|entry| entry.partition).collect(),
    };
    let mut hasher = Sha256::new();
    serde_json::to_writer(DigestWriter(&mut hasher), &snapshot)
        .map_err(|_| SnapshotError::InvalidRecord)?;
    remaining(started, timeout)?;
    Ok(CapturedSnapshot {
        snapshot,
        sha256: hex::encode(hasher.finalize()),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn request<'a>(identity: &'a OutputIdentity, extras: &'a [Vec<String>]) -> SnapshotRequest<'a> {
        SnapshotRequest {
            pipeline_id: "test_pipeline",
            stream: "[null,\"parents\"]",
            pointer_generation: 5,
            pointer_sha256: "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
            output_identity: identity,
            format: DestinationFormat::Parquet,
            parent_key: "id",
            extra_fields: extras,
            limits: SnapshotLimits {
                max_objects: 100,
                max_rows: 10_000,
                max_input_bytes: 100_000_000,
                max_object_bytes: 1_000_000,
                memory_bytes: 16_777_216,
                timeout: Duration::from_secs(5),
            },
        }
    }

    #[test]
    fn identities_preserve_types_and_refuse_unsafe_values() {
        assert_ne!(key_identity(&json!(1)), key_identity(&json!("1")));
        assert_ne!(key_identity(&json!(true)), key_identity(&json!("true")));
        assert!(key_identity(&json!(9_007_199_254_740_991_i64)).is_ok());
        for key in [
            json!(null),
            json!([1]),
            json!({"id": 1}),
            json!(1.0),
            json!(1.5),
            json!(9_007_199_254_740_992_i64),
            json!(-9_007_199_254_740_992_i64),
        ] {
            assert_eq!(key_identity(&key), Err(SnapshotError::InvalidParentKey));
        }
    }

    #[test]
    fn projection_preserves_payload_paths_and_absence() {
        let identity = OutputIdentity {
            schema: String::new(),
            format: String::new(),
        };
        let extras = vec![vec!["owner".into(), "id".into()], vec!["missing".into()]];
        let request = request(&identity, &extras);
        let base = json!({"schema": {"type":"object"}});
        let row = json!({"_runnel_record_json": "{\"id\":\"7\",\"owner\":{\"id\":12},\"ignored\":\"secret\"}"});
        let mut entries = Vec::new();
        let mut retained = 0;
        validate_projection(&base, &request).unwrap();
        add_parent(&row, &base, &request, &mut entries, &mut retained).unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].partition.key, json!("7"));
        assert_eq!(entries[0].partition.extra_fields.len(), 1);
        assert_eq!(entries[0].partition.extra_fields["owner.id"], json!(12));
        assert!(retained > 0);
    }

    #[test]
    fn projected_columns_require_unambiguous_lossless_storage() {
        let identity = OutputIdentity {
            schema: String::new(),
            format: String::new(),
        };
        let extras = vec![vec!["label".into()]];
        let request = request(&identity, &extras);
        let mut base = json!({"schema": {"type":"object", "properties": {
            "id":{"type":"integer"}, "label":{"type":["null","string"]}
        }}});
        assert_eq!(
            validate_projection(&base, &request),
            Err(SnapshotError::UnsupportedSchema)
        );
        base["schema"]["required"] = json!(["label"]);
        assert!(validate_projection(&base, &request).is_ok());
        base["schema"]["properties"]["id"] = json!({"type":"string","format":"date-time"});
        assert_eq!(
            validate_projection(&base, &request),
            Err(SnapshotError::UnsupportedSchema)
        );
    }

    #[test]
    fn mapper_identity_and_format_are_checked_even_without_objects() {
        let mapper = Mapper::compile_with_metadata(&json!({"type":"object"}), "parquet").unwrap();
        let identity = mapper.identity();
        assert!(
            verified_base(
                mapper.identity_document(),
                &identity,
                DestinationFormat::Parquet
            )
            .is_ok()
        );
        assert_eq!(
            verified_base(
                mapper.identity_document(),
                &identity,
                DestinationFormat::Avro
            ),
            Err(SnapshotError::UnsupportedSchema)
        );
        let mut changed = mapper.identity_document().clone();
        changed["record_layout"] = json!("direct");
        assert_eq!(
            verified_base(&changed, &identity, DestinationFormat::Parquet),
            Err(SnapshotError::UnsupportedSchema)
        );
    }

    #[test]
    fn request_rejects_ambiguous_extra_names_and_unbounded_limits() {
        let identity = OutputIdentity {
            schema: String::new(),
            format: String::new(),
        };
        let ambiguous = vec![vec!["a.b".into()], vec!["a".into(), "b".into()]];
        assert!(!valid_request(&request(&identity, &ambiguous)));
        let reserved = vec![vec!["parent_slice".into()]];
        assert!(!valid_request(&request(&identity, &reserved)));
        let no_extras = [];
        let mut request = request(&identity, &no_extras);
        assert!(valid_request(&request));
        request.limits.max_rows = usize::MAX;
        assert!(!valid_request(&request));
    }

    /// Serves one object at `read` and refuses every write.
    struct OneObject(commit::VersionedObject);

    impl CommitControlPort for OneObject {
        fn read(
            &mut self,
            _: &str,
            _: Duration,
        ) -> Result<Option<commit::VersionedObject>, CommitError> {
            Ok(Some(self.0.clone()))
        }

        fn create_immutable(
            &mut self,
            _: &str,
            _: Vec<u8>,
            _: Duration,
        ) -> Result<u64, CommitError> {
            Err(CommitError::StoreFailure)
        }

        fn compare_and_swap(
            &mut self,
            _: &str,
            _: Option<u64>,
            _: Vec<u8>,
            _: Duration,
        ) -> Result<commit::CasResult, CommitError> {
            Err(CommitError::StoreFailure)
        }
    }

    #[test]
    fn zero_generation_pointer_is_invalid() {
        let identity = OutputIdentity {
            schema: String::new(),
            format: String::new(),
        };
        let no_extras = [];
        let request = request(&identity, &no_extras);
        let mut store = OneObject(commit::VersionedObject {
            bytes: serde_json::to_vec(&commit::CommitPointer::empty()).unwrap(),
            generation: 0,
        });
        assert_eq!(
            capture(&mut store, &request).err(),
            Some(SnapshotError::InvalidPointer)
        );
    }

    /// Read-only validation against an explicitly supplied committed GCS view.
    #[cfg(feature = "gcs")]
    #[test]
    #[ignore = "requires explicit committed GCS pointer and credentials"]
    fn live_captures_pinned_parent_view_without_sql() {
        let file = std::env::var("RUNNEL_PARENT_POINTER_FILE").unwrap();
        let bucket = std::env::var("RUNNEL_PARENT_BUCKET").unwrap();
        let pipeline = std::env::var("RUNNEL_PARENT_PIPELINE").unwrap();
        let stream = std::env::var("RUNNEL_PARENT_STREAM").unwrap();
        let generation: u64 = std::env::var("RUNNEL_PARENT_GENERATION")
            .unwrap()
            .parse()
            .unwrap();
        let expected: usize = std::env::var("RUNNEL_PARENT_ROWS")
            .unwrap()
            .parse()
            .unwrap();
        let bytes = std::fs::read(file).unwrap();
        let digest = hex::encode(Sha256::digest(&bytes));
        let pointer: commit::CommitPointer = serde_json::from_slice(&bytes).unwrap();
        let identity = &pointer.streams.get(&stream).unwrap().identity;
        let request = SnapshotRequest {
            pipeline_id: &pipeline,
            stream: &stream,
            pointer_generation: generation,
            pointer_sha256: &digest,
            output_identity: identity,
            format: DestinationFormat::Parquet,
            parent_key: "id",
            extra_fields: &[],
            limits: SnapshotLimits {
                max_objects: 500,
                max_rows: 50_000,
                max_input_bytes: 32_000_000,
                max_object_bytes: 1_048_576,
                memory_bytes: 268_435_456,
                timeout: Duration::from_secs(900),
            },
        };
        let mut store = runnel_gcs::GcsObjectStore::new(
            bucket,
            runnel_gcs_client::GoogleStorageClient::default(),
        );
        let result = capture(&mut store, &request).unwrap();
        let mut digest = Sha256::new();
        serde_json::to_writer(DigestWriter(&mut digest), &result.snapshot).unwrap();
        assert_eq!(result.sha256, hex::encode(digest.finalize()));
        assert_eq!(result.snapshot.partitions.len(), expected);
        assert!(
            result
                .snapshot
                .partitions
                .iter()
                .all(|p| p.key.as_i64().is_some_and(|n| n > 0))
        );
        eprintln!(
            "verified_objects={} unique_positive_ids={} input_bytes={}",
            result.snapshot.objects.len(),
            result.snapshot.partitions.len(),
            result.snapshot.input_bytes
        );
    }
}

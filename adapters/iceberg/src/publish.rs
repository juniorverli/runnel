//! Publishes one Iceberg snapshot of a Runnel stream view through an Iceberg REST catalog.
//!
//! The snapshot lists every live data file of the view, so the table always equals the Runnel
//! pointer's view. The caller moves the pointer first; this module then makes the catalog's
//! `main` branch equal that view. The catalog commit is guarded by `assert-ref-snapshot-id`, so
//! a concurrent writer is refused rather than merged. An ambiguous commit (the reply was lost) is
//! resolved by reading the catalog back, never by repeating the commit blindly.
//!
//! An `overwrite` writes one manifest that lists every live file. An `append` writes one manifest
//! for the files the view gained since the table's current snapshot, and its manifest list keeps the
//! current snapshot's manifests by reference. The view's files are checked against the current
//! snapshot's view digest, so a view that was rewritten, or a base that cannot be read, falls back to
//! the full listing. Each snapshot records the origin pointer generation and the run ID in its summary.
//! The snapshot ID is the generation, so a `main` already at this generation is the same origin commit:
//! the publication reports `AlreadyPublished` and writes nothing. The run ID and the pipeline ID are
//! recorded for lineage.
//!
//! An append carries at most `MAX_CARRIED_MANIFESTS` manifests. The append that would carry more lists
//! every live file in one manifest instead (a regroup), so the manifest list stays far below the read
//! cap. `expire_snapshots` removes old snapshot references by a metadata commit that asserts `main`
//! and keeps every snapshot a ref names. It deletes no object.
use crate::catalog::{CatalogError, IcebergCatalog, LoadedTable, LocationScheme, TableObjectRead};
use runnel_core::digest::sha256_hex;
use runnel_core::execution::{ExecutionError, ObjectPort};
use runnel_formats::iceberg::{
    DataManifestEntry, IcebergDataFile, IcebergFieldIds, ManifestListEntry, PartitionSpec,
    SnapshotSpec, decode_data_manifest, decode_manifest_list, encode_diff_snapshot,
    encode_existing_manifest, encode_snapshot, iceberg_schema, iceberg_schema_with_ids,
};
use serde_json::{Value, json};
use std::collections::BTreeSet;
use std::time::Duration;

/// The snapshot summary property that holds the origin pointer generation. It equals the snapshot ID.
pub const ORIGIN_GENERATION_KEY: &str = "runnel.origin-generation";
/// The snapshot summary property that holds the ID of the run that committed the origin generation.
pub const RUN_ID_KEY: &str = "runnel.run-id";
/// The snapshot summary property that holds the pipeline whose commit pointer the snapshot shows. With
/// the run ID it locates the run's manifest, so a reader of the table can trace a snapshot to its run.
pub const PIPELINE_ID_KEY: &str = "runnel.pipeline-id";
/// The snapshot summary property that holds the number of data files in the view the snapshot lists.
pub const VIEW_FILES_KEY: &str = "runnel.view-files";
/// The snapshot summary property that holds the view digest of those files, in view order.
pub const VIEW_SHA256_KEY: &str = "runnel.view-sha256";
/// The largest manifest list an append reads back. A list over this size falls back to the full listing.
const MAX_MANIFEST_LIST_BYTES: usize = 1_048_576;
/// The largest data manifest read back when diffing an incremental merge snapshot.
const MAX_MANIFEST_BYTES: usize = 16 * 1024 * 1024;
/// The most manifests an append carries by reference. An append that would carry more regroups
/// instead: it lists every live file in one manifest, so the list returns to one entry. At about 250
/// bytes an entry, 256 entries stay far below `MAX_MANIFEST_LIST_BYTES`, and the list never reaches
/// the read cap in normal operation.
const MAX_CARRIED_MANIFESTS: usize = 256;

/// One snapshot to publish.
pub struct Publication<'a> {
    pub namespace: &'a str,
    pub table: &'a str,
    pub json_schema: &'a Value,
    /// The origin pointer generation: the snapshot ID and its sequence number. Positive, within i64.
    pub snapshot_id: u64,
    /// The run that committed the origin pointer generation. With `snapshot_id` it is the snapshot's
    /// idempotency key: a publication whose key the current snapshot holds publishes nothing.
    pub run_id: &'a str,
    /// The pipeline whose commit pointer holds the view. The summary records it for lineage; it is not
    /// part of the idempotency key. 1 to 256 printable ASCII characters without spaces.
    pub pipeline_id: &'a str,
    pub timestamp_ms: i64,
    /// `append` when the view only grew, `overwrite` when it was replaced. An append lists only the
    /// files that are new since the current snapshot, when the current snapshot's view is a prefix.
    pub operation: &'a str,
    /// Diff against the table's current `main` snapshot: publish `append` for additions only,
    /// `overwrite` rewriting only manifests with removed files as `EXISTING`, and nothing when unchanged.
    pub diff: bool,
    /// Every live data file of the view after this snapshot, in view order.
    pub files: &'a [IcebergDataFile],
    /// Tags this attempt's metadata objects. Letters, digits and hyphens, at most 64 bytes.
    pub attempt: &'a str,
    /// The identity partition column of the table, or `None` for an unpartitioned table. Every file
    /// names its partition day exactly when this is set.
    pub partition_column: Option<&'a str>,
    /// The destination's bucket. The table's location must lie in it: the publication writes its metadata
    /// objects there, and reads them back from there.
    pub bucket: &'a str,
    /// The object store the bucket belongs to. The table's location must use this store's scheme.
    pub scheme: LocationScheme,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PublishOutcome {
    Published {
        metadata_location: String,
        /// Why this snapshot lists every live file, when it could have carried the current snapshot's
        /// manifests. `None` for an append that carried them, and for a first or requested overwrite.
        relist: Option<RelistReason>,
    },
    /// The catalog already holds this snapshot. Nothing was committed by this call.
    AlreadyPublished,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PublishError {
    /// The table's schema differs from this publication's in a way the table cannot take: a removed,
    /// renamed, reordered or retyped column. Only appended columns evolve the schema.
    SchemaChange,
    Catalog(CatalogError),
    Storage(ExecutionError),
    /// The catalog holds a different snapshot than this attempt expected, or a newer one. The
    /// Runnel pointer has one fenced writer, so the publication is refused, never merged.
    Stale,
    /// The publication does not fit the destination's contract.
    Invalid,
    /// The catalog already holds this generation with another view. A generation fixes its view, so
    /// the publication is refused rather than accepted as a repeat.
    ViewMismatch,
    /// The table is not format version 2, the only version this publication writes.
    FormatVersion,
    /// The table's location lies in another bucket than the destination's. The publication writes and
    /// reads its metadata in the destination bucket, so it refuses the table before writing anything.
    LocationBucket,
}

impl PublishError {
    /// The registered diagnostic code of this refusal.
    pub fn code(&self) -> &'static str {
        match self {
            Self::SchemaChange => "RNL-ICEBERG-PUBLICATION-SCHEMA-CHANGE",
            Self::Catalog(_) => "RNL-ICEBERG-PUBLICATION-CATALOG",
            Self::Storage(_) => "RNL-ICEBERG-PUBLICATION-STORAGE",
            Self::Stale => "RNL-ICEBERG-PUBLICATION-STALE",
            Self::Invalid => "RNL-ICEBERG-PUBLICATION-INVALID",
            Self::ViewMismatch => "RNL-ICEBERG-PUBLICATION-VIEW-MISMATCH",
            Self::FormatVersion => "RNL-ICEBERG-PUBLICATION-FORMAT-VERSION",
            Self::LocationBucket => "RNL-ICEBERG-PUBLICATION-LOCATION-BUCKET",
        }
    }
}

/// Refuses a table whose location lies outside the destination's bucket. The metadata objects of a
/// publication go to the destination bucket, so a table elsewhere would never see them. Checked after
/// the table is loaded or created, before the run writes a data file or the publication writes a
/// metadata object.
///
/// # Errors
/// `LocationBucket` for another bucket, and `Catalog(InvalidResponse)` for a location that is not a URI of
/// the destination's scheme with a safe path.
pub fn check_table_bucket(
    table: &LoadedTable,
    scheme: LocationScheme,
    bucket: &str,
) -> Result<(), PublishError> {
    let location = table
        .metadata
        .get("location")
        .and_then(Value::as_str)
        .ok_or(PublishError::Catalog(CatalogError::InvalidResponse))?;
    let (table_bucket, _) = split_location(location, scheme)
        .ok_or(PublishError::Catalog(CatalogError::InvalidResponse))?;
    if table_bucket == bucket {
        Ok(())
    } else {
        Err(PublishError::LocationBucket)
    }
}

/// Make the table's `main` branch equal this publication's snapshot.
pub fn publish_snapshot<C: IcebergCatalog, S: ObjectPort + TableObjectRead>(
    catalog: &mut C,
    objects: &mut S,
    publication: &Publication<'_>,
    timeout: Duration,
) -> Result<PublishOutcome, PublishError> {
    let snapshot_id = i64::try_from(publication.snapshot_id)
        .ok()
        .filter(|id| *id > 0)
        .ok_or(PublishError::Invalid)?;
    let table_schema =
        iceberg_schema(publication.json_schema).map_err(|_| PublishError::Invalid)?;
    if !valid_attempt(publication.attempt)
        || !valid_run_id(publication.run_id)
        || !valid_run_id(publication.pipeline_id)
        || !matches!(publication.operation, "append" | "overwrite")
        || (publication.diff && publication.partition_column.is_some())
    {
        return Err(PublishError::Invalid);
    }
    // A file names its partition day exactly when the table is partitioned.
    if publication
        .files
        .iter()
        .any(|file| file.partition_day.is_some() != publication.partition_column.is_some())
    {
        return Err(PublishError::Invalid);
    }
    // Refuses a partition column the schema lacks before any catalog call.
    partition_in(publication.partition_column, &table_schema)?;
    let (namespace, table) = (publication.namespace, publication.table);
    let loaded = ensure_table(
        catalog,
        namespace,
        table,
        publication.json_schema,
        publication.partition_column,
        timeout,
    )?;
    check_table_bucket(&loaded, publication.scheme, publication.bucket)?;
    // Checked before anything is written: this publication writes format version 2 metadata only.
    if loaded
        .metadata
        .get("format-version")
        .and_then(Value::as_i64)
        != Some(2)
    {
        return Err(PublishError::FormatVersion);
    }
    // The catalog chooses the table location; manifests and the data it lists live under it.
    let table_location = loaded
        .metadata
        .get("location")
        .and_then(Value::as_str)
        .ok_or(PublishError::Catalog(CatalogError::InvalidResponse))?;
    let (bucket, prefix) = split_location(table_location, publication.scheme)
        .ok_or(PublishError::Catalog(CatalogError::InvalidResponse))?;
    let root = TableLocation {
        scheme: publication.scheme,
        bucket,
        prefix,
    };
    let current_schema_id = loaded
        .metadata
        .get("current-schema-id")
        .and_then(Value::as_i64)
        .unwrap_or(0);
    let mut field_ids = IcebergFieldIds::from_metadata(&loaded.metadata);
    let desired = iceberg_schema_with_ids(publication.json_schema, &mut field_ids)
        .map_err(|_| PublishError::Invalid)?;
    // The table keeps the spec it was created with. The spec's field ID is the table's own ID for
    // the column, so a table with another spec, or none, is refused before anything is written.
    let partition = partition_in(publication.partition_column, &desired)?;
    check_default_spec(&loaded.metadata, &partition)?;
    let (schema_id, schema_updates) =
        match plan_schema(&loaded.metadata, &desired, field_ids.last())? {
            SchemaPlan::Unchanged { current } => (current, Vec::new()),
            SchemaPlan::Evolved { id, updates } => (id, updates),
        };
    let current = current_main(&loaded.metadata)?;
    if current == Some(snapshot_id) {
        // The generation fixes its view. The same view is the same origin commit, and another view
        // under this generation is refused rather than accepted as a repeat.
        return if view_summary_matches(&loaded.metadata, snapshot_id, publication.files) {
            Ok(PublishOutcome::AlreadyPublished)
        } else {
            Err(PublishError::ViewMismatch)
        };
    }
    let last_sequence = loaded
        .metadata
        .get("last-sequence-number")
        .and_then(Value::as_i64)
        .unwrap_or(0);
    if current.is_some_and(|id| id > snapshot_id) || last_sequence >= snapshot_id {
        return Err(PublishError::Stale);
    }
    if publication.diff
        && schema_updates.is_empty()
        && current.is_some_and(|id| view_summary_matches(&loaded.metadata, id, publication.files))
    {
        return Ok(PublishOutcome::AlreadyPublished);
    }
    let table_uuid = loaded
        .metadata
        .get("table-uuid")
        .and_then(Value::as_str)
        .ok_or(PublishError::Catalog(CatalogError::InvalidResponse))?;
    let base = plan_base(
        publication,
        &loaded.metadata,
        current,
        snapshot_id,
        schema_id,
        table_location,
        &root,
        objects,
        timeout,
    );
    if publication.diff
        && base.relist.is_none()
        && base.added.is_empty()
        && base.deleted.is_none()
        && schema_updates.is_empty()
    {
        return Ok(PublishOutcome::AlreadyPublished);
    }
    let summary = vec![
        (ORIGIN_GENERATION_KEY.to_owned(), snapshot_id.to_string()),
        (RUN_ID_KEY.to_owned(), publication.run_id.to_owned()),
        (
            PIPELINE_ID_KEY.to_owned(),
            publication.pipeline_id.to_owned(),
        ),
        (
            VIEW_FILES_KEY.to_owned(),
            publication.files.len().to_string(),
        ),
        (VIEW_SHA256_KEY.to_owned(), view_digest(publication.files)),
    ];
    let spec = SnapshotSpec {
        table_uuid,
        location: table_location,
        json_schema: publication.json_schema,
        operation: base.operation,
        snapshot_id,
        // The snapshot this commit replaces as `main`, which `assert-ref-snapshot-id` also asserts.
        parent_snapshot_id: current,
        sequence_number: snapshot_id,
        timestamp_ms: publication.timestamp_ms,
        files: &base.added,
        carried: &base.carried,
        summary,
        attempt: publication.attempt,
        schema_id,
        partition,
    };
    let encoded = if publication.diff {
        encode_diff_snapshot(&spec, base.deleted)
    } else {
        encode_snapshot(&spec)
    }
    .map_err(PublishError::Storage)?;
    for (relative, bytes) in base.rewritten_manifests {
        objects
            .put(&object_name(prefix, &relative), bytes, timeout)
            .map_err(PublishError::Storage)?;
    }
    if !encoded.manifest_path.is_empty() {
        objects
            .put(
                &object_name(prefix, &encoded.manifest_path),
                encoded.manifest.clone(),
                timeout,
            )
            .map_err(PublishError::Storage)?;
    }
    objects
        .put(
            &object_name(prefix, &encoded.manifest_list_path),
            encoded.manifest_list.clone(),
            timeout,
        )
        .map_err(PublishError::Storage)?;
    let previous = current.map_or(Value::Null, |id| json!(id));
    let mut requirements = vec![json!({
        "type": "assert-ref-snapshot-id",
        "ref": "main",
        "snapshot-id": previous,
    })];
    requirements.push(json!({
        "type": "assert-current-schema-id",
        "current-schema-id": current_schema_id,
    }));
    let updates = vec![
        json!({"action": "add-snapshot", "snapshot": encoded.snapshot}),
        json!({
            "action": "set-snapshot-ref",
            "ref-name": "main",
            "type": "branch",
            "snapshot-id": snapshot_id,
        }),
    ];
    let updates = [schema_updates, updates].concat();
    match catalog.commit(namespace, table, requirements, updates, timeout) {
        Ok(outcome) => Ok(PublishOutcome::Published {
            metadata_location: outcome.metadata_location,
            relist: base.relist,
        }),
        Err(error) => {
            // The reply may have been lost after the catalog applied the commit. Read back and
            // decide from the catalog's state, not from the error alone.
            let reloaded = catalog
                .load_table(namespace, table, timeout)
                .map_err(|_| PublishError::Catalog(error))?
                .ok_or(PublishError::Catalog(error))?;
            if current_main(&reloaded.metadata)? == Some(snapshot_id) {
                Ok(PublishOutcome::AlreadyPublished)
            } else if error == CatalogError::Conflict {
                Err(PublishError::Stale)
            } else {
                Err(PublishError::Catalog(error))
            }
        }
    }
}

/// The table a run or a publication writes to. An existing table is loaded and nothing is created. A missing
/// table is created from `json_schema`, with the identity partition on `partition_column` when given, as
/// `publish_snapshot` always created it. A run calls this before it writes its Parquet, so the Parquet takes
/// the field IDs the catalog holds for the table, whatever IDs the request carried.
///
/// # Errors
/// `Invalid` for a schema or partition column the table cannot take. `Stale` when another writer created the
/// table and it cannot be read back. Catalog errors otherwise.
pub fn ensure_table<C: IcebergCatalog + ?Sized>(
    catalog: &mut C,
    namespace: &str,
    table: &str,
    json_schema: &Value,
    partition_column: Option<&str>,
    timeout: Duration,
) -> Result<LoadedTable, PublishError> {
    if let Some(loaded) = catalog
        .load_table(namespace, table, timeout)
        .map_err(PublishError::Catalog)?
    {
        return Ok(loaded);
    }
    let table_schema = iceberg_schema(json_schema).map_err(|_| PublishError::Invalid)?;
    let spec = partition_in(partition_column, &table_schema)?.spec_json();
    catalog
        .ensure_namespace(namespace, timeout)
        .map_err(PublishError::Catalog)?;
    match catalog.create_table(namespace, table, None, &table_schema, &spec, timeout) {
        Ok(created) => Ok(created),
        // Another writer created the table between the read and the create.
        Err(CatalogError::Conflict) => catalog
            .load_table(namespace, table, timeout)
            .map_err(PublishError::Catalog)?
            .ok_or(PublishError::Stale),
        Err(error) => Err(PublishError::Catalog(error)),
    }
}

/// What an expiry pass did to a table's snapshots.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MaintenanceOutcome {
    /// No snapshot was old enough to expire. Nothing was committed.
    Unchanged,
    /// The catalog has no such table: it was never published. There is nothing to expire, so
    /// nothing was committed.
    NotPublished,
    /// The catalog removed `removed` snapshot references.
    Expired {
        removed: usize,
        metadata_location: String,
    },
}

/// Expire the snapshots of a table except the newest `retain` snapshots by sequence number and every
/// snapshot a ref names: `main`, other branches and tags. A snapshot that is both counts once. This
/// is a metadata commit: it removes snapshot references and deletes no object, so the manifests the
/// kept snapshots name stay live. The commit asserts the snapshot every ref names, `main` first, so a
/// publication that moved `main`, or a writer that moved another ref, refuses it. When no snapshot is
/// old enough nothing is committed, so a rerun changes nothing. A table the catalog does not have was
/// never published: it is `NotPublished`, not an error.
///
/// # Errors
/// `Invalid` when `retain` is zero. `Stale` when a ref moved before the commit; the next run then
/// decides from the new state. Catalog errors otherwise.
pub fn expire_snapshots<C: IcebergCatalog + ?Sized>(
    catalog: &mut C,
    namespace: &str,
    table: &str,
    retain: usize,
    timeout: Duration,
) -> Result<MaintenanceOutcome, PublishError> {
    if retain == 0 {
        return Err(PublishError::Invalid);
    }
    let loaded = match catalog.load_table(namespace, table, timeout) {
        Ok(Some(loaded)) => loaded,
        Ok(None) | Err(CatalogError::NotFound) => return Ok(MaintenanceOutcome::NotPublished),
        Err(error) => return Err(PublishError::Catalog(error)),
    };
    let Some(current) = current_main(&loaded.metadata)? else {
        return Ok(MaintenanceOutcome::Unchanged);
    };
    let expired = expired_snapshots(&loaded.metadata, retain)?;
    if expired.is_empty() {
        return Ok(MaintenanceOutcome::Unchanged);
    }
    let mut requirements = vec![json!({
        "type": "assert-ref-snapshot-id",
        "ref": "main",
        "snapshot-id": current,
    })];
    for (name, snapshot) in ref_snapshots(&loaded.metadata)? {
        if name != "main" {
            requirements.push(json!({
                "type": "assert-ref-snapshot-id",
                "ref": name,
                "snapshot-id": snapshot,
            }));
        }
    }
    let updates = vec![json!({"action": "remove-snapshots", "snapshot-ids": expired})];
    match catalog.commit(namespace, table, requirements, updates, timeout) {
        Ok(outcome) => Ok(MaintenanceOutcome::Expired {
            removed: expired.len(),
            metadata_location: outcome.metadata_location,
        }),
        Err(error) => {
            let reloaded = catalog
                .load_table(namespace, table, timeout)
                .map_err(|_| PublishError::Catalog(error))?
                .ok_or(PublishError::Catalog(error))?;
            if error == CatalogError::Conflict {
                // A 409 is definitive: this commit did not apply, so this process removed nothing. The
                // table decides what is left. Nothing left to expire is Unchanged; references that remain
                // are Stale, and the next run retries. This process never reports removals it did not make.
                let still_expirable = match current_main(&reloaded.metadata)? {
                    Some(_) => !expired_snapshots(&reloaded.metadata, retain)?.is_empty(),
                    None => false,
                };
                return if still_expirable {
                    Err(PublishError::Stale)
                } else {
                    Ok(MaintenanceOutcome::Unchanged)
                };
            }
            // Any other error may be a lost reply, so the removal may have applied. Its references being
            // gone is the evidence that it did.
            let remaining = snapshot_ids(&reloaded.metadata);
            if expired.iter().all(|id| !remaining.contains(id)) {
                Ok(MaintenanceOutcome::Expired {
                    removed: expired.len(),
                    metadata_location: reloaded.metadata_location,
                })
            } else {
                Err(PublishError::Catalog(error))
            }
        }
    }
}

/// The snapshot IDs of a table's metadata.
fn snapshot_ids(metadata: &Value) -> Vec<i64> {
    metadata
        .get("snapshots")
        .and_then(Value::as_array)
        .map(|snapshots| {
            snapshots
                .iter()
                .filter_map(|snapshot| snapshot.get("snapshot-id").and_then(Value::as_i64))
                .collect()
        })
        .unwrap_or_default()
}

/// The snapshot every ref of the table names, by ref name: `main`, other branches and tags. A table
/// without refs names none.
fn ref_snapshots(metadata: &Value) -> Result<Vec<(String, i64)>, PublishError> {
    let invalid = PublishError::Catalog(CatalogError::InvalidResponse);
    let Some(refs) = metadata.get("refs") else {
        return Ok(Vec::new());
    };
    let refs = refs.as_object().ok_or(invalid.clone())?;
    let mut named = refs
        .iter()
        .map(|(name, reference)| {
            let snapshot = reference.get("snapshot-id").and_then(Value::as_i64)?;
            Some((name.clone(), snapshot))
        })
        .collect::<Option<Vec<_>>>()
        .ok_or(invalid)?;
    named.sort_unstable();
    Ok(named)
}

/// The IDs to expire: every snapshot except the newest `retain` by sequence number and the ones a ref
/// names.
fn expired_snapshots(metadata: &Value, retain: usize) -> Result<Vec<i64>, PublishError> {
    let named: Vec<i64> = ref_snapshots(metadata)?
        .into_iter()
        .map(|(_, snapshot)| snapshot)
        .collect();
    let invalid = PublishError::Catalog(CatalogError::InvalidResponse);
    let mut snapshots = metadata
        .get("snapshots")
        .and_then(Value::as_array)
        .ok_or(invalid.clone())?
        .iter()
        .map(|snapshot| {
            let id = snapshot.get("snapshot-id").and_then(Value::as_i64)?;
            let sequence = snapshot.get("sequence-number").and_then(Value::as_i64)?;
            Some((sequence, id))
        })
        .collect::<Option<Vec<_>>>()
        .ok_or(invalid)?;
    // Newest first, so the first `retain` are the ones kept.
    snapshots.sort_unstable_by(|left, right| right.cmp(left));
    Ok(snapshots
        .into_iter()
        .skip(retain)
        .map(|(_, id)| id)
        .filter(|id| !named.contains(id))
        .collect())
}

/// The table's location in its bucket: the store's scheme, the bucket, and the object prefix of its files.
struct TableLocation<'a> {
    scheme: LocationScheme,
    bucket: &'a str,
    prefix: &'a str,
}

/// What a snapshot writes against the current one: the operation it records, the files it adds, and the
/// manifests of the current snapshot that it keeps by reference or rewrites as `EXISTING`.
struct Base {
    operation: &'static str,
    added: Vec<IcebergDataFile>,
    carried: Vec<ManifestListEntry>,
    rewritten_manifests: Vec<(String, Vec<u8>)>,
    deleted: Option<(i64, i64)>,
    /// Why this publication lists every file, when it could have carried the current snapshot's manifests.
    relist: Option<RelistReason>,
}

/// Why a publication listed every live file instead of carrying the current snapshot's manifests. The
/// publication reports it, so an operator can count the full listings and alert on the unplanned ones.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RelistReason {
    /// The current snapshot is not in the table's metadata.
    NoBaseSnapshot,
    /// The current snapshot records no view digest, so it cannot be shown to be a prefix of this view.
    NoViewDigest,
    /// The origin rewrote or shrank the view: the current snapshot's view is not a prefix of this one.
    ViewRewritten,
    /// The current manifest list cannot be read, for example because it is over the read cap.
    ManifestListUnreadable,
    /// The current manifest list does not list exactly the files its digest counts.
    ManifestListInconsistent,
    /// The carried list reached `MAX_CARRIED_MANIFESTS`: this publication regroups, as planned.
    CarryLimit,
}

impl RelistReason {
    /// The snake-case reason an operator's log line names.
    pub fn code(self) -> &'static str {
        match self {
            Self::NoBaseSnapshot => "no_base_snapshot",
            Self::NoViewDigest => "no_view_digest",
            Self::ViewRewritten => "view_rewritten",
            Self::ManifestListUnreadable => "manifest_list_unreadable",
            Self::ManifestListInconsistent => "manifest_list_inconsistent",
            Self::CarryLimit => "carry_limit",
        }
    }
}

/// Plans a snapshot against the current one. An append adds only the files past the current snapshot's
/// view, and keeps the current snapshot's manifests, when that view is a prefix of this one. When
/// `publication.diff` is set, a non-prefix view diffs against the current snapshot's manifests, carrying
/// untouched manifests by reference, rewriting manifests with removed files as `EXISTING`, and dropping
/// manifests whose files were all removed. A base that cannot be used falls back to the full listing.
#[allow(clippy::too_many_arguments)]
fn plan_base<S: TableObjectRead>(
    publication: &Publication<'_>,
    metadata: &Value,
    current: Option<i64>,
    snapshot_id: i64,
    schema_id: i64,
    table_location: &str,
    table: &TableLocation<'_>,
    objects: &mut S,
    timeout: Duration,
) -> Base {
    let all = publication.files;
    let full = |operation: &'static str, relist: Option<RelistReason>| Base {
        operation,
        added: all.to_vec(),
        carried: Vec::new(),
        rewritten_manifests: Vec::new(),
        deleted: None,
        relist,
    };
    let overwrite = !publication.diff && publication.operation == "overwrite";
    // The first snapshot, and an overwrite the caller asked for, are not fallbacks: they list every file
    // by design.
    let Some(current) = current.filter(|_| !overwrite) else {
        return full(if overwrite { "overwrite" } else { "append" }, None);
    };
    let Some(snapshot) = snapshot_of(metadata, current) else {
        return full("overwrite", Some(RelistReason::NoBaseSnapshot));
    };
    let summary = |key: &str| {
        snapshot
            .get("summary")
            .and_then(|summary| summary.get(key))
            .and_then(Value::as_str)
    };
    let base_files = summary(VIEW_FILES_KEY).and_then(|count| count.parse::<usize>().ok());
    let base_digest = summary(VIEW_SHA256_KEY);
    let (Some(base_files), Some(base_digest)) = (base_files, base_digest) else {
        return full("overwrite", Some(RelistReason::NoViewDigest));
    };
    let is_prefix = base_files <= all.len() && view_digest(&all[..base_files]) == base_digest;
    if !is_prefix && !publication.diff {
        return full("overwrite", Some(RelistReason::ViewRewritten));
    }
    let carried = match read_manifest_list(snapshot, table, base_files, objects, timeout) {
        Ok(carried) => carried,
        Err(reason) => return full("overwrite", Some(reason)),
    };
    if is_prefix {
        // A list at the carry limit regroups: this snapshot lists every file, and the next append
        // carries one manifest again.
        return if carried.len() < MAX_CARRIED_MANIFESTS {
            Base {
                operation: "append",
                added: all[base_files..].to_vec(),
                carried,
                rewritten_manifests: Vec::new(),
                deleted: None,
                relist: None,
            }
        } else {
            full("overwrite", Some(RelistReason::CarryLimit))
        };
    }
    match plan_diff(
        publication,
        carried,
        base_digest,
        snapshot_id,
        schema_id,
        table_location,
        table,
        objects,
        timeout,
    ) {
        Ok(Some(base)) => base,
        Ok(None) => full("overwrite", Some(RelistReason::CarryLimit)),
        Err(reason) => full("overwrite", Some(reason)),
    }
}

type FileKey<'a> = (&'a str, i64, i64, Option<i32>);

fn file_key(file: &IcebergDataFile) -> FileKey<'_> {
    (
        file.path.as_str(),
        file.record_count,
        file.file_size_in_bytes,
        file.partition_day,
    )
}

#[allow(clippy::too_many_arguments)]
fn plan_diff<S: TableObjectRead>(
    publication: &Publication<'_>,
    base_manifests: Vec<ManifestListEntry>,
    base_digest: &str,
    snapshot_id: i64,
    schema_id: i64,
    table_location: &str,
    table: &TableLocation<'_>,
    objects: &mut S,
    timeout: Duration,
) -> Result<Option<Base>, RelistReason> {
    let unreadable = RelistReason::ManifestListUnreadable;
    let inconsistent = RelistReason::ManifestListInconsistent;
    let mut decoded_manifests: Vec<Vec<DataManifestEntry>> =
        Vec::with_capacity(base_manifests.len());
    let mut all_base_files: Vec<IcebergDataFile> = Vec::new();
    for list_entry in &base_manifests {
        let (bucket, path) =
            split_location(&list_entry.manifest_path, table.scheme).ok_or(unreadable)?;
        let under_table =
            table.prefix.is_empty() || path.starts_with(&format!("{}/", table.prefix));
        if bucket != table.bucket || !under_table {
            return Err(unreadable);
        }
        let bytes = objects
            .read_table_object(path, MAX_MANIFEST_BYTES, timeout)
            .map_err(|_| unreadable)?;
        let entries = decode_data_manifest(&bytes).map_err(|_| unreadable)?;
        let rows = entries
            .iter()
            .try_fold(0_i64, |sum, entry| sum.checked_add(entry.file.record_count))
            .ok_or(inconsistent)?;
        if i64::try_from(entries.len()).ok() != Some(list_entry.live_files())
            || Some(rows) != list_entry.live_rows()
        {
            return Err(inconsistent);
        }
        all_base_files.extend(entries.iter().map(|entry| entry.file.clone()));
        decoded_manifests.push(entries);
    }
    if view_digest(&all_base_files) != base_digest {
        return Err(inconsistent);
    }
    let base_keys: BTreeSet<FileKey<'_>> = all_base_files.iter().map(file_key).collect();
    let view_keys: BTreeSet<FileKey<'_>> = publication.files.iter().map(file_key).collect();
    let added: Vec<IcebergDataFile> = publication
        .files
        .iter()
        .filter(|file| !base_keys.contains(&file_key(file)))
        .cloned()
        .collect();
    let mut removed_files = 0_i64;
    let mut removed_records = 0_i64;
    for entries in &decoded_manifests {
        for entry in entries {
            if !view_keys.contains(&file_key(&entry.file)) {
                removed_files += 1;
                removed_records = removed_records
                    .checked_add(entry.file.record_count)
                    .ok_or(inconsistent)?;
            }
        }
    }
    if removed_files == 0 {
        return if base_manifests.len() < MAX_CARRIED_MANIFESTS || added.is_empty() {
            Ok(Some(Base {
                operation: "append",
                added,
                carried: base_manifests,
                rewritten_manifests: Vec::new(),
                deleted: None,
                relist: None,
            }))
        } else {
            Ok(None)
        };
    }
    let mut carried = Vec::new();
    let mut rewritten_manifests = Vec::new();
    let mut rewritten_index = 0_usize;
    for (list_entry, entries) in base_manifests.into_iter().zip(decoded_manifests) {
        let surviving: Vec<DataManifestEntry> = entries
            .iter()
            .filter(|entry| view_keys.contains(&file_key(&entry.file)))
            .cloned()
            .collect();
        if surviving.len() == entries.len() {
            carried.push(list_entry);
        } else if surviving.is_empty() {
            continue;
        } else {
            let (rewritten_entry, relative_path, bytes) = encode_existing_manifest(
                schema_id,
                snapshot_id,
                snapshot_id,
                publication.attempt,
                rewritten_index,
                table_location,
                &surviving,
            )
            .map_err(|_| inconsistent)?;
            carried.push(rewritten_entry);
            rewritten_manifests.push((relative_path, bytes));
            rewritten_index += 1;
        }
    }
    let total_manifests = carried.len() + usize::from(!added.is_empty() || carried.is_empty());
    if total_manifests > MAX_CARRIED_MANIFESTS {
        return Ok(None);
    }
    Ok(Some(Base {
        operation: "overwrite",
        added,
        carried,
        rewritten_manifests,
        deleted: Some((removed_files, removed_records)),
        relist: None,
    }))
}

/// The manifests of a snapshot, from the manifest list it names, when that list lies under the table's
/// location and lists exactly `base_files` live files. Otherwise the reason it cannot be carried.
fn read_manifest_list<S: TableObjectRead>(
    snapshot: &Value,
    table: &TableLocation<'_>,
    base_files: usize,
    objects: &mut S,
    timeout: Duration,
) -> Result<Vec<ManifestListEntry>, RelistReason> {
    let unreadable = RelistReason::ManifestListUnreadable;
    let uri = snapshot
        .get("manifest-list")
        .and_then(Value::as_str)
        .ok_or(unreadable)?;
    let (bucket, path) = split_location(uri, table.scheme).ok_or(unreadable)?;
    let under_table = table.prefix.is_empty() || path.starts_with(&format!("{}/", table.prefix));
    if bucket != table.bucket || !under_table {
        return Err(unreadable);
    }
    let bytes = objects
        .read_table_object(path, MAX_MANIFEST_LIST_BYTES, timeout)
        .map_err(|_| unreadable)?;
    let carried = decode_manifest_list(&bytes).map_err(|_| unreadable)?;
    let live: i64 = carried.iter().map(ManifestListEntry::live_files).sum();
    if usize::try_from(live).ok() == Some(base_files) {
        Ok(carried)
    } else {
        Err(RelistReason::ManifestListInconsistent)
    }
}

/// Whether snapshot `snapshot_id` records exactly this view: its file count and digest, as its summary
/// holds them. A snapshot without the summary keys cannot be shown to hold this view.
fn view_summary_matches(metadata: &Value, snapshot_id: i64, files: &[IcebergDataFile]) -> bool {
    let Some(snapshot) = snapshot_of(metadata, snapshot_id) else {
        return false;
    };
    let summary = |key: &str| {
        snapshot
            .get("summary")
            .and_then(|summary| summary.get(key))
            .and_then(Value::as_str)
            .map(str::to_owned)
    };
    summary(VIEW_FILES_KEY).as_deref() == Some(files.len().to_string().as_str())
        && summary(VIEW_SHA256_KEY).as_deref() == Some(view_digest(files).as_str())
}

/// The snapshot of the table's metadata with this ID.
/// The run ID the table's `main` snapshot records (`runnel.run-id`): the run whose commit the table
/// shows. `None` for a table with no `main`, or a snapshot without the property.
pub fn main_run_id(metadata: &Value) -> Option<String> {
    let main = current_main(metadata).ok()??;
    snapshot_of(metadata, main)?
        .get("summary")?
        .get(RUN_ID_KEY)?
        .as_str()
        .map(str::to_owned)
}

fn snapshot_of(metadata: &Value, snapshot_id: i64) -> Option<&Value> {
    metadata
        .get("snapshots")?
        .as_array()?
        .iter()
        .find(|snapshot| snapshot.get("snapshot-id").and_then(Value::as_i64) == Some(snapshot_id))
}

/// The digest of a view's files, in view order. Each file contributes its path, record count, size and
/// partition day, with the path length-prefixed, so no two views share an encoding.
fn view_digest(files: &[IcebergDataFile]) -> String {
    let mut bytes = Vec::new();
    for file in files {
        bytes.extend_from_slice(&(file.path.len() as u64).to_be_bytes());
        bytes.extend_from_slice(file.path.as_bytes());
        bytes.extend_from_slice(&file.record_count.to_be_bytes());
        bytes.extend_from_slice(&file.file_size_in_bytes.to_be_bytes());
        match file.partition_day {
            None => bytes.push(0),
            Some(day) => {
                bytes.push(1);
                bytes.extend_from_slice(&day.to_be_bytes());
            }
        }
    }
    sha256_hex(bytes)
}

/// A run ID, or a pipeline ID, is 1 to 256 printable ASCII characters without spaces. The snapshot
/// summary records both.
fn valid_run_id(run_id: &str) -> bool {
    (1..=256).contains(&run_id.len()) && run_id.bytes().all(|byte| byte.is_ascii_graphic())
}

/// The partition spec a publication writes: none, or identity on `column`, whose field ID is the
/// column's ID in `schema`. A partitioned publication needs its column in the schema.
fn partition_in<'a>(
    column: Option<&'a str>,
    schema: &Value,
) -> Result<PartitionSpec<'a>, PublishError> {
    let Some(name) = column else {
        return Ok(PartitionSpec::Unpartitioned);
    };
    let source_id = schema
        .get("fields")
        .and_then(Value::as_array)
        .and_then(|fields| {
            fields
                .iter()
                .find(|field| field.get("name").and_then(Value::as_str) == Some(name))
        })
        .and_then(|field| field.get("id"))
        .and_then(Value::as_i64)
        .ok_or(PublishError::Invalid)?;
    Ok(PartitionSpec::Identity { name, source_id })
}

/// The table's default partition spec must equal the publication's, field for field. A table that
/// lists no spec is unpartitioned. A default that is not spec 0 is refused, because Runnel writes
/// spec 0 only. A different spec is a schema change, so nothing is committed.
fn check_default_spec(metadata: &Value, partition: &PartitionSpec<'_>) -> Result<(), PublishError> {
    let invalid = PublishError::Catalog(CatalogError::InvalidResponse);
    let default = metadata
        .get("default-spec-id")
        .and_then(Value::as_i64)
        .unwrap_or(0);
    let fields = match metadata.get("partition-specs") {
        None => json!([]),
        Some(specs) => specs
            .as_array()
            .and_then(|specs| {
                specs
                    .iter()
                    .find(|spec| spec.get("spec-id").and_then(Value::as_i64) == Some(default))
            })
            .and_then(|spec| spec.get("fields"))
            .cloned()
            .ok_or(invalid)?,
    };
    if default == 0 && fields == partition.fields() {
        Ok(())
    } else {
        Err(PublishError::SchemaChange)
    }
}

/// How this publication's schema relates to the table's current schema.
enum SchemaPlan {
    /// The table already has this schema, under this version.
    Unchanged { current: i64 },
    /// Columns were added or removed: a new schema version becomes current.
    Evolved { id: i64, updates: Vec<Value> },
}

/// Compare the table's current schema with the one this publication writes, by column name. A column
/// the table has keeps its ID and must keep its type and nullability; an added column is optional, and
/// its ID is new. A removed column leaves the schema but keeps its ID reserved. A changed type or
/// nullability cannot be published, so it is refused and nothing is committed.
fn plan_schema(
    metadata: &Value,
    desired: &Value,
    last_column: i64,
) -> Result<SchemaPlan, PublishError> {
    let invalid = PublishError::Catalog(CatalogError::InvalidResponse);
    let schemas = metadata
        .get("schemas")
        .and_then(Value::as_array)
        .ok_or_else(|| invalid.clone())?;
    let current = metadata
        .get("current-schema-id")
        .and_then(Value::as_i64)
        .unwrap_or(0);
    let existing = schemas
        .iter()
        .find(|schema| schema.get("schema-id").and_then(Value::as_i64) == Some(current))
        .ok_or_else(|| invalid.clone())?;
    let existing_fields = existing
        .get("fields")
        .and_then(Value::as_array)
        .ok_or_else(|| invalid.clone())?;
    let desired_fields = desired
        .get("fields")
        .and_then(Value::as_array)
        .ok_or_else(|| invalid.clone())?;
    let by_name = |field: &Value| field.get("name").and_then(Value::as_str).map(str::to_owned);

    let mut changed = false;
    let mut evolved = Vec::with_capacity(desired_fields.len());
    for field in desired_fields {
        let name = by_name(field).ok_or_else(|| invalid.clone())?;
        match existing_fields
            .iter()
            .find(|old| by_name(old).as_deref() == Some(name.as_str()))
        {
            Some(old) => {
                let same_identity = ["id", "type"]
                    .iter()
                    .all(|key| old.get(*key) == field.get(*key));
                let old_required = old
                    .get("required")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                let desired_required = field
                    .get("required")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                // The profile adds its columns as optional to a table that already holds rows, and
                // then requires them. So a column the table holds as optional may become required in
                // the desired schema, and the table keeps its own definition. The reverse would let
                // nulls into a column the table requires, so it is refused.
                if !same_identity || (old_required && !desired_required) {
                    return Err(PublishError::SchemaChange);
                }
                evolved.push(old.clone());
            }
            None => {
                changed = true;
                let mut added = field.clone();
                added["required"] = json!(false);
                evolved.push(added);
            }
        }
    }
    // A column the table holds that the desired schema no longer names is a removal. The table keeps
    // the column's data files, so the schema may not drop the column silently.
    if existing_fields.iter().any(|old| {
        by_name(old)
            .map(|name| {
                !desired_fields
                    .iter()
                    .any(|field| by_name(field).as_deref() == Some(name.as_str()))
            })
            .unwrap_or(true)
    }) {
        return Err(PublishError::SchemaChange);
    }
    if !changed {
        return Ok(SchemaPlan::Unchanged { current });
    }
    let id = schemas
        .iter()
        .filter_map(|schema| schema.get("schema-id").and_then(Value::as_i64))
        .max()
        .unwrap_or(0)
        + 1;
    let highest = evolved
        .iter()
        .filter_map(|field| field.get("id").and_then(Value::as_i64))
        .max()
        .unwrap_or(0)
        .max(last_column);
    let schema = json!({"type": "struct", "schema-id": id, "fields": evolved});
    Ok(SchemaPlan::Evolved {
        id,
        updates: vec![
            json!({"action": "add-schema", "schema": schema, "last-column-id": highest}),
            json!({"action": "set-current-schema", "schema-id": id}),
        ],
    })
}

/// The snapshot ID `main` points at, or `None` when the table has no snapshot yet.
fn current_main(metadata: &Value) -> Result<Option<i64>, PublishError> {
    match metadata.get("refs").and_then(|refs| refs.get("main")) {
        None => Ok(None),
        Some(main) => main
            .get("snapshot-id")
            .and_then(Value::as_i64)
            .map(Some)
            .ok_or(PublishError::Catalog(CatalogError::InvalidResponse)),
    }
}

/// Splits `SCHEME://BUCKET/PREFIX` into the bucket and the object prefix (empty for a bucket root).
/// The scheme must be one `scheme` accepts: `gs` for Google Cloud Storage, `s3` or `s3a` for S3.
/// Refuses empty segments and dot-segments, so no object name escapes the table.
fn split_location(location: &str, scheme: LocationScheme) -> Option<(&str, &str)> {
    let (written, rest) = location.split_once("://")?;
    if !scheme.accepts(written) {
        return None;
    }
    let (bucket, prefix) = rest.split_once('/').unwrap_or((rest, ""));
    let safe_prefix = prefix.is_empty()
        || prefix
            .split('/')
            .all(|segment| !segment.is_empty() && segment != "." && segment != "..");
    (!bucket.is_empty() && safe_prefix).then_some((bucket, prefix))
}

fn object_name(prefix: &str, relative: &str) -> String {
    if prefix.is_empty() {
        relative.to_string()
    } else {
        format!("{prefix}/{relative}")
    }
}

fn valid_attempt(attempt: &str) -> bool {
    (1..=64).contains(&attempt.len())
        && attempt
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
}

#[cfg(test)]
#[path = "../tests/unit/publish/tests.rs"]
mod tests;

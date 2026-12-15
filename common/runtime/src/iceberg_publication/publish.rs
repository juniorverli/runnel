//! Publishes a committed run's Iceberg snapshots: after the commit, each selected stream's whole
//! committed view, read from the commit pointer, becomes one snapshot of its table.
//!
//! Every publication converges on the Runnel table: a retry writes nothing, and a publication that
//! failed is completed by the next successful run, which publishes the full view again. A failure
//! does not change the run's committed outcome, which stays succeeded; it is reported as pending.
//! Streams publish in declaration order, and one stream's failure does not stop the others.
//!
//! The metadata objects go through the destination's own object store, which the caller passes. A
//! caller that passes none gets Cloud Storage, in a build with the `gcs` feature, for a table of the
//! `gs` scheme; any other build or scheme leaves the publication pending.
use super::catalog::{Lent, biglake_production};
use super::outcome::{
    AfterCommit, TablePublication, committing_run_id, listing_event, outcome_line, pending_event,
};
use super::prerun::{NO_FIELD_IDS, PRE_RUN, forget_pre_run};
use super::table::{
    StreamTarget, partition_day, settings, stream_table_schema, stream_targets, table_location,
};
use super::{Carried, TIMEOUT};
use crate::budget::{AfterRunBudget, BUDGET_EXHAUSTED};
use runnel_core::ValidatedConfiguration;
use runnel_core::commit::{
    CommitControlPort, RunManifest, TerminalStatus, WriteMode, parse_pointer_object, view_objects,
};
use runnel_core::date_partitioning::DatePartitionPolicy;
use runnel_core::execution::{ExecutionError, ObjectPort};
use runnel_formats::iceberg::{IcebergDataFile, IcebergFieldIds};
#[cfg(feature = "gcs")]
use runnel_gcs::GcsObjectStore;
#[cfg(feature = "gcs")]
use runnel_gcs_client::GoogleStorageClient;
#[cfg(feature = "gcs")]
use runnel_iceberg::LocationScheme;
use runnel_iceberg::contract::CatalogSettings;
use runnel_iceberg::publish::{Publication, PublishOutcome, publish_snapshot};
use runnel_iceberg::{IcebergCatalog, TableObjectRead, TableSettings};
use serde_json::Value;
use std::collections::BTreeMap;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// Why a publication that was handed no object store made none: the build has no default store, or
/// the table is not in the store the build would open.
const NO_STORE: &str = "no object store was supplied for the publication";

/// The store type of a publication that was handed none. No value of it exists: `None` names it only
/// so the generic publication has a type.
enum NoStore {}

impl ObjectPort for NoStore {
    fn put(&mut self, _: &str, _: Vec<u8>, _: Duration) -> Result<u64, ExecutionError> {
        match *self {}
    }
}

impl TableObjectRead for NoStore {
    fn read_table_object(
        &mut self,
        _: &str,
        _: usize,
        _: Duration,
    ) -> Result<Vec<u8>, ExecutionError> {
        match *self {}
    }
}

/// Publishes the run's snapshots when its destination declares `table: iceberg` and the run succeeded.
/// Prints each table's outcome; never changes the run's. `durable` is true when no publication was
/// needed, or every table reported `Published` or `AlreadyPublished`.
pub fn publish_after_commit<C: CommitControlPort>(
    control: &mut C,
    loaded: &ValidatedConfiguration,
    manifest: &RunManifest,
    run_id: &str,
) -> AfterCommit {
    publish_after_commit_within(
        control,
        loaded,
        manifest,
        run_id,
        AfterRunBudget::unbounded(),
    )
}

/// [`publish_after_commit`] that ends by `budget`: no storage or catalog call outlasts it, and a
/// publication that gets no budget makes no call and is pending.
pub fn publish_after_commit_within<C: CommitControlPort>(
    control: &mut C,
    loaded: &ValidatedConfiguration,
    manifest: &RunManifest,
    run_id: &str,
    budget: AfterRunBudget,
) -> AfterCommit {
    publish_after_commit_with_objects_within(
        control,
        loaded,
        manifest,
        run_id,
        None::<&mut NoStore>,
        budget,
    )
}

/// [`publish_after_commit`] using caller-supplied `objects` (tests inject an in-memory object store;
/// `None` opens the Cloud Storage store for the table's bucket, in a build with the `gcs` feature and
/// for a table of the `gs` scheme).
pub fn publish_after_commit_with_objects<C: CommitControlPort, O: ObjectPort + TableObjectRead>(
    control: &mut C,
    loaded: &ValidatedConfiguration,
    manifest: &RunManifest,
    run_id: &str,
    objects: Option<&mut O>,
) -> AfterCommit {
    publish_after_commit_with_objects_within(
        control,
        loaded,
        manifest,
        run_id,
        objects,
        AfterRunBudget::unbounded(),
    )
}

/// [`publish_after_commit_with_objects`] that ends by `budget`.
pub fn publish_after_commit_with_objects_within<
    C: CommitControlPort,
    O: ObjectPort + TableObjectRead,
>(
    control: &mut C,
    loaded: &ValidatedConfiguration,
    manifest: &RunManifest,
    run_id: &str,
    objects: Option<&mut O>,
    budget: AfterRunBudget,
) -> AfterCommit {
    if manifest.status != TerminalStatus::Succeeded
        || !runnel_iceberg::declares_iceberg_table(&loaded.destination_bytes)
    {
        return AfterCommit {
            durable: true,
            durable_through: None,
            listing_events: Vec::new(),
            pending_events: Vec::new(),
            pending_reason: None,
            published: 0,
        };
    }
    if budget.is_exhausted() {
        forget_pre_run(run_id);
        return AfterCommit {
            durable: false,
            durable_through: None,
            listing_events: Vec::new(),
            pending_events: vec![pending_event(run_id, None, BUDGET_EXHAUSTED)],
            pending_reason: Some(BUDGET_EXHAUSTED.to_owned()),
            published: 0,
        };
    }
    let mut control = budget.bound(control);
    let outcome = match objects {
        Some(objects) => publish_committed_through_within(
            &mut control,
            &mut budget.bound(objects),
            loaded,
            run_id,
            budget,
        ),
        None => settings(loaded).and_then(|settings| {
            publish_with_default_store(&mut control, loaded, run_id, budget, &settings)
        }),
    };
    match outcome {
        Ok((committing, publications)) => {
            for publication in publications
                .iter()
                .filter(|publication| publication.outcome.is_ok())
            {
                eprintln!("{}", outcome_line(publication));
            }
            let durable = publications.iter().all(|publication| {
                matches!(
                    publication.outcome,
                    Ok(PublishOutcome::Published { .. } | PublishOutcome::AlreadyPublished)
                )
            });
            AfterCommit {
                durable,
                durable_through: durable.then_some(committing),
                listing_events: publications
                    .iter()
                    .filter_map(|publication| match &publication.outcome {
                        Ok(PublishOutcome::Published {
                            relist: Some(reason),
                            ..
                        }) => Some(listing_event(run_id, &publication.table, *reason)),
                        _ => None,
                    })
                    .collect(),
                pending_events: publications
                    .iter()
                    .filter_map(|publication| match &publication.outcome {
                        Err(reason) => {
                            Some(pending_event(run_id, Some(&publication.table), reason))
                        }
                        Ok(_) => None,
                    })
                    .collect(),
                pending_reason: publications.iter().find_map(|publication| {
                    publication.outcome.as_ref().err().map(ToString::to_string)
                }),
                published: publications
                    .iter()
                    .filter(|publication| {
                        matches!(publication.outcome, Ok(PublishOutcome::Published { .. }))
                    })
                    .count(),
            }
        }
        Err(reason) => AfterCommit {
            durable: false,
            durable_through: None,
            listing_events: Vec::new(),
            pending_events: vec![pending_event(run_id, None, &reason.to_string())],
            pending_reason: Some(reason.to_string()),
            published: 0,
        },
    }
}

/// What every stream's publication of one run shares.
struct RunPublication<'a> {
    settings: &'a TableSettings,
    destination: &'a Value,
    partition: Option<DatePartitionPolicy>,
    /// The pointer generation: every table's snapshot ID.
    snapshot_id: u64,
    /// The run that committed the pointer generation, which the snapshot summary records.
    run_id: &'a str,
    attempt: String,
    timestamp_ms: i64,
}

/// Publishes the run's committed view to each selected stream's table, in declaration order, writing
/// the snapshots' objects through `objects`. The pointer is read once. A failure before any table is
/// touched is the error; a failure of one stream is that stream's outcome, and the others still publish.
/// The stores are generic so a test can serve them; production passes the commit control and GCS.
/// Production calls `publish_committed_through`, which also returns the run the snapshots cover.
pub fn publish_committed<C: CommitControlPort, O: ObjectPort + TableObjectRead>(
    control: &mut C,
    objects: &mut O,
    loaded: &ValidatedConfiguration,
    run_id: &str,
) -> Result<Vec<TablePublication>, String> {
    publish_committed_through(control, objects, loaded, run_id).map(|(_, tables)| tables)
}

/// `publish_committed`, which also returns the run that committed the pointer the views were read from. Each
/// table's snapshot holds the view as of that pointer, so that run is the newest run the snapshots cover: the
/// events of the runs up to it may go out once every table published.
pub fn publish_committed_through<C: CommitControlPort, O: ObjectPort + TableObjectRead>(
    control: &mut C,
    objects: &mut O,
    loaded: &ValidatedConfiguration,
    run_id: &str,
) -> Result<(String, Vec<TablePublication>), String> {
    publish_committed_through_within(
        control,
        objects,
        loaded,
        run_id,
        AfterRunBudget::unbounded(),
    )
}

/// Publishes through the store a caller that passed none gets: Cloud Storage for a table of the `gs`
/// scheme. A table of another scheme, or a build without the `gcs` feature, leaves the publication
/// pending with a reason that names the cause.
#[cfg(feature = "gcs")]
fn publish_with_default_store<C: CommitControlPort>(
    control: &mut C,
    loaded: &ValidatedConfiguration,
    run_id: &str,
    budget: AfterRunBudget,
    settings: &TableSettings,
) -> Result<(String, Vec<TablePublication>), String> {
    if settings.scheme != LocationScheme::Gs {
        return Err(NO_STORE.to_owned());
    }
    let mut store = GcsObjectStore::new(settings.bucket.clone(), GoogleStorageClient::default());
    publish_committed_through_within(
        control,
        &mut budget.bound(&mut store),
        loaded,
        run_id,
        budget,
    )
}

/// The build has no default store: the publication is pending until a caller supplies one.
#[cfg(not(feature = "gcs"))]
fn publish_with_default_store<C: CommitControlPort>(
    _: &mut C,
    _: &ValidatedConfiguration,
    _: &str,
    _: AfterRunBudget,
    _: &TableSettings,
) -> Result<(String, Vec<TablePublication>), String> {
    Err(NO_STORE.to_owned())
}

/// [`publish_committed_through`] whose catalog calls end by `budget`. The caller bounds `control`
/// and `objects` itself.
fn publish_committed_through_within<C: CommitControlPort, O: ObjectPort + TableObjectRead>(
    control: &mut C,
    objects: &mut O,
    loaded: &ValidatedConfiguration,
    run_id: &str,
    budget: AfterRunBudget,
) -> Result<(String, Vec<TablePublication>), String> {
    let entry = PRE_RUN
        .lock()
        .ok()
        .and_then(|mut entries| entries.remove(run_id));
    let settings = settings(loaded)?;
    let targets = stream_targets(loaded, &settings)?;
    if targets.is_empty() {
        return Err("no selected stream".to_owned());
    }
    let pointer_path = runnel_core::commit::pointer_path(&loaded.pipeline_id);
    let stored = control
        .read(&pointer_path, TIMEOUT)
        .map_err(|error| format!("pointer read {error:?}"))?
        .ok_or("no committed pointer")?;
    let pointer = parse_pointer_object(&stored).map_err(|error| format!("pointer {error:?}"))?;
    let committing_run = committing_run_id(&pointer)
        .ok_or("no committed run in the pointer")?
        .to_owned();
    // A date-partitioned table takes the destination schema with the computed date column, and each
    // file names its partition day from its own path.
    let destination = runnel_core::destinations::destination_document(&loaded.destination_bytes)
        .ok_or("destination unreadable")?;
    let partition = match destination.get("date_partitioning") {
        Some(value) => Some(
            DatePartitionPolicy::from_configuration(value)
                .map_err(|_| "date_partitioning unreadable")?,
        ),
        None => None,
    };

    let (loaded_ids, carried) = match entry {
        Some(entry) => (entry.ids, entry.carried),
        None => (BTreeMap::new(), None),
    };
    // One catalog serves every stream's table: a REST catalog's token is fetched once.
    let mut catalog: Carried = match (&settings.catalog, carried) {
        (CatalogSettings::Rest { .. }, Some(catalog)) => catalog,
        (CatalogSettings::Rest { .. }, None) => return Err(NO_FIELD_IDS.to_owned()),
        (CatalogSettings::BigLake { uri, warehouse }, _) => biglake_production(uri, warehouse)?,
    };
    let attempt: String = run_id
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || *c == '-')
        .take(64)
        .collect();
    let attempt = if attempt.is_empty() {
        "run".to_owned()
    } else {
        attempt
    };
    let timestamp_ms = i64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| "clock before the epoch")?
            .as_millis(),
    )
    .unwrap_or(i64::MAX);
    let run = RunPublication {
        settings: &settings,
        destination: &destination,
        partition,
        snapshot_id: stored.generation,
        run_id: &committing_run,
        attempt,
        timestamp_ms,
    };
    let mut catalog = budget.bound(&mut *catalog);
    let tables: Vec<TablePublication> = targets
        .into_iter()
        .map(|target| {
            let outcome = publish_stream(
                &run,
                &pointer,
                control,
                objects,
                &mut catalog,
                &target,
                loaded_ids.get(&target.key),
                loaded,
            );
            TablePublication {
                table: target.table,
                outcome,
            }
        })
        .collect();
    Ok((committing_run, tables))
}

/// One stream's snapshot: its view from the pointer, its schema, its own field-ID check, its table.
#[allow(clippy::too_many_arguments)]
fn publish_stream<C: CommitControlPort, O: ObjectPort + TableObjectRead>(
    run: &RunPublication<'_>,
    pointer: &runnel_core::commit::CommitPointer,
    control: &mut C,
    objects: &mut O,
    catalog: &mut (dyn IcebergCatalog + Send),
    target: &StreamTarget,
    before: Option<&IcebergFieldIds>,
    loaded: &ValidatedConfiguration,
) -> Result<PublishOutcome, String> {
    let settings = run.settings;
    let view = pointer
        .streams
        .get(&target.key)
        .ok_or("selected stream missing from the pointer")?;
    let refs = view_objects(control, &loaded.pipeline_id, &target.key, view, TIMEOUT)
        .map_err(|error| format!("view {error:?}"))?;
    let json_schema = stream_table_schema(
        run.destination,
        settings,
        &target.name,
        run.partition.as_ref(),
    )?;
    let partitioned = run.partition.is_some();
    let files: Vec<IcebergDataFile> = refs
        .iter()
        .map(|object| -> Result<IcebergDataFile, String> {
            Ok(IcebergDataFile {
                path: format!(
                    "{}{}/{}",
                    settings.scheme.prefix(),
                    settings.bucket,
                    object.path
                ),
                record_count: i64::try_from(object.records).unwrap_or(i64::MAX),
                file_size_in_bytes: i64::try_from(object.bytes).unwrap_or(i64::MAX),
                partition_day: if partitioned {
                    Some(partition_day(&object.path)?)
                } else {
                    None
                },
            })
        })
        .collect::<Result<_, _>>()?;

    // The run wrote this stream's Parquet with the IDs its table had before the run. If the table's
    // IDs moved since, the files and the table disagree, so nothing is committed.
    let now = catalog
        .load_table(&settings.namespace, &target.table, TIMEOUT)
        .map_err(|error| format!("table {error:?}"))?
        .map(|table| IcebergFieldIds::from_metadata(&table.metadata))
        .unwrap_or_default();
    match before {
        Some(before) if *before == now => {}
        Some(_) => return Err("the table's schema changed during the run".to_owned()),
        None => return Err(NO_FIELD_IDS.to_owned()),
    }
    // Unknown text publishes as an append, as before the shared parser. A stream's own write mode
    // decides its table's operation.
    let write_mode = run
        .destination
        .pointer(&format!(
            "/stream_overrides/{}/write_mode",
            target.name.replace('~', "~0").replace('/', "~1")
        ))
        .and_then(Value::as_str)
        .unwrap_or(&settings.write_mode);
    let parsed_mode = WriteMode::parse(write_mode);
    let incremental_merge = run
        .destination
        .get("incremental_merge")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let diff = incremental_merge
        && !partitioned
        && parsed_mode == Some(WriteMode::AppendDeduped)
        && run
            .destination
            .get("compact_every_runs")
            .and_then(Value::as_u64)
            .unwrap_or(1)
            == 1;
    let operation = match parsed_mode {
        Some(WriteMode::AppendDeduped) if diff => "append",
        Some(WriteMode::Overwrite | WriteMode::OverwriteDeduped | WriteMode::AppendDeduped) => {
            "overwrite"
        }
        _ => "append",
    };
    // Tables of one template cannot share a location: each takes the document's location and its own
    // name. A plain table keeps the location as written.
    let mut lent = Lent {
        catalog,
        location: table_location(settings, target),
    };
    publish_snapshot(
        &mut lent,
        objects,
        &Publication {
            namespace: &settings.namespace,
            table: &target.table,
            json_schema: &json_schema,
            snapshot_id: run.snapshot_id,
            run_id: run.run_id,
            pipeline_id: &loaded.pipeline_id,
            timestamp_ms: run.timestamp_ms,
            operation,
            diff,
            files: &files,
            attempt: &run.attempt,
            partition_column: partitioned
                .then_some(runnel_core::date_partitioning::PARTITION_COLUMN),
            bucket: &settings.bucket,
            scheme: settings.scheme,
        },
        TIMEOUT,
    )
    .map_err(|error| error.code().to_owned())
}

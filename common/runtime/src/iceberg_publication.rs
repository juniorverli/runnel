//! Publishes a committed run's Iceberg snapshot to the table's catalog, and loads the table's field
//! IDs before the run so the run's Parquet uses them.
//!
//! The catalog is the document's own: `biglake` with Google's application default credentials, or a
//! generic `rest` catalog whose credential is a secret read when the run starts. A REST catalog opened
//! before the run is carried to the publication, so its OAuth2 token is fetched once per run. Nothing
//! here changes the commit pointer, so a credential rotated between the two reads is harmless: the
//! publication is idempotent.
//!
//! The snapshot is the stream's whole committed view, read from the commit pointer, so every
//! publication converges on the Runnel table: a retry writes nothing, and a publication that failed
//! is completed by the next successful run, which publishes the full view again. A failure does not
//! change the run's committed outcome, which stays succeeded; it is reported as pending.
//!
//! A plain `iceberg.table` is the table of the one selected stream. A `{stream}` template gives each
//! selected stream a table of its own in the namespace, with its own schema, field IDs and snapshot.
//! Streams publish in declaration order, and one stream's failure does not stop the others.
use crate::budget::AfterRunBudget;
use chrono::NaiveDate;
use runnel_core::ValidatedConfiguration;
use runnel_core::commit::{
    CommitControlPort, CommitPointer, RunManifest, TerminalStatus, WriteMode, parse_pointer_object,
    view_objects,
};
use runnel_core::date_partitioning::{DatePartitionPolicy, PartitionDate};
use runnel_core::execution::{ObjectPort, SecretPort};
use runnel_formats::ConfiguredRecordSink;
use runnel_formats::iceberg::{IcebergDataFile, IcebergFieldIds};
use runnel_gcp_auth::{GoogleAdcTokenProvider, GoogleTokenPort};
use runnel_gcs::GcsObjectStore;
use runnel_gcs::biglake_warehouse::biglake_project;
use runnel_gcs_client::GoogleStorageClient;
use runnel_iceberg::biglake::{biglake_catalog, biglake_http};
use runnel_iceberg::contract::{CatalogSettings, RestAuth, table_names, with_control_columns};
use runnel_iceberg::publish::{
    MaintenanceOutcome, Publication, PublishError, PublishOutcome, RelistReason,
    check_table_bucket, ensure_table, expire_snapshots, publish_snapshot,
};
use runnel_iceberg::rest::{
    BearerToken, CatalogAuth, CatalogExchange, CatalogHttpPort, NoAuth, OAuth2ClientCredentials,
    ReqwestCatalogHttp, RestCatalog, StaticBearer,
};
use runnel_iceberg::{
    CatalogError, CommitOutcome, IcebergCatalog, LoadedTable, TableObjectRead, TableSettings,
};
use serde_json::Value;
use std::collections::BTreeMap;
use std::sync::Mutex;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

const TIMEOUT: Duration = Duration::from_secs(120);
const SECRET_TIMEOUT: Duration = Duration::from_secs(30);
/// The largest secret text a REST catalog's credential may hold.
const MAX_CREDENTIAL_BYTES: usize = 16_384;
/// Credential failures name no value: each reads the same whatever the secret held.
const CREDENTIAL_INVALID: &str = "catalog credential invalid";
const CREDENTIAL_UNAVAILABLE: &str = "catalog credential unavailable";
const NO_CATALOG: &str = "no catalog was opened before the run";
const NO_FIELD_IDS: &str = "no field IDs were loaded before the run";

/// A REST catalog the run carries across its two catalog reads. The publication takes it as a trait
/// object, so the same value serves the pre-run table read and the post-commit publication.
pub type Carried = Box<dyn IcebergCatalog + Send>;

/// What a run's pre-run read leaves for its publication: each stream's field IDs by stream key, and
/// for REST the open catalog.
struct PreRun {
    ids: BTreeMap<String, IcebergFieldIds>,
    carried: Option<Carried>,
    /// The run each table's `main` snapshot records, from the same read: what the catalog already
    /// shows, so a run that commits nothing can tell whether a snapshot is still pending.
    main_runs: Vec<Option<String>>,
}

/// What each run loaded before it wrote, keyed by run ID, until its publication checks it.
static PRE_RUN: Mutex<BTreeMap<String, PreRun>> = Mutex::new(BTreeMap::new());

/// Where the table is and what it holds, from the destination document.
fn settings(loaded: &ValidatedConfiguration) -> Result<TableSettings, String> {
    let destination = runnel_core::destinations::destination_document(&loaded.destination_bytes)
        .ok_or_else(|| "destination unreadable".to_owned())?;
    TableSettings::from_destination(&destination)
}

/// One selected stream of an Iceberg run: where the pointer keeps it, which writer index and name it
/// has, and the table it publishes to.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StreamTarget {
    /// The stream's key in the commit pointer.
    pub key: String,
    /// The stream's index in the source, which the writer's columns are keyed by.
    pub source_index: usize,
    /// The stream's name: what `stream_schemas` and the table template are keyed by.
    pub name: String,
    pub table: String,
}

/// The code a refused table name carries. The registry names it as the identifier rule.
const TABLE_NAME_CODE: &str = "RNL-DESTINATION-ICEBERG-IDENTIFIER-INVALID";

/// The selected streams in declaration order, each with its table. A table name that cannot be made,
/// or that two streams share, is refused here, so the run stops before any request.
fn stream_targets(
    loaded: &ValidatedConfiguration,
    settings: &TableSettings,
) -> Result<Vec<StreamTarget>, String> {
    let discovered = loaded.plan.discover_streams_by_index();
    let streams = loaded.plan.selected_stream_descriptors();
    let names = streams
        .iter()
        .map(|stream| {
            discovered
                .get(&stream.source_index)
                .map(|stream| stream.name.clone())
                .ok_or_else(|| "selected stream unknown".to_owned())
        })
        .collect::<Result<Vec<_>, _>>()?;
    let tables = table_names(&settings.table, &names)
        .map_err(|error| format!("{TABLE_NAME_CODE} at /iceberg/table: {}", error.message()))?;
    Ok(streams
        .into_iter()
        .zip(names)
        .zip(tables)
        .map(|((stream, name), table)| StreamTarget {
            key: stream.stream_key,
            source_index: stream.source_index,
            name,
            table,
        })
        .collect())
}

/// Opens a run's REST catalog before the run starts, with its credential read and parsed. `None` for
/// any other destination; BigLake opens its catalog when the run reads the table. A table name that
/// cannot be made fails here, before the run asks anything of the source or the object store.
pub fn prepare_catalog(
    loaded: &ValidatedConfiguration,
    secrets: &mut impl SecretPort,
) -> Result<Option<Carried>, String> {
    prepare_catalog_with(loaded, secrets, ReqwestCatalogHttp::default())
}

/// `prepare_catalog` over the given transport. Production passes the hardened reqwest port.
pub fn prepare_catalog_with<H>(
    loaded: &ValidatedConfiguration,
    secrets: &mut impl SecretPort,
    http: H,
) -> Result<Option<Carried>, String>
where
    H: CatalogHttpPort + Send + 'static,
{
    if !runnel_iceberg::declares_iceberg_table(&loaded.destination_bytes) {
        return Ok(None);
    }
    let settings = settings(loaded)?;
    stream_targets(loaded, &settings)?;
    let CatalogSettings::Rest {
        uri,
        warehouse,
        auth,
    } = &settings.catalog
    else {
        return Ok(None);
    };
    let auth = credential(secrets, auth)?;
    let catalog = RestCatalog::new(uri, warehouse.as_deref(), http, auth)
        .map_err(|error| format!("catalog {error:?}"))?;
    let carried: Carried = Box::new(catalog);
    Ok(Some(carried))
}

/// The date partition policy of the destination, or `None` for a destination that does not partition.
fn date_partition_policy(destination: &Value) -> Result<Option<DatePartitionPolicy>, String> {
    match destination.get("date_partitioning") {
        Some(value) => DatePartitionPolicy::from_configuration(value)
            .map(Some)
            .map_err(|_| "date_partitioning unreadable".to_owned()),
        None => Ok(None),
    }
}

/// The JSON schema of one stream's table, as the run's sink writes its records: the stream's own schema when the
/// destination has one for its name, else the destination's; the partition day when the destination partitions;
/// and the control columns of the destination's column profile. The run and the publication both use it, so the
/// table the run creates and the table the publication commits to have one schema.
fn stream_table_schema(
    destination: &Value,
    settings: &TableSettings,
    stream_name: &str,
    partition: Option<&DatePartitionPolicy>,
) -> Result<Value, String> {
    let stream_schema = destination
        .get("stream_schemas")
        .and_then(|schemas| schemas.get(stream_name))
        .unwrap_or(&settings.schema);
    let json_schema = match partition {
        Some(policy) => policy
            .output_schema(stream_schema)
            .map_err(|_| "date partition schema".to_owned())?,
        None => stream_schema.clone(),
    };
    Ok(with_control_columns(&json_schema))
}

/// The location a stream's table is created at: the document's `table_location` for a plain table, and that
/// location's child named after the table for a template's table. `None` when the document gives none.
fn table_location(settings: &TableSettings, target: &StreamTarget) -> Option<String> {
    match (&settings.table_location, settings.table == target.table) {
        (Some(location), true) => Some(location.clone()),
        (Some(location), false) => Some(format!(
            "{}/{}",
            location.trim_end_matches('/'),
            target.table
        )),
        (None, _) => None,
    }
}

/// The field IDs each selected stream's Parquet must use: its own table's, when the destination is an
/// Iceberg table, keyed by stream key. The IDs, and the REST catalog the run opened, are kept for the
/// run's publication to check. The catalog is opened once and reads one table per stream. `None` for
/// any other destination.
pub fn pre_run_field_ids(
    loaded: &ValidatedConfiguration,
    run_id: &str,
    prepared: Option<Carried>,
) -> Result<Option<BTreeMap<String, IcebergFieldIds>>, String> {
    pre_run_field_ids_within(loaded, run_id, prepared, AfterRunBudget::unbounded())
}

/// [`pre_run_field_ids`] whose catalog calls end by `budget`: the catalog it opens itself (a BigLake
/// one) is bounded like a catalog the caller passes in, so no call outlasts the lease the caller has.
pub fn pre_run_field_ids_within(
    loaded: &ValidatedConfiguration,
    run_id: &str,
    prepared: Option<Carried>,
    budget: AfterRunBudget,
) -> Result<Option<BTreeMap<String, IcebergFieldIds>>, String> {
    pre_run_field_ids_opening(loaded, run_id, prepared, budget, &biglake_production)
}

/// [`pre_run_field_ids_within`] over `open`, which opens the BigLake catalog of the destination.
pub(crate) fn pre_run_field_ids_opening(
    loaded: &ValidatedConfiguration,
    run_id: &str,
    prepared: Option<Carried>,
    budget: AfterRunBudget,
    open: &dyn Fn(&str, &str) -> Result<Carried, String>,
) -> Result<Option<BTreeMap<String, IcebergFieldIds>>, String> {
    if !runnel_iceberg::declares_iceberg_table(&loaded.destination_bytes) {
        return Ok(None);
    }
    let settings = settings(loaded)?;
    let targets = stream_targets(loaded, &settings)?;
    let (mut catalog, rest) = match (&settings.catalog, prepared) {
        (CatalogSettings::Rest { .. }, Some(catalog)) => (catalog, true),
        (CatalogSettings::Rest { .. }, None) => return Err(NO_CATALOG.to_owned()),
        (CatalogSettings::BigLake { uri, warehouse }, _) => {
            let opened = open(uri, warehouse)?;
            (Box::new(budget.bound(opened)) as Carried, false)
        }
    };
    // A table that does not exist yet is created here, before the run writes anything, so the run's Parquet
    // takes the field IDs the catalog holds for the table. A run that fails after this leaves an empty table,
    // which the next run loads and appends to.
    let destination = runnel_core::destinations::destination_document(&loaded.destination_bytes)
        .ok_or("destination unreadable")?;
    let partition = date_partition_policy(&destination)?;
    let mut ids = BTreeMap::new();
    let mut main_runs = Vec::with_capacity(targets.len());
    for target in &targets {
        let json_schema =
            stream_table_schema(&destination, &settings, &target.name, partition.as_ref())?;
        let partition_column = partition
            .as_ref()
            .map(|_| runnel_core::date_partitioning::PARTITION_COLUMN);
        let mut lent = Lent {
            catalog: &mut *catalog,
            location: table_location(&settings, target),
        };
        let table = ensure_table(
            &mut lent,
            &settings.namespace,
            &target.table,
            &json_schema,
            partition_column,
            TIMEOUT,
        )
        .map_err(|error| format!("table {}", error.code()))?;
        // Before the run writes a data file: its publication could not reach a table in another bucket.
        check_table_bucket(&table, &settings.bucket)
            .map_err(|error| format!("table {}", error.code()))?;
        ids.insert(
            target.key.clone(),
            IcebergFieldIds::from_metadata(&table.metadata),
        );
        main_runs.push(runnel_iceberg::publish::main_run_id(&table.metadata));
    }
    let carried = rest.then_some(catalog);
    PRE_RUN
        .lock()
        .map_err(|_| "field ID registry poisoned".to_owned())?
        .insert(
            run_id.to_owned(),
            PreRun {
                ids: ids.clone(),
                carried,
                main_runs,
            },
        );
    Ok(Some(ids))
}

/// Loads the field IDs of each selected stream's table and gives them to the run's sink. A plain table
/// is the one stream's table, and its IDs reach the sink as they always did. A template's tables each
/// give their IDs to their own stream's columns only. A destination without an Iceberg table keeps
/// its sink.
pub fn with_pre_run_field_ids<O: ObjectPort>(
    sink: ConfiguredRecordSink<O>,
    loaded: &ValidatedConfiguration,
    run_id: &str,
    prepared: Option<Carried>,
) -> Result<ConfiguredRecordSink<O>, String> {
    let Some(mut ids) = pre_run_field_ids(loaded, run_id, prepared)? else {
        return Ok(sink);
    };
    let settings = settings(loaded)?;
    let targets = stream_targets(loaded, &settings)?;
    let sink_error = |error| format!("sink {error:?}");
    if !settings.table.contains('{') {
        let target = targets.first().ok_or("no selected stream")?;
        return sink
            .with_iceberg_field_ids(ids.remove(&target.key))
            .map_err(sink_error);
    }
    let by_index = targets
        .iter()
        .filter_map(|target| {
            ids.remove(&target.key)
                .map(|table_ids| (target.source_index, table_ids))
        })
        .collect();
    sink.with_iceberg_field_ids_by_stream(by_index)
        .map_err(sink_error)
}

/// Whether a run that committed nothing (an idle run) has a snapshot to publish for an earlier run:
/// a table its pre-run read found at another run than `newest_committed_run`, the run whose commit
/// the pointer shows. Decided from that read, with no other request. `false` for a run that read no
/// table before it ran (no Iceberg table); `true` when the newest committed run is not known.
pub fn pending_for_idle(run_id: &str, newest_committed_run: Option<&str>) -> bool {
    PRE_RUN.lock().ok().is_some_and(|entries| {
        entries.get(run_id).is_some_and(|entry| {
            newest_committed_run.is_none()
                || entry
                    .main_runs
                    .iter()
                    .any(|main| main.as_deref() != newest_committed_run)
        })
    })
}

/// Drops what a run read before it ran, when it publishes nothing.
pub fn forget_pre_run(run_id: &str) {
    if let Ok(mut entries) = PRE_RUN.lock() {
        entries.remove(run_id);
    }
}

/// One table's publication, by the table's name.
#[derive(Debug)]
pub struct TablePublication {
    pub table: String,
    pub outcome: Result<PublishOutcome, String>,
}

/// The line a table's outcome prints. It names the table and the reason class, no value.
pub fn outcome_line(publication: &TablePublication) -> String {
    let table = &publication.table;
    match &publication.outcome {
        Ok(PublishOutcome::Published { .. }) => {
            format!("iceberg table {table}: snapshot published")
        }
        Ok(PublishOutcome::AlreadyPublished) => {
            format!("iceberg table {table}: snapshot already published")
        }
        Err(reason) => format!(
            "iceberg table {table}: publication pending ({reason}); the next successful run publishes the full view"
        ),
    }
}

/// The event a publication that listed every live file emits, with the reason it did. A full listing writes
/// every file of the table again, so an operator alerts on the unplanned reasons. The event names the run,
/// because only the run ID finds the run that fell back.
pub fn listing_event(run_id: &str, table: &str, reason: RelistReason) -> serde_json::Value {
    let severity = if reason == RelistReason::CarryLimit {
        "INFO"
    } else {
        "WARNING"
    };
    serde_json::json!({
        "severity": severity,
        "message": "runnel_iceberg_full_listing",
        "run_id": run_id,
        "table": table,
        "reason": reason.code(),
    })
}

/// The run that committed the pointer's current generation: the newest history entry, because every commit
/// appends one. A publication records this run, not the one that happens to publish, which can differ when
/// another run committed after it.
fn committing_run_id(pointer: &CommitPointer) -> Option<&str> {
    pointer
        .history
        .last()
        .map(|committed| committed.run_id.as_str())
}

/// What the publication after a commit leaves for the run: whether the catalog holds the run's data,
/// which the run's events wait for, and one `runnel_iceberg_full_listing` event per publication that
/// listed every file, for the caller to log.
pub struct AfterCommit {
    pub durable: bool,
    /// The newest run the snapshots cover, when every table published. The run's events go out only through
    /// this run, so a later run's events wait for its own snapshot. `None` when no snapshot was needed, or when
    /// a table is still pending.
    pub durable_through: Option<String>,
    pub listing_events: Vec<serde_json::Value>,
    /// One `runnel_iceberg_publication_pending` event per table whose snapshot is not in the catalog.
    pub pending_events: Vec<serde_json::Value>,
    /// The reason the first pending snapshot names. The run's events log it while they wait.
    #[cfg_attr(not(feature = "events"), allow(dead_code))]
    pub pending_reason: Option<String>,
    /// How many tables took a new snapshot.
    pub published: usize,
}

/// The event a table whose snapshot is not in the catalog logs: the run's events wait for it. `table` is
/// absent when the whole publication failed before any table was read. `reason` is the reason class the
/// publication names, with no value.
pub fn pending_event(run_id: &str, table: Option<&str>, reason: &str) -> serde_json::Value {
    serde_json::json!({
        "severity": "WARNING",
        "message": "runnel_iceberg_publication_pending",
        "run_id": run_id,
        "table": table,
        "reason": reason,
    })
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
        None::<&mut GcsObjectStore>,
        budget,
    )
}

/// [`publish_after_commit`] using caller-supplied `objects` (tests inject an in-memory object store;
/// `None` opens `GcsObjectStore` for the table's bucket).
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
            pending_events: vec![pending_event(
                run_id,
                None,
                crate::flat_parts::BUDGET_EXHAUSTED,
            )],
            pending_reason: Some(crate::flat_parts::BUDGET_EXHAUSTED.to_owned()),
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
            let mut store =
                GcsObjectStore::new(settings.bucket.clone(), GoogleStorageClient::default());
            publish_committed_through_within(
                &mut control,
                &mut budget.bound(&mut store),
                loaded,
                run_id,
                budget,
            )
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
    let pointer_path = runnel_core::commit::pointer_path(&loaded.connection_id);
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
    let refs = view_objects(control, &loaded.connection_id, &target.key, view, TIMEOUT)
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
                path: format!("gs://{}/{}", settings.bucket, object.path),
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
            connection_id: &loaded.connection_id,
            timestamp_ms: run.timestamp_ms,
            operation,
            diff,
            files: &files,
            attempt: &run.attempt,
            partition_column: partitioned
                .then_some(runnel_core::date_partitioning::PARTITION_COLUMN),
            bucket: &settings.bucket,
        },
        TIMEOUT,
    )
    .map_err(|error| error.code().to_owned())
}

/// What `runnel iceberg maintain` did: one line per table, and the code of every table the catalog or
/// the table's state refused.
#[derive(Debug, Default)]
pub struct MaintenanceReport {
    pub lines: Vec<String>,
    pub refused: Vec<&'static str>,
}

/// Expires the old snapshot references of every table the destination publishes, keeping `main` and the
/// newest `retain` snapshots. It opens the catalog the way a run does, with the run's credential, and it
/// returns one line per table. A table with nothing to expire is reported and nothing is committed for it.
pub fn maintain_destination(
    loaded: &ValidatedConfiguration,
    secrets: &mut impl SecretPort,
    retain: usize,
) -> Result<MaintenanceReport, String> {
    maintain_destination_with(loaded, secrets, ReqwestCatalogHttp::default(), retain)
}

/// `maintain_destination` over the given transport. Production passes the hardened reqwest port.
pub fn maintain_destination_with<H>(
    loaded: &ValidatedConfiguration,
    secrets: &mut impl SecretPort,
    http: H,
    retain: usize,
) -> Result<MaintenanceReport, String>
where
    H: CatalogHttpPort + Send + 'static,
{
    if !runnel_iceberg::declares_iceberg_table(&loaded.destination_bytes) {
        return Err("the destination does not declare table: iceberg".to_owned());
    }
    let settings = settings(loaded)?;
    let targets = stream_targets(loaded, &settings)?;
    let mut catalog: Carried = match (
        &settings.catalog,
        prepare_catalog_with(loaded, secrets, http)?,
    ) {
        (_, Some(catalog)) => catalog,
        (CatalogSettings::BigLake { uri, warehouse }, None) => biglake_production(uri, warehouse)?,
        (CatalogSettings::Rest { .. }, None) => return Err(NO_CATALOG.to_owned()),
    };
    let mut report = MaintenanceReport::default();
    // A refused table does not stop the run: the tables after it still get their expiry, and the
    // caller exits non-zero at the end for the refusals.
    for target in &targets {
        let outcome = expire_snapshots(
            &mut *catalog,
            &settings.namespace,
            &target.table,
            retain,
            TIMEOUT,
        );
        report.lines.push(match &outcome {
            Ok(outcome) => maintenance_line(&target.table, outcome),
            Err(error) => format!("iceberg table {}: refused ({})", target.table, error.code()),
        });
        if let Err(error) = outcome {
            report.refused.push(error.code());
        }
    }
    Ok(report)
}

/// The line a table's expiry prints. It names the table and the number of references removed, no value.
fn maintenance_line(table: &str, outcome: &MaintenanceOutcome) -> String {
    match outcome {
        MaintenanceOutcome::Unchanged => format!("iceberg table {table}: no snapshot to expire"),
        MaintenanceOutcome::NotPublished => {
            format!("iceberg table {table}: warning: not published yet, nothing to expire")
        }
        MaintenanceOutcome::Expired { removed, .. } => {
            format!("iceberg table {table}: expired {removed} snapshot references")
        }
    }
}

/// The partition day of an object path: the day of its one `partition_date=` segment. A path without
/// exactly one such segment, or with a date that is not canonical, fails the publication as `Invalid`.
fn partition_day(path: &str) -> Result<i32, String> {
    let invalid = || PublishError::Invalid.code().to_owned();
    let mut segments = path
        .split('/')
        .filter(|segment| segment.starts_with("partition_date="));
    let (Some(segment), None) = (segments.next(), segments.next()) else {
        return Err(invalid());
    };
    let date = PartitionDate::parse_path_segment(segment).ok_or_else(invalid)?;
    let day = NaiveDate::parse_from_str(&date.column_value(), "%Y-%m-%d").map_err(|_| invalid())?;
    let epoch = NaiveDate::from_ymd_opt(1970, 1, 1).ok_or_else(invalid)?;
    i32::try_from((day - epoch).num_days()).map_err(|_| invalid())
}

/// The BigLake catalog of a document, authenticated by Google's application default credentials.
fn biglake_production(uri: &str, warehouse: &str) -> Result<Carried, String> {
    let project = biglake_project(warehouse).ok_or("warehouse is not a BigLake catalog")?;
    let http = biglake_http(project).map_err(|error| format!("catalog {error:?}"))?;
    open_biglake(uri, warehouse, http, GoogleAdcTokenProvider::default())
}

/// The BigLake catalog over the given transport and token. Production passes the ADC token; tests
/// pass fakes.
pub fn open_biglake<H, T>(uri: &str, warehouse: &str, http: H, token: T) -> Result<Carried, String>
where
    H: CatalogHttpPort + Send + 'static,
    T: GoogleTokenPort + Send + 'static,
{
    let catalog = biglake_catalog(uri, warehouse, http, token)
        .map_err(|error| format!("catalog {error:?}"))?;
    let carried: Carried = Box::new(catalog);
    Ok(carried)
}

/// The REST catalog's authentication, with its secret read and parsed.
fn credential(secrets: &mut impl SecretPort, auth: &RestAuth) -> Result<ConfiguredAuth, String> {
    Ok(match auth {
        RestAuth::None => ConfiguredAuth::None(NoAuth),
        RestAuth::Bearer { credentials_ref } => {
            let mut fields = secret_fields(&read_secret(secrets, credentials_ref)?, &["token"])?;
            let token = BearerToken::new(take(&mut fields, "token")?)
                .map_err(|_| CREDENTIAL_INVALID.to_owned())?;
            ConfiguredAuth::Bearer(StaticBearer::new(token))
        }
        RestAuth::OAuth2 {
            credentials_ref,
            scope,
            token_uri,
        } => {
            let mut fields = secret_fields(
                &read_secret(secrets, credentials_ref)?,
                &["client_id", "client_secret"],
            )?;
            let auth = OAuth2ClientCredentials::new(
                take(&mut fields, "client_id")?,
                take(&mut fields, "client_secret")?,
                scope.clone(),
                token_uri.clone(),
            )
            .map_err(|_| CREDENTIAL_INVALID.to_owned())?;
            ConfiguredAuth::OAuth2(auth)
        }
    })
}

/// The secret text a reference names, read as the document wrote it. No version is pinned.
fn read_secret(secrets: &mut impl SecretPort, reference: &str) -> Result<String, String> {
    secrets
        .access(reference, SECRET_TIMEOUT)
        .map(|secret| secret.value)
        .map_err(|_| CREDENTIAL_UNAVAILABLE.to_owned())
}

/// The string fields of a strict JSON secret. The secret must hold exactly `names`: an unknown field,
/// a missing one, a non-string value or a duplicate key is refused.
fn secret_fields(secret: &str, names: &[&str]) -> Result<BTreeMap<String, String>, String> {
    let invalid = || CREDENTIAL_INVALID.to_owned();
    if secret.len() > MAX_CREDENTIAL_BYTES {
        return Err(invalid());
    }
    let parsed = runnel_core::parse_strict_json(secret.as_bytes()).map_err(|_| invalid())?;
    let object = parsed
        .as_object()
        .filter(|object| object.len() == names.len())
        .ok_or_else(invalid)?;
    names
        .iter()
        .map(|name| {
            object
                .get(*name)
                .and_then(Value::as_str)
                .map(|value| ((*name).to_owned(), value.to_owned()))
                .ok_or_else(invalid)
        })
        .collect()
}

fn take(fields: &mut BTreeMap<String, String>, name: &str) -> Result<String, String> {
    fields
        .remove(name)
        .ok_or_else(|| CREDENTIAL_INVALID.to_owned())
}

/// The authentication a REST catalog declares, with its credential already read.
enum ConfiguredAuth {
    None(NoAuth),
    Bearer(StaticBearer),
    OAuth2(OAuth2ClientCredentials),
}

impl CatalogAuth for ConfiguredAuth {
    fn bearer(
        &mut self,
        exchange: &mut dyn CatalogExchange,
        timeout: Duration,
    ) -> Result<Option<BearerToken>, CatalogError> {
        match self {
            Self::None(auth) => auth.bearer(exchange, timeout),
            Self::Bearer(auth) => auth.bearer(exchange, timeout),
            Self::OAuth2(auth) => auth.bearer(exchange, timeout),
        }
    }

    fn invalidate(&mut self) {
        match self {
            Self::None(auth) => auth.invalidate(),
            Self::Bearer(auth) => auth.invalidate(),
            Self::OAuth2(auth) => auth.invalidate(),
        }
    }

    fn retries_unauthorized(&self) -> bool {
        match self {
            Self::None(auth) => auth.retries_unauthorized(),
            Self::Bearer(auth) => auth.retries_unauthorized(),
            Self::OAuth2(auth) => auth.retries_unauthorized(),
        }
    }
}

/// A boxed catalog lent to the generic publication, which takes a sized catalog. It also gives a new
/// table the location the document names; the publication itself passes none.
struct Lent<'a, 'b> {
    catalog: &'a mut (dyn IcebergCatalog + Send + 'b),
    location: Option<String>,
}

impl IcebergCatalog for Lent<'_, '_> {
    fn ensure_namespace(&mut self, namespace: &str, timeout: Duration) -> Result<(), CatalogError> {
        self.catalog.ensure_namespace(namespace, timeout)
    }

    fn load_table(
        &mut self,
        namespace: &str,
        table: &str,
        timeout: Duration,
    ) -> Result<Option<LoadedTable>, CatalogError> {
        self.catalog.load_table(namespace, table, timeout)
    }

    fn create_table(
        &mut self,
        namespace: &str,
        table: &str,
        location: Option<&str>,
        schema: &Value,
        partition_spec: &Value,
        timeout: Duration,
    ) -> Result<LoadedTable, CatalogError> {
        let location = self.location.as_deref().or(location);
        self.catalog
            .create_table(namespace, table, location, schema, partition_spec, timeout)
    }

    fn commit(
        &mut self,
        namespace: &str,
        table: &str,
        requirements: Vec<Value>,
        updates: Vec<Value>,
        timeout: Duration,
    ) -> Result<CommitOutcome, CatalogError> {
        self.catalog
            .commit(namespace, table, requirements, updates, timeout)
    }
}

#[cfg(test)]
#[path = "../tests/unit/iceberg_publication/tests.rs"]
mod tests;

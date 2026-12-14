//! What a run reads before it writes: each selected stream's table is loaded, or created when the
//! catalog does not hold it yet, so the run's Parquet takes the field IDs the catalog has for the
//! table. The IDs, and the REST catalog the run opened, are kept for the run's publication to check.
//!
//! A table that does not exist yet is created here, before the run writes anything. A run that fails
//! after this leaves an empty table, which the next run loads and appends to.
use super::catalog::{Lent, biglake_production};
use super::table::{
    date_partition_policy, settings, stream_table_schema, stream_targets, table_location,
};
use super::{Carried, TIMEOUT};
use crate::budget::AfterRunBudget;
use runnel_core::ValidatedConfiguration;
use runnel_core::execution::ObjectPort;
use runnel_formats::ConfiguredRecordSink;
use runnel_formats::iceberg::IcebergFieldIds;
use runnel_iceberg::contract::CatalogSettings;
use runnel_iceberg::publish::{check_table_bucket, ensure_table};
use std::collections::BTreeMap;
use std::sync::Mutex;

pub(super) const NO_CATALOG: &str = "no catalog was opened before the run";
pub(super) const NO_FIELD_IDS: &str = "no field IDs were loaded before the run";

/// What a run's pre-run read leaves for its publication: each stream's field IDs by stream key, and
/// for REST the open catalog.
pub(super) struct PreRun {
    pub(super) ids: BTreeMap<String, IcebergFieldIds>,
    pub(super) carried: Option<Carried>,
    /// The run each table's `main` snapshot records, from the same read: what the catalog already
    /// shows, so a run that commits nothing can tell whether a snapshot is still pending.
    pub(super) main_runs: Vec<Option<String>>,
}

/// What each run loaded before it wrote, keyed by run ID, until its publication checks it.
pub(super) static PRE_RUN: Mutex<BTreeMap<String, PreRun>> = Mutex::new(BTreeMap::new());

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
        check_table_bucket(&table, settings.scheme, &settings.bucket)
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

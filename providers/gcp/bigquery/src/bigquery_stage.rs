//! BigQuery staging while a run extracts: the tables a stream publishes through, provisioned
//! once, and the rows staged into them batch by batch.
//!
//! A publication reads only staging tables, so rows may reach them as soon as they are
//! mapped. Staging early is what keeps the destination's memory at one batch instead of the
//! run. Nothing staged here is visible at a target table until the fenced publication job
//! runs; a run that fails first leaves attempt tables that expire with the run's retention.
use crate::bigquery_control::{BigQueryStreamCommit, BigQueryTableRef};
use crate::bigquery_planner::{DestinationConfig, QueryPlan};
use crate::bigquery_publication::supervise_control_timeout;
use crate::bigquery_rest::{BigQueryApiError, BigQueryHttpPort, BigQueryRestClient};
use chrono::{DateTime, Utc};
use runnel_core::commit::{
    CommitControlPort, CommitError, CommitPointer, SourceSyncMode, parse_pointer_object,
};
use runnel_core::execution::SelectedStreamDescriptor;
use runnel_gcp_auth::GoogleTokenPort;
use serde_json::Value;
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::rc::Rc;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

// Crash-orphaned attempt tables are reclaimed seven days after their durable run claim.
const BIGQUERY_STAGING_RETENTION: Duration = Duration::from_secs(7 * 24 * 60 * 60);

/// What names a run's staging objects: the tables, load objects and load jobs of an attempt.
#[derive(Clone, Debug)]
pub(crate) struct StageIds {
    pub(crate) control_scope: String,
    pub(crate) connection_id: String,
    pub(crate) run_id: String,
    pub(crate) attempt_id: String,
}

impl StageIds {
    pub(crate) fn of(identity: &crate::BigQueryRunIdentity<'_>) -> Self {
        Self {
            control_scope: identity.control_scope.to_owned(),
            connection_id: identity.connection_id.to_owned(),
            run_id: identity.run_id.to_owned(),
            attempt_id: identity.attempt_id.to_owned(),
        }
    }
}

/// One batch of a stream's rows. `first_ordinal` is the stream's row number of its first row,
/// the same on a retry, so insert IDs, load objects and load jobs are deterministic.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct StageBatch {
    pub(crate) index: u64,
    pub(crate) first_ordinal: u64,
}

/// A time window: wall-clock `base_now` at the Instant `started`, and how long the staging may
/// take from it. The control store supervises the lease against it.
#[derive(Clone, Copy, Debug)]
pub(crate) struct StageWindow {
    pub(crate) base_now: DateTime<Utc>,
    pub(crate) started: Instant,
    pub(crate) timeout: Duration,
}

impl StageWindow {
    pub(crate) fn remaining(&self) -> Result<Duration, BigQueryApiError> {
        self.timeout
            .checked_sub(self.started.elapsed())
            .filter(|remaining| !remaining.is_zero())
            .ok_or(BigQueryApiError::Deadline)
    }

    /// The time left, bounded by the lease the store supervises.
    pub(crate) fn supervised(
        &self,
        store: &mut impl CommitControlPort,
    ) -> Result<Duration, BigQueryApiError> {
        supervise_control_timeout(store, self.base_now, self.started, self.remaining()?)
    }
}

pub(crate) fn source_mode_label(mode: SourceSyncMode) -> &'static str {
    match mode {
        SourceSyncMode::FullRefresh => "full_refresh",
        SourceSyncMode::Incremental => "incremental",
    }
}

/// The tables and query plan of one selected stream, fixed by the run's identity.
#[derive(Clone, Debug)]
pub(crate) struct StreamStage {
    pub(crate) stream_key: String,
    pub(crate) staging: String,
    pub(crate) plan: QueryPlan,
    pub(crate) primary_keys: Vec<String>,
}

impl StreamStage {
    pub(crate) fn new(
        config: &DestinationConfig,
        ids: &StageIds,
        source_mode: SourceSyncMode,
        stream_key: &str,
        primary_keys: &[String],
        cursor_field: Option<&str>,
    ) -> Result<Self, BigQueryApiError> {
        let staging = config
            .staging_table_for_attempt(&ids.run_id, &ids.attempt_id, stream_key)
            .map_err(|_| BigQueryApiError::InvalidRequest)?;
        let plan = config
            .plan_scoped_stream(
                &ids.control_scope,
                &ids.connection_id,
                source_mode_label(source_mode),
                stream_key,
                &staging,
                primary_keys,
                cursor_field,
            )
            .map_err(|_| BigQueryApiError::InvalidRequest)?;
        Ok(Self {
            stream_key: stream_key.to_owned(),
            staging,
            plan,
            primary_keys: primary_keys.to_vec(),
        })
    }
}

/// How the lease holder's staging tables are owned and when they expire, and whether the
/// stream's committed target may take the optional columns of this run's identity.
pub(crate) struct Provisioning<'a> {
    pub(crate) config: &'a DestinationConfig,
    pub(crate) owner_label: &'a str,
    pub(crate) staging_expiration: &'a str,
    /// Set only for a stream whose evolution the core proved additive (see
    /// `bigquery_publication::additive_target_flags`). Staging tables never take it.
    pub(crate) allow_additive_target: bool,
}

pub(crate) fn staging_expiration_time(
    created_at: DateTime<Utc>,
) -> Result<String, BigQueryApiError> {
    let retention = chrono::Duration::from_std(BIGQUERY_STAGING_RETENTION)
        .map_err(|_| BigQueryApiError::InvalidRequest)?;
    created_at
        .checked_add_signed(retention)
        .map(|expires_at| expires_at.timestamp_millis().to_string())
        .ok_or(BigQueryApiError::InvalidRequest)
}

/// Read the connection pointer held by this run's active lease: the generation it was read at
/// and the pointer. The pointer format and run identity are checked; a lease renewal during the
/// run can move the generation, and the fence belongs to the coordinator.
pub(crate) fn read_active_pointer(
    store: &mut impl CommitControlPort,
    connection_id: &str,
    run: (&str, &str, &str),
    timeout: Duration,
) -> Result<(u64, CommitPointer), BigQueryApiError> {
    let (run_id, attempt_id, owner) = run;
    let path = runnel_core::commit::pointer_path(connection_id);
    let object = store
        .read(&path, timeout)
        .map_err(|_| BigQueryApiError::ControlStore)?
        .ok_or(BigQueryApiError::ControlStore)?;
    let pointer = parse_pointer_object(&object).map_err(|_| BigQueryApiError::ControlStore)?;
    if !pointer.active_run.as_ref().is_some_and(|active| {
        active.run_id == run_id && active.attempt_id == attempt_id && active.owner == owner
    }) {
        return Err(BigQueryApiError::ControlStore);
    }
    Ok((object.generation, pointer))
}

pub(crate) fn active_run_created_at(
    pointer: &CommitPointer,
) -> Result<DateTime<Utc>, BigQueryApiError> {
    pointer
        .active_run
        .as_ref()
        .and_then(|active| active.created_at)
        .ok_or(BigQueryApiError::ControlStore)
}

/// Refuse a stream whose committed table differs in any field (project, dataset, or table)
/// from its derived connection-scoped target. Continuing would keep the cursor while silently
/// switching the stream to a new, empty table. The only adoption step is `state reset`, which
/// drops the committed table reference together with the cursor.
pub(crate) fn ensure_committed_targets_match(
    pointer: &CommitPointer,
    proposed_streams: &BTreeMap<String, BigQueryStreamCommit>,
) -> Result<(), BigQueryApiError> {
    ensure_targets_match(
        pointer,
        proposed_streams
            .iter()
            .map(|(stream, proposed)| (stream, &proposed.target)),
    )
}

/// [`ensure_committed_targets_match`] for targets not yet part of a proposed commit.
pub(crate) fn ensure_targets_match<'a>(
    pointer: &CommitPointer,
    mut proposed: impl Iterator<Item = (&'a String, &'a BigQueryTableRef)>,
) -> Result<(), BigQueryApiError> {
    if proposed.any(|(stream, target)| {
        pointer
            .external_streams
            .get(stream)
            .is_some_and(|committed| committed.target != *target)
    }) {
        return Err(BigQueryApiError::TableAdoptionRequired);
    }
    Ok(())
}

impl<H, A> BigQueryRestClient<H, A>
where
    H: BigQueryHttpPort,
    A: GoogleTokenPort,
{
    /// Validate dataset metadata access and `jobs.create` before any table is provisioned or
    /// row is staged. A retry with a durable query intent already passed this boundary.
    pub(crate) fn check_dataset_access(
        &mut self,
        store: &mut impl CommitControlPort,
        config: &DestinationConfig,
        streams: &[&StreamStage],
        window: StageWindow,
        is_cancelled: &dyn Fn() -> bool,
    ) -> Result<(), BigQueryApiError> {
        let mut datasets = BTreeMap::<(String, String), Vec<String>>::new();
        for stream in streams {
            datasets
                .entry((
                    stream.plan.target.project.clone(),
                    stream.plan.target.dataset.clone(),
                ))
                .or_default()
                .push(stream.plan.target.table.clone());
        }
        for ((project, dataset), tables) in datasets {
            if is_cancelled() {
                return Err(BigQueryApiError::Cancelled);
            }
            let table_names = tables
                .iter()
                .map(|table| format!("'{table}'"))
                .collect::<Vec<_>>()
                .join(", ");
            let query = format!(
                "SELECT table_name FROM `{project}`.`{dataset}`.INFORMATION_SCHEMA.TABLE_OPTIONS WHERE option_name = 'labels' AND table_name IN ({table_names}) LIMIT 1"
            );
            let remaining = window.supervised(store)?;
            self.dry_run_query(&project, &config.location, &query, remaining)?;
        }
        Ok(())
    }

    /// Create (or verify) the stream's permanent target table.
    pub(crate) fn provision_target(
        &mut self,
        store: &mut impl CommitControlPort,
        provisioning: &Provisioning<'_>,
        stream: &StreamStage,
        window: StageWindow,
        is_cancelled: &dyn Fn() -> bool,
    ) -> Result<(), BigQueryApiError> {
        let target_definition = provisioning
            .config
            .table_definition(&stream.primary_keys)
            .map_err(|_| BigQueryApiError::InvalidRequest)?;
        if is_cancelled() {
            return Err(BigQueryApiError::Cancelled);
        }
        let remaining = window.supervised(store)?;
        self.ensure_table(
            &stream.plan.target.project,
            &stream.plan.target.dataset,
            &stream.plan.target.table,
            target_definition,
            Some(provisioning.owner_label),
            provisioning.allow_additive_target,
            remaining,
        )?;
        Ok(())
    }

    /// Create (or verify) the stream's attempt staging table, which expires with the run's
    /// retention if the run never publishes.
    pub(crate) fn provision_staging(
        &mut self,
        store: &mut impl CommitControlPort,
        provisioning: &Provisioning<'_>,
        stream: &StreamStage,
        window: StageWindow,
        is_cancelled: &dyn Fn() -> bool,
    ) -> Result<(), BigQueryApiError> {
        let mut stage_definition = provisioning
            .config
            .staging_definition(&stream.primary_keys)
            .map_err(|_| BigQueryApiError::InvalidRequest)?;
        stage_definition["expirationTime"] =
            Value::String(provisioning.staging_expiration.to_owned());
        if is_cancelled() {
            return Err(BigQueryApiError::Cancelled);
        }
        let remaining = window.supervised(store)?;
        self.ensure_table(
            &stream.plan.staging.project,
            &stream.plan.staging.dataset,
            &stream.plan.staging.table,
            stage_definition,
            Some(provisioning.owner_label),
            false,
            remaining,
        )?;
        if is_cancelled() {
            return Err(BigQueryApiError::Cancelled);
        }
        Ok(())
    }
}

/// Stages one stream's batches during extraction. The collector holds one and calls it for
/// every flushed batch.
pub(crate) trait RowStager {
    /// Provision the stream's staging table on its first batch, then stage `rows` into it. A
    /// failure leaves nothing a retry cannot repeat.
    fn stage(
        &mut self,
        stream_index: usize,
        batch: StageBatch,
        rows: &[Value],
    ) -> Result<(), BigQueryApiError>;
}

/// The facts of a run's staging that the publication and the failure path need after the
/// collector is gone: which tables exist, whether the pre-checks ran, and the first error.
#[derive(Debug, Default)]
pub(crate) struct StageProgress {
    /// Streams (by key) whose staging tables are provisioned. A target table is provisioned only
    /// by the publication: a run that fails first creates none.
    pub(crate) provisioned: std::collections::BTreeSet<String>,
    /// Staging tables created so far, to delete if the run fails before publication.
    pub(crate) staging_tables: Vec<String>,
    /// The dataset-access and committed-target pre-checks passed before the first table.
    pub(crate) prechecked: bool,
    /// The first staging error, which the run reports with its stable diagnostic.
    pub(crate) error: Option<BigQueryApiError>,
}

/// A control store shared between the run coordinator and the destination's stager, so the
/// stager can reach the control bucket during extraction while the coordinator renews the
/// lease on the same store. The two never call it at once: the source runner drives the sink and
/// the coordinator one after the other, so the lock is held only for a single store call.
pub(crate) struct SharedStore<'a, S>(Arc<Mutex<&'a mut S>>);

impl<'a, S> SharedStore<'a, S> {
    pub(crate) fn new(store: &'a mut S) -> Self {
        Self(Arc::new(Mutex::new(store)))
    }
}

impl<S> Clone for SharedStore<'_, S> {
    fn clone(&self) -> Self {
        Self(Arc::clone(&self.0))
    }
}

impl<S: CommitControlPort> SharedStore<'_, S> {
    fn with<T>(
        &self,
        call: impl FnOnce(&mut S) -> Result<T, CommitError>,
    ) -> Result<T, CommitError> {
        let mut store = self.0.lock().map_err(|_| CommitError::StoreFailure)?;
        call(&mut **store)
    }
}

impl<S: CommitControlPort> CommitControlPort for SharedStore<'_, S> {
    fn read(
        &mut self,
        path: &str,
        timeout: Duration,
    ) -> Result<Option<runnel_core::commit::VersionedObject>, CommitError> {
        self.with(|store| store.read(path, timeout))
    }

    fn create_immutable(
        &mut self,
        path: &str,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<u64, CommitError> {
        self.with(|store| store.create_immutable(path, bytes, timeout))
    }

    fn compare_and_swap(
        &mut self,
        path: &str,
        expected_generation: Option<u64>,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<runnel_core::commit::CasResult, CommitError> {
        self.with(|store| store.compare_and_swap(path, expected_generation, bytes, timeout))
    }

    fn supervise_lease(
        &mut self,
        now: DateTime<Utc>,
        timeout: Duration,
    ) -> Result<Duration, CommitError> {
        self.with(|store| store.supervise_lease(now, timeout))
    }

    fn verify_output(
        &mut self,
        object: &runnel_core::commit::ObjectRef,
        timeout: Duration,
    ) -> Result<(), CommitError> {
        self.with(|store| store.verify_output(object, timeout))
    }

    fn read_output(
        &mut self,
        object: &runnel_core::commit::ObjectRef,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<Vec<u8>, CommitError> {
        self.with(|store| store.read_output(object, max_bytes, timeout))
    }
}

/// Stages a run's batches through the REST client and the shared control store, provisioning
/// each stream's tables on its first batch.
pub(crate) struct ClientStager<'a, H, A, S> {
    client: &'a RefCell<&'a mut BigQueryRestClient<H, A>>,
    store: SharedStore<'a, S>,
    config: DestinationConfig,
    ids: StageIds,
    owner: String,
    owner_label: String,
    window: StageWindow,
    is_cancelled: &'a dyn Fn() -> bool,
    poll_interval: Duration,
    streams: BTreeMap<usize, StreamStage>,
    targets: Vec<(String, BigQueryTableRef)>,
    staging_expiration: Option<String>,
    progress: Rc<RefCell<StageProgress>>,
}

/// What a [`ClientStager`] works with, besides the selected streams.
pub(crate) struct StagerPorts<'a, H, A, S> {
    pub(crate) client: &'a RefCell<&'a mut BigQueryRestClient<H, A>>,
    pub(crate) store: SharedStore<'a, S>,
    pub(crate) is_cancelled: &'a dyn Fn() -> bool,
    pub(crate) progress: Rc<RefCell<StageProgress>>,
}

impl<'a, H, A, S> ClientStager<'a, H, A, S> {
    /// `window` bounds all staging of the run, from the moment extraction starts.
    pub(crate) fn new(
        ports: StagerPorts<'a, H, A, S>,
        config: &DestinationConfig,
        ids: StageIds,
        owner: &str,
        window: StageWindow,
        selected: &[SelectedStreamDescriptor],
    ) -> Result<Self, BigQueryApiError> {
        let owner_label = crate::bigquery_planner::scoped_connection_label_value(
            &ids.control_scope,
            &ids.connection_id,
        )
        .map_err(|_| BigQueryApiError::InvalidRequest)?;
        let mut streams = BTreeMap::new();
        let mut targets = Vec::new();
        for descriptor in selected {
            let primary_keys = descriptor
                .primary_key_paths
                .iter()
                .map(|path| {
                    path.first()
                        .cloned()
                        .ok_or(BigQueryApiError::InvalidRequest)
                })
                .collect::<Result<Vec<_>, _>>()?;
            let stream = StreamStage::new(
                config,
                &ids,
                descriptor.source_mode,
                &descriptor.stream_key,
                &primary_keys,
                descriptor.cursor_field.as_deref(),
            )?;
            targets.push((
                descriptor.stream_key.clone(),
                BigQueryTableRef {
                    project: stream.plan.target.project.clone(),
                    dataset: stream.plan.target.dataset.clone(),
                    table: stream.plan.target.table.clone(),
                },
            ));
            streams.insert(descriptor.source_index, stream);
        }
        Ok(Self {
            client: ports.client,
            store: ports.store,
            config: config.clone(),
            ids,
            owner: owner.to_owned(),
            owner_label,
            window,
            is_cancelled: ports.is_cancelled,
            poll_interval: Duration::from_millis(250),
            streams,
            targets,
            staging_expiration: None,
            progress: ports.progress,
        })
    }
}

impl<H, A, S> ClientStager<'_, H, A, S>
where
    H: BigQueryHttpPort,
    A: GoogleTokenPort,
    S: CommitControlPort,
{
    /// Before the first table: the committed targets are the derived ones and the datasets
    /// answer. Nothing has had a provider effect yet, so a refusal leaves nothing behind.
    fn precheck(&mut self, client: &mut BigQueryRestClient<H, A>) -> Result<(), BigQueryApiError> {
        let mut store = self.store.clone();
        let remaining = self.window.remaining()?;
        let (_, pointer) = read_active_pointer(
            &mut store,
            &self.ids.connection_id,
            (&self.ids.run_id, &self.ids.attempt_id, &self.owner),
            remaining,
        )?;
        ensure_targets_match(
            &pointer,
            self.targets.iter().map(|(stream, target)| (stream, target)),
        )?;
        self.staging_expiration = Some(staging_expiration_time(active_run_created_at(&pointer)?)?);
        let streams = self.streams.values().collect::<Vec<_>>();
        client.check_dataset_access(
            &mut store,
            &self.config,
            &streams,
            self.window,
            self.is_cancelled,
        )?;
        self.progress.borrow_mut().prechecked = true;
        Ok(())
    }

    fn stage_checked(
        &mut self,
        stream_index: usize,
        batch: StageBatch,
        rows: &[Value],
    ) -> Result<(), BigQueryApiError> {
        let client = self.client;
        let mut client = client.borrow_mut();
        let client: &mut BigQueryRestClient<H, A> = &mut client;
        if !self.progress.borrow().prechecked {
            self.precheck(client)?;
        }
        let stream = self
            .streams
            .get(&stream_index)
            .ok_or(BigQueryApiError::InvalidRequest)?;
        let mut store = self.store.clone();
        if !self
            .progress
            .borrow()
            .provisioned
            .contains(&stream.stream_key)
        {
            // Recorded first: a table created before a later step fails is still deleted.
            self.progress
                .borrow_mut()
                .staging_tables
                .push(stream.staging.clone());
            client.provision_staging(
                &mut store,
                &Provisioning {
                    config: &self.config,
                    owner_label: &self.owner_label,
                    staging_expiration: self
                        .staging_expiration
                        .as_deref()
                        .ok_or(BigQueryApiError::InvalidRequest)?,
                    allow_additive_target: false,
                },
                stream,
                self.window,
                self.is_cancelled,
            )?;
            self.progress
                .borrow_mut()
                .provisioned
                .insert(stream.stream_key.clone());
        }
        let mut wait = |duration| std::thread::sleep(duration);
        client.stage_stream_rows(
            &mut store,
            &self.ids,
            self.window.base_now,
            self.window.started,
            &self.config,
            [
                &stream.plan.staging.project,
                &stream.plan.staging.dataset,
                &stream.plan.staging.table,
            ],
            batch,
            rows,
            self.window.remaining()?,
            (self.poll_interval, self.is_cancelled, &mut wait),
        )?;
        Ok(())
    }
}

impl<H, A, S> RowStager for ClientStager<'_, H, A, S>
where
    H: BigQueryHttpPort,
    A: GoogleTokenPort,
    S: CommitControlPort,
{
    fn stage(
        &mut self,
        stream_index: usize,
        batch: StageBatch,
        rows: &[Value],
    ) -> Result<(), BigQueryApiError> {
        let result = self.stage_checked(stream_index, batch, rows);
        if let Err(error) = result {
            self.progress.borrow_mut().error.get_or_insert(error);
        }
        result
    }
}

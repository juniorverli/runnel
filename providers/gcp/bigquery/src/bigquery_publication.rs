//! BigQuery publication orchestration: staging, the durable query intent,
//! job completion, and the pointer commit, all under the run lease.
use crate::bigquery_collector::{
    BigQueryStageLimits, BigQueryStagedRun, BigQueryStreamInput, MAX_BIGQUERY_RUN_BYTES,
    MAX_BIGQUERY_RUN_RECORDS,
};
use crate::bigquery_control::{
    BigQueryIntentReceipt, BigQueryStreamCommit, commit_bigquery_query_success,
    record_bigquery_query_intent_for_job, record_bigquery_query_success,
};
use crate::bigquery_rest::{BigQueryApiError, BigQueryHttpPort, BigQueryRestClient, bounded_json};
use crate::bigquery_stage::{
    Provisioning, StageBatch, StageIds, StageProgress, StageWindow, StreamStage,
    active_run_created_at, ensure_committed_targets_match, read_active_pointer, source_mode_label,
    staging_expiration_time,
};
use chrono::{DateTime, Utc};
use runnel_core::commit::{CommitControlPort, CursorCheckpoint};
use runnel_core::destinations::signals::{self, Reason};
use runnel_gcp_auth::GoogleTokenPort;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::time::Duration;

/// The component the events and counters of a swallowed or repeated call name.
const COMPONENT: &str = crate::bigquery_control::BIGQUERY_DESTINATION_TYPE;

mod plan;
mod types;
use plan::{PublicationPlan, RecordSource, plan_publication};
pub use types::{
    BigQueryCommittedPublicationReceipt, BigQueryPublicationReceipt, BigQueryQueryExecution,
    BigQueryRunIdentity,
};

pub(crate) fn supervise_control_timeout<S: CommitControlPort + ?Sized>(
    store: &mut S,
    base_now: DateTime<Utc>,
    started: std::time::Instant,
    timeout: Duration,
) -> Result<Duration, BigQueryApiError> {
    let elapsed =
        chrono::Duration::from_std(started.elapsed()).map_err(|_| BigQueryApiError::Deadline)?;
    let now = base_now
        .checked_add_signed(elapsed)
        .ok_or(BigQueryApiError::Deadline)?;
    let bounded = store
        .supervise_lease(now, timeout)
        .map_err(|_| BigQueryApiError::LeaseExpired)?;
    if bounded.is_zero() {
        return Err(BigQueryApiError::LeaseExpired);
    }
    Ok(bounded)
}

/// Read the pipeline pointer held by this run's active lease, at the generation and fence
/// the coordinator last saw.
fn active_run_pointer(
    store: &mut impl CommitControlPort,
    identity: &BigQueryRunIdentity<'_>,
    timeout: Duration,
) -> Result<runnel_core::commit::CommitPointer, BigQueryApiError> {
    let (generation, pointer) = read_active_pointer(
        store,
        identity.pipeline_id,
        (identity.run_id, identity.attempt_id, identity.owner),
        timeout,
    )?;
    if generation != identity.pointer_generation
        || !pointer
            .active_run
            .as_ref()
            .is_some_and(|active| active.fence == identity.fence)
    {
        return Err(BigQueryApiError::ControlStore);
    }
    Ok(pointer)
}

/// Per stream of the plan, whether its committed target may take the optional columns of this
/// run's output. The run's schema document is recorded first, so a later run can continue from
/// it. A stream qualifies only when the core proves the change additive from the recorded
/// documents; every other change keeps the strict table check.
fn additive_target_flags<S: CommitControlPort>(
    store: &mut S,
    config: &crate::bigquery_planner::DestinationConfig,
    identity: &BigQueryRunIdentity<'_>,
    pointer: &runnel_core::commit::CommitPointer,
    plan: &PublicationPlan,
    timeout: Duration,
) -> Result<Vec<bool>, BigQueryApiError> {
    let (schema, format) = config
        .output_identity()
        .map_err(|_| BigQueryApiError::InvalidRequest)?;
    let output = runnel_core::mapping::OutputIdentity { schema, format };
    let document = config
        .output_schema()
        .map_err(|_| BigQueryApiError::InvalidRequest)?;
    // Best effort, as on the object path: a document that does not hash to the identity is not
    // recorded, and the views of this pipeline then stay strict.
    runnel_core::destinations::signals::swallowed_commit(
        crate::bigquery_control::BIGQUERY_DESTINATION_TYPE,
        "record_output_schema",
        runnel_core::commit::record_external_output_schema(
            store,
            identity.pipeline_id,
            &output,
            &document,
            timeout,
        ),
    );
    plan.stages
        .iter()
        .map(|stage| {
            crate::bigquery_control::stream_evolution_proof(
                store,
                identity.pipeline_id,
                pointer,
                &stage.stream_key,
                &output,
                timeout,
            )
            .map(|proof| proof.is_some())
            .map_err(|_| BigQueryApiError::ControlStore)
        })
        .collect()
}

impl<H, A> BigQueryRestClient<H, A> {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn insert_staged_records_with_control(
        &mut self,
        store: &mut impl CommitControlPort,
        base_now: DateTime<Utc>,
        run_started: std::time::Instant,
        project: &str,
        dataset: &str,
        staging_table: &str,
        attempt_id: &str,
        first_ordinal: u64,
        records: &[Value],
        timeout: Duration,
    ) -> Result<usize, BigQueryApiError>
    where
        H: BigQueryHttpPort,
        A: GoogleTokenPort,
    {
        self.insert_staged_records_inner(
            project,
            dataset,
            staging_table,
            attempt_id,
            first_ordinal,
            records,
            timeout,
            Some((store, base_now, run_started)),
        )
    }

    /// Persist query intent and proposed cursors before submitting the query,
    /// allowing recovery to advance state after a confirmed successful job.
    #[allow(clippy::too_many_arguments)]
    #[cfg(test)]
    pub fn submit_query_with_cursor_states(
        &mut self,
        store: &mut impl CommitControlPort,
        pipeline_id: &str,
        run_id: &str,
        attempt_id: &str,
        owner: &str,
        fence: u64,
        pointer_generation: u64,
        now: DateTime<Utc>,
        project: &str,
        job_id: &str,
        location: &str,
        query: &str,
        proposed_cursor_states: std::collections::BTreeMap<String, CursorCheckpoint>,
        timeout: Duration,
    ) -> Result<BigQueryIntentReceipt, BigQueryApiError>
    where
        H: BigQueryHttpPort,
        A: GoogleTokenPort,
    {
        self.submit_query_with_publication(
            store,
            pipeline_id,
            run_id,
            attempt_id,
            owner,
            fence,
            pointer_generation,
            now,
            project,
            job_id,
            location,
            query,
            proposed_cursor_states,
            std::collections::BTreeMap::new(),
            timeout,
        )
    }

    /// Persist cursor candidates and table targets in the immutable intent
    /// before submitting the query, so recovery can publish exactly this plan.
    #[allow(clippy::too_many_arguments)]
    #[cfg(test)]
    pub fn submit_query_with_publication(
        &mut self,
        store: &mut impl CommitControlPort,
        pipeline_id: &str,
        run_id: &str,
        attempt_id: &str,
        owner: &str,
        fence: u64,
        pointer_generation: u64,
        now: DateTime<Utc>,
        project: &str,
        job_id: &str,
        location: &str,
        query: &str,
        proposed_cursor_states: std::collections::BTreeMap<String, CursorCheckpoint>,
        proposed_streams: std::collections::BTreeMap<String, BigQueryStreamCommit>,
        timeout: Duration,
    ) -> Result<BigQueryIntentReceipt, BigQueryApiError>
    where
        H: BigQueryHttpPort,
        A: GoogleTokenPort,
    {
        self.submit_query_with_publication_cancellable(
            store,
            pipeline_id,
            run_id,
            attempt_id,
            owner,
            fence,
            pointer_generation,
            now,
            project,
            job_id,
            location,
            query,
            proposed_cursor_states,
            proposed_streams,
            timeout,
            || false,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn submit_query_with_publication_cancellable<C>(
        &mut self,
        store: &mut impl CommitControlPort,
        pipeline_id: &str,
        run_id: &str,
        attempt_id: &str,
        owner: &str,
        fence: u64,
        pointer_generation: u64,
        now: DateTime<Utc>,
        project: &str,
        job_id: &str,
        location: &str,
        query: &str,
        proposed_cursor_states: std::collections::BTreeMap<String, CursorCheckpoint>,
        proposed_streams: std::collections::BTreeMap<String, BigQueryStreamCommit>,
        timeout: Duration,
        is_cancelled: C,
    ) -> Result<BigQueryIntentReceipt, BigQueryApiError>
    where
        H: BigQueryHttpPort,
        A: GoogleTokenPort,
        C: Fn() -> bool,
    {
        if query.is_empty() || timeout.is_zero() {
            return Err(BigQueryApiError::InvalidRequest);
        }
        if is_cancelled() {
            return Err(BigQueryApiError::Cancelled);
        }
        let started = std::time::Instant::now();
        let intent_timeout = supervise_control_timeout(store, now, started, timeout)?;
        let query_sha256 = hex::encode(Sha256::digest(query.as_bytes()));
        let intent = record_bigquery_query_intent_for_job(
            store,
            pipeline_id,
            run_id,
            attempt_id,
            owner,
            fence,
            pointer_generation,
            now,
            job_id,
            &query_sha256,
            proposed_cursor_states,
            proposed_streams,
            Some((project, location)),
            intent_timeout,
        )
        .map_err(|_| BigQueryApiError::ControlStore)?;
        let remaining = timeout
            .checked_sub(started.elapsed())
            .filter(|remaining| !remaining.is_zero())
            .ok_or(BigQueryApiError::Deadline)?;
        if is_cancelled() {
            return Err(BigQueryApiError::Cancelled);
        }
        let remaining = supervise_control_timeout(store, now, started, remaining)?;
        self.submit_query(project, job_id, location, query, remaining)?;
        Ok(intent)
    }

    #[allow(clippy::too_many_arguments)]
    fn wait_query_with_control<F, C>(
        &mut self,
        store: &mut impl CommitControlPort,
        base_now: DateTime<Utc>,
        run_started: std::time::Instant,
        project: &str,
        job_id: &str,
        location: &str,
        timeout: Duration,
        poll_interval: Duration,
        is_cancelled: C,
        mut wait: F,
    ) -> Result<(), BigQueryApiError>
    where
        H: BigQueryHttpPort,
        A: GoogleTokenPort,
        F: FnMut(Duration),
        C: Fn() -> bool,
    {
        if timeout.is_zero() || poll_interval.is_zero() {
            return Err(BigQueryApiError::InvalidRequest);
        }
        let started = std::time::Instant::now();
        loop {
            if is_cancelled() {
                return Err(BigQueryApiError::Cancelled);
            }
            let remaining = timeout
                .checked_sub(started.elapsed())
                .filter(|remaining| !remaining.is_zero())
                .ok_or(BigQueryApiError::Deadline)?;
            let poll_timeout = supervise_control_timeout(store, base_now, run_started, remaining)?;
            if self.poll_query(project, job_id, location, poll_timeout)? {
                return Ok(());
            }
            if is_cancelled() {
                return Err(BigQueryApiError::Cancelled);
            }
            let remaining = timeout
                .checked_sub(started.elapsed())
                .filter(|remaining| !remaining.is_zero())
                .ok_or(BigQueryApiError::Deadline)?;
            let wait_timeout = supervise_control_timeout(
                store,
                base_now,
                run_started,
                poll_interval.min(remaining),
            )?;
            wait(wait_timeout);
        }
    }

    /// Execute a staged publication and then publish the table references and
    /// cursor candidates through the Runnel pointer CAS. If the final CAS
    /// cannot be observed, the durable job-success evidence remains recoverable.
    #[allow(clippy::too_many_arguments)]
    #[cfg(test)]
    pub fn execute_staged_query_and_commit<F>(
        &mut self,
        store: &mut impl CommitControlPort,
        execution: BigQueryQueryExecution<'_>,
        proposed_cursor_states: std::collections::BTreeMap<String, CursorCheckpoint>,
        proposed_streams: std::collections::BTreeMap<String, BigQueryStreamCommit>,
        commit_at: DateTime<Utc>,
        timeout: Duration,
        poll_interval: Duration,
        wait: F,
    ) -> Result<BigQueryCommittedPublicationReceipt, BigQueryApiError>
    where
        H: BigQueryHttpPort,
        A: GoogleTokenPort,
        F: FnMut(Duration),
    {
        self.execute_staged_query_and_commit_cancellable(
            store,
            execution,
            proposed_cursor_states,
            proposed_streams,
            commit_at,
            timeout,
            poll_interval,
            &|| false,
            wait,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn execute_staged_query_and_commit_cancellable<F, C>(
        &mut self,
        store: &mut impl CommitControlPort,
        execution: BigQueryQueryExecution<'_>,
        proposed_cursor_states: std::collections::BTreeMap<String, CursorCheckpoint>,
        proposed_streams: std::collections::BTreeMap<String, BigQueryStreamCommit>,
        commit_at: DateTime<Utc>,
        timeout: Duration,
        poll_interval: Duration,
        is_cancelled: &C,
        wait: F,
    ) -> Result<BigQueryCommittedPublicationReceipt, BigQueryApiError>
    where
        H: BigQueryHttpPort,
        A: GoogleTokenPort,
        F: FnMut(Duration),
        C: Fn() -> bool,
    {
        let started = std::time::Instant::now();
        let pipeline_id = execution.pipeline_id.to_owned();
        let run_id = execution.run_id.to_owned();
        let attempt_id = execution.attempt_id.to_owned();
        let owner = execution.owner.to_owned();
        let fence = execution.fence;
        let pointer_generation = execution.pointer_generation;
        let publication = self.execute_staged_query_with_publication(
            store,
            execution,
            proposed_cursor_states,
            proposed_streams,
            timeout,
            poll_interval,
            is_cancelled,
            wait,
        )?;
        let remaining = timeout
            .checked_sub(started.elapsed())
            .filter(|remaining| !remaining.is_zero())
            .ok_or(BigQueryApiError::Deadline)?;
        let elapsed = chrono::Duration::from_std(started.elapsed())
            .map_err(|_| BigQueryApiError::Deadline)?;
        let commit_now = commit_at
            .checked_add_signed(elapsed)
            .ok_or(BigQueryApiError::Deadline)?;
        let remaining = supervise_control_timeout(store, commit_at, started, remaining)?;
        let commit = commit_bigquery_query_success(
            store,
            &pipeline_id,
            &run_id,
            &attempt_id,
            &owner,
            fence,
            pointer_generation,
            commit_now,
            remaining,
        )
        .map_err(|_| BigQueryApiError::ControlStore)?;
        Ok(BigQueryCommittedPublicationReceipt {
            publication,
            commit,
        })
    }

    /// Execute a complete configured BigQuery publication for selected
    /// streams. All schema projection, mode checks, record mapping, and query
    /// planning finish before the first provider request. Permanent and
    /// attempt staging tables are provisioned outside the publication
    /// transaction; staged rows are then published together with one query
    /// job and the cursor candidates through the durable GCS intent protocol.
    #[allow(clippy::too_many_arguments)]
    #[cfg(test)]
    pub fn publish_configured_streams<F>(
        &mut self,
        store: &mut impl CommitControlPort,
        config: &crate::bigquery_planner::DestinationConfig,
        identity: BigQueryRunIdentity<'_>,
        streams: Vec<BigQueryStreamInput>,
        limits: BigQueryStageLimits,
        timeout: Duration,
        poll_interval: Duration,
        wait: F,
    ) -> Result<BigQueryCommittedPublicationReceipt, BigQueryApiError>
    where
        H: BigQueryHttpPort,
        A: GoogleTokenPort,
        F: FnMut(Duration),
    {
        self.publish_configured_streams_with_cancellation(
            store,
            config,
            identity,
            streams,
            limits,
            timeout,
            poll_interval,
            &|| false,
            wait,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn publish_configured_streams_with_cancellation<F, C>(
        &mut self,
        store: &mut impl CommitControlPort,
        config: &crate::bigquery_planner::DestinationConfig,
        identity: BigQueryRunIdentity<'_>,
        streams: Vec<BigQueryStreamInput>,
        limits: BigQueryStageLimits,
        timeout: Duration,
        poll_interval: Duration,
        is_cancelled: &C,
        mut wait: F,
    ) -> Result<BigQueryCommittedPublicationReceipt, BigQueryApiError>
    where
        H: BigQueryHttpPort,
        A: GoogleTokenPort,
        F: FnMut(Duration),
        C: Fn() -> bool,
    {
        if streams.is_empty()
            || streams.iter().any(|stream| {
                stream
                    .source_schema_observation
                    .is_some_and(|value| !value.is_valid())
            })
            || timeout.is_zero()
            || limits.records == 0
            || limits.bytes == 0
            || limits.records > MAX_BIGQUERY_RUN_RECORDS
            || limits.bytes > MAX_BIGQUERY_RUN_BYTES
        {
            return Err(BigQueryApiError::InvalidRequest);
        }
        let started = std::time::Instant::now();
        let ids = StageIds::of(&identity);
        let prior_intent = crate::bigquery_control::read_bigquery_query_intent(
            store,
            identity.pipeline_id,
            identity.run_id,
            identity.attempt_id,
            timeout
                .checked_sub(started.elapsed())
                .filter(|remaining| !remaining.is_zero())
                .ok_or(BigQueryApiError::Deadline)?,
        )
        .map_err(|_| BigQueryApiError::ControlStore)?;
        let plan = plan_publication(
            config,
            &ids,
            &streams,
            if prior_intent.is_some() {
                RecordSource::Reconciling
            } else {
                RecordSource::Mapped(limits)
            },
            prior_intent.as_ref(),
        )?;
        if is_cancelled() {
            return Err(BigQueryApiError::Cancelled);
        }
        if prior_intent.is_none() {
            self.prepare_fresh(
                store,
                config,
                &identity,
                &ids,
                &plan,
                &StageProgress::default(),
                StageWindow {
                    base_now: identity.now,
                    started,
                    timeout,
                },
                poll_interval,
                is_cancelled,
                &mut wait,
            )?;
        }
        self.publish_planned(
            store,
            config,
            identity,
            plan,
            prior_intent.is_none(),
            (started, timeout),
            poll_interval,
            is_cancelled,
            wait,
        )
    }

    /// Publish a run whose rows are already in its staging tables, staged by the collector
    /// while the source was read. Only what happens after staging remains: the durable intent,
    /// the query job and the pointer commit.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn publish_staged_streams<F, C>(
        &mut self,
        store: &mut impl CommitControlPort,
        config: &crate::bigquery_planner::DestinationConfig,
        identity: BigQueryRunIdentity<'_>,
        mut staged: BigQueryStagedRun,
        progress: &StageProgress,
        timeout: Duration,
        poll_interval: Duration,
        is_cancelled: &C,
        mut wait: F,
    ) -> Result<BigQueryCommittedPublicationReceipt, BigQueryApiError>
    where
        H: BigQueryHttpPort,
        A: GoogleTokenPort,
        F: FnMut(Duration),
        C: Fn() -> bool,
    {
        if staged.streams.is_empty()
            || staged.streams.iter().any(|stream| {
                stream
                    .source_schema_observation
                    .is_some_and(|value| !value.is_valid())
            })
            || timeout.is_zero()
        {
            return Err(BigQueryApiError::InvalidRequest);
        }
        let started = std::time::Instant::now();
        let ids = StageIds::of(&identity);
        let prior_intent = crate::bigquery_control::read_bigquery_query_intent(
            store,
            identity.pipeline_id,
            identity.run_id,
            identity.attempt_id,
            timeout
                .checked_sub(started.elapsed())
                .filter(|remaining| !remaining.is_zero())
                .ok_or(BigQueryApiError::Deadline)?,
        )
        .map_err(|_| BigQueryApiError::ControlStore)?;
        // Rows staged by an attempt that already holds a durable intent were staged for it
        // under the same deterministic identity; the intent decides what is published.
        let plan = plan_publication(
            config,
            &ids,
            &staged.streams,
            RecordSource::Staged {
                counts: &staged.staged_records,
                held: &mut staged.held,
            },
            prior_intent.as_ref(),
        )?;
        let fresh = prior_intent.is_none();
        if fresh {
            // The collector provisioned the streams that had rows; the rest (and the
            // checks nothing but a first batch triggers) are done here.
            self.prepare_fresh(
                store,
                config,
                &identity,
                &ids,
                &plan,
                progress,
                StageWindow {
                    base_now: identity.now,
                    started,
                    timeout,
                },
                poll_interval,
                is_cancelled,
                &mut wait,
            )?;
        }
        self.publish_planned(
            store,
            config,
            identity,
            plan,
            fresh,
            (started, timeout),
            poll_interval,
            is_cancelled,
            wait,
        )
    }

    /// Before a fresh publication's job: the committed targets are the derived ones, the
    /// datasets answer, every stream's tables exist and the rows not staged yet are staged. A
    /// failure deletes the attempt's staging tables, including those staged during extraction.
    #[allow(clippy::too_many_arguments)]
    fn prepare_fresh(
        &mut self,
        store: &mut impl CommitControlPort,
        config: &crate::bigquery_planner::DestinationConfig,
        identity: &BigQueryRunIdentity<'_>,
        ids: &StageIds,
        plan: &PublicationPlan,
        progress: &StageProgress,
        window: StageWindow,
        poll_interval: Duration,
        is_cancelled: &impl Fn() -> bool,
        wait: &mut impl FnMut(Duration),
    ) -> Result<(), BigQueryApiError>
    where
        H: BigQueryHttpPort,
        A: GoogleTokenPort,
    {
        let attempt_tables = plan.staging_tables();
        let cleanup = |client: &mut Self| {
            client.cleanup_staging_tables(
                &config.project_id,
                &config.dataset_id,
                &attempt_tables,
                window.timeout.saturating_sub(window.started.elapsed()),
            );
        };
        // Tables the collector created exist whatever fails here; a failed check that ran
        // before any table was created has nothing to delete.
        let precheck = (|| {
            if is_cancelled() {
                return Err(BigQueryApiError::Cancelled);
            }
            let pointer = active_run_pointer(store, identity, window.remaining()?)?;
            ensure_committed_targets_match(&pointer, &plan.proposed_streams)?;
            let expiration = staging_expiration_time(active_run_created_at(&pointer)?)?;
            let additive = additive_target_flags(
                store,
                config,
                identity,
                &pointer,
                plan,
                window.remaining()?,
            )?;
            Ok((expiration, additive))
        })();
        let (staging_expiration, additive) = match precheck {
            Ok(checked) => checked,
            Err(error) => {
                if !progress.staging_tables.is_empty() {
                    cleanup(self);
                }
                return Err(error);
            }
        };
        let owner_label = crate::bigquery_planner::scoped_pipeline_label_value(
            identity.control_scope,
            identity.pipeline_id,
        )
        .map_err(|_| BigQueryApiError::InvalidRequest)?;
        if !progress.prechecked
            && let Err(error) = self.check_dataset_access(
                store,
                config,
                &plan.stages.iter().collect::<Vec<_>>(),
                window,
                &|| is_cancelled(),
            )
        {
            return Err(error);
        }
        for ((stage, mapped), allow_additive_target) in
            plan.stages.iter().zip(&plan.mapped_records).zip(additive)
        {
            let provisioning = Provisioning {
                config,
                owner_label: &owner_label,
                staging_expiration: &staging_expiration,
                allow_additive_target,
            };
            if let Err(error) = self.provision_and_stage(
                store,
                &provisioning,
                ids,
                (stage, progress.provisioned.contains(&stage.stream_key)),
                mapped,
                window,
                poll_interval,
                is_cancelled,
                wait,
            ) {
                cleanup(self);
                return Err(error);
            }
        }
        Ok(())
    }

    /// Create the stream's target table, and its staging table unless the collector did, and
    /// stage its mapped rows (a stream with none still gets its tables, which the publication
    /// job reads).
    #[allow(clippy::too_many_arguments)]
    fn provision_and_stage(
        &mut self,
        store: &mut impl CommitControlPort,
        provisioning: &Provisioning<'_>,
        ids: &StageIds,
        (stage, provisioned): (&StreamStage, bool),
        mapped: &[Value],
        window: StageWindow,
        poll_interval: Duration,
        is_cancelled: &impl Fn() -> bool,
        wait: &mut impl FnMut(Duration),
    ) -> Result<(), BigQueryApiError>
    where
        H: BigQueryHttpPort,
        A: GoogleTokenPort,
    {
        self.provision_target(store, provisioning, stage, window, &|| is_cancelled())?;
        if !provisioned {
            self.provision_staging(store, provisioning, stage, window, &|| is_cancelled())?;
        }
        if mapped.is_empty() {
            return Ok(());
        }
        let remaining = window.remaining()?;
        self.stage_stream_rows(
            store,
            ids,
            window.base_now,
            window.started,
            provisioning.config,
            [
                &stage.plan.staging.project,
                &stage.plan.staging.dataset,
                &stage.plan.staging.table,
            ],
            StageBatch {
                index: 0,
                first_ordinal: 0,
            },
            mapped,
            remaining,
            (poll_interval, &|| is_cancelled(), &mut |duration| {
                wait(duration)
            }),
        )?;
        Ok(())
    }

    /// The tail every publication shares once its rows are staged: the durable intent, the
    /// query job and the pointer commit. `fresh` is false when a durable intent already holds
    /// the plan, which then needs no cleanup of its tables.
    #[allow(clippy::too_many_arguments)]
    fn publish_planned<F, C>(
        &mut self,
        store: &mut impl CommitControlPort,
        config: &crate::bigquery_planner::DestinationConfig,
        identity: BigQueryRunIdentity<'_>,
        plan: PublicationPlan,
        fresh: bool,
        (started, timeout): (std::time::Instant, Duration),
        poll_interval: Duration,
        is_cancelled: &C,
        wait: F,
    ) -> Result<BigQueryCommittedPublicationReceipt, BigQueryApiError>
    where
        H: BigQueryHttpPort,
        A: GoogleTokenPort,
        F: FnMut(Duration),
        C: Fn() -> bool,
    {
        let staging_tables = plan.staging_tables();
        let Some(remaining) = timeout
            .checked_sub(started.elapsed())
            .filter(|remaining| !remaining.is_zero())
        else {
            if fresh {
                self.cleanup_staging_tables(
                    &config.project_id,
                    &config.dataset_id,
                    &staging_tables,
                    timeout.saturating_sub(started.elapsed()),
                );
            }
            return Err(BigQueryApiError::Deadline);
        };
        self.execute_staged_query_and_commit_cancellable(
            store,
            BigQueryQueryExecution {
                pipeline_id: identity.pipeline_id,
                run_id: identity.run_id,
                attempt_id: identity.attempt_id,
                owner: identity.owner,
                fence: identity.fence,
                pointer_generation: identity.pointer_generation,
                now: identity.now,
                project: &config.project_id,
                dataset: &config.dataset_id,
                job_id: &plan.job_id,
                location: &config.location,
                staging_tables: &staging_tables,
                query: &plan.query,
            },
            plan.proposed_cursor_states,
            plan.proposed_streams,
            identity.now,
            remaining,
            poll_interval,
            is_cancelled,
            wait,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn execute_staged_query_with_publication<F>(
        &mut self,
        store: &mut impl CommitControlPort,
        execution: BigQueryQueryExecution<'_>,
        proposed_cursor_states: std::collections::BTreeMap<String, CursorCheckpoint>,
        proposed_streams: std::collections::BTreeMap<String, BigQueryStreamCommit>,
        timeout: Duration,
        poll_interval: Duration,
        is_cancelled: &impl Fn() -> bool,
        wait: F,
    ) -> Result<BigQueryPublicationReceipt, BigQueryApiError>
    where
        H: BigQueryHttpPort,
        A: GoogleTokenPort,
        F: FnMut(Duration),
    {
        let started = std::time::Instant::now();
        let intent = match self.submit_query_with_publication_cancellable(
            store,
            execution.pipeline_id,
            execution.run_id,
            execution.attempt_id,
            execution.owner,
            execution.fence,
            execution.pointer_generation,
            execution.now,
            execution.project,
            execution.job_id,
            execution.location,
            execution.query,
            proposed_cursor_states,
            proposed_streams,
            timeout,
            is_cancelled,
        ) {
            Ok(intent) => intent,
            Err(error) => {
                let cleanup_safe = is_terminal_job_failure(error)
                    || (error == BigQueryApiError::Cancelled
                        && matches!(
                            crate::bigquery_control::read_bigquery_query_intent(
                                store,
                                execution.pipeline_id,
                                execution.run_id,
                                execution.attempt_id,
                                timeout.saturating_sub(started.elapsed()),
                            ),
                            Ok(None)
                        ));
                if cleanup_safe {
                    let remaining = timeout.saturating_sub(started.elapsed());
                    if !remaining.is_zero() {
                        self.cleanup_staging_tables(
                            execution.project,
                            execution.dataset,
                            execution.staging_tables,
                            remaining,
                        );
                    }
                }
                return Err(error);
            }
        };
        let remaining = timeout
            .checked_sub(started.elapsed())
            .filter(|remaining| !remaining.is_zero())
            .ok_or(BigQueryApiError::Deadline)?;
        if let Err(error) = self.wait_query_with_control(
            store,
            execution.now,
            started,
            execution.project,
            execution.job_id,
            execution.location,
            remaining,
            poll_interval,
            is_cancelled,
            wait,
        ) {
            if is_terminal_job_failure(error) {
                let remaining = timeout.saturating_sub(started.elapsed());
                if !remaining.is_zero() {
                    self.cleanup_staging_tables(
                        execution.project,
                        execution.dataset,
                        execution.staging_tables,
                        remaining,
                    );
                }
            }
            return Err(error);
        }
        let success_timeout = timeout
            .checked_sub(started.elapsed())
            .filter(|remaining| !remaining.is_zero())
            .ok_or(BigQueryApiError::Deadline)?;
        let success_timeout =
            supervise_control_timeout(store, execution.now, started, success_timeout)?;
        let success = record_bigquery_query_success(
            store,
            execution.pipeline_id,
            execution.run_id,
            execution.attempt_id,
            execution.job_id,
            &intent.intent.query_sha256,
            success_timeout,
        )
        .map_err(|_| BigQueryApiError::ControlStore)?;
        let remaining = timeout.saturating_sub(started.elapsed());
        let cleanup_pending = remaining.is_zero()
            || self.cleanup_staging_tables(
                execution.project,
                execution.dataset,
                execution.staging_tables,
                remaining,
            );
        Ok(BigQueryPublicationReceipt {
            intent,
            success,
            job_id: execution.job_id.to_owned(),
            cleanup_pending,
        })
    }

    pub(crate) fn cleanup_staging_tables(
        &mut self,
        project: &str,
        dataset: &str,
        staging_tables: &[String],
        timeout: Duration,
    ) -> bool
    where
        H: BigQueryHttpPort,
        A: GoogleTokenPort,
    {
        let started = std::time::Instant::now();
        let mut pending = false;
        for table in staging_tables {
            let Some(remaining) = timeout
                .checked_sub(started.elapsed())
                .filter(|remaining| !remaining.is_zero())
            else {
                signals::swallowed(COMPONENT, "cleanup_staging", Reason::Timeout);
                pending = true;
                break;
            };
            if let Err(error) = self.delete_table(project, dataset, table, remaining) {
                signals::swallowed(COMPONENT, "cleanup_staging", error.reason());
                pending = true;
            }
        }
        pending
    }
}

/// True for errors that mean the provider job finished and failed.
fn is_terminal_job_failure(error: BigQueryApiError) -> bool {
    matches!(
        error,
        BigQueryApiError::JobFailed | BigQueryApiError::TableNotOwned
    )
}

#[cfg(test)]
#[path = "../tests/unit/bigquery_publication/empty_overwrite_tests.rs"]
mod empty_overwrite_tests;
#[cfg(test)]
#[path = "../tests/unit/bigquery_publication/tests.rs"]
mod tests;

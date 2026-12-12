//! Preparation shared by native execution and externally supplied records.
//! Publication remains in the destination's atomic commit protocol.
use super::{Clock, CommittedExecutionError, ExecutionPlan, Limits};
use crate::{
    commit::{CommitControlPort, CommitError, SourceSyncMode},
    mapping::RecordContext,
};
use chrono::{DateTime, Utc};
use std::{collections::BTreeMap, time::Duration};

/// Reserve metadata for the declared source policy under an already claimed lease.
/// A full extraction fallback does not change a configured incremental policy.
/// Only destination publication advances the allocated generation's published ID.
/// An empty selection preserves the caller's pointer generation and opt-out bytes.
/// The caller owns failure terminalization so native and external publishers keep
/// their existing error classification and recovery boundaries.
#[allow(clippy::too_many_arguments)]
pub fn prepare_record_metadata<'a>(
    store: &mut impl CommitControlPort,
    connection_id: &str,
    run_id: &str,
    attempt_id: &str,
    owner: &str,
    fence: u64,
    pointer_generation: u64,
    now: DateTime<Utc>,
    timeout: Duration,
    streams: impl IntoIterator<Item = (&'a str, SourceSyncMode)>,
) -> Result<(u64, BTreeMap<String, RecordContext>), CommitError> {
    let modes = streams
        .into_iter()
        .map(|(stream, mode)| (stream.to_owned(), mode == SourceSyncMode::FullRefresh))
        .collect::<BTreeMap<_, _>>();
    if modes.is_empty() {
        return Ok((pointer_generation, BTreeMap::new()));
    }
    crate::commit::reserve_record_metadata(
        store,
        connection_id,
        run_id,
        attempt_id,
        owner,
        fence,
        now,
        timeout,
        modes,
    )
}

pub(super) struct PreparedExecution {
    pub preflights: Vec<super::execute_commit::StreamCommitPreflight>,
    pub pointer_generation: u64,
    pub contexts: BTreeMap<String, RecordContext>,
    /// Streams whose reservation waits for their run's first record (`true` is a refresh).
    pub deferred_metadata: BTreeMap<String, bool>,
}

impl ExecutionPlan {
    /// Read committed stream state and reserve opted-in metadata before source IO.
    /// Both native coordinators use this preparation and the same failure cleanup.
    ///
    /// With `defer_record_metadata` nothing is reserved here: the streams come back in
    /// `deferred_metadata`, and the run's control reserves them all when the first record asks
    /// for its context. A run that reads no record then reserves nothing and can be idle.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn prepare_selected_streams(
        &self,
        store: &mut impl CommitControlPort,
        connection_id: &str,
        run_id: &str,
        attempt_id: &str,
        owner: &str,
        fence: u64,
        pointer_generation: u64,
        clock: &dyn Clock,
        limits: &Limits,
        timeout: Duration,
        wants_record_contexts: bool,
        reserves_record_metadata: bool,
        defer_record_metadata: bool,
    ) -> Result<PreparedExecution, CommittedExecutionError> {
        let _ = crate::schema_drift::take_refused();
        let prepared = crate::sources::failure::with_commit_step("commit", "preflight", |at| {
            let preflights =
                self.preflight_selected_streams(store, connection_id, limits, timeout)?;
            at.set("record_metadata");
            let selected = self.selected_stream_descriptors();
            let streams = selected
                .iter()
                .filter(|stream| {
                    wants_record_contexts
                        || (reserves_record_metadata
                            && (self.date_partitioning_of(stream.source_index).is_some()
                                || self
                                    .mapper_of(stream.source_index)
                                    .is_some_and(|mapper| mapper.has_metadata())))
                })
                .map(|stream| (stream.stream_key.as_str(), stream.source_mode));
            if defer_record_metadata {
                return Ok(PreparedExecution {
                    preflights,
                    pointer_generation,
                    contexts: BTreeMap::new(),
                    deferred_metadata: streams
                        .map(|(stream, mode)| {
                            (stream.to_owned(), mode == SourceSyncMode::FullRefresh)
                        })
                        .collect(),
                });
            }
            let (pointer_generation, contexts) = prepare_record_metadata(
                store,
                connection_id,
                run_id,
                attempt_id,
                owner,
                fence,
                pointer_generation,
                clock.now(),
                timeout,
                streams,
            )?;
            Ok(PreparedExecution {
                preflights,
                pointer_generation,
                contexts,
                deferred_metadata: BTreeMap::new(),
            })
        });
        prepared.map_err(|error| {
            // Preserve the original preparation error even if cleanup loses its fence.
            if let CommitError::SchemaDriftRefused(class) = error {
                let _ = crate::commit::finish_schema_drift_refusal(
                    store,
                    crate::commit::Holder {
                        connection_id,
                        run_id,
                        attempt_id,
                        owner,
                        fence,
                    },
                    clock.now(),
                    class,
                    crate::schema_drift::refused(),
                    timeout,
                );
                return CommittedExecutionError::Commit(error);
            }
            let _ = crate::commit::finish_failed_run(
                store,
                connection_id,
                run_id,
                attempt_id,
                owner,
                fence,
                clock.now(),
                crate::commit::TerminalStatus::Failed,
                Some("commit_failed"),
                timeout,
            );
            CommittedExecutionError::Commit(error)
        })
    }
}

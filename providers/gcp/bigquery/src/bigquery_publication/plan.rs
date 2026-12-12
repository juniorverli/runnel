//! The publication plan: every per-stream decision made before the first provider request.
use super::*;

/// Where a publication's per-stream record counts come from.
pub(super) enum RecordSource<'a> {
    /// The caller's records, mapped here and bounded by the run's limits.
    Mapped(BigQueryStageLimits),
    /// A durable intent already records what was accepted; this attempt's records are not
    /// staged again.
    Reconciling,
    /// Rows counted per stream key, already staged or (`held`) kept for the publication to
    /// stage once the plan is accepted.
    Staged {
        counts: &'a std::collections::BTreeMap<String, u64>,
        held: &'a mut std::collections::BTreeMap<String, Vec<Value>>,
    },
}

/// Everything a publication decides before its first provider request.
pub(super) struct PublicationPlan {
    pub(super) stages: Vec<StreamStage>,
    pub(super) mapped_records: Vec<Vec<Value>>,
    pub(super) proposed_streams: std::collections::BTreeMap<String, BigQueryStreamCommit>,
    pub(super) proposed_cursor_states: std::collections::BTreeMap<String, CursorCheckpoint>,
    pub(super) query: String,
    pub(super) job_id: String,
}

impl PublicationPlan {
    pub(super) fn staging_tables(&self) -> Vec<String> {
        self.stages
            .iter()
            .map(|stage| stage.staging.clone())
            .collect()
    }
}

/// Map and validate every stream, derive its query plan, write mode and counts, and build the
/// publication query. All of it finishes before the first provider request, so a refused
/// plan reaches no table.
pub(super) fn plan_publication(
    config: &crate::bigquery_planner::DestinationConfig,
    ids: &StageIds,
    streams: &[BigQueryStreamInput],
    mut source: RecordSource<'_>,
    prior_intent: Option<&crate::bigquery_control::BigQueryQueryIntent>,
) -> Result<PublicationPlan, BigQueryApiError> {
    use crate::bigquery_control::{BigQueryStreamCommit, BigQueryTableRef};
    use runnel_core::{
        commit::{SourceSyncMode, WriteMode},
        mapping::OutputIdentity,
    };

    let mut stages = Vec::with_capacity(streams.len());
    let mut mapped_records = Vec::with_capacity(streams.len());
    let mut proposed_streams = std::collections::BTreeMap::new();
    let mut proposed_cursor_states = std::collections::BTreeMap::new();
    let mut total_records = 0usize;
    let mut total_bytes = 0usize;
    let (identity_schema, identity_format) = config
        .output_identity()
        .map_err(|_| BigQueryApiError::InvalidRequest)?;
    let output_identity = OutputIdentity {
        schema: identity_schema,
        format: identity_format,
    };
    for stream in streams {
        if proposed_streams.contains_key(&stream.stream_key) {
            return Err(BigQueryApiError::InvalidRequest);
        }
        if matches!(stream.source_mode, SourceSyncMode::FullRefresh)
            && stream.cursor_checkpoint.is_some()
            || matches!(stream.source_mode, SourceSyncMode::Incremental)
                && stream
                    .cursor_checkpoint
                    .as_ref()
                    .is_some_and(|checkpoint| checkpoint.sync_mode != SourceSyncMode::Incremental)
        {
            return Err(BigQueryApiError::InvalidRequest);
        }
        let stage = StreamStage::new(
            config,
            ids,
            stream.source_mode,
            &stream.stream_key,
            &stream.primary_keys,
            stream.cursor_field.as_deref(),
        )?;
        let key_fields = stream
            .primary_keys
            .iter()
            .map(String::as_str)
            .chain(stream.cursor_field.as_deref())
            .collect::<Vec<_>>();
        let (mapped, count) = match &mut source {
            RecordSource::Mapped(limits) => {
                let mapped = stream
                    .records
                    .iter()
                    .map(|(record, metadata)| {
                        config
                            .map_configured_record(record, metadata, &key_fields)
                            .map_err(|_| BigQueryApiError::InvalidRequest)
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                total_records = total_records
                    .checked_add(mapped.len())
                    .filter(|count| *count <= limits.records)
                    .ok_or(BigQueryApiError::InvalidRequest)?;
                for record in &mapped {
                    total_bytes = total_bytes
                        .checked_add(bounded_json(record)?.len())
                        .filter(|bytes| *bytes <= limits.bytes)
                        .ok_or(BigQueryApiError::InvalidRequest)?;
                }
                let count = mapped.len() as u64;
                (mapped, count)
            }
            RecordSource::Reconciling => (Vec::new(), 0),
            RecordSource::Staged { counts, held } => (
                held.remove(&stream.stream_key).unwrap_or_default(),
                counts
                    .get(&stream.stream_key)
                    .copied()
                    .ok_or(BigQueryApiError::InvalidRequest)?,
            ),
        };
        let source_mode = source_mode_label(stream.source_mode);
        let mode = match config
            .mode_for_source(source_mode)
            .map_err(|_| BigQueryApiError::InvalidRequest)?
        {
            crate::bigquery_planner::WriteMode::FullRefreshOverwrite => WriteMode::Overwrite,
            crate::bigquery_planner::WriteMode::FullRefreshAppend => WriteMode::Append,
            crate::bigquery_planner::WriteMode::FullRefreshOverwriteDeduped => {
                WriteMode::OverwriteDeduped
            }
            crate::bigquery_planner::WriteMode::IncrementalAppend => WriteMode::Append,
            crate::bigquery_planner::WriteMode::IncrementalAppendDeduped => {
                WriteMode::AppendDeduped
            }
        };
        // A durable query intent may already have effects at the provider. Reconcile it
        // using its accepted record counts; only fresh publication may be refused based on
        // this attempt's supplied records.
        if prior_intent.is_none()
            && config.reject_empty_overwrite
            && matches!(mode, WriteMode::Overwrite | WriteMode::OverwriteDeduped)
            && count == 0
        {
            return Err(BigQueryApiError::EmptyOverwriteRejected);
        }
        proposed_streams.insert(
            stream.stream_key.clone(),
            BigQueryStreamCommit {
                source_schema_observation: stream.source_schema_observation,
                identity: output_identity.clone(),
                target: BigQueryTableRef {
                    project: stage.plan.target.project.clone(),
                    dataset: stage.plan.target.dataset.clone(),
                    table: stage.plan.target.table.clone(),
                },
                mode,
                source_mode: stream.source_mode,
                records: count,
                windows_remaining: stream.windows_remaining,
                partition_states_evicted: stream.partition_states_evicted,
            },
        );
        if let Some(checkpoint) = &stream.cursor_checkpoint {
            proposed_cursor_states.insert(stream.stream_key.clone(), checkpoint.clone());
        }
        stages.push(stage);
        mapped_records.push(mapped);
    }
    let plans = stages
        .iter()
        .map(|stage| stage.plan.clone())
        .collect::<Vec<_>>();
    let query = crate::bigquery_planner::combine_transaction_plans(&plans)
        .map_err(|_| BigQueryApiError::InvalidRequest)?;
    let job_id = crate::bigquery_planner::query_job_id(&ids.run_id, &ids.attempt_id, "publish")
        .map_err(|_| BigQueryApiError::InvalidRequest)?;
    if let Some(intent) = prior_intent {
        let current_streams = proposed_streams
            .keys()
            .collect::<std::collections::BTreeSet<_>>();
        let intent_streams = intent
            .proposed_streams
            .keys()
            .collect::<std::collections::BTreeSet<_>>();
        if intent.job_id != job_id
            || intent.query_sha256 != hex::encode(Sha256::digest(query.as_bytes()))
            || intent_streams != current_streams
        {
            return Err(BigQueryApiError::InvalidRequest);
        }
        proposed_cursor_states = intent.proposed_cursor_states.clone();
        proposed_streams = intent.proposed_streams.clone();
    }
    Ok(PublicationPlan {
        stages,
        mapped_records,
        proposed_streams,
        proposed_cursor_states,
        query,
        job_id,
    })
}

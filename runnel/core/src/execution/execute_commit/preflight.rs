use super::{ExecutionPlan, view_runs};
#[cfg(test)]
use crate::execution::ExecutionError;
use crate::execution::{Limits, SyncMode};
use std::time::Duration;

pub(in crate::execution) type StreamCommitPreflight = (
    usize,
    crate::commit::SourceSyncMode,
    Option<u64>,
    Option<crate::commit::CursorCheckpoint>,
    Vec<crate::commit::ObjectRef>,
    // An `append_deduped` run between compactions (`compact_every_runs`): it appends its own
    // deduplicated rows instead of merging the view.
    bool,
);

impl ExecutionPlan {
    /// The kind a selected stream writes, including a source-family stream or a
    /// delegated incremental branch. A checkpoint's identity alone does not
    /// establish its value representation.
    /// What the stream's key and cursor are in this run, as the drift check records them.
    fn stream_definition(&self, index: usize) -> crate::schema_drift::StreamDefinition {
        crate::schema_drift::StreamDefinition {
            primary_key: self
                .primary_key_paths(index)
                .map(<[Vec<String>]>::to_vec)
                .unwrap_or_default(),
            cursor_field: self.cursor_field_of(index),
            cursor_kind: self.expected_cursor_kind(index).map(|kind| {
                match kind {
                    crate::commit::CursorStateKind::Datetime => "datetime",
                    crate::commit::CursorStateKind::Incrementing => "incrementing",
                    crate::commit::CursorStateKind::SyncToken => "sync_token",
                }
                .to_owned()
            }),
        }
    }

    /// The named cursor field of the stream at `index`, when it has one.
    fn cursor_field_of(&self, index: usize) -> Option<String> {
        if let Some(plan) = &self.source_document_plan {
            return plan.streams.get(index)?.cursor_field.clone();
        }
        let stream = self
            .delegated_incremental
            .get(&index)
            .map(|delegation| delegation.incremental.as_ref())
            .or_else(|| self.streams.get(index))?;
        let cursor = stream.cursor.as_ref()?;
        if !cursor.field.is_empty() {
            return Some(cursor.field.clone());
        }
        // A streaming stream's cursor is the position the feed reads from each message; the field
        // it comes from is what the operator can change.
        stream.streaming.as_ref()?.position_field()
    }

    pub(in crate::execution) fn expected_cursor_kind(
        &self,
        index: usize,
    ) -> Option<crate::commit::CursorStateKind> {
        use crate::commit::CursorStateKind;
        if let Some(plan) = &self.source_document_plan {
            return match plan.streams.get(index)?.cursor_kind? {
                crate::sources::SourceCursorKind::Datetime => Some(CursorStateKind::Datetime),
                crate::sources::SourceCursorKind::Incrementing => {
                    Some(CursorStateKind::Incrementing)
                }
                crate::sources::SourceCursorKind::SyncToken => Some(CursorStateKind::SyncToken),
            };
        }
        let stream = self
            .delegated_incremental
            .get(&index)
            .map(|delegation| delegation.incremental.as_ref())
            .or_else(|| self.streams.get(index))?;
        Some(match stream.cursor.as_ref()?.kind {
            super::super::cursor::CursorKind::Datetime => CursorStateKind::Datetime,
            super::super::cursor::CursorKind::Incrementing => CursorStateKind::Incrementing,
            super::super::cursor::CursorKind::SyncToken => CursorStateKind::SyncToken,
        })
    }

    /// Read committed output identity before starting source requests.
    #[cfg(test)]
    pub fn preflight_single_stream_commit(
        &self,
        store: &mut impl crate::commit::CommitControlPort,
        pipeline_id: &str,
        timeout: Duration,
    ) -> std::result::Result<usize, crate::commit::CommitError> {
        let index = self
            .validate_single_full_refresh_commit()
            .map_err(|error| match error {
                ExecutionError::SingleStreamCommitRequired => {
                    crate::commit::CommitError::SingleStreamRequired
                }
                ExecutionError::FullRefreshRequired => crate::commit::CommitError::FullRefreshOnly,
                _ => crate::commit::CommitError::InvalidPreparedOutput,
            })?;
        let identity = self
            .output_identity_of(index)
            .ok_or(crate::commit::CommitError::InvalidPreparedOutput)?;
        let mode = *self
            .destination_write_modes
            .first()
            .ok_or(crate::commit::CommitError::InvalidPreparedOutput)?;
        crate::commit::preflight_full_refresh(
            store,
            pipeline_id,
            &self.selected_stream_keys[0],
            identity,
            mode,
            timeout,
        )?;
        Ok(index)
    }

    /// `limits` bound a deduplicating merge: a view that holds half of them merges whatever
    /// its `compact_every_runs`, so a later merge never outgrows them.
    pub(in crate::execution) fn preflight_selected_streams(
        &self,
        store: &mut impl crate::commit::CommitControlPort,
        pipeline_id: &str,
        limits: &Limits,
        timeout: Duration,
    ) -> std::result::Result<Vec<StreamCommitPreflight>, crate::commit::CommitError> {
        if self.selected.is_empty() || self.selected.len() != self.selected_modes.len() {
            return Err(crate::commit::CommitError::InvalidPreparedOutput);
        }
        if self.destination_write_modes.len() != self.selected.len() {
            return Err(crate::commit::CommitError::InvalidPreparedOutput);
        }
        // The pointer must have room for the cursor states this run commits, so a run that
        // cannot fit fails here and not after it has read everything.
        let incremental: Vec<&str> = self
            .selected_modes
            .iter()
            .zip(&self.selected_stream_keys)
            .filter(|(mode, _)| matches!(**mode, SyncMode::Incremental))
            .map(|(_, key)| key.as_str())
            .collect();
        crate::commit::preflight_pointer_capacity(store, pipeline_id, &incremental, timeout)?;
        let mut recorded = std::collections::BTreeSet::new();
        let mut result = Vec::with_capacity(self.selected.len());
        for (position, index) in self.selected.iter().copied().enumerate() {
            let identity = self
                .output_identity_of(index)
                .ok_or(crate::commit::CommitError::InvalidPreparedOutput)?;
            // Record the schema this stream writes under, so a later run that only adds
            // optional columns can show it continues the same view. Best effort: a schema that
            // cannot be recorded (too large, a store error) only keeps the pipeline strict.
            if let Some(mapper) = self
                .mapper_of(index)
                .filter(|mapper| mapper.identity() == *identity)
                && recorded.insert(identity.schema.clone())
            {
                let _ = crate::commit::record_output_schema(
                    store,
                    pipeline_id,
                    identity,
                    mapper.identity_document(),
                    timeout,
                );
            }
            let stream_key = &self.selected_stream_keys[position];
            let mode = self.destination_write_modes[position];
            // The drift policy decides before the protocol's own identity check, so a refusal
            // names the field and the types instead of the identity.
            if self.schema_drift_checked() {
                let definition = self.stream_definition(index);
                super::drift::check(
                    store,
                    pipeline_id,
                    stream_key,
                    mode,
                    super::drift::Current {
                        identity,
                        definition: &definition,
                        policy: &self.schema_drift_of(index),
                    },
                    timeout,
                )?;
            }
            match self.selected_modes[position] {
                SyncMode::FullRefresh => {
                    crate::commit::preflight_with_scope_tuning(
                        store,
                        pipeline_id,
                        identity,
                        self.scope_tuning_predecessors
                            .get(&index)
                            .map_or(&[][..], Vec::as_slice),
                        timeout,
                        |store, identity| {
                            crate::commit::preflight_full_refresh(
                                store,
                                pipeline_id,
                                stream_key,
                                identity,
                                mode,
                                timeout,
                            )
                        },
                    )?;
                    result.push((
                        index,
                        crate::commit::SourceSyncMode::FullRefresh,
                        None,
                        None,
                        Vec::new(),
                        false,
                    ));
                }
                SyncMode::Incremental => {
                    if !matches!(
                        mode,
                        crate::commit::WriteMode::Append | crate::commit::WriteMode::AppendDeduped
                    ) {
                        return Err(crate::commit::CommitError::IncrementalRequiresAppend);
                    }
                    let cursor_identity = self
                        .cursor_identity_of(index)
                        .ok_or(crate::commit::CommitError::CursorIdentityMismatch)?;
                    let preflight = crate::commit::preflight_with_scope_tuning(
                        store,
                        pipeline_id,
                        identity,
                        self.scope_tuning_predecessors
                            .get(&index)
                            .map_or(&[][..], Vec::as_slice),
                        timeout,
                        |store, identity| {
                            crate::commit::preflight_incremental(
                                store,
                                pipeline_id,
                                stream_key,
                                identity,
                                cursor_identity,
                                timeout,
                            )
                        },
                    )?;
                    // A changed cursor never stops the stream: the stored checkpoint is continued
                    // from when it reads under the current cursor, and dropped (the stream starts
                    // again from its start) when it does not. The checkpoint it replaces stays in
                    // the pointer until this run commits its own.
                    let checkpoint = match preflight.checkpoint {
                        Some(checkpoint) => {
                            let kind_changed =
                                Some(checkpoint.kind) != self.expected_cursor_kind(index);
                            self.continue_from(
                                index,
                                stream_key,
                                checkpoint,
                                cursor_identity,
                                kind_changed,
                            )?
                        }
                        None => None,
                    };
                    let previous_objects = if mode == crate::commit::WriteMode::AppendDeduped
                        && !crate::destinations::skips_previous_reads(&self.manifest_inputs)
                    {
                        crate::commit::resolve_stream_view_for_read(
                            store,
                            pipeline_id,
                            stream_key,
                            timeout,
                        )?
                        .map(|view| {
                            if !crate::commit::view_continues_under(
                                store,
                                pipeline_id,
                                &view.identity,
                                view.identity_reset,
                                identity,
                                timeout,
                            )? {
                                return Err(crate::commit::CommitError::AppendIdentityMismatch);
                            }
                            Ok(view.objects)
                        })
                        .transpose()?
                        .unwrap_or_default()
                    } else {
                        Vec::new()
                    };
                    // Between compactions the run appends its rows: the view then holds the
                    // compacting run's objects and one delta per run since.
                    let interval = self
                        .destination
                        .as_ref()
                        .map_or(1, |destination| destination.compact_every_runs);
                    let (records, bytes) =
                        previous_objects
                            .iter()
                            .fold((0_u64, 0_u64), |(records, bytes), object| {
                                (
                                    records.saturating_add(object.records),
                                    bytes.saturating_add(object.bytes),
                                )
                            });
                    let half_full = records.saturating_mul(2) >= limits.records as u64
                        || bytes.saturating_mul(2)
                            >= limits.total_bytes.min(crate::dedup::MAX_DEDUP_BYTES) as u64;
                    let appends_delta = interval > 1
                        && !previous_objects.is_empty()
                        && !half_full
                        && view_runs(&previous_objects, pipeline_id) < interval as usize;
                    result.push((
                        index,
                        crate::commit::SourceSyncMode::Incremental,
                        preflight.pointer_generation,
                        checkpoint,
                        if appends_delta {
                            Vec::new()
                        } else {
                            previous_objects
                        },
                        appends_delta,
                    ));
                }
            }
        }
        Ok(result)
    }
}

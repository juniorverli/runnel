//! Matching exported per-stream cursor checkpoints to the selected streams of a plan.
use super::*;

/// One stream checkpoint as an export supplied it: the stream's identity and the object
/// under its state key. An envelope parser builds these; the matching here never reads
/// the envelope.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StreamStateInput {
    pub namespace: Option<String>,
    pub name: String,
    pub cursor_state: serde_json::Map<String, Value>,
}

/// The envelope a state export uses: the Airbyte Protocol `STREAM` message, or the
/// declarative family envelope whose stream state sits at the top level of each message.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StateEnvelope {
    Protocol,
    Family,
}

impl ExecutionPlan {
    /// The envelope this plan's state exports use: the family envelope for a source
    /// document plan, the Airbyte Protocol envelope otherwise.
    pub fn state_envelope(&self) -> StateEnvelope {
        if self.source_document_plan.is_some() {
            StateEnvelope::Family
        } else {
            StateEnvelope::Protocol
        }
    }

    /// Match exported stream checkpoints to the selected streams of this plan.
    /// Unknown, duplicate, full-refresh, partial, or incompatible checkpoints
    /// fail closed; the plan's own cursor kinds and partition rules decide the
    /// imported values.
    ///
    /// Envelope checks run before matching (see `runnel_airbyte::state_import`). An input
    /// with two faults can therefore report the envelope fault where the old single-pass
    /// import reported a matching fault: for example, a full-refresh stream whose
    /// `stream_state` is not an object returns `Configuration`, not `Unsupported`. Each
    /// single fault keeps its variant.
    pub fn import_stream_states(
        &self,
        inputs: &[StreamStateInput],
        allow_partial: bool,
    ) -> std::result::Result<BTreeMap<usize, Value>, ExecutionError> {
        if let Some(plan) = &self.source_document_plan {
            return self.import_family_stream_states(plan, inputs, allow_partial);
        }
        if self.selected.is_empty()
            || self.selected.len() != self.selected_modes.len()
            || self.selected.len() != self.selected_stream_keys.len()
            || (!allow_partial
                && self
                    .selected_modes
                    .iter()
                    .any(|mode| *mode != SyncMode::Incremental))
        {
            return Err(ExecutionError::Configuration);
        }
        if inputs.len() > self.selected.len()
            || (!allow_partial && inputs.len() != self.selected.len())
        {
            return Err(ExecutionError::Configuration);
        }
        let mut imported = BTreeMap::new();
        for input in inputs {
            let key = selection_key(input)?;
            let selected_position = self
                .selected_stream_keys
                .iter()
                .position(|selected| selected == &key)
                .ok_or(ExecutionError::Configuration)?;
            let index = self.selected[selected_position];
            if self.selected_modes[selected_position] != SyncMode::Incremental {
                return Err(ExecutionError::Unsupported);
            }
            let cursor = self
                .delegated_incremental
                .get(&index)
                .map(|delegation| delegation.incremental.as_ref())
                .or_else(|| self.streams.get(index))
                .and_then(|stream| stream.cursor.as_ref())
                .filter(|cursor| cursor.kind == CursorKind::Datetime)
                .ok_or(ExecutionError::Unsupported)?;
            let stream_plan = self
                .delegated_incremental
                .get(&index)
                .map(|delegation| delegation.incremental.as_ref())
                .or_else(|| self.streams.get(index))
                .ok_or(ExecutionError::Configuration)?;
            let cursor_state = &input.cursor_state;
            let value = if let Some(partition) = stream_plan
                .partition
                .as_ref()
                .filter(|_| stream_plan.partitioned_state())
            {
                state::import_partition_cursor_state(
                    partition,
                    cursor,
                    cursor_state,
                    stream_plan.legacy_partition_state_migration,
                )?
            } else {
                // A global substream cursor is exported as `{"use_global_cursor": true, "state":
                // {<field>: value}, "states": [...]}`: its one value is the cursor.
                let holder = if cursor.global {
                    cursor_state
                        .get("state")
                        .and_then(Value::as_object)
                        .unwrap_or(cursor_state)
                } else {
                    cursor_state
                };
                let value = holder
                    .get(&cursor.field)
                    .ok_or(ExecutionError::Configuration)?;
                super::super::cursor::parse_cursor_datetime(cursor, value)?;
                value.clone()
            };
            if imported.insert(index, value).is_some() {
                return Err(ExecutionError::Collision);
            }
        }
        if !allow_partial && imported.len() != self.selected.len() {
            return Err(ExecutionError::Configuration);
        }
        Ok(imported)
    }

    fn import_family_stream_states(
        &self,
        plan: &crate::sources::SourceDocumentPlan,
        inputs: &[StreamStateInput],
        allow_partial: bool,
    ) -> std::result::Result<BTreeMap<usize, Value>, ExecutionError> {
        if inputs.len() > self.selected.len() {
            return Err(ExecutionError::Configuration);
        }
        let mut imported = BTreeMap::new();
        for input in inputs {
            let key = selection_key(input)?;
            let position = self
                .selected_stream_keys
                .iter()
                .position(|selected| selected == &key)
                .ok_or(ExecutionError::Configuration)?;
            let index = self.selected[position];
            let stream = plan
                .streams
                .get(index)
                .ok_or(ExecutionError::Configuration)?;
            if self.selected_modes[position] != SyncMode::Incremental {
                return Err(ExecutionError::Unsupported);
            }
            let field = stream
                .cursor_field
                .as_deref()
                .ok_or(ExecutionError::Configuration)?;
            let value = input
                .cursor_state
                .get(field)
                .filter(|value| Self::native_cursor_value_is_valid(stream, value))
                .cloned()
                .ok_or(ExecutionError::Configuration)?;
            if imported.insert(index, value).is_some() {
                return Err(ExecutionError::Collision);
            }
        }
        if !allow_partial && imported.len() != self.selected.len() {
            return Err(ExecutionError::Configuration);
        }
        Ok(imported)
    }

    /// Whether any imported checkpoint belongs to a parent-derived partition
    /// router whose actual values must be resolved from the source.
    pub fn imported_state_needs_partition_resolution(
        &self,
        imported: &BTreeMap<usize, Value>,
    ) -> bool {
        imported.keys().any(|index| {
            self.streams
                .get(*index)
                .is_some_and(|stream| stream.partition.as_ref().is_some_and(Partition::has_parent))
        })
    }

    /// Resolve parent-derived partitions through bounded source checks and
    /// reject imported cursor keys that are not present in the live partition
    /// set. Call this before the state-import CAS.
    #[allow(clippy::too_many_arguments)]
    pub fn validate_imported_partitions(
        &self,
        imported: &BTreeMap<usize, Value>,
        http: &mut dyn HttpPort,
        secrets: &mut dyn SecretPort,
        clock: &mut dyn Clock,
        sink: &mut dyn RecordSink,
        limits: &Limits,
        pins: &BTreeMap<String, String>,
    ) -> Result<super::super::ExecutionReport> {
        let streams = imported
            .keys()
            .filter(|index| {
                self.streams.get(**index).is_some_and(|stream| {
                    stream.partition.as_ref().is_some_and(Partition::has_parent)
                })
            })
            .copied()
            .collect::<Vec<_>>();
        if streams.is_empty() {
            return Ok(super::super::ExecutionReport::default());
        }
        for index in &streams {
            let valid = imported[index]
                .as_object()
                .filter(|states| {
                    !states.is_empty()
                        && states.keys().all(|key| {
                            key.len() == 64 && key.bytes().all(|byte| byte.is_ascii_hexdigit())
                        })
                })
                .is_some();
            if !valid {
                return Err(ExecutionError::Configuration);
            }
        }
        let outcome = self.check_streams(&streams, http, secrets, clock, sink, limits, pins)?;
        for index in &streams {
            let resolved = outcome
                .resolved_partition_keys
                .get(index)
                .ok_or(ExecutionError::Configuration)?;
            if imported[index]
                .as_object()
                .ok_or(ExecutionError::Configuration)?
                .keys()
                .any(|key| !resolved.contains(key))
            {
                return Err(ExecutionError::Configuration);
            }
        }
        Ok(outcome.report)
    }
}

/// The key the plan's selected stream keys use: the serialized namespace and name.
fn selection_key(input: &StreamStateInput) -> std::result::Result<String, ExecutionError> {
    serde_json::to_string(&(&input.namespace, &input.name))
        .map_err(|_| ExecutionError::Configuration)
}

#[cfg(test)]
#[path = "../../../tests/unit/execution/plan/import_state/tests.rs"]
mod tests;

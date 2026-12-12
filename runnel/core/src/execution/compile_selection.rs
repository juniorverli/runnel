//! Reuse the whole-manifest diagnostic audit outside the selected dependency closure.
use super::plan::{StreamDelegation, StreamSlots};
use super::{DestinationConfig, ExecutionPlan, Result, Stream};
use crate::{mapping::Mapper, validation::StreamDescriptor};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

/// Owned results from the immediately preceding audit of this source and connection.
/// Keep declaration indices and token IDs intact: both participate in execution state.
pub(crate) struct CompiledStreams {
    streams: StreamSlots,
    delegated_incremental: BTreeMap<usize, StreamDelegation>,
    token_declarations: Vec<Value>,
}

impl CompiledStreams {
    pub(super) fn discard_required(
        &mut self,
        declarations: &[Value],
        descriptors: &[StreamDescriptor],
        connection: &Value,
    ) -> Result<()> {
        for index in required_streams(declarations, descriptors, connection, &[])? {
            self.streams.take(index);
            self.delegated_incremental.remove(&index);
        }
        Ok(())
    }

    pub(super) fn take(&mut self, index: usize) -> Option<(Stream, Option<StreamDelegation>)> {
        let stream = self.streams.take(index)?;
        Some((stream, self.delegated_incremental.remove(&index)))
    }
}

pub(crate) fn compile_for_audit(
    source: &Value,
    connection: &Value,
    failed_stream: &mut Option<usize>,
) -> Result<CompiledStreams> {
    let mut token_declarations = Vec::new();
    let plan = super::compile::compile_with_declarations(
        source,
        connection,
        None,
        None,
        failed_stream,
        &mut token_declarations,
        super::compile::StreamCompilation::default(),
    )?;
    Ok(CompiledStreams {
        streams: plan.streams,
        delegated_incremental: plan.delegated_incremental,
        token_declarations,
    })
}

/// The audit saw exactly these documents before destination bindings were added.
/// Unselected streams keep their audited results; selected streams and ancestors
/// compile with the final bindings. Shared validation and preflight still run.
pub(crate) fn compile_audited(
    source: &Value,
    connection: &Value,
    mapper: Option<Mapper>,
    destination: Option<DestinationConfig>,
    failed_stream: &mut Option<usize>,
    mut audited: Option<CompiledStreams>,
    native: bool,
) -> Result<ExecutionPlan> {
    let mut tokens = audited
        .as_mut()
        .map(|audit| std::mem::take(&mut audit.token_declarations))
        .unwrap_or_default();
    super::compile::compile_with_declarations(
        source,
        connection,
        mapper,
        destination,
        failed_stream,
        &mut tokens,
        super::compile::StreamCompilation {
            audited,
            selected_probes: None,
            native,
        },
    )
}

/// Compile only the streams this operation can execute and their transitively required parents.
pub(crate) fn compile_selected(
    source: &Value,
    connection: &Value,
    mapper: Option<Mapper>,
    destination: Option<DestinationConfig>,
    failed_stream: &mut Option<usize>,
    probes: &[StreamDescriptor],
    native: bool,
) -> Result<ExecutionPlan> {
    super::compile::compile_with_declarations(
        source,
        connection,
        mapper,
        destination,
        failed_stream,
        &mut Vec::new(),
        super::compile::StreamCompilation {
            audited: None,
            selected_probes: Some(probes),
            native,
        },
    )
}

pub(super) fn required_streams(
    declarations: &[Value],
    descriptors: &[StreamDescriptor],
    connection: &Value,
    probes: &[StreamDescriptor],
) -> Result<BTreeSet<usize>> {
    let mut required = BTreeSet::new();
    let mut pending = connection["streams"]
        .as_array()
        .ok_or(super::ExecutionError::Configuration)?
        .iter()
        .map(|selection| {
            let descriptor =
                crate::stream_descriptor(selection).ok_or(super::ExecutionError::Configuration)?;
            descriptors
                .iter()
                .position(|candidate| candidate == &descriptor)
                .ok_or(super::ExecutionError::Configuration)
        })
        .collect::<Result<Vec<_>>>()?;
    for probe in probes {
        pending.push(
            descriptors
                .iter()
                .position(|descriptor| descriptor == probe)
                .ok_or(super::ExecutionError::Configuration)?,
        );
    }
    while let Some(index) = pending.pop() {
        if required.insert(index) {
            visit_stream_parents(&declarations[index], &mut |parent| {
                if let Some(descriptor) = crate::stream_descriptor(parent)
                    && let Some(index) = descriptors
                        .iter()
                        .position(|candidate| candidate == &descriptor)
                {
                    pending.push(index);
                }
                // A delegation branch can also have an inline parent in its own
                // nested plan. That compiler owns its separate parent registry.
            });
        }
    }
    Ok(required)
}

fn visit_stream_parents(stream: &Value, visit: &mut impl FnMut(&Value)) {
    if let Some(router) = stream.pointer("/retriever/partition_router") {
        visit_router_parents(router, visit);
    }
    for branch in ["full_refresh_stream", "incremental_stream"] {
        if let Some(stream) = stream.get(branch) {
            visit_stream_parents(stream, visit);
        }
    }
}

fn visit_router_parents(router: &Value, visit: &mut impl FnMut(&Value)) {
    if let Some(routers) = router.as_array() {
        for router in routers {
            visit_router_parents(router, visit);
        }
    }
    if let Some(underlying) = router.get("underlying_partition_router") {
        visit_router_parents(underlying, visit);
    }
    if let Some(parents) = router
        .get("parent_stream_configs")
        .and_then(Value::as_array)
    {
        for parent in parents {
            if let Some(stream) = parent.get("stream") {
                visit(stream);
            }
        }
    }
}

impl ExecutionPlan {
    /// The one source parent whose completed windows a selected child can checkpoint.
    pub(super) fn checkpoint_parent(&self, stream: &super::Stream) -> Option<usize> {
        use super::cursor::{CursorKind, Partition};
        let Some(Partition::Parent {
            index,
            incremental_dependency: true,
            others,
            ..
        }) = &stream.partition
        else {
            return None;
        };
        let parent = self.streams.get(*index)?;
        (others.is_empty()
            && stream.partitioned_state()
            && stream
                .cursor
                .as_ref()
                .is_some_and(|cursor| cursor.kind == CursorKind::Datetime)
            && !self.delegated_incremental.contains_key(index)
            && parent.partition.is_none()
            && parent
                .cursor
                .as_ref()
                .is_some_and(|cursor| cursor.kind == CursorKind::Datetime && cursor.step.is_some()))
        .then_some(*index)
    }

    /// Checkpoint a stepped datetime stream, or a child after each window of its incremental
    /// parent. Object sinks may stage parts for multiple output dates at each checkpoint.
    pub(crate) fn can_checkpoint(&self, index: usize) -> bool {
        if self.delegated_incremental.contains_key(&index) {
            return self.date_partitioning_of(index).is_none();
        }
        self.streams.get(index).is_some_and(|stream| {
            self.checkpoint_parent(stream).is_some()
                || (stream.partition.is_none()
                    && stream.cursor.as_ref().is_some_and(|cursor| {
                        cursor.kind == super::cursor::CursorKind::Datetime && cursor.step.is_some()
                    }))
        })
    }

    /// Whether the stream's cursor state is one value per partition. Such a state has no single
    /// boundary value, so it carries no boundary record counts.
    pub(super) fn partitioned_cursor_state(&self, index: usize) -> bool {
        self.source_document_plan
            .as_ref()
            .and_then(|plan| plan.streams.get(index))
            .map(|stream| stream.partitioned_cursor_state)
            .unwrap_or_else(|| self.streams[index].partitioned_state())
    }
}

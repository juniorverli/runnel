//! Validation of root stream-group membership and dependency conflicts.
use super::compile::fields_of;
use super::{ExecutionError, Result, plan::StreamSlots};
use serde_json::Value;
use std::collections::BTreeSet;

pub(super) fn compile_stream_groups(
    source: &Value,
    descriptors: &[crate::validation::StreamDescriptor],
    streams: &StreamSlots,
) -> Result<Vec<Option<usize>>> {
    let mut membership = vec![None; descriptors.len()];
    let Some(groups) = source.get("stream_groups") else {
        return Ok(membership);
    };
    let groups = groups.as_object().ok_or(ExecutionError::Configuration)?;
    if groups.len() > 256 {
        return Err(ExecutionError::Budget);
    }
    for (group_index, group) in groups.values().enumerate() {
        fields_of(group, "StreamGroup")?;
        if group
            .get("action")
            .and_then(|action| action.get("type"))
            .and_then(Value::as_str)
            != Some("BlockSimultaneousSyncsAction")
        {
            return Err(ExecutionError::Unsupported);
        }
        let members = group
            .get("streams")
            .and_then(Value::as_array)
            .filter(|members| !members.is_empty())
            .ok_or(ExecutionError::Configuration)?;
        if members.len() > 256 {
            return Err(ExecutionError::Budget);
        }
        let mut seen = BTreeSet::new();
        for member in members {
            let descriptor =
                crate::stream_descriptor(member).ok_or(ExecutionError::Configuration)?;
            let mut matching = descriptors
                .iter()
                .enumerate()
                .filter(|(_, candidate)| candidate.name == descriptor.name);
            let (index, _) = matching.next().ok_or(ExecutionError::Configuration)?;
            if matching.next().is_some() {
                return Err(ExecutionError::Configuration);
            }
            if !seen.insert(index) || membership[index].replace(group_index).is_some() {
                return Err(ExecutionError::Configuration);
            }
        }
    }

    // The CDK rejects groups which contain both a stream and one of its
    // ancestors: serializing those reads would deadlock dependency execution.
    for (child, _) in streams.indexed() {
        let Some(group_index) = membership[child] else {
            continue;
        };
        // Every transitive ancestor, through every parent edge.
        let mut pending = vec![child];
        let mut seen = std::collections::BTreeSet::new();
        while let Some(current) = pending.pop() {
            let Some(partition) = &streams[current].partition else {
                continue;
            };
            for ancestor in partition.parent_indices() {
                if membership[ancestor] == Some(group_index) {
                    return Err(ExecutionError::Configuration);
                }
                if seen.insert(ancestor) {
                    pending.push(ancestor);
                }
            }
        }
    }
    Ok(membership)
}

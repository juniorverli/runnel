//! Stream transformation compilation and original-row partition admission.
use super::transform::RecordTransform;
use super::{ExecutionError, Result};
use serde_json::Value;

pub(super) fn compile(value: Option<&Value>) -> Result<Vec<RecordTransform>> {
    Ok(value
        .map(|items| {
            items
                .as_array()
                .ok_or(ExecutionError::Configuration)?
                .iter()
                .map(RecordTransform::compile)
                .collect::<Result<Vec<_>>>()
        })
        .transpose()?
        .unwrap_or_default())
}

/// Check only output streams. Other streams can be internal traversal parents,
/// whose transformations do not participate in the partitioned output identity.
pub(super) fn validate_partition_composition(transformations: &[RecordTransform]) -> Result<()> {
    if transformations
        .iter()
        .any(|transform| !transform.partition_scope_composition_safe())
    {
        return Err(ExecutionError::Configuration);
    }
    Ok(())
}

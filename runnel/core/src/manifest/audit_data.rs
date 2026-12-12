//! The audit of a JSON request body, which is data and holds no component.
use super::{Audit, audit_value};
use crate::Diagnostic;
use serde_json::Value;

/// Audits a JSON body: only its strings are templates; no object in it is a component.
pub(super) fn audit_data(
    value: &Value,
    path: &str,
    context: &Audit<'_>,
    keys: bool,
) -> Result<(), Diagnostic> {
    match value {
        Value::Object(fields) => fields.iter().try_for_each(|(name, child)| {
            audit_data(child, &format!("{path}/{name}"), context, keys)
        }),
        Value::Array(items) => items.iter().enumerate().try_for_each(|(index, child)| {
            audit_data(child, &format!("{path}/{index}"), context, keys)
        }),
        Value::String(_) => audit_value(value, path, context, keys),
        _ => Ok(()),
    }
}

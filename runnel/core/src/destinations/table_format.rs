//! The table-format extension point. A format registers under the `table` name it owns, and an
//! object destination validates that name's rules through it, so a format can live outside the core.
use crate::Diagnostic;
use serde_json::Value;
use std::sync::{Arc, PoisonError, RwLock};

/// Validation rules of one `table` format, such as `iceberg`.
pub trait TableFormat: Send + Sync {
    /// The `table` value this format owns.
    fn name(&self) -> &'static str;
    /// Whether tables of this format can sit beside landed raw files. A format that has not
    /// reserved columns for the file profile refuses them.
    fn accepts_files(&self) -> bool {
        false
    }
    /// Append this format's diagnostics for the destination document, in the order they apply.
    /// `selected` is the number of selected streams.
    fn validate(&self, destination: &Value, selected: usize, errors: &mut Vec<Diagnostic>);
}

static TABLE_FORMATS: RwLock<Vec<Arc<dyn TableFormat>>> = RwLock::new(Vec::new());

/// Register a table format under its name. The first registration of a name wins: the call returns
/// `false` when the name is already taken, and when the name is empty.
pub fn register_table_format(format: Arc<dyn TableFormat>) -> bool {
    let name = format.name();
    if name.is_empty() {
        return false;
    }
    let mut formats = TABLE_FORMATS
        .write()
        .unwrap_or_else(PoisonError::into_inner);
    if formats.iter().any(|entry| entry.name() == name) {
        return false;
    }
    formats.push(format);
    true
}

/// The registered table format that owns `name`.
pub fn table_format(name: &str) -> Option<Arc<dyn TableFormat>> {
    TABLE_FORMATS
        .read()
        .unwrap_or_else(PoisonError::into_inner)
        .iter()
        .find(|entry| entry.name() == name)
        .cloned()
}

/// The names of the registered table formats, in registration order.
pub fn registered_table_formats() -> Vec<&'static str> {
    TABLE_FORMATS
        .read()
        .unwrap_or_else(PoisonError::into_inner)
        .iter()
        .map(|entry| entry.name())
        .collect()
}

#[cfg(test)]
#[path = "../../tests/unit/destinations/table_format/tests.rs"]
mod tests;

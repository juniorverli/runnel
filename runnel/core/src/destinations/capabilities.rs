//! Operation-scoped declarations shared by preflight, adapters and support docs.
use serde::Serialize;
use serde_json::Value;

use super::{not_compiled, registered};
use crate::Diagnostic;
use crate::commit::{SourceSyncMode, WriteMode};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum DestinationOperation {
    NativeRun,
}

/// The diagnostic for a destination type that does not implement the requested operation. Every
/// refusal of a destination type, before any client is built, uses this one code.
pub const OPERATION_UNSUPPORTED: &str = "RNL-DESTINATION-OPERATION-UNSUPPORTED";

/// Physical maintenance is independent of source execution.
/// An adapter must explicitly opt in; ordinary object support never implies it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub struct RepartitionCapabilities {
    pub formats: &'static [&'static str],
    pub max_selected_streams: usize,
    pub same_namespace_only: bool,
    pub preserves_source_state: bool,
}

pub const OBJECT_REPARTITION_CAPABILITIES: RepartitionCapabilities = RepartitionCapabilities {
    formats: &["avro", "parquet"],
    max_selected_streams: 1,
    same_namespace_only: true,
    preserves_source_state: true,
};

pub fn repartition_capabilities(kind: &str) -> Option<RepartitionCapabilities> {
    if not_compiled(kind).is_some() {
        return None;
    }
    registered(kind)?.contract.repartition_capabilities()
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub struct ModePair {
    pub source: SourceSyncMode,
    pub destination: WriteMode,
}

/// The five existing source/destination semantics. Adapters translate accepted
/// modes to their physical write strategy; they do not redefine compatibility.
pub const STANDARD_MODE_PAIRS: &[ModePair] = &[
    ModePair {
        source: SourceSyncMode::FullRefresh,
        destination: WriteMode::Append,
    },
    ModePair {
        source: SourceSyncMode::FullRefresh,
        destination: WriteMode::Overwrite,
    },
    ModePair {
        source: SourceSyncMode::FullRefresh,
        destination: WriteMode::OverwriteDeduped,
    },
    ModePair {
        source: SourceSyncMode::Incremental,
        destination: WriteMode::Append,
    },
    ModePair {
        source: SourceSyncMode::Incremental,
        destination: WriteMode::AppendDeduped,
    },
];

/// Accepting checkpoint configuration does not necessarily publish each window.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum CheckpointBehavior {
    Unsupported,
    Independent,
    WithRun,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub struct OperationCapabilities {
    pub mode_pairs: &'static [ModePair],
    pub default_write_mode: Option<WriteMode>,
    /// Whether each row carries the `_runnel_*` control columns.
    pub control_columns: bool,
    pub checkpoint: CheckpointBehavior,
    pub checkpoint_write_modes: &'static [WriteMode],
    /// Native configuration options this operation must not silently ignore.
    pub unsupported_config_fields: &'static [&'static str],
}

impl OperationCapabilities {
    /// Apply this operation's modes and supported options to an
    /// adapter schema. Reapplying with another operation replaces only the
    /// constraints generated here; adapter-owned constraints remain intact.
    pub fn constrain_specification(self, mut specification: Value) -> Value {
        const GENERATED_CONSTRAINT: &str = "runnel-operation-capabilities";
        let schema = &mut specification["connection_specification"];
        if let Some(rules) = schema.get_mut("allOf").and_then(Value::as_array_mut) {
            rules.retain(|rule| {
                rule.get("$comment").and_then(Value::as_str) != Some(GENERATED_CONSTRAINT)
            });
        }
        let mut generated_rules = Vec::new();
        let mut modes = Vec::new();
        for pair in self.mode_pairs {
            if !modes.contains(&pair.destination) {
                modes.push(pair.destination);
            }
        }
        if let Some(property) = schema
            .get_mut("properties")
            .and_then(|properties| properties.get_mut("write_mode"))
        {
            property["enum"] = serde_json::json!(modes);
            if let Some(default) = self.default_write_mode {
                property["default"] = serde_json::json!(default);
            } else if let Some(property) = property.as_object_mut() {
                property.remove("default");
            }
        }
        if !self.unsupported_config_fields.is_empty() {
            if let Some(properties) = schema.get_mut("properties").and_then(Value::as_object_mut) {
                for field in self.unsupported_config_fields {
                    properties.remove(*field);
                }
            }
            if let Some(required) = schema.get_mut("required").and_then(Value::as_array_mut) {
                required.retain(|field| {
                    !field
                        .as_str()
                        .is_some_and(|field| self.unsupported_config_fields.contains(&field))
                });
            }
            // Reject even with open additionalProperties or patternProperties;
            // merely removing a property would otherwise still accept it.
            let forbidden = self
                .unsupported_config_fields
                .iter()
                .map(|field| serde_json::json!({"required":[field]}))
                .collect::<Vec<_>>();
            generated_rules.push(serde_json::json!({
                "$comment": GENERATED_CONSTRAINT,
                "not": {"anyOf": forbidden},
            }));
        }
        if !generated_rules.is_empty() {
            let rules = schema
                .as_object_mut()
                .expect("adapter specification is an object")
                .entry("allOf")
                .or_insert_with(|| serde_json::json!([]));
            rules
                .as_array_mut()
                .expect("allOf is an array")
                .extend(generated_rules);
        } else if schema
            .get("allOf")
            .and_then(Value::as_array)
            .is_some_and(Vec::is_empty)
        {
            schema
                .as_object_mut()
                .expect("adapter specification is an object")
                .remove("allOf");
        }
        specification
    }

    pub fn supports_pair(self, source: SourceSyncMode, destination: WriteMode) -> bool {
        self.mode_pairs.contains(&ModePair {
            source,
            destination,
        })
    }

    pub fn supports_write_mode(self, mode: WriteMode) -> bool {
        self.mode_pairs.iter().any(|pair| pair.destination == mode)
    }
}

pub fn is_deduplicated(mode: WriteMode) -> bool {
    mode.is_deduplicated()
}

pub fn parse_write_mode(value: &str) -> Option<WriteMode> {
    WriteMode::parse(value)
}

pub fn parse_source_mode(value: &str) -> Option<SourceSyncMode> {
    SourceSyncMode::parse(value)
}

/// Object-output declaration of a native run.
pub fn object_capabilities(operation: DestinationOperation) -> OperationCapabilities {
    match operation {
        DestinationOperation::NativeRun => OperationCapabilities {
            mode_pairs: STANDARD_MODE_PAIRS,
            default_write_mode: None,
            control_columns: true,
            checkpoint: CheckpointBehavior::Independent,
            checkpoint_write_modes: &[WriteMode::Append],
            unsupported_config_fields: &[],
        },
    }
}

/// Query the compiled registry.
pub fn capabilities(kind: &str, operation: DestinationOperation) -> Option<OperationCapabilities> {
    if not_compiled(kind).is_some() {
        return None;
    }
    registered(kind)?.contract.capabilities(operation)
}

/// Whether the destination `kind`, as configured in `destination`, can land raw files. A
/// destination that is not compiled in or not registered cannot. An object destination can unless
/// its `table` names a format that refuses them.
pub fn accepts_files(kind: &str, destination: &Value) -> bool {
    if not_compiled(kind).is_some() {
        return false;
    }
    let Some(registration) = registered(kind) else {
        return false;
    };
    registration.flags.accepts_files
        && match destination.get("table").and_then(Value::as_str) {
            None | Some("files") => true,
            Some(name) => super::table_format(name).is_some_and(|format| format.accepts_files()),
        }
}

fn diagnostic(code: &'static str, path: &str, message: &'static str) -> Diagnostic {
    Diagnostic {
        http_error: None,
        code,
        document: "destination",
        path: path.into(),
        message,
    }
}

/// Pure preflight: no source, credential, storage or destination access. An empty
/// source-mode list checks the operation and the configuration alone.
/// Adapter configuration/schema validation remains required as a separate step.
///
/// # Errors
/// Returns a safe operation or mode diagnostic.
pub fn preflight_operation(
    kind: &str,
    operation: DestinationOperation,
    destination: &Value,
    source_modes: &[SourceSyncMode],
) -> Result<(), Diagnostic> {
    let declared = capabilities(kind, operation).ok_or_else(|| {
        diagnostic(
            OPERATION_UNSUPPORTED,
            "/type",
            "The destination does not implement the requested operation in this build.",
        )
    })?;
    if let Some(field) = declared
        .unsupported_config_fields
        .iter()
        .find(|field| destination.get(**field).is_some())
    {
        return Err(diagnostic(
            "RNL-DESTINATION-OPTION-UNSUPPORTED",
            &format!("/{field}"),
            "The requested operation does not support this destination configuration option.",
        ));
    }
    let mode = match destination.get("write_mode") {
        None => declared.default_write_mode,
        Some(value) => value.as_str().and_then(parse_write_mode),
    }
    .ok_or_else(|| {
        diagnostic(
            "RNL-DESTINATION-WRITE-MODE-INVALID",
            "/write_mode",
            "Destination write_mode is invalid.",
        )
    })?;
    if !declared.supports_write_mode(mode) {
        return Err(diagnostic(
            "RNL-DESTINATION-WRITE-MODE-UNSUPPORTED",
            "/write_mode",
            "The requested operation does not support this destination write mode.",
        ));
    }
    if source_modes
        .iter()
        .any(|source| !declared.supports_pair(*source, mode))
    {
        return Err(diagnostic(
            "RNL-SYNC-DESTINATION-INCOMPATIBLE",
            "/write_mode",
            "The selected source sync mode is incompatible with this destination operation.",
        ));
    }
    Ok(())
}

/// Machine-readable support documentation generated from the compiled registry.
pub fn support_matrix() -> Value {
    let mut kinds = super::REGISTRY
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .entries
        .iter()
        .map(|entry| entry.destination_type)
        .collect::<Vec<_>>();
    kinds.sort_unstable();
    kinds.dedup();
    kinds
        .into_iter()
        .filter(|kind| not_compiled(kind).is_none())
        .map(|kind| (kind.to_owned(), operation_specification(kind)))
        .collect::<serde_json::Map<_, _>>()
        .into()
}

pub(super) fn operation_specification(kind: &str) -> Value {
    serde_json::json!({
        "native_run": capabilities(kind, DestinationOperation::NativeRun),
        "repartition": repartition_capabilities(kind),
    })
}

#[cfg(test)]
#[path = "../../tests/unit/destinations/capability_tests.rs"]
mod tests;

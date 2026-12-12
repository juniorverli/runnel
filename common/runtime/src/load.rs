//! Shared connection loading (offline and with ports) plus compiled-adapter checks for the
//! `runnel` and `runnel-transform` binaries.
use std::path::Path;

use runnel_core::execution::{Clock, HttpPort, Limits, SecretPort};
use runnel_core::{LoadPorts, LoadScope, ValidatedConfiguration, ValidationFailure};

/// The Connection document a command was given. A command without one is refused before any
/// effect: `--connection` is the one way to name a connection.
pub fn required_connection(connection: Option<&Path>) -> Result<&Path, ValidationFailure> {
    connection.ok_or_else(|| {
        ValidationFailure(vec![runnel_core::diagnostic(
            "RNL-CLI-CONNECTION-REQUIRED",
            "connection",
            "",
            "Provide --connection.",
        )])
    })
}

/// Registers via `register` and loads the Connection document, with the Source and Destination
/// documents it links, offline (no network or secret fetches).
pub fn load_connection(
    connection: Option<&Path>,
    register: impl FnOnce(),
) -> Result<ValidatedConfiguration, ValidationFailure> {
    register();
    runnel_core::load_connection(required_connection(connection)?, LoadScope::All, None)
}

/// Registers via `register`, loads the connection with caller-supplied ports for dynamic HTTP
/// components, and ensures the destination (and source, if compiled) adapters are present.
pub fn load_executable_connection(
    connection: Option<&Path>,
    scope: LoadScope,
    http: &mut dyn HttpPort,
    secrets: &mut dyn SecretPort,
    clock: &mut dyn Clock,
    limits: &Limits,
    register: impl FnOnce(),
) -> Result<ValidatedConfiguration, ValidationFailure> {
    load_executable_stream(
        connection, scope, None, http, secrets, clock, limits, register,
    )
}

/// [`load_executable_connection`], with the connection's selection narrowed to `stream` when one is
/// named (see `runnel_core::load_connection_stream`).
#[allow(clippy::too_many_arguments)]
pub fn load_executable_stream(
    connection: Option<&Path>,
    scope: LoadScope,
    stream: Option<&str>,
    http: &mut dyn HttpPort,
    secrets: &mut dyn SecretPort,
    clock: &mut dyn Clock,
    limits: &Limits,
    register: impl FnOnce(),
) -> Result<ValidatedConfiguration, ValidationFailure> {
    register();
    let path = required_connection(connection)?;
    let ports = Some(LoadPorts {
        http,
        secrets,
        clock,
        limits,
    });
    let loaded = match stream {
        Some(stream) => runnel_core::load_connection_stream(path, scope, ports, stream)?,
        None => runnel_core::load_connection(path, scope, ports)?,
    };
    require_compiled_adapters_for_source(loaded.plan.source_type(), &loaded.destination_type)?;
    Ok(loaded)
}

/// Registers via `register` and loads the stage `stage` of `tool` (the only one when none is named)
/// of the Connection document, offline: the configuration the tool's companion reads. A Connection
/// that holds the old single block loads as it does, and `stage` may only name its id.
pub fn load_stage(
    connection: Option<&Path>,
    tool: runnel_core::transform::Tool,
    stage: Option<&str>,
    register: impl FnOnce(),
) -> Result<ValidatedConfiguration, ValidationFailure> {
    register();
    runnel_core::load_stage(required_connection(connection)?, tool, stage)
}

/// The ids of the stages of `tool` that the Connection document holds in a map of stages, in the
/// order of the document. Empty when it holds the old single block or none, and when the document
/// cannot be read: the load that follows reports that.
#[must_use]
pub fn stage_ids(connection: Option<&Path>, tool: runnel_core::transform::Tool) -> Vec<String> {
    let Ok(path) = required_connection(connection) else {
        return Vec::new();
    };
    let Some(document) = std::fs::read(path)
        .ok()
        .and_then(|bytes| runnel_core::transform::connection_document(&bytes))
    else {
        return Vec::new();
    };
    runnel_core::transform::stages(&document, tool)
        .into_iter()
        .filter_map(|entry| entry.id.map(str::to_owned))
        .collect()
}

/// [`load_stage`] for a run: it also checks that the build compiles the stage's destination
/// adapter. A stage's source is its own committed view or a `view` or `files` source, so no port
/// resolves anything while it loads.
pub fn load_executable_stage(
    connection: Option<&Path>,
    tool: runnel_core::transform::Tool,
    stage: Option<&str>,
    register: impl FnOnce(),
) -> Result<ValidatedConfiguration, ValidationFailure> {
    let loaded = load_stage(connection, tool, stage, register)?;
    require_compiled_adapters_for_source(loaded.plan.source_type(), &loaded.destination_type)?;
    Ok(loaded)
}

/// Not-compiled diagnostics for the declarative source adapter and `destination_type`, when this
/// build left either out.
pub fn require_compiled_adapters(destination_type: &str) -> Result<(), ValidationFailure> {
    require_compiled_adapters_for_source(
        runnel_core::sources::SourceType::API.as_str(),
        destination_type,
    )
}

/// Not-compiled diagnostics for `source_type` and `destination_type`, when this build left either
/// out. Non-API source families (`files`, `postgres`, `sheets`, etc.) do not require the `http`
/// feature.
pub fn require_compiled_adapters_for_source(
    source_type: &str,
    destination_type: &str,
) -> Result<(), ValidationFailure> {
    use runnel_core::adapters::{not_compiled_diagnostic, source_not_compiled};
    let source_diag = if source_type == runnel_core::sources::SourceType::API.as_str() {
        source_not_compiled().map(|message| not_compiled_diagnostic("source", "", message))
    } else {
        None
    };
    let diagnostics = source_diag
        .into_iter()
        .chain(
            runnel_core::destinations::not_compiled(destination_type)
                .map(|message| not_compiled_diagnostic("destination", "/type", message)),
        )
        .collect::<Vec<_>>();
    if diagnostics.is_empty() {
        Ok(())
    } else {
        Err(ValidationFailure(diagnostics))
    }
}

/// The operator's validation refusal. A compiled-out type has its own diagnostic, which names
/// the Cargo feature. Other validation failures direct the operator to the full validation report.
pub fn operator_configuration_code(failure: &ValidationFailure) -> &'static str {
    if failure
        .0
        .iter()
        .any(|diagnostic| diagnostic.code == "RNL-TYPE-NOT-COMPILED")
    {
        "RNL-TYPE-NOT-COMPILED"
    } else if failure
        .0
        .iter()
        .any(|diagnostic| diagnostic.code == "RNL-CONNECTION-DESTINATION-REQUIRED")
    {
        "RNL-CONNECTION-DESTINATION-REQUIRED"
    } else {
        "RNL-CONFIGURATION-INVALID"
    }
}

/// The JSON form of the operator refusal, with the feature named when a type is compiled out.
pub fn operator_configuration_refusal(failure: &ValidationFailure) -> serde_json::Value {
    let code = operator_configuration_code(failure);
    let mut value = serde_json::json!({"code": code});
    if let Some(diagnostic) = failure.0.iter().find(|diagnostic| diagnostic.code == code) {
        value["message"] = serde_json::json!(diagnostic.message);
    }
    value
}

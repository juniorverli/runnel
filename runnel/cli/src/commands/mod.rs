//! One module per `runnel` command, plus the input selection and adapter
//! constructors several commands share.
pub(crate) mod assets;
pub(crate) mod cancellation;
pub(crate) mod companion;
pub(crate) mod composition;
mod config_dir;
mod config_snapshot;
pub(crate) mod connection;
mod credential_log;
pub(crate) mod destination;
pub(crate) mod discover;
mod egress;
pub(crate) mod execute;
pub(crate) mod explain;
pub(crate) mod help;
pub(crate) mod iceberg_maintenance;
mod insecure_transport;
pub(crate) mod inspect;
pub(crate) mod manifest;
pub(crate) mod open;
pub(crate) use runnel_runtime::{limits, log, panic_hook, resources};
// These are exercised only by their own tests. The builder of a declaration in the Airbyte
// format has no loader test left, since no loader reads that format: its items are unused.
#[cfg(all(test, feature = "gcs"))]
#[path = "../../tests/unit/commands/parent_batch_source.rs"]
mod parent_batch_source;
#[cfg(all(test, feature = "gcs"))]
#[path = "../../tests/unit/commands/parent_snapshot.rs"]
#[cfg_attr(not(all(feature = "http", feature = "gcs")), allow(dead_code))]
mod parent_snapshot;
pub(crate) mod quality;
pub(crate) mod read;
mod read_sink;
pub(crate) mod repair;
pub(crate) mod run;
pub(crate) mod serve;
pub(crate) mod serve_token_digest;
pub(crate) mod source;
mod source_failure;
pub(crate) mod state;
pub(crate) mod status;
pub(crate) mod telemetry;
pub(crate) mod validate;
pub(crate) mod values;
pub(crate) mod webhook;

#[cfg(test)]
#[path = "../../tests/unit/commands/tests.rs"]
mod tests;

use std::path::Path;

/// Refuses a removed command: the arguments are not read, the exit code is 2, and the line names
/// the command that replaces it.
pub(crate) fn moved(name: &str, replacement: &str) -> std::process::ExitCode {
    eprintln!("RNL-COMMAND-MOVED: {name} moved to {replacement}");
    std::process::ExitCode::from(runnel_runtime::exit::EXIT_NOT_STARTED)
}

use runnel_core::execution::ExecutionError;
pub(crate) use runnel_runtime::invocation::{
    configured_connection_digest, connection_digest_matches, valid_idempotency_key,
};

/// The Connection document a command was given, resolved: a bare selector names a document in
/// the configuration directory, so every command resolves it the same way before the core loads
/// it. A command without one is refused before any effect.
fn selected_connection(
    connection: Option<&Path>,
) -> Result<std::path::PathBuf, runnel_core::ValidationFailure> {
    runnel_runtime::load::required_connection(connection).map(config_dir::resolve_connection)
}

/// Load the connection offline, every declared stream compiled.
pub(crate) fn load_connection(
    connection: Option<&Path>,
) -> Result<runnel_core::ValidatedConfiguration, runnel_core::ValidationFailure> {
    let connection = selected_connection(connection)?;
    crate::register_for_validation()?;
    runnel_runtime::load::load_connection(Some(&connection), || {})
}

/// [`load_connection`] for source-only commands (`validate`, `connection create`): a Connection
/// without a `destination` block loads its source side alone.
pub(crate) fn load_connection_for_source(
    connection: Option<&Path>,
) -> Result<runnel_core::ValidatedConfiguration, runnel_core::ValidationFailure> {
    let connection = selected_connection(connection)?;
    crate::register_for_validation()?;
    runnel_core::load_connection_for_source(&connection, runnel_core::LoadScope::All, None)
}

/// `validate`, `run` and `serve` refuse a connection with a `transform` block or an `enrich` block.
/// Runnel does not transform or enrich: the `transform` block belongs to Runnel Transform, and `runnel-transform run` runs
/// the connection that carries it; the `enrich` block belongs to Runnel Enrich, and `runnel-enrich run` runs it.
/// The refusal comes before any source or commit effect, from the one reading of the block the
/// core's `connection_document` gives, so the three commands refuse the same configurations. A
/// command that never runs a connection (`state`, `read`, `discover`, ...) does not call this. A
/// serve project reads a connection with a `transform` block before this check and runs it as a
/// `runnel-transform run` child instead (`serve::runnel-transform`); it still refuses an `enrich` block here. A
/// block the core refuses for its own reason (an invalid block, a source other than `runnel-view`)
/// surfaces from the load first.
pub(crate) fn check_transform(
    loaded: &runnel_core::ValidatedConfiguration,
) -> Result<(), runnel_core::ValidationFailure> {
    let connection = runnel_core::transform::connection_document(&loaded.connection_bytes);
    let has = |key: &str| {
        connection
            .as_ref()
            .is_some_and(|connection| connection.get(key).is_some())
    };
    if has("enrich") {
        return Err(runnel_core::ValidationFailure(vec![
            runnel_core::Diagnostic {
                code: "RNL-ENRICH-NOT-IN-RUNNEL",
                document: "connection",
                path: "/enrich".to_owned(),
                message: ENRICH_NOT_IN_RUNNEL_MESSAGE,
                http_error: None,
            },
        ]));
    }
    if has("transform") {
        return Err(runnel_core::ValidationFailure(vec![
            runnel_core::Diagnostic {
                code: "RNL-TRANSFORM-NOT-IN-RUNNEL",
                document: "connection",
                path: "/transform".to_owned(),
                message: NOT_IN_RUNNEL_MESSAGE,
                http_error: None,
            },
        ]));
    }
    Ok(())
}

/// The message of `RNL-ENRICH-NOT-IN-RUNNEL`.
const ENRICH_NOT_IN_RUNNEL_MESSAGE: &str = "Runnel does not enrich. A connection with an enrich block is run by `runnel-enrich run`, and the origin connection it reads is run by `runnel run`.";

/// The message of `RNL-TRANSFORM-NOT-IN-RUNNEL`.
const NOT_IN_RUNNEL_MESSAGE: &str = "Runnel does not transform. A connection with a transform block is run by `runnel-transform run`, and the origin connection it reads is run by `runnel run`.";

/// Load the full configuration and check linked adapters for maintenance.
#[cfg(feature = "iceberg")]
pub(crate) fn load_executable_connection(
    connection: Option<&Path>,
) -> Result<runnel_core::ValidatedConfiguration, runnel_core::ValidationFailure> {
    let loaded = load_connection(connection)?;
    runnel_runtime::load::require_compiled_adapters_for_source(
        loaded.plan.source_type(),
        &loaded.destination_type,
    )?;
    Ok(loaded)
}

/// Load the execution preflight: offline, the selected streams compiled.
pub(crate) fn load_selected_connection(
    connection: Option<&Path>,
) -> Result<runnel_core::ValidatedConfiguration, runnel_core::ValidationFailure> {
    load_selected_connection_stream(connection, None)
}

/// [`load_selected_connection`] with the selection narrowed to `stream` when one is named.
pub(crate) fn load_selected_connection_stream(
    connection: Option<&Path>,
    stream: Option<&str>,
) -> Result<runnel_core::ValidatedConfiguration, runnel_core::ValidationFailure> {
    crate::register_for_validation()?;
    let connection = selected_connection(connection)?;
    let loaded = match stream {
        Some(stream) => runnel_core::load_connection_stream(
            &connection,
            runnel_core::LoadScope::Selected,
            None,
            stream,
        )?,
        None => runnel_core::load_connection(&connection, runnel_core::LoadScope::Selected, None)?,
    };
    runnel_runtime::load::require_compiled_adapters_for_source(
        loaded.plan.source_type(),
        &loaded.destination_type,
    )?;
    Ok(loaded)
}

/// Load an executable connection with the caller's ports. Dynamic HTTP component
/// resolution runs only after the core's complete offline preflight.
pub(crate) fn load_executable_connection_with_ports(
    connection: Option<&Path>,
    scope: runnel_core::LoadScope,
    http: &mut dyn runnel_core::execution::HttpPort,
    secrets: &mut dyn runnel_core::execution::SecretPort,
    clock: &mut dyn runnel_core::execution::Clock,
    limits: &runnel_core::execution::Limits,
) -> Result<runnel_core::ValidatedConfiguration, runnel_core::ValidationFailure> {
    load_executable_stream_with_ports(connection, None, scope, http, secrets, clock, limits)
}

/// [`load_executable_connection_with_ports`] with the selection narrowed to `stream` when one is named.
pub(crate) fn load_executable_stream_with_ports(
    connection: Option<&Path>,
    stream: Option<&str>,
    scope: runnel_core::LoadScope,
    http: &mut dyn runnel_core::execution::HttpPort,
    secrets: &mut dyn runnel_core::execution::SecretPort,
    clock: &mut dyn runnel_core::execution::Clock,
    limits: &runnel_core::execution::Limits,
) -> Result<runnel_core::ValidatedConfiguration, runnel_core::ValidationFailure> {
    let connection = selected_connection(connection)?;
    crate::register_for_validation()?;
    let ports = Some(runnel_core::LoadPorts {
        http,
        secrets,
        clock,
        limits,
    });
    let loaded = match stream {
        Some(stream) => runnel_core::load_connection_stream(&connection, scope, ports, stream)?,
        None => runnel_core::load_connection(&connection, scope, ports)?,
    };
    runnel_runtime::load::require_compiled_adapters_for_source(
        loaded.plan.source_type(),
        &loaded.destination_type,
    )?;
    Ok(loaded)
}

/// [`load_executable_connection_with_ports`] for source-only commands (`read`, `discover`,
/// `check`, `dry-run`): a Connection without a `destination` block loads its source side alone.
pub(crate) fn load_executable_source_connection_with_ports(
    connection: Option<&Path>,
    scope: runnel_core::LoadScope,
    http: &mut dyn runnel_core::execution::HttpPort,
    secrets: &mut dyn runnel_core::execution::SecretPort,
    clock: &mut dyn runnel_core::execution::Clock,
    limits: &runnel_core::execution::Limits,
) -> Result<runnel_core::ValidatedConfiguration, runnel_core::ValidationFailure> {
    let connection = selected_connection(connection)?;
    crate::register_for_validation()?;
    let loaded = runnel_core::load_connection_for_source(
        &connection,
        scope,
        Some(runnel_core::LoadPorts {
            http,
            secrets,
            clock,
            limits,
        }),
    )?;
    if loaded.destination_type.is_empty() {
        if loaded.plan.source_type() == runnel_core::sources::SourceType::API.as_str()
            && let Some(message) = runnel_core::adapters::source_not_compiled()
        {
            return Err(runnel_core::ValidationFailure(vec![
                runnel_core::adapters::not_compiled_diagnostic("source", "", message),
            ]));
        }
    } else {
        runnel_runtime::load::require_compiled_adapters_for_source(
            loaded.plan.source_type(),
            &loaded.destination_type,
        )?;
    }
    Ok(loaded)
}

/// A destination's control bucket is invalid for its run state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ControlBucketInvalid;

/// The control bucket that keeps a run's state when the destination does not
/// keep it in its own bucket: the runtime of the destination type answers, and
/// a type with no runtime in this build fails closed.
/// Whether a destination type keeps its commit control records in Cloud Storage: `gcs`, and
/// `bigquery`, whose control records are Cloud Storage objects by design.
#[cfg(any(feature = "cloud-control", test))]
pub(crate) fn keeps_control_in_cloud_storage(destination_type: &str) -> bool {
    matches!(destination_type, "gcs" | "bigquery")
}

/// The refusal for a destination type a command does not support. The output names the type, so
/// the operator can tell which document to change.
pub(crate) fn destination_type_refusal(destination_type: &str) -> serde_json::Value {
    serde_json::json!({
        "code": runnel_core::destinations::OPERATION_UNSUPPORTED,
        "destination_type": destination_type,
    })
}

pub(crate) fn destination_control_bucket(
    destination_type: &str,
    configured: Option<String>,
) -> Result<Option<String>, ControlBucketInvalid> {
    let runtime =
        runnel_core::destinations::runtime(destination_type).ok_or(ControlBucketInvalid)?;
    runtime
        .control_bucket(configured)
        .map_err(|_| ControlBucketInvalid)
}

/// The largest PEM file `extra_ca_file` may name: a bundle of certificates, never a key store.
#[cfg(feature = "http")]
const MAX_EXTRA_CA_FILE_BYTES: u64 = 1024 * 1024;

/// The client declarative sources run on, built from the connection's transport settings: the
/// destinations its `network.allow_hosts` names (see [`egress_policy`] for what a build checks),
/// the hosts its `insecure_http_hosts` lists for plain HTTP, and the trust roots its
/// `extra_ca_file` adds to the platform's. This is the only place a source client is given its
/// settings. No setting turns certificate verification off.
///
/// The settings are read before the connection loads, so the client exists before the first
/// dynamic resolver request. An `extra_ca_file` that cannot be read, or holds no certificate,
/// fails here as `Configuration`, before any request.
#[cfg(feature = "http")]
pub(crate) fn source_client(
    settings: runnel_core::TransportSettings,
) -> Result<runnel_http::HttpsClient, ExecutionError> {
    let runnel_core::TransportSettings {
        egress_allow_hosts,
        insecure_http_hosts,
        extra_ca_file,
        connection_sha256: _,
    } = settings;
    let mut client_settings = match std::env::var_os("RUNNEL_TEST_CA_CERT") {
        Some(path) => {
            // The test hook trusts one extra root and checks no destination, as it always has. A
            // release build refuses it.
            #[cfg(debug_assertions)]
            {
                let certificate = std::fs::read(path).map_err(|_| ExecutionError::Http)?;
                runnel_http::ClientSettings::new(runnel_http::EgressPolicy::permissive())
                    .extra_ca_pem(&certificate)
                    .map_err(|_| ExecutionError::Http)?
            }
            #[cfg(not(debug_assertions))]
            {
                let _ = path;
                return Err(ExecutionError::Http);
            }
        }
        None => runnel_http::ClientSettings::new(current_egress_policy(egress_allow_hosts)),
    }
    .insecure_http_hosts(insecure_http_hosts);
    if let Some(path) = extra_ca_file {
        client_settings = client_settings.extra_ca_pem(&read_extra_ca_file(&path)?)?;
    }
    runnel_http::HttpsClient::with_settings(client_settings)
}

/// The bytes of an `extra_ca_file`: a regular file of at most 1 MiB. Any failure is
/// `Configuration`, and its text names no path.
#[cfg(feature = "http")]
fn read_extra_ca_file(path: &std::path::Path) -> Result<Vec<u8>, ExecutionError> {
    use std::io::Read;
    // Opening a FIFO blocks until a writer appears, so the type is checked before the open.
    if !std::fs::metadata(path)
        .map_err(|_| ExecutionError::Configuration)?
        .is_file()
    {
        return Err(ExecutionError::Configuration);
    }
    let file = std::fs::File::open(path).map_err(|_| ExecutionError::Configuration)?;
    // The handle is checked again: the path may have changed between the two calls.
    if !file
        .metadata()
        .map_err(|_| ExecutionError::Configuration)?
        .is_file()
    {
        return Err(ExecutionError::Configuration);
    }
    let mut bytes = Vec::new();
    file.take(MAX_EXTRA_CA_FILE_BYTES + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| ExecutionError::Configuration)?;
    if bytes.len() as u64 > MAX_EXTRA_CA_FILE_BYTES {
        return Err(ExecutionError::Configuration);
    }
    Ok(bytes)
}

#[cfg(feature = "http")]
pub(super) use runnel_http::current_egress_policy;
#[cfg(all(feature = "http", test))]
use runnel_http::egress_policy;

/// An HTTP port that cannot exist: a build without the `http` feature has no
/// source transport. Validation and [`load_executable_connection_with_ports`] reject
/// such a build before any command reaches [`source_client`].
#[cfg(not(feature = "http"))]
pub(crate) struct NoHttpTransport;

#[cfg(not(feature = "http"))]
impl runnel_core::execution::HttpPort for NoHttpTransport {
    fn send(
        &mut self,
        _: &runnel_core::execution::HttpRequest,
        _: usize,
        _: std::time::Duration,
    ) -> Result<runnel_core::execution::HttpResponse, ExecutionError> {
        Err(ExecutionError::Http)
    }
}

/// Supplies a transport that cannot be called, for the test that checks offline
/// adapter validation reports a missing feature before any transport use.
#[cfg(all(test, not(feature = "http")))]
pub(crate) fn https_client() -> Result<NoHttpTransport, ExecutionError> {
    Ok(NoHttpTransport)
}

/// The no-`http` counterpart of [`source_client`]: the same transport, which cannot be called.
#[cfg(not(feature = "http"))]
pub(crate) fn source_client(
    _: runnel_core::TransportSettings,
) -> Result<NoHttpTransport, ExecutionError> {
    Ok(NoHttpTransport)
}

#[cfg(all(test, unix, feature = "http"))]
#[path = "../../tests/unit/commands/extra_ca_file_tests.rs"]
mod extra_ca_file_tests;

//! One module per operator command, plus the connection loading the commands share.
pub(crate) mod attachments;
pub(crate) mod export;
pub(crate) mod flat_parts;
pub(crate) mod gc;
pub(crate) mod history;
pub(crate) mod repartition;
#[cfg(any(test, feature = "gcs"))]
mod repartition_plan_file;
#[cfg(feature = "gcs")]
mod repartition_refusal;

use std::path::Path;

use runnel_runtime::exit::{EXIT_NOT_STARTED, Exit};

/// Refuse a destination type that the operation does not support. The check reads the document's
/// type, so it runs before any client is built and before any network call. The output names the
/// type and carries the registered code.
#[cfg_attr(not(any(feature = "gcs", feature = "local")), allow(dead_code))]
pub(crate) fn refuse_destination_type(json: bool, destination_type: &str) -> Exit {
    let code = runnel_core::destinations::OPERATION_UNSUPPORTED;
    if json {
        println!(
            "{}",
            runnel_core::diagnostic_registry::with_hint(serde_json::json!({
                "code": code,
                "destination_type": destination_type,
            }))
        );
    } else {
        eprintln!("Operation refused for destination type {destination_type}: {code}");
    }
    Exit::code(EXIT_NOT_STARTED)
}

/// Load the Connection document a command names, with the Source and Destination documents it
/// links.
#[cfg_attr(not(any(feature = "gcs", feature = "local")), allow(dead_code))]
pub(crate) fn load_connection(
    connection: Option<&Path>,
) -> Result<runnel_core::ValidatedConfiguration, runnel_core::ValidationFailure> {
    // Idempotent; as in `runnel`, a caller outside `main` loads with the adapters registered.
    runnel_runtime::load::load_connection(connection, crate::register::register_destinations)
}

/// Require that the connection has a commit pointer under the store's hidden root (the prefix the
/// documents or `--prefix` name). A missing one is printed and refused: an operator command never
/// treats a connection it cannot find as new.
#[cfg(feature = "gcs")]
pub(crate) fn require_existing(
    store: &mut runnel_gcs::GcsObjectStore,
    connection_id: &str,
) -> Result<(), runnel_gcs::ConnectionLookup> {
    let location = store.control_location();
    runnel_gcs::require_connection(
        store,
        &location,
        connection_id,
        std::time::Duration::from_secs(30),
    )
    .inspect_err(|missing| eprintln!("{missing}"))
}

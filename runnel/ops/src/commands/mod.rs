//! One module per operator command, plus the pipeline loading the commands share.
pub(crate) mod attachments;
pub(crate) mod export;
pub(crate) mod flat_parts;
pub(crate) mod gc;
pub(crate) mod history;
pub(crate) mod migrate;
mod migrate_stages;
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
    // The diagnostic with its code is on stderr in both modes; with `--json` stdout also holds the
    // document.
    eprintln!("Operation refused for destination type {destination_type}: {code}");
    if json {
        println!(
            "{}",
            runnel_core::diagnostic_registry::with_hint(serde_json::json!({
                "code": code,
                "destination_type": destination_type,
            }))
        );
    }
    Exit::code(EXIT_NOT_STARTED)
}

/// Print a text failure on standard error: the first block (the command's own line, which holds
/// the code), the lines of the diagnostics, the registry action of each code under its first line,
/// and the line that names `runnel explain`. JSON forms and standard output do not come through
/// here.
#[cfg_attr(not(any(feature = "gcs", feature = "local")), allow(dead_code))]
pub(crate) fn eprint_failure(first: String, code: &str, diagnostics: &[runnel_core::Diagnostic]) {
    let lines = diagnostics
        .iter()
        .map(|diagnostic| (diagnostic.code, format!("{}\n", diagnostic.line())));
    eprint!(
        "{}",
        runnel_core::diagnostic_stderr_text(std::iter::once((code, first)).chain(lines))
    );
}

/// Load the Pipeline document a command names, with the Source and Destination documents it
/// links.
#[cfg_attr(not(any(feature = "gcs", feature = "local")), allow(dead_code))]
pub(crate) fn load_pipeline(
    pipeline: Option<&Path>,
) -> Result<runnel_core::ValidatedConfiguration, runnel_core::ValidationFailure> {
    // Idempotent; as in `runnel`, a caller outside `main` loads with the adapters registered.
    runnel_runtime::load::load_pipeline(pipeline, crate::register::register_destinations)
}

/// Require that the pipeline has a commit pointer under the store's hidden root (the prefix the
/// documents or `--prefix` name). A missing one is printed and refused: an operator command never
/// treats a pipeline it cannot find as new.
#[cfg(feature = "gcs")]
pub(crate) fn require_existing(
    store: &mut runnel_gcs::GcsObjectStore,
    pipeline_id: &str,
) -> Result<(), runnel_gcs::PipelineLookup> {
    let location = store.control_location();
    runnel_gcs::require_pipeline(
        store,
        &location,
        pipeline_id,
        std::time::Duration::from_secs(30),
    )
    .inspect_err(|missing| eprintln!("{missing}"))
}

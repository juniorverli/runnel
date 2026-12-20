//! The load that `runnel run` and `runnel repair` share: from a pipeline file to a validated
//! configuration with its destination runtime, prepared state, source client, secrets, limits and
//! control selection, before any run opens anything. One path, so a repair is refused for the same
//! reasons a run is, in the same order.
use std::path::Path;
use std::sync::Arc;

use runnel_core::destinations::{DestinationRuntime, PrepareInvocation, Prepared};
use runnel_core::execution::{HttpPort, Limits, SystemClock};
use runnel_core::{ValidatedConfiguration, ValidationFailure};
use runnel_runtime::composition::Secrets;

use super::limits;
use super::resources::ResourceArgs;
use super::{
    ControlBucketInvalid, destination_control_bucket, load_executable_stream_with_ports,
    pipeline_digest_matches, source_client,
};

/// What the load needs from its caller.
pub(crate) struct Open<'a> {
    pub(crate) pipeline: Option<&'a Path>,
    pub(crate) control_database: Option<&'a Path>,
    pub(crate) resources: &'a ResourceArgs,
    /// Narrow the pipeline's stream selection to this stream (`name`, or `namespace/name`).
    pub(crate) stream: Option<&'a str>,
    /// The command is a repair: the destination must take part in one, checked before anything is
    /// prepared.
    pub(crate) repair: bool,
    /// The SHA-256 the Pipeline document must have, when one is pinned.
    pub(crate) pipeline_pin: Option<&'a str>,
    /// The runs that share the process's memory budget.
    pub(crate) runs_sharing: u32,
}

/// The sentence that goes with a destination's refusal to take part in a repair: the write mode a
/// table destination repairs only in, or why this destination type is not repaired in this release.
pub(crate) fn repair_refusal_detail(code: &str, destination_type: &str) -> String {
    if code == "RNL-REPAIR-WRITE-MODE-UNSUPPORTED" {
        return format!(
            "a repair of the destination type {destination_type} writes into a table a live run appends to, so the destination's write_mode must be append or append_deduped"
        );
    }
    let reason = match destination_type {
        "bigquery" => {
            "it publishes a run by load jobs and a swap of staged tables, and this release has no repair window for that path"
        }
        "databricks" => {
            "it publishes a run from staged files by one warehouse statement per stream, and this release has no repair window for that path"
        }
        "clickhouse" => {
            "it keeps no commit pointer, so a repair has no state to record its progress in"
        }
        "pubsub" | "kafka" | "sheets" | "devnull" => {
            "it keeps no table of rows that a range could be replaced in"
        }
        _ => "this release repairs the destinations that name a repair in their manifest",
    };
    format!(
        "the destination type {destination_type} takes no part in a repair: {reason} (docs/reference/repair.md lists the destinations that do)"
    )
}

/// Why the load stopped before any run.
pub(crate) enum OpenFailure {
    /// The stable code of a command that could not start, with the diagnostics that name its cause.
    Start {
        code: String,
        details: Option<ValidationFailure>,
    },
    /// The resource flags do not fit the instance.
    Resources(ResourceArgs),
    /// The command is refused for a reason it explains in a sentence.
    Refused { code: &'static str, detail: String },
}

fn start(code: &str) -> OpenFailure {
    OpenFailure::Start {
        code: code.to_owned(),
        details: None,
    }
}

/// Everything a run is built from.
pub(crate) struct Opened<'a> {
    pub(crate) loaded: ValidatedConfiguration,
    pub(crate) runtime: Option<Arc<dyn DestinationRuntime>>,
    pub(crate) prepared: Option<Prepared>,
    pub(crate) http: Box<dyn HttpPort>,
    pub(crate) secrets: Secrets,
    pub(crate) clock: SystemClock,
    pub(crate) limits: Limits,
    pub(crate) control_database: Option<&'a Path>,
    pub(crate) control_bucket: String,
}

/// Load the pipeline, checking its pins, resources and control selection as `runnel run` does.
pub(crate) fn open_pipeline<'a>(open: &Open<'a>) -> Result<Opened<'a>, OpenFailure> {
    // Validate the selected files before building effect ports. The destination type selects
    // the runtime, which owns the local control rules and the prepared credential.
    let offline =
        super::load_selected_pipeline_stream(open.pipeline, open.stream).map_err(|failure| {
            OpenFailure::Start {
                code: "configuration_invalid".to_owned(),
                details: Some(failure),
            }
        })?;
    // A repair is refused for a destination that takes no part in one before anything else is
    // read or prepared: a database destination would otherwise ask for its control database first.
    if open.repair
        && let Some(runtime) = runnel_core::destinations::runtime(&offline.destination_type)
        && let Err(code) = runtime.repair_support(&offline)
    {
        return Err(OpenFailure::Refused {
            code,
            detail: repair_refusal_detail(code, &offline.destination_type),
        });
    }
    // Dynamic stream resolution can read the source and must use the pipeline's limits.
    let limits = limits::run_limits(&runnel_core::read_pipeline_limits(open.pipeline));
    // The client settings are read from the Source document the pipeline file links. When a pin
    // is set, the pipeline bytes are checked against it before the client exists, so a file
    // that is not the pinned one never selects the source that configures the transport.
    let transport = runnel_core::read_pipeline_transport(open.pipeline);
    if let Some(digest) = &transport.pipeline_sha256
        && !pipeline_digest_matches(digest, open.pipeline_pin)
    {
        return Err(start("RNL-RUN-PIPELINE-CONFIG-MISMATCH"));
    }
    let mut http = source_client(transport).map_err(|error| start(&error.to_string()))?;
    let mut secrets =
        super::composition::secrets().map_err(|_| start("RNL-SECRET-BACKEND-UNAVAILABLE"))?;
    // The load below may send requests (dynamic resolvers), so the pin is checked on the offline
    // read first; the check after the load stays, and covers the load's own read.
    if !pipeline_digest_matches(&offline.report.pipeline_sha256, open.pipeline_pin) {
        return Err(start("RNL-RUN-PIPELINE-CONFIG-MISMATCH"));
    }
    if !super::config_snapshot::local_manifest_pin_matches(&offline.source_bytes) {
        return Err(start("manifest_config_mismatch"));
    }
    let pipeline =
        runnel_core::transform::pipeline_document(&offline.pipeline_bytes).unwrap_or_default();
    let resources = open.resources.clone().with_pipeline_defaults(&pipeline);
    if resources.validate(open.runs_sharing).is_err() {
        return Err(OpenFailure::Resources(resources));
    }
    super::check_transform(&offline).map_err(|failure| OpenFailure::Start {
        code: "configuration_invalid".to_owned(),
        details: Some(failure),
    })?;
    let control_database =
        super::composition::control_database(&offline.destination_type, open.control_database)
            .map_err(start)?;
    // Local secrets and a local control database are checked before the run opens anything. Cloud
    // secrets keep their lazy access, so their preflight waits for the full load.
    if (secrets.is_local() || control_database.is_some())
        && let Err(code) = secrets.preflight(&offline.plan)
    {
        return Err(start(code));
    }
    let runtime = runnel_core::destinations::runtime(&offline.destination_type);
    // The control bucket a run without a database names, as the runtime's rule reads it. A refused
    // bucket leaves it empty here; the full check, with its error, runs after the load as before.
    let prepare_bucket = match control_database {
        Some(_) => String::new(),
        None => match destination_control_bucket(
            &offline.destination_type,
            std::env::var(runnel_core::product::env::CONTROL_BUCKET).ok(),
        ) {
            Ok(Some(bucket)) => bucket,
            _ => String::new(),
        },
    };
    let prepared = match &runtime {
        Some(runtime) => runtime
            .prepare(PrepareInvocation {
                loaded: &offline,
                control_database,
                control_bucket: &prepare_bucket,
                secrets: &mut secrets,
            })
            .map_err(start)?,
        None => None,
    };
    if runtime
        .as_ref()
        .is_some_and(|runtime| !runtime.allows_dynamic_resolution())
        && offline.plan.requires_dynamic_resolution()
    {
        return Err(start(
            "dynamic_source_with_destination_credentials_unsupported",
        ));
    }
    let mut clock = SystemClock::default();
    // Static sources already have a complete plan from offline preflight. Reuse
    // that snapshot so preparing effect ports cannot trigger a second compile
    // or select different source and destination documents.
    let mut loaded = if offline.plan.requires_dynamic_resolution() {
        load_executable_stream_with_ports(
            open.pipeline,
            open.stream,
            runnel_core::LoadScope::Selected,
            &mut http,
            &mut secrets,
            &mut clock,
            &limits,
        )
        .map_err(|failure| OpenFailure::Start {
            code: "configuration_invalid".to_owned(),
            details: Some(failure),
        })?
    } else {
        offline
    };
    secrets.preflight(&loaded.plan).map_err(start)?;
    if let Some(runtime) = &runtime {
        runtime
            .verify_loaded(&loaded, prepared.as_ref())
            .map_err(start)?;
    }
    if resources
        .apply(&mut loaded.plan, open.runs_sharing)
        .is_err()
    {
        return Err(OpenFailure::Resources(resources));
    }
    let control_bucket = control_bucket_of(&loaded, control_database.is_some()).map_err(start)?;
    if !pipeline_digest_matches(&loaded.report.pipeline_sha256, open.pipeline_pin) {
        return Err(start("RNL-RUN-PIPELINE-CONFIG-MISMATCH"));
    }
    if !super::config_snapshot::local_manifest_pin_matches(&loaded.source_bytes) {
        return Err(start("manifest_config_mismatch"));
    }
    Ok(Opened {
        loaded,
        runtime,
        prepared,
        http: Box::new(http),
        secrets,
        clock,
        limits,
        control_database,
        control_bucket,
    })
}

/// The control bucket that keeps the run state of `loaded`: empty for a local control database or an
/// adapter-managed control, the bucket the destination's rule accepts, or the destination's own.
pub(crate) fn control_bucket_of(
    loaded: &ValidatedConfiguration,
    local_database: bool,
) -> Result<String, &'static str> {
    if local_database {
        return Ok(String::new());
    }
    match destination_control_bucket(
        &loaded.destination_type,
        std::env::var(runnel_core::product::env::CONTROL_BUCKET).ok(),
    ) {
        Ok(Some(bucket)) => Ok(bucket),
        Ok(None)
            if runnel_core::destinations::storage_requirements(&loaded.destination_type)
                .is_some_and(|storage| {
                    storage.control == runnel_core::destinations::ControlStorage::AdapterManaged
                }) =>
        {
            Ok(String::new())
        }
        // A destination with no control store of its own keeps the run state in its bucket.
        Ok(None) => Ok(loaded
            .plan
            .destination()
            .map(|destination| destination.bucket.clone())
            .unwrap_or_default()),
        Err(ControlBucketInvalid) => Err("control_bucket_invalid"),
    }
}

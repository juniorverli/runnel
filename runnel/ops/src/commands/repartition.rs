//! Source-independent maintenance of one pointer-visible object stream.
#[cfg(feature = "gcs")]
use super::repartition_refusal::Refusal;
use runnel_runtime::exit::{EXIT_NOT_STARTED, EXIT_SUCCESS, Exit};
use std::{path::PathBuf, process::ExitCode};

use runnel_core::diagnostic_registry::with_hint;

#[cfg(feature = "gcs")]
use runnel_core::commit::CommitControlPort as _;
#[cfg(any(test, feature = "gcs"))]
use serde::{Deserialize, Serialize};

#[derive(clap::Args)]
#[command(disable_help_subcommand = true, arg_required_else_help = true)]
pub(crate) struct RepartitionArgs {
    #[command(subcommand)]
    command: RepartitionCommand,
}

#[derive(clap::Subcommand)]
enum RepartitionCommand {
    /// Inspect the current committed view and write a create-only local plan.
    Plan(PlanArgs),
    /// Revalidate and execute a previously saved maintenance plan.
    Apply(ApplyArgs),
}

#[derive(clap::Args)]
struct ConfigArgs {
    /// The Pipeline document, as `run` takes it.
    #[arg(long)]
    pipeline: Option<PathBuf>,
}

#[derive(clap::Args)]
struct PlanArgs {
    #[command(flatten)]
    config: ConfigArgs,
    /// Local path to create; an existing file is never overwritten.
    #[arg(long)]
    plan: PathBuf,
    /// The selected stream: its name, or `namespace/name` for a stream with a namespace.
    #[arg(long)]
    stream: Option<String>,
    /// Maximum number of input objects.
    #[arg(long, default_value_t = 4096)]
    max_objects: usize,
    /// Maximum encoded size of any input object.
    #[arg(long, default_value_t = 33_554_432)]
    max_object_bytes: usize,
    /// Maximum encoded size of the complete input view.
    #[arg(long, default_value_t = 1_073_741_824)]
    max_input_bytes: u64,
    /// Maximum rows in the complete input view.
    #[arg(long, default_value_t = 1_000_000)]
    max_records: u64,
    /// Maximum retained memory for decoding and output buffers.
    #[arg(long, default_value_t = 134_217_728)]
    memory_bytes: usize,
    /// Maximum number of output objects (at most 128 per input object).
    #[arg(long, default_value_t = 4096)]
    max_output_objects: usize,
    /// Whole operation deadline in seconds.
    #[arg(long, default_value_t = 900)]
    timeout_seconds: u64,
    #[arg(long)]
    json: bool,
}

#[derive(clap::Args)]
struct ApplyArgs {
    #[command(flatten)]
    config: ConfigArgs,
    #[arg(long)]
    plan: PathBuf,
    #[arg(long)]
    json: bool,
}

#[cfg(any(test, feature = "gcs"))]
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Limits {
    max_objects: usize,
    max_object_bytes: usize,
    max_input_bytes: u64,
    max_records: u64,
    memory_bytes: usize,
    max_output_objects: usize,
    timeout_seconds: u64,
}

#[cfg(any(test, feature = "gcs"))]
impl Limits {
    fn valid(&self) -> bool {
        (1..=100_000_000).contains(&self.max_objects)
            && (1..=67_108_864).contains(&self.max_object_bytes)
            && (1..=1_125_899_906_842_624).contains(&self.max_input_bytes)
            && (1..=1_000_000_000_000).contains(&self.max_records)
            && (4_194_304..=268_435_456).contains(&self.memory_bytes)
            && (1..=100_000_000).contains(&self.max_output_objects)
            && (20..=86_400).contains(&self.timeout_seconds)
    }
}

#[cfg(any(test, feature = "gcs"))]
impl From<&PlanArgs> for Limits {
    fn from(args: &PlanArgs) -> Self {
        Self {
            max_objects: args.max_objects,
            max_object_bytes: args.max_object_bytes,
            max_input_bytes: args.max_input_bytes,
            max_records: args.max_records,
            memory_bytes: args.memory_bytes,
            max_output_objects: args.max_output_objects,
            timeout_seconds: args.timeout_seconds,
        }
    }
}

#[cfg(feature = "gcs")]
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct PlanFile {
    version: u32,
    run_id: String,
    limits: Limits,
    evidence: runnel_core::commit::RepartitionPlan,
}

#[cfg(feature = "gcs")]
impl PlanFile {
    fn validate(&self) -> Result<(), &'static str> {
        if !matches!((self.version, self.evidence.version), (1, 1) | (2, 2))
            || (self.version == 1
                && (self.limits.max_objects > 4096
                    || self.limits.max_input_bytes > 4_294_967_296
                    || self.limits.max_records > 10_000_000
                    || self.limits.max_output_objects > 4096))
            || uuid::Uuid::parse_str(&self.run_id)
                .ok()
                .is_none_or(|v| v.to_string() != self.run_id)
            || self.evidence.validate().is_err()
            || !self.limits.valid()
        {
            return Err("repartition_plan_invalid");
        }
        bounded_view(&self.evidence, &self.limits)
    }

    /// Bind both the snapshot and local operation controls to one continuation.
    fn binding_sha256(&self) -> Result<String, &'static str> {
        use sha2::{Digest, Sha256};
        let bytes = serde_json::to_vec(self).map_err(|_| "repartition_plan_invalid")?;
        Ok(hex::encode(Sha256::digest(bytes)))
    }
}

pub(super) fn fail(json: bool, code: &str) -> Exit {
    // The diagnostic with its code is on stderr in both modes; with `--json` stdout also holds the
    // document.
    eprintln!("Repartition failed: {code}");
    if json {
        println!("{}", with_hint(serde_json::json!({"code":code})));
    }
    Exit::code(EXIT_NOT_STARTED)
}

#[cfg(feature = "gcs")]
fn safe_repartition_error(error: &runnel_core::commit::CommitError) -> &'static str {
    match error {
        runnel_core::commit::CommitError::InvalidPreparedOutput => "repartition_input_unsupported",
        runnel_core::commit::CommitError::ConcurrentModification => "repartition_plan_stale",
        _ => runnel_runtime::exit::operator_commit_error(error),
    }
}

#[cfg(feature = "gcs")]
struct Deadline {
    started: std::time::Instant,
    budget: std::time::Duration,
}

#[cfg(feature = "gcs")]
impl Deadline {
    fn new(budget: std::time::Duration) -> Self {
        Self {
            started: std::time::Instant::now(),
            budget,
        }
    }

    fn remaining(&self) -> Result<std::time::Duration, &'static str> {
        self.budget
            .checked_sub(self.started.elapsed())
            .filter(|d| !d.is_zero())
            .ok_or("repartition_deadline_exceeded")
    }

    /// Include the time spent in the operation even when its port returns late.
    fn call<T, E: From<&'static str>>(
        &self,
        operation: impl FnOnce(std::time::Duration) -> Result<T, E>,
    ) -> Result<T, E> {
        let result = operation(self.remaining()?);
        self.remaining()?;
        result
    }
}

pub(crate) fn repartition(args: RepartitionArgs) -> ExitCode {
    let result = match args.command {
        RepartitionCommand::Plan(args) => plan(args),
        RepartitionCommand::Apply(args) => apply(args),
    };
    match result {
        Ok(()) => ExitCode::from(EXIT_SUCCESS),
        Err(exit) => exit.0,
    }
}

#[cfg(not(feature = "gcs"))]
fn plan(args: PlanArgs) -> Result<(), Exit> {
    Err(fail(args.json, "RNL-COMMAND-NOT-COMPILED"))
}
#[cfg(not(feature = "gcs"))]
fn apply(args: ApplyArgs) -> Result<(), Exit> {
    Err(fail(args.json, "RNL-COMMAND-NOT-COMPILED"))
}

#[cfg(feature = "gcs")]
fn load_target(config: &ConfigArgs) -> Result<runnel_core::ValidatedConfiguration, Refusal> {
    let loaded = super::load_pipeline(config.pipeline.as_deref()).map_err(|failure| {
        Refusal::Code(runnel_runtime::load::operator_configuration_code(&failure))
    })?;
    if loaded.destination_type != runnel_gcs::GCS_DESTINATION_TYPE
        || runnel_core::destinations::repartition_capabilities(&loaded.destination_type).is_none()
    {
        return Err(Refusal::DestinationType(loaded.destination_type.clone()));
    }
    if loaded
        .plan
        .destination()
        .is_some_and(|destination| !destination.stream_overrides.is_empty())
    {
        return Err(Refusal::Code("repartition_stream_overrides_unsupported"));
    }
    if loaded
        .plan
        .destination()
        .and_then(|d| d.date_partitioning.as_ref())
        .is_none()
    {
        return Err(Refusal::Code("repartition_target_policy_required"));
    }
    Ok(loaded)
}

#[cfg(feature = "gcs")]
fn select_stream(
    loaded: &runnel_core::ValidatedConfiguration,
    requested: Option<&str>,
) -> Result<(usize, runnel_core::execution::SelectedStreamDescriptor), &'static str> {
    choose_stream(loaded.plan.selected_stream_descriptors(), requested)
}

/// The stream `--stream` names: its name, or `namespace/name` for a stream with a namespace.
#[cfg(feature = "gcs")]
fn select_labelled_stream(
    loaded: &runnel_core::ValidatedConfiguration,
    label: Option<&str>,
) -> Result<(usize, runnel_core::execution::SelectedStreamDescriptor), &'static str> {
    let Some(label) = label else {
        return select_stream(loaded, None);
    };
    select_stream(
        loaded,
        Some(&runnel_core::commit::stream_key_of_label(label)),
    )
}

#[cfg(feature = "gcs")]
fn choose_stream(
    streams: Vec<runnel_core::execution::SelectedStreamDescriptor>,
    requested: Option<&str>,
) -> Result<(usize, runnel_core::execution::SelectedStreamDescriptor), &'static str> {
    if requested.is_none() {
        return if streams.len() == 1 {
            Ok((0, streams.into_iter().next().expect("one stream")))
        } else {
            Err("repartition_stream_required")
        };
    }
    let requested = requested.expect("checked above");
    if let Some((position, stream)) = streams
        .iter()
        .enumerate()
        .find(|(_, stream)| stream.stream_key == requested)
    {
        return Ok((position, stream.clone()));
    }
    let matches = streams
        .into_iter()
        .enumerate()
        .filter(|(_, stream)| {
            serde_json::from_str::<(Option<String>, String)>(&stream.stream_key)
                .is_ok_and(|(_, name)| name == requested)
        })
        .collect::<Vec<_>>();
    match matches.as_slice() {
        [item] => Ok(item.clone()),
        [] => Err("repartition_stream_not_selected"),
        _ => Err("repartition_stream_ambiguous"),
    }
}

#[cfg(feature = "gcs")]
fn validate_selected_target(
    loaded: &runnel_core::ValidatedConfiguration,
    position: usize,
    stream: &runnel_core::execution::SelectedStreamDescriptor,
) -> Result<(), &'static str> {
    if !source_supported(loaded, stream.source_index) {
        return Err("repartition_source_provenance_unsupported");
    }
    // `load_target` refuses every other destination type first, so this guard is not reached.
    let capability = runnel_core::destinations::repartition_capabilities(&loaded.destination_type)
        .ok_or(runnel_core::destinations::OPERATION_UNSUPPORTED)?;
    let index = stream.source_index;
    let destination = loaded
        .plan
        .destination()
        .ok_or("repartition_target_unsupported")?;
    let document = loaded
        .plan
        .mapper_of(index)
        .ok_or("repartition_target_unsupported")?
        .identity_document();
    document
        .get("base_output")
        .ok_or("repartition_target_unsupported")?;
    let format = match destination.format {
        runnel_core::execution::DestinationFormat::Avro => "avro",
        runnel_core::execution::DestinationFormat::Parquet => "parquet",
        runnel_core::execution::DestinationFormat::Csv => "csv",
        runnel_core::execution::DestinationFormat::Orc => "orc",
    };
    if !capability.formats.contains(&format)
        || capability.max_selected_streams == 0
        || !matches!(
            loaded.plan.selected_destination_write_modes().get(position),
            Some(
                runnel_core::commit::WriteMode::Append | runnel_core::commit::WriteMode::Overwrite
            )
        )
    {
        return Err("repartition_target_unsupported");
    }
    Ok(())
}

#[cfg(feature = "gcs")]
fn source_supported(loaded: &runnel_core::ValidatedConfiguration, index: usize) -> bool {
    loaded.source_type == runnel_core::sources::SourceType::API.as_str()
        && !loaded.report.dynamic_source_origin
        && loaded
            .plan
            .repartition_source_is_static_and_untransformed(index)
}

#[cfg(feature = "gcs")]
fn source_reference_batch_budget(
    plan: &runnel_core::commit::RepartitionPlan,
    memory_bytes: usize,
) -> usize {
    let segments = plan.snapshot.as_ref().map_or(0, |s| s.view.segments.len());
    // Two indexes, allowing up to twice the segment count in each Vec's capacity.
    let index_bytes = segments
        .saturating_mul(std::mem::size_of::<u64>())
        .saturating_mul(4);
    (memory_bytes / 4).saturating_sub(index_bytes) / 2
}

#[cfg(feature = "gcs")]
fn source_reference_batches_fit(
    plan: &runnel_core::commit::RepartitionPlan,
    memory_bytes: usize,
) -> bool {
    let Some(snapshot) = &plan.snapshot else {
        return true;
    };
    let budget = source_reference_batch_budget(plan, memory_bytes);
    let reference_size = std::mem::size_of::<runnel_core::commit::ObjectRef>();
    // A segment read retains its encoded JSON while parsing the references. Skipping a
    // prefix can also temporarily retain both the old and new reference vectors. Account
    // for both allocations, and use the whole segment even when resuming near its end.
    let segments_fit = snapshot.view.segments.iter().all(|segment| {
        let bytes = usize::try_from(segment.bytes).unwrap_or(usize::MAX);
        let objects = usize::try_from(segment.objects).unwrap_or(usize::MAX);
        bytes
            .saturating_mul(4)
            .saturating_add(objects.saturating_mul(reference_size).saturating_mul(4))
            <= budget
    });
    let inline_bytes = snapshot.view.objects.iter().fold(
        snapshot.view.objects.len().saturating_mul(reference_size),
        |total, object| {
            total
                .saturating_add(object.path.len())
                .saturating_add(object.sha256.len())
        },
    );
    segments_fit && inline_bytes <= budget
}

#[cfg(feature = "gcs")]
fn bounded_view(
    plan: &runnel_core::commit::RepartitionPlan,
    limits: &Limits,
) -> Result<(), &'static str> {
    if !limits.valid()
        || !source_reference_batches_fit(plan, limits.memory_bytes)
        || plan.source_object_count() > limits.max_objects as u64
        || plan.max_source_object_bytes() > limits.max_object_bytes as u64
        || plan.max_source_object_bytes()
            > (if plan.version == 2 {
                limits.memory_bytes / 4 * 3
            } else {
                limits.memory_bytes
            } / 4) as u64
        || plan
            .source_byte_count()
            .is_none_or(|n| n > limits.max_input_bytes)
        || plan
            .source_record_count()
            .is_none_or(|n| n > limits.max_records)
    {
        return Err("repartition_limit_exceeded");
    }
    Ok(())
}

#[cfg(feature = "gcs")]
fn validate_cursor<S: runnel_core::commit::CommitControlPort>(
    store: &mut S,
    loaded: &runnel_core::ValidatedConfiguration,
    plan: &runnel_core::commit::RepartitionPlan,
    timeout: std::time::Duration,
) -> Result<(), &'static str> {
    use sha2::{Digest, Sha256};
    let object = store
        .read(
            &runnel_core::commit::pointer_path(&plan.pipeline_id),
            timeout,
        )
        .map_err(|_| "repartition_state_unavailable")?
        .ok_or("repartition_state_unavailable")?;
    let pointer = runnel_core::commit::parse_pointer_object(&object)
        .map_err(|_| "repartition_state_unavailable")?;
    let checkpoint = pointer.cursor_states.get(&plan.stream);
    let digest = hex::encode(Sha256::digest(
        serde_json::to_vec(&checkpoint).map_err(|_| "repartition_state_unavailable")?,
    ));
    if digest != plan.checkpoint_sha256 {
        return Err("repartition_plan_stale");
    }
    let (_, descriptor) = select_stream(loaded, Some(&plan.stream))?;
    if let Some(checkpoint) = checkpoint {
        if Some(&checkpoint.identity) != loaded.plan.cursor_identity_of(descriptor.source_index) {
            return Err("repartition_cursor_unsupported");
        }
    } else if descriptor.source_mode == runnel_core::commit::SourceSyncMode::Incremental {
        return Err("repartition_cursor_unsupported");
    }
    Ok(())
}

#[cfg(feature = "gcs")]
fn validate_mapping<S: runnel_core::commit::CommitControlPort>(
    store: &mut S,
    loaded: &runnel_core::ValidatedConfiguration,
    evidence: &runnel_core::commit::RepartitionPlan,
    timeout: std::time::Duration,
) -> Result<runnel_formats::RepartitionMapping, &'static str> {
    let source = runnel_core::commit::read_schema_document(
        store,
        &evidence.pipeline_id,
        &evidence.source_identity.schema,
        timeout,
    )
    .map_err(|_| "repartition_schema_unavailable")?
    .ok_or("repartition_schema_unavailable")?;
    let index = select_stream(loaded, Some(&evidence.stream))?
        .1
        .source_index;
    let mapper = loaded
        .plan
        .mapper_of(index)
        .ok_or("repartition_target_unsupported")?;
    let destination = loaded
        .plan
        .destination()
        .ok_or("repartition_target_unsupported")?;
    let policy = destination
        .date_partitioning
        .clone()
        .ok_or("repartition_target_policy_required")?;
    runnel_formats::RepartitionMapping::new(
        &source,
        &evidence.source_identity,
        mapper.identity_document(),
        &evidence.target_identity,
        destination.format,
        policy,
    )
    .map_err(|_| "repartition_schema_unsupported")
}

#[cfg(feature = "gcs")]
fn matches_target(
    loaded: &runnel_core::ValidatedConfiguration,
    evidence: &runnel_core::commit::RepartitionPlan,
) -> bool {
    let Some(destination) = loaded.plan.destination() else {
        return false;
    };
    let Ok((position, stream)) = select_stream(loaded, Some(&evidence.stream)) else {
        return false;
    };
    loaded.pipeline_id == evidence.pipeline_id
        && stream.stream_key == evidence.stream
        && loaded.report.source_semantic_sha256 == evidence.source_semantic_sha256
        && loaded.report.pipeline_semantic_sha256 == evidence.pipeline_semantic_sha256
        && loaded.report.destination_semantic_sha256 == evidence.target_destination_semantic_sha256
        && loaded.destination_type == evidence.target_destination_type
        && loaded.plan.output_identity_of(stream.source_index) == Some(&evidence.target_identity)
        && destination.bucket == evidence.target_bucket
        && destination.prefix == evidence.target_prefix
        && loaded.plan.selected_destination_write_modes().get(position)
            == Some(&evidence.expected_mode)
}

#[cfg(feature = "gcs")]
fn plan(args: PlanArgs) -> Result<(), Exit> {
    let limits = Limits::from(&args);
    if !limits.valid() {
        return Err(fail(args.json, "repartition_limits_invalid"));
    }
    let deadline = Deadline::new(std::time::Duration::from_secs(limits.timeout_seconds));
    let loaded = deadline
        .call(|_| load_target(&args.config))
        .map_err(|refusal| refusal.exit(args.json))?;
    let (position, selected) = select_labelled_stream(&loaded, args.stream.as_deref())
        .map_err(|code| fail(args.json, code))?;
    validate_selected_target(&loaded, position, &selected).map_err(|code| fail(args.json, code))?;
    let destination = loaded.plan.destination().expect("validated target");
    let client = runnel_runtime::composition::gcs_client().map_err(|code| fail(args.json, code))?;
    let mut store = runnel_gcs::GcsObjectStore::new(destination.bucket.clone(), client)
        .in_prefix(&destination.prefix);
    super::require_existing(&mut store, &loaded.pipeline_id)
        .map_err(|_| fail(args.json, runnel_gcs::PIPELINE_NOT_FOUND))?;
    let evidence = deadline
        .call(|timeout| {
            runnel_core::commit::plan_repartition_segmented(
                &mut store,
                &loaded.pipeline_id,
                &selected.stream_key,
                &loaded.report.source_semantic_sha256,
                &loaded.report.pipeline_semantic_sha256,
                &loaded.report.destination_semantic_sha256,
                &loaded.destination_type,
                &destination.bucket,
                &destination.prefix,
                loaded.plan.selected_destination_write_modes()[position],
                loaded
                    .plan
                    .output_identity_of(selected.source_index)
                    .cloned()
                    .ok_or("repartition_target_unsupported")?,
                timeout,
            )
            .map_err(|error| safe_repartition_error(&error))
        })
        .map_err(|code| fail(args.json, code))?;
    bounded_view(&evidence, &limits).map_err(|code| fail(args.json, code))?;
    deadline
        .call(|timeout| validate_cursor(&mut store, &loaded, &evidence, timeout))
        .map_err(|code| fail(args.json, code))?;
    deadline
        .call(|timeout| validate_mapping(&mut store, &loaded, &evidence, timeout))
        .map_err(|code| fail(args.json, code))?;
    let objects = evidence.source_object_count();
    let records = evidence
        .source_record_count()
        .ok_or_else(|| fail(args.json, "repartition_plan_invalid"))?;
    let bytes = evidence
        .source_byte_count()
        .ok_or_else(|| fail(args.json, "repartition_plan_invalid"))?;
    let file = PlanFile {
        version: 2,
        run_id: uuid::Uuid::new_v4().to_string(),
        limits,
        evidence,
    };
    deadline.remaining().map_err(|code| fail(args.json, code))?;
    super::repartition_plan_file::write_new(&args.plan, &file)
        .map_err(|code| fail(args.json, code))?;
    if args.json {
        println!(
            "{}",
            serde_json::json!({"status":"planned","input_objects":objects,"input_bytes":bytes,"records":records})
        );
    } else {
        println!("Plan saved: {objects} input objects, {bytes} bytes, {records} records.");
    }
    Ok(())
}

#[cfg(feature = "gcs")]
fn apply(args: ApplyArgs) -> Result<(), Exit> {
    let file: PlanFile =
        super::repartition_plan_file::read(&args.plan).map_err(|code| fail(args.json, code))?;
    file.validate().map_err(|code| fail(args.json, code))?;
    let binding = file
        .binding_sha256()
        .map_err(|code| fail(args.json, code))?;
    let timeout = std::time::Duration::from_secs(file.limits.timeout_seconds);
    let deadline = Deadline::new(timeout);
    let loaded = deadline
        .call(|_| load_target(&args.config))
        .map_err(|refusal| refusal.exit(args.json))?;
    let (position, selected) = select_stream(&loaded, Some(&file.evidence.stream))
        .map_err(|_| fail(args.json, "repartition_plan_stale"))?;
    validate_selected_target(&loaded, position, &selected).map_err(|code| fail(args.json, code))?;
    let destination = loaded.plan.destination().expect("validated target");
    if !matches_target(&loaded, &file.evidence) {
        return Err(fail(args.json, "repartition_plan_stale"));
    }
    if crate::cancellation::HistoryCancellation::install().is_err() {
        return Err(fail(args.json, "repartition_unavailable"));
    }
    let started = deadline.started;
    let client = runnel_runtime::composition::gcs_client().map_err(|code| fail(args.json, code))?;
    let mut store = runnel_gcs::GcsObjectStore::new(destination.bucket.clone(), client)
        .in_prefix(&destination.prefix);
    super::require_existing(&mut store, &loaded.pipeline_id)
        .map_err(|_| fail(args.json, runnel_gcs::PIPELINE_NOT_FOUND))?;
    if deadline
        .call(|timeout| {
            if file.version == 1 {
                runnel_core::commit::repartition_completed(
                    &mut store,
                    &file.evidence,
                    &file.run_id,
                    timeout,
                )
            } else {
                runnel_core::commit::repartition_completed_resumable(
                    &mut store,
                    &file.evidence,
                    &file.run_id,
                    &binding,
                    timeout,
                )
            }
            .map_err(|error| safe_repartition_error(&error))
        })
        .map_err(|code| fail(args.json, code))?
    {
        if args.json {
            println!("{}", serde_json::json!({"status":"reused"}));
        } else {
            println!("Repartition was already published.");
        }
        return Ok(());
    }
    let mapping = deadline
        .call(|timeout| validate_mapping(&mut store, &loaded, &file.evidence, timeout))
        .map_err(|code| fail(args.json, code))?;
    deadline
        .call(|timeout| validate_cursor(&mut store, &loaded, &file.evidence, timeout))
        .map_err(|code| fail(args.json, code))?;
    let policy = runnel_core::commit::object_run_lease_policy(file.limits.timeout_seconds)
        .map_err(|_| fail(args.json, "repartition_limits_invalid"))?;
    let attempt_id = uuid::Uuid::new_v4().to_string();
    let owner = uuid::Uuid::new_v4().to_string();
    let output_client =
        runnel_runtime::composition::gcs_client().map_err(|code| fail(args.json, code))?;
    let output_store = runnel_gcs::GcsObjectStore::new(destination.bucket.clone(), output_client);
    let mut inputs = loaded.plan.manifest_inputs().clone();
    inputs.selected_streams = 1;
    inputs.selected_stream_names = vec![file.evidence.stream.clone()];
    let output_metrics = std::cell::Cell::new(None);
    let remaining = deadline.remaining().map_err(|code| fail(args.json, code))?;
    let result = if file.version == 1 {
        runnel_core::commit::run_repartition(
            &mut store,
            &file.evidence,
            &file.run_id,
            &attempt_id,
            &owner,
            &chrono::Utc::now,
            &crate::cancellation::HistoryCancellation,
            policy,
            remaining,
            inputs,
            |control, evidence| {
                let objects = rewrite(
                    control,
                    evidence,
                    &loaded,
                    mapping,
                    output_store,
                    &file.limits,
                    &file.run_id,
                    &attempt_id,
                    started,
                )?;
                output_metrics.set(Some((
                    objects.len(),
                    objects.iter().map(|object| object.records).sum::<u64>(),
                )));
                Ok(objects)
            },
        )
    } else {
        runnel_core::commit::run_repartition_resumable(
            &mut store,
            &file.evidence,
            &file.run_id,
            &attempt_id,
            &owner,
            &chrono::Utc::now,
            &crate::cancellation::HistoryCancellation,
            policy,
            remaining,
            inputs,
            &binding,
            |control, evidence, handle, position| {
                let (objects, records) = rewrite_resumable(
                    control,
                    evidence,
                    handle,
                    position,
                    &loaded,
                    mapping,
                    output_store,
                    &file.limits,
                    &file.run_id,
                    &attempt_id,
                    started,
                )?;
                output_metrics.set(Some((objects, records)));
                Ok(())
            },
        )
    };
    let result = result.map_err(|error| {
        if let Err(code) = deadline.remaining() {
            return fail(args.json, code);
        }
        fail(args.json, safe_repartition_error(&error))
    })?;
    if args.json {
        println!(
            "{}",
            serde_json::json!({"status":if result.reused {"reused"} else {"succeeded"},
                "input_objects": file.evidence.source_object_count(),
                "output_objects": output_metrics.get().map(|(objects, _)| objects),
                "records": output_metrics.get().map(|(_, records)| records)})
        );
    } else if result.reused {
        println!("Repartition was already published.");
    } else {
        println!("Repartition published.");
    }
    Ok(())
}

#[cfg(feature = "gcs")]
#[allow(clippy::too_many_arguments)]
fn rewrite<S: runnel_core::commit::CommitControlPort, O: runnel_core::execution::ObjectPort>(
    control: &mut runnel_core::execution::DestinationRunControl<'_, S>,
    evidence: &runnel_core::commit::RepartitionPlan,
    loaded: &runnel_core::ValidatedConfiguration,
    mapping: runnel_formats::RepartitionMapping,
    output_store: O,
    limits: &Limits,
    run_id: &str,
    attempt_id: &str,
    started: std::time::Instant,
) -> Result<Vec<runnel_core::commit::ObjectRef>, runnel_core::commit::CommitError> {
    use runnel_core::{commit::CommitError, execution::DeduplicationProgress};
    let timeout = std::time::Duration::from_secs(limits.timeout_seconds);
    let remaining = timeout
        .checked_sub(started.elapsed())
        .filter(|d| !d.is_zero())
        .ok_or(CommitError::LeaseExpired)?;
    let bounded = control.supervise_lease(chrono::Utc::now(), remaining)?;
    validate_cursor(control, loaded, evidence, bounded)
        .map_err(|_| CommitError::ConcurrentModification)?;
    let index = select_stream(loaded, Some(&evidence.stream))
        .map_err(|_| CommitError::InvalidPreparedOutput)?
        .1
        .source_index;
    let mapper = loaded
        .plan
        .mapper_of(index)
        .ok_or(CommitError::InvalidPreparedOutput)?;
    let remaining = timeout
        .checked_sub(started.elapsed())
        .filter(|d| !d.is_zero())
        .ok_or(CommitError::LeaseExpired)?;
    let bounded = control.supervise_lease(chrono::Utc::now(), remaining)?;
    runnel_core::commit::record_output_schema(
        control,
        &evidence.pipeline_id,
        &evidence.target_identity,
        mapper.identity_document(),
        bounded,
    )?;
    let destination = loaded
        .plan
        .destination()
        .ok_or(CommitError::InvalidPreparedOutput)?;
    let shared = std::rc::Rc::new(std::cell::RefCell::new(control));
    let mut progress = RewriteProgress {
        control: shared.clone(),
        started,
        deadline: timeout,
    };
    let output = RewriteObjects {
        control: shared.clone(),
        started,
        deadline: timeout,
        store: output_store,
    };
    let batch = runnel_formats::BatchLimits::run_default();
    let mut writer = runnel_formats::RepartitionWriter::new(
        mapping,
        output,
        destination,
        evidence.pipeline_id.clone(),
        run_id.into(),
        attempt_id.into(),
        batch,
        limits.memory_bytes,
        index,
        limits.max_output_objects,
    )
    .map_err(|_| CommitError::InvalidPreparedOutput)?;
    let mut records = 0u64;
    for reference in &evidence.source_objects {
        progress.checkpoint().map_err(execution_to_commit)?;
        let bounded = progress
            .bound_write_timeout(timeout)
            .map_err(execution_to_commit)?;
        let bytes = shared
            .borrow_mut()
            .read_output(reference, limits.max_object_bytes, bounded)?;
        let remaining = usize::try_from(limits.max_records.saturating_sub(records))
            .map_err(|_| CommitError::InvalidPreparedOutput)?;
        let count = writer
            .rewrite_object(&bytes, remaining, &mut progress)
            .map_err(execution_to_commit)?;
        if u64::try_from(count).ok() != Some(reference.records) {
            return Err(CommitError::InvalidPreparedOutput);
        }
        records = records
            .checked_add(reference.records)
            .ok_or(CommitError::InvalidPreparedOutput)?;
    }
    progress.checkpoint().map_err(execution_to_commit)?;
    let output = writer.finish().map_err(execution_to_commit)?;
    Ok(output
        .objects
        .into_iter()
        .map(runnel_formats::StagedObject::object_ref)
        .collect())
}

#[cfg(feature = "gcs")]
#[allow(clippy::too_many_arguments)]
fn rewrite_resumable<
    S: runnel_core::commit::CommitControlPort,
    O: runnel_core::execution::ObjectPort,
>(
    control: &mut runnel_core::execution::DestinationRunControl<'_, S>,
    evidence: &runnel_core::commit::RepartitionPlan,
    handle: &mut runnel_core::commit::ContinuationHandle,
    mut position: runnel_core::commit::MaintenancePosition,
    loaded: &runnel_core::ValidatedConfiguration,
    mapping: runnel_formats::RepartitionMapping,
    output_store: O,
    limits: &Limits,
    run_id: &str,
    attempt_id: &str,
    started: std::time::Instant,
) -> Result<(usize, u64), runnel_core::commit::CommitError> {
    use runnel_core::{commit::CommitError, execution::DeduplicationProgress};
    let timeout = std::time::Duration::from_secs(limits.timeout_seconds);
    let remaining = timeout
        .checked_sub(started.elapsed())
        .filter(|d| !d.is_zero())
        .ok_or(CommitError::LeaseExpired)?;
    let bounded = control.supervise_lease(chrono::Utc::now(), remaining)?;
    validate_cursor(control, loaded, evidence, bounded)
        .map_err(|_| CommitError::ConcurrentModification)?;
    let index = select_stream(loaded, Some(&evidence.stream))
        .map_err(|_| CommitError::InvalidPreparedOutput)?
        .1
        .source_index;
    let mapper = loaded
        .plan
        .mapper_of(index)
        .ok_or(CommitError::InvalidPreparedOutput)?;
    let remaining = timeout
        .checked_sub(started.elapsed())
        .filter(|d| !d.is_zero())
        .ok_or(CommitError::LeaseExpired)?;
    let bounded = control.supervise_lease(chrono::Utc::now(), remaining)?;
    runnel_core::commit::record_output_schema(
        control,
        &evidence.pipeline_id,
        &evidence.target_identity,
        mapper.identity_document(),
        bounded,
    )?;
    let destination = loaded
        .plan
        .destination()
        .ok_or(CommitError::InvalidPreparedOutput)?;
    let shared = std::rc::Rc::new(std::cell::RefCell::new(control));
    let mut progress = RewriteProgress {
        control: shared.clone(),
        started,
        deadline: timeout,
    };
    let output = RewriteObjects {
        control: shared.clone(),
        started,
        deadline: timeout,
        store: output_store,
    };
    // Reserve one quarter for both segment indexes and the two source-reference batches.
    let writer_memory = limits.memory_bytes / 4 * 3;
    let mut writer = runnel_formats::RepartitionWriter::new(
        mapping,
        output,
        destination,
        evidence.pipeline_id.clone(),
        run_id.into(),
        attempt_id.into(),
        runnel_formats::BatchLimits::run_default(),
        writer_memory,
        index,
        limits.max_output_objects,
    )
    .and_then(|writer| writer.with_confirmed_output_objects(position.output_objects))
    .and_then(|writer| {
        writer.with_boundary_object_limit(runnel_core::commit::MAX_CONTINUATION_PAGE_OBJECTS)
    })
    .map_err(execution_to_maintenance_commit)?;

    let mut cursor = runnel_core::commit::RepartitionCursor::new(evidence)?;
    cursor.seek(position.next_input)?;
    let mut input_batch = std::collections::VecDeque::new();
    loop {
        progress.checkpoint().map_err(execution_to_commit)?;
        if input_batch.is_empty() {
            // Release the consumed batch's backing allocation before reading the next;
            // the continuation may still retain its own confirmation batch.
            drop(std::mem::take(&mut input_batch));
            let bounded = progress
                .bound_write_timeout(timeout)
                .map_err(execution_to_commit)?;
            let mut control = shared.borrow_mut();
            let batch = cursor.next_batch(&mut **control, bounded)?;
            let reference_bytes = batch.iter().fold(
                batch
                    .capacity()
                    .saturating_mul(std::mem::size_of::<runnel_core::commit::ObjectRef>()),
                |total, object| {
                    total
                        .saturating_add(object.path.capacity())
                        .saturating_add(object.sha256.capacity())
                },
            );
            if reference_bytes > source_reference_batch_budget(evidence, limits.memory_bytes) {
                return Err(CommitError::InvalidPreparedOutput);
            }
            input_batch = batch.into();
        }
        let Some(reference) = input_batch.pop_front() else {
            break;
        };
        if position.next_input >= limits.max_objects as u64
            || reference.bytes > limits.max_object_bytes as u64
            || reference.bytes > (writer_memory / 4) as u64
        {
            return Err(CommitError::InvalidPreparedOutput);
        }
        let input_bytes = position
            .input_bytes
            .checked_add(reference.bytes)
            .filter(|n| *n <= limits.max_input_bytes)
            .ok_or(CommitError::InvalidPreparedOutput)?;
        let input_records = position
            .input_records
            .checked_add(reference.records)
            .filter(|n| *n <= limits.max_records)
            .ok_or(CommitError::InvalidPreparedOutput)?;
        let bounded = progress
            .bound_write_timeout(timeout)
            .map_err(execution_to_commit)?;
        let bytes =
            shared
                .borrow_mut()
                .read_output(&reference, limits.max_object_bytes, bounded)?;
        let remaining =
            usize::try_from(limits.max_records - position.input_records).unwrap_or(usize::MAX);
        let count = writer
            .rewrite_object(&bytes, remaining, &mut progress)
            .map_err(execution_to_maintenance_commit)?;
        drop(bytes);
        if u64::try_from(count).ok() != Some(reference.records) {
            return Err(CommitError::InvalidPreparedOutput);
        }
        let objects = writer
            .finish_input_object()
            .map_err(execution_to_maintenance_commit)?;
        let output_objects = position
            .output_objects
            .checked_add(objects.len() as u64)
            .filter(|n| *n <= limits.max_output_objects as u64)
            .ok_or(CommitError::InvalidPreparedOutput)?;
        let next = runnel_core::commit::MaintenancePosition {
            next_input: position
                .next_input
                .checked_add(1)
                .ok_or(CommitError::InvalidPreparedOutput)?,
            input_bytes,
            input_records,
            output_objects,
        };
        let bounded = progress
            .bound_write_timeout(timeout)
            .map_err(execution_to_commit)?;
        {
            let mut control = shared.borrow_mut();
            runnel_core::commit::confirm_repartition_input(
                &mut **control,
                handle,
                next.clone(),
                objects,
                &chrono::Utc::now,
                bounded,
            )?;
        }
        position = next;
    }
    progress.checkpoint().map_err(execution_to_commit)?;
    if position.next_input != evidence.source_object_count()
        || Some(position.input_bytes) != evidence.source_byte_count()
        || Some(position.input_records) != evidence.source_record_count()
        || !writer
            .finish()
            .map_err(execution_to_maintenance_commit)?
            .objects
            .is_empty()
    {
        return Err(CommitError::InvalidPreparedOutput);
    }
    Ok((
        usize::try_from(position.output_objects).map_err(|_| CommitError::InvalidPreparedOutput)?,
        position.input_records,
    ))
}

#[cfg(feature = "gcs")]
fn execution_to_maintenance_commit(
    error: runnel_core::execution::ExecutionError,
) -> runnel_core::commit::CommitError {
    if matches!(error, runnel_core::execution::ExecutionError::Sink) {
        runnel_core::commit::CommitError::StoreFailure
    } else {
        execution_to_commit(error)
    }
}

#[cfg(feature = "gcs")]
fn execution_to_commit(
    error: runnel_core::execution::ExecutionError,
) -> runnel_core::commit::CommitError {
    match error {
        runnel_core::execution::ExecutionError::Cancelled => {
            runnel_core::commit::CommitError::Cancelled
        }
        runnel_core::execution::ExecutionError::Lease
        | runnel_core::execution::ExecutionError::Deadline => {
            runnel_core::commit::CommitError::LeaseExpired
        }
        _ => runnel_core::commit::CommitError::InvalidPreparedOutput,
    }
}

#[cfg(feature = "gcs")]
type SharedControl<'a, 'b, S> =
    std::rc::Rc<std::cell::RefCell<&'a mut runnel_core::execution::DestinationRunControl<'b, S>>>;

#[cfg(feature = "gcs")]
struct RewriteProgress<'a, 'b, S> {
    control: SharedControl<'a, 'b, S>,
    started: std::time::Instant,
    deadline: std::time::Duration,
}

#[cfg(feature = "gcs")]
impl<S: runnel_core::commit::CommitControlPort> runnel_core::execution::DeduplicationProgress
    for RewriteProgress<'_, '_, S>
{
    fn checkpoint(&mut self) -> Result<(), runnel_core::execution::ExecutionError> {
        use runnel_core::execution::CancellationPort;
        if crate::cancellation::HistoryCancellation.is_cancelled() {
            return Err(runnel_core::execution::ExecutionError::Cancelled);
        }
        let remaining = self
            .deadline
            .checked_sub(self.started.elapsed())
            .filter(|d| !d.is_zero())
            .ok_or(runnel_core::execution::ExecutionError::Deadline)?;
        self.control
            .borrow_mut()
            .supervise_lease(
                chrono::Utc::now(),
                remaining.min(std::time::Duration::from_secs(10)),
            )
            .map_err(|_| runnel_core::execution::ExecutionError::Lease)?;
        Ok(())
    }
    fn bound_write_timeout(
        &mut self,
        requested: std::time::Duration,
    ) -> Result<std::time::Duration, runnel_core::execution::ExecutionError> {
        self.checkpoint()?;
        let remaining = self
            .deadline
            .checked_sub(self.started.elapsed())
            .filter(|d| !d.is_zero())
            .ok_or(runnel_core::execution::ExecutionError::Deadline)?;
        self.control
            .borrow_mut()
            .supervise_lease(chrono::Utc::now(), requested.min(remaining))
            .map_err(|_| runnel_core::execution::ExecutionError::Lease)
    }
}

#[cfg(feature = "gcs")]
struct RewriteObjects<'a, 'b, S, O> {
    control: SharedControl<'a, 'b, S>,
    started: std::time::Instant,
    deadline: std::time::Duration,
    store: O,
}

#[cfg(feature = "gcs")]
impl<S: runnel_core::commit::CommitControlPort, O: runnel_core::execution::ObjectPort>
    runnel_core::execution::ObjectPort for RewriteObjects<'_, '_, S, O>
{
    fn put(
        &mut self,
        path: &str,
        data: Vec<u8>,
        timeout: std::time::Duration,
    ) -> Result<u64, runnel_core::execution::ExecutionError> {
        use runnel_core::execution::DeduplicationProgress;
        let mut progress = RewriteProgress {
            control: self.control.clone(),
            started: self.started,
            deadline: self.deadline,
        };
        let timeout = progress.bound_write_timeout(timeout)?;
        self.store.put(path, data, timeout)
    }
}

#[cfg(all(test, feature = "gcs"))]
#[path = "../../tests/unit/commands/repartition_rewrite_tests.rs"]
mod rewrite_tests;
#[cfg(test)]
#[path = "../../tests/unit/commands/repartition_tests.rs"]
mod tests;

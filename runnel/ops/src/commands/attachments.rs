//! Pinned committed-record attachment inventory and bounded binary sync.
//! Only permissive, unmapped direct schemas are admitted: mapped user columns
//! can be absent from `_runnel_record_json`. Memory is divided among estimated decoder,
//! payload/inventory, retained-summary, and output-serialization workspaces; it
//! is an allocation estimate, not a process RSS limit.
use runnel_runtime::exit::{EXIT_FAILURE, EXIT_NOT_STARTED, EXIT_SUCCESS, Exit};
use std::{path::PathBuf, process::ExitCode};

use runnel_core::diagnostic_registry::with_hint;

#[derive(clap::Args)]
#[command(disable_help_subcommand = true, arg_required_else_help = true)]
pub(crate) struct AttachmentsArgs {
    #[command(subcommand)]
    command: AttachmentsCommand,
}

#[derive(clap::Subcommand)]
enum AttachmentsCommand {
    /// Inspect attachment metadata in one pinned committed stream; does not copy files.
    Inventory(InventoryArgs),
    /// Copy observed attachments from a pinned committed stream.
    Sync(SyncArgs),
}

#[derive(clap::Args)]
#[cfg_attr(not(all(feature = "gcs", feature = "http", unix)), allow(dead_code))]
struct SyncArgs {
    #[command(flatten)]
    inventory: InventoryArgs,
    #[arg(long)]
    target_bucket: String,
    #[arg(long)]
    target_prefix: String,
    /// Independently reviewed HTTPS origin. Repeat for each permitted origin.
    #[arg(long, required = true)]
    allowed_origin: Vec<String>,
    #[arg(long, default_value_t = 1000)]
    max_attempts: usize,
    /// Reserve the full per-item limit for each attempted transfer, including failures.
    #[arg(long, default_value_t = 1_073_741_824)]
    max_transfer_bytes: u64,
    #[arg(long, default_value_t = 120)]
    item_timeout_seconds: u64,
}

#[derive(clap::Args, Clone)]
struct InventoryArgs {
    /// The Pipeline document. Its destination must be `gcs`: the bucket and the prefix are read
    /// from it, and any other type is refused before a client is built.
    #[arg(long)]
    pipeline: PathBuf,
    /// Filled from the pipeline's destination bucket.
    #[arg(skip)]
    bucket: String,
    /// The destination prefix of the pipeline: its commit pointer lies under
    /// `<bucket>/<prefix>/_runnel/`. Filled from the pipeline's destination prefix.
    #[arg(skip)]
    prefix: String,
    /// Filled from the pipeline's `id`.
    #[arg(skip)]
    pipeline_id: String,
    /// The stream: its name, or `namespace/name` for a stream with a namespace.
    #[arg(long)]
    stream: String,
    /// Exact generation captured from the pipeline's commit pointer.
    #[arg(long)]
    pointer_generation: u64,
    /// Local JSON attachment descriptor, containing paths and limits, never URLs.
    #[arg(long)]
    descriptor: PathBuf,
    /// Physical format of the committed stream; checked against its identity.
    #[arg(long, value_parser = ["parquet", "avro", "csv", "orc", "jsonl"])]
    format: String,
    #[arg(long, default_value_t = 1024)]
    max_objects: usize,
    #[arg(long, default_value_t = 33_554_432)]
    max_object_bytes: usize,
    #[arg(long, default_value_t = 268_435_456)]
    max_input_bytes: u64,
    #[arg(long, default_value_t = 10_000)]
    max_rows: usize,
    /// Estimated total workspace, divided among decoding, inventory, retained summaries and output (not an RSS limit).
    #[arg(long, default_value_t = 134_217_728)]
    memory_bytes: usize,
    /// Maximum serialized size of retained parent summaries.
    #[arg(long, default_value_t = 16_777_216)]
    max_summary_bytes: usize,
    #[arg(long, default_value_t = 900)]
    timeout_seconds: u64,
}

pub(crate) fn attachments(args: AttachmentsArgs, json: bool) -> ExitCode {
    let result = match args.command {
        AttachmentsCommand::Inventory(args) => inventory(args),
        #[cfg(all(feature = "gcs", feature = "http", unix))]
        AttachmentsCommand::Sync(args) => {
            let _ = json;
            sync(args)
        }
        #[cfg(not(all(feature = "gcs", feature = "http", unix)))]
        AttachmentsCommand::Sync(_) => Ok(runnel_runtime::exit::command_not_compiled(
            runnel_core::product::binary::OPS,
            "attachments sync",
            if cfg!(feature = "gcs") { "http" } else { "gcs" },
            json,
        )),
    };
    result.unwrap_or_else(|exit| exit.0)
}

fn fail(code: &'static str) -> Exit {
    eprintln!("{}", with_hint(serde_json::json!({"code": code})));
    Exit::code(EXIT_NOT_STARTED)
}

#[cfg(not(feature = "gcs"))]
fn inventory(_args: InventoryArgs) -> Result<ExitCode, Exit> {
    Err(fail("RNL-COMMAND-NOT-COMPILED"))
}

/// Fill the bucket and prefix from the pipeline's destination. The command constructs Cloud
/// Storage clients, so a destination of any other type is refused first, before any client exists.
#[cfg(feature = "gcs")]
fn resolve_pipeline(args: &mut InventoryArgs) -> Result<(), Exit> {
    let loaded = super::load_pipeline(Some(args.pipeline.as_path()))
        .map_err(|failure| fail(runnel_runtime::load::operator_configuration_code(&failure)))?;
    if loaded.destination_type != runnel_gcs::GCS_DESTINATION_TYPE {
        eprintln!(
            "{}",
            with_hint(serde_json::json!({
                "code": runnel_core::destinations::OPERATION_UNSUPPORTED,
                "destination_type": loaded.destination_type,
            }))
        );
        return Err(Exit::code(EXIT_NOT_STARTED));
    }
    let destination = loaded
        .plan
        .destination()
        .ok_or_else(|| fail("RNL-CONFIGURATION-INVALID"))?;
    args.pipeline_id = loaded.pipeline_id.clone();
    args.bucket = destination.bucket.clone();
    args.prefix = destination.prefix.clone();
    Ok(())
}

/// The pipeline must exist under the given prefix, or nothing is read.
#[cfg(feature = "gcs")]
fn require_existing(store: &mut runnel_gcs::GcsObjectStore, pipeline_id: &str) -> Result<(), Exit> {
    let location = store.control_location();
    runnel_gcs::require_pipeline(
        store,
        &location,
        pipeline_id,
        std::time::Duration::from_secs(30),
    )
    .map_err(|missing| {
        eprintln!("{missing}");
        fail(runnel_gcs::PIPELINE_NOT_FOUND)
    })
}

#[cfg(feature = "gcs")]
fn inventory(mut args: InventoryArgs) -> Result<ExitCode, Exit> {
    resolve_pipeline(&mut args)?;
    if !valid_inventory_args(&args) {
        return Err(fail("attachments_scope_invalid"));
    }
    // From here on the stream is its key, as the commit pointer names it.
    args.stream = runnel_core::commit::stream_key_of_label(&args.stream);
    let descriptor = read_descriptor(&args.descriptor).map_err(fail)?;
    if descriptor.max_items_per_parent > 10_000 {
        return Err(fail("attachments_descriptor_invalid"));
    }
    let mut store = runnel_gcs::GcsObjectStore::new(
        args.bucket.clone(),
        runnel_gcs_client::GoogleStorageClient::default(),
    )
    .in_prefix(&args.prefix);
    require_existing(&mut store, &args.pipeline_id)?;
    let report = inventory_with(&mut store, &args, &descriptor).map_err(fail)?;
    let pending = !report.inventory_complete;
    println!(
        "{}",
        serde_json::to_string(&report).map_err(|_| fail("attachments_output_failed"))?
    );
    if pending {
        return Ok(ExitCode::from(EXIT_FAILURE));
    }
    Ok(ExitCode::from(EXIT_SUCCESS))
}

#[cfg(feature = "gcs")]
fn valid_inventory_args(args: &InventoryArgs) -> bool {
    !(!runnel_gcs::valid_gcs_bucket_name(&args.bucket)
        || !runnel_core::commit::valid_segment(&args.pipeline_id)
        // A stream is named `contacts`, or `namespace/contacts`.
        || args.stream.is_empty() || args.stream.len() > 512
        || args.stream.chars().any(char::is_control)
        || args.stream.contains("://") || args.stream.contains(['?', '#'])
        || args.pointer_generation == 0
        || !(1..=100_000).contains(&args.max_objects)
        || !(1..=67_108_864).contains(&args.max_object_bytes)
        || !(1..=1_099_511_627_776).contains(&args.max_input_bytes)
        || !(1..=1_000_000).contains(&args.max_rows)
        || !(4_194_304..=268_435_456).contains(&args.memory_bytes)
        || !(1..=67_108_864).contains(&args.max_summary_bytes)
        || args.max_summary_bytes > args.memory_bytes / 4
        || !(1..=86_400).contains(&args.timeout_seconds))
}

#[cfg(all(feature = "gcs", feature = "http", unix))]
#[derive(serde::Serialize, Default)]
struct SyncReport {
    attempt: String,
    source_pointer_generation: u64,
    observed_parents: usize,
    observed_items: usize,
    copied: usize,
    reused: usize,
    pending_items: usize,
    parent_gaps: usize,
    reserved_bytes: u64,
    inventory_complete: bool,
    provider_coverage_unverified: bool,
    backup_complete: bool,
}

#[cfg(all(feature = "gcs", feature = "http", unix))]
fn sync(mut args: SyncArgs) -> Result<ExitCode, Exit> {
    resolve_pipeline(&mut args.inventory)?;
    if !valid_inventory_args(&args.inventory)
        || !(1..=100_000).contains(&args.max_attempts)
        || !(1..=1_099_511_627_776).contains(&args.max_transfer_bytes)
        || !(1..=3600).contains(&args.item_timeout_seconds)
        || args.allowed_origin.is_empty()
        || args.allowed_origin.len() > 16
        || args.allowed_origin.iter().any(|s| {
            !runnel_core::execution::safe_https_url(s)
                .is_ok_and(|u| u.path() == "/" && u.query().is_none())
        })
    {
        return Err(fail("attachments_scope_invalid"));
    }
    // From here on the stream is its key, as the commit pointer names it.
    args.inventory.stream = runnel_core::commit::stream_key_of_label(&args.inventory.stream);
    let descriptor = read_descriptor(&args.inventory.descriptor).map_err(fail)?;
    if descriptor.max_items_per_parent > 10_000 {
        return Err(fail("attachments_descriptor_invalid"));
    }
    runnel_gcs::validate_attachment_backup_scope(
        &args.target_bucket,
        &args.target_prefix,
        &descriptor,
    )
    .map_err(|_| fail("attachments_scope_invalid"))?;
    let mut source = runnel_gcs::GcsObjectStore::new(
        args.inventory.bucket.clone(),
        runnel_gcs_client::GoogleStorageClient::default(),
    )
    .in_prefix(&args.inventory.prefix);
    require_existing(&mut source, &args.inventory.pipeline_id)?;
    // The backup's own records lie under the hidden root of the prefix it writes.
    let mut control = runnel_gcs::GcsObjectStore::new(
        args.target_bucket.clone(),
        runnel_gcs_client::GoogleStorageClient::default(),
    )
    .in_prefix(&args.target_prefix);
    let mut sink = runnel_gcs_client::GoogleStorageClient::default();
    // Strict and without an allow list: the URLs come from recorded observations, not a pipeline.
    let mut http =
        runnel_http::HttpsClient::new().map_err(|_| fail("attachments_transport_unavailable"))?;
    let attempt = uuid::Uuid::new_v4().to_string();
    eprintln!(
        "{}",
        serde_json::json!({"event":"attachments_attempt_started","attempt":attempt})
    );
    let report = sync_with(
        &mut source,
        &mut control,
        &mut sink,
        &mut http,
        &args,
        &descriptor,
        &attempt,
    )
    .map_err(fail)?;
    let pending =
        report.pending_items != 0 || report.parent_gaps != 0 || !report.inventory_complete;
    println!(
        "{}",
        serde_json::to_string(&report).map_err(|_| fail("attachments_output_failed"))?
    );
    if pending {
        return Ok(ExitCode::from(EXIT_FAILURE));
    }
    Ok(ExitCode::from(EXIT_SUCCESS))
}

#[cfg(all(feature = "gcs", feature = "http", unix))]
#[allow(clippy::too_many_arguments)]
fn sync_with<
    S: runnel_core::commit::CommitControlPort,
    T: runnel_core::commit::CommitControlPort,
>(
    source: &mut S,
    control: &mut T,
    sink: &mut dyn runnel_gcs::BinaryObjectSink,
    http: &mut dyn runnel_core::execution::HttpPort,
    args: &SyncArgs,
    descriptor: &runnel_core::attachments::AttachmentDescriptor,
    attempt: &str,
) -> Result<SyncReport, &'static str> {
    use runnel_core::attachments::{FailureReason, PendingReason};
    use std::{
        collections::BTreeSet,
        time::{Duration, Instant},
    };
    let started = Instant::now();
    let deadline = Duration::from_secs(args.inventory.timeout_seconds);
    let remaining = || {
        deadline
            .checked_sub(started.elapsed())
            .filter(|d| !d.is_zero())
            .ok_or("attachments_timeout")
    };
    use sha2::{Digest, Sha256};
    let source_scope = serde_json::to_vec(&(
        &args.inventory.bucket,
        &args.inventory.pipeline_id,
        &args.inventory.stream,
    ))
    .map_err(|_| "attachments_scope_invalid")?;
    let started_event = runnel_gcs::AttachmentRunEvent::Started {
        source_scope_sha256: hex::encode(Sha256::digest(source_scope)),
        pointer_generation: args.inventory.pointer_generation,
        max_attempts: args.max_attempts,
        max_transfer_bytes: args.max_transfer_bytes,
    };
    runnel_gcs::record_attachment_run_event(
        control,
        descriptor,
        &args.target_bucket,
        &args.target_prefix,
        attempt,
        &started_event,
        remaining()?,
    )
    .map_err(|_| "attachments_run_receipt_failed")?;
    let first = inventory_with(source, &args.inventory, descriptor)?;
    remaining()?;
    let mut report = SyncReport {
        attempt: attempt.to_owned(),
        source_pointer_generation: first.pointer_generation,
        observed_parents: first.rows,
        inventory_complete: first.inventory_complete,
        provider_coverage_unverified: true,
        backup_complete: false,
        ..Default::default()
    };
    let mut seen = BTreeSet::new();
    let origins: Vec<&str> = args.allowed_origin.iter().map(String::as_str).collect();
    let mut attempts = 0usize;
    let mut second_args = args.inventory.clone();
    second_args.timeout_seconds = remaining()?.as_secs();
    if second_args.timeout_seconds == 0 {
        return Err("attachments_timeout");
    }
    inventory_pass(
        source,
        &second_args,
        descriptor,
        Some(&first.parents),
        &mut |_, parent| {
            let mut summary = parent.summary();
            if !seen.insert(summary.parent_identity.clone()) {
                summary.pending.push(PendingReason::DuplicateIdentity);
            }
            if !summary.pending.is_empty() {
                runnel_gcs::record_attachment_parent_gap(
                    control,
                    descriptor,
                    &summary,
                    &args.target_bucket,
                    &args.target_prefix,
                    attempt,
                    remaining()?,
                )
                .map_err(|_| "attachments_gap_receipt_failed")?;
                report.parent_gaps += 1;
            }
            for item in &parent.items {
                report.observed_items += 1;
                let reason = if !item.inventory.pending.is_empty() || item.url.is_none() {
                    Some(FailureReason::MetadataUnresolved)
                } else if attempts >= args.max_attempts
                    || report
                        .reserved_bytes
                        .checked_add(descriptor.max_item_bytes)
                        .is_none_or(|n| n > args.max_transfer_bytes)
                {
                    Some(FailureReason::LimitExceeded)
                } else {
                    attempts += 1;
                    report.reserved_bytes += descriptor.max_item_bytes;
                    let timeout = remaining()?.min(Duration::from_secs(args.item_timeout_seconds));
                    match runnel_gcs::copy_attachment_observation(
                        control,
                        sink,
                        http,
                        descriptor,
                        item,
                        &args.target_bucket,
                        &args.target_prefix,
                        &origins,
                        timeout,
                    ) {
                        Ok((_, true)) => {
                            report.reused += 1;
                            None
                        }
                        Ok((_, false)) => {
                            report.copied += 1;
                            None
                        }
                        Err(_) => Some(FailureReason::TransferUnclassified),
                    }
                };
                if let Some(reason) = reason {
                    report.pending_items += 1;
                    runnel_gcs::record_attachment_failure(
                        control,
                        descriptor,
                        &item.inventory,
                        &args.target_bucket,
                        &args.target_prefix,
                        attempt,
                        reason,
                        remaining()?,
                    )
                    .map_err(|_| "attachments_failure_receipt_failed")?;
                }
            }
            Ok(())
        },
    )?;
    let finished_event = runnel_gcs::AttachmentRunEvent::Finished {
        observed_parents: report.observed_parents,
        observed_items: report.observed_items,
        copied: report.copied,
        reused: report.reused,
        pending_items: report.pending_items,
        parent_gaps: report.parent_gaps,
        inventory_complete: report.inventory_complete,
        provider_coverage_unverified: true,
        backup_complete: false,
    };
    runnel_gcs::record_attachment_run_event(
        control,
        descriptor,
        &args.target_bucket,
        &args.target_prefix,
        attempt,
        &finished_event,
        remaining()?,
    )
    .map_err(|_| "attachments_run_receipt_failed")?;
    remaining()?;
    Ok(report)
}

#[cfg(feature = "gcs")]
fn read_descriptor(
    path: &std::path::Path,
) -> Result<runnel_core::attachments::AttachmentDescriptor, &'static str> {
    use std::io::Read;
    const MAX_DESCRIPTOR: u64 = 65_536;
    let file = std::fs::File::open(path).map_err(|_| "attachments_descriptor_invalid")?;
    let mut bytes = Vec::new();
    file.take(MAX_DESCRIPTOR + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| "attachments_descriptor_invalid")?;
    if bytes.len() as u64 > MAX_DESCRIPTOR {
        return Err("attachments_descriptor_invalid");
    }
    let value =
        runnel_core::parse_strict_json(&bytes).map_err(|_| "attachments_descriptor_invalid")?;
    let descriptor: runnel_core::attachments::AttachmentDescriptor =
        serde_json::from_value(value).map_err(|_| "attachments_descriptor_invalid")?;
    descriptor
        .validate()
        .map_err(|_| "attachments_descriptor_invalid")?;
    Ok(descriptor)
}

#[cfg(feature = "gcs")]
#[derive(serde::Serialize)]
struct InventoryReport {
    pointer_generation: u64,
    input_objects: usize,
    input_bytes: u64,
    rows: usize,
    /// This only describes checks on observed metadata, not provider coverage.
    inventory_complete: bool,
    provider_coverage_unverified: bool,
    binary_files_copied: bool,
    duplicate_parents: usize,
    parents: Vec<runnel_core::attachments::ParentSummary>,
}

/// Admit only an unmapped source schema, allowing the generated partition
/// column only when the captured document declares date partitioning.
#[cfg(feature = "gcs")]
fn require_unmapped_schema(document: &serde_json::Value) -> Result<(), &'static str> {
    let mut base = document;
    let mut partitioned = false;
    for _ in 0..3 {
        if base.get("date_partitioning").is_some() {
            partitioned = true;
        }
        if let Some(next) = base.get("base_output") {
            base = next;
        } else {
            break;
        }
    }
    let schema = base
        .get("schema")
        .and_then(serde_json::Value::as_object)
        .ok_or("attachments_schema_unsupported")?;
    if schema.get("type").and_then(serde_json::Value::as_str) != Some("object")
        || schema
            .get("additionalProperties")
            .is_some_and(|v| v != &serde_json::Value::Bool(true))
        || schema.keys().any(|key| {
            !matches!(
                key.as_str(),
                "type"
                    | "properties"
                    | "additionalProperties"
                    | "required"
                    | "title"
                    | "description"
                    | "$schema"
            )
        })
        || schema.get("required").is_some_and(|v| {
            v.as_array().is_none_or(|a| {
                a.iter().any(|name| {
                    !(partitioned
                        && name.as_str() == Some(runnel_core::date_partitioning::PARTITION_COLUMN))
                })
            })
        })
    {
        return Err("attachments_schema_unsupported");
    }
    if let Some(properties) = schema.get("properties") {
        let properties = properties
            .as_object()
            .ok_or("attachments_schema_unsupported")?;
        if properties
            .keys()
            .any(|key| !(partitioned && key == runnel_core::date_partitioning::PARTITION_COLUMN))
        {
            return Err("attachments_schema_unsupported");
        }
    }
    Ok(())
}

#[cfg(feature = "gcs")]
fn value_at<'a>(value: &'a serde_json::Value, path: &[String]) -> Option<&'a serde_json::Value> {
    let mut current = value;
    for key in path {
        current = current.get(key)?;
    }
    Some(current)
}

#[cfg(feature = "gcs")]
fn item_preflight(
    payload: &serde_json::Value,
    descriptor: &runnel_core::attachments::AttachmentDescriptor,
    provenance_len: usize,
) -> Result<usize, &'static str> {
    use runnel_core::attachments::Collection;
    let Collection::Array { path, url, .. } = &descriptor.collection else {
        return Ok(4096);
    };
    let Some(items) = value_at(payload, path).and_then(serde_json::Value::as_array) else {
        return Ok(4096);
    };
    if items.len() > descriptor.max_items_per_parent {
        return Err("attachments_limit_exceeded");
    }
    // Covers both transient ItemRequest values and their cloned summaries,
    // BTreeSet nodes, pending vectors, JSON encoding, and cloned provenance.
    let per_item = provenance_len
        .checked_mul(6)
        .and_then(|n| n.checked_add(8192))
        .ok_or("attachments_limit_exceeded")?;
    let mut bytes = items
        .len()
        .checked_mul(per_item)
        .and_then(|n| n.checked_add(4096))
        .ok_or("attachments_limit_exceeded")?;
    for item in items {
        let url_bytes = value_at(item, url)
            .and_then(serde_json::Value::as_str)
            .map_or(0, |s| s.len().min(16 * 1024));
        bytes = bytes
            .checked_add(url_bytes)
            .ok_or("attachments_limit_exceeded")?;
    }
    Ok(bytes)
}

#[cfg(feature = "gcs")]
fn inventory_with<S: runnel_core::commit::CommitControlPort>(
    store: &mut S,
    args: &InventoryArgs,
    descriptor: &runnel_core::attachments::AttachmentDescriptor,
) -> Result<InventoryReport, &'static str> {
    inventory_pass(store, args, descriptor, None, &mut |_, _| Ok(()))
}

/// Traverse the same pinned view used for the redacted report. A caller that
/// needs ephemeral request material must first complete an inventory pass and
/// pass its ordered summaries here; each observation is checked before the
/// visitor sees it. A pointer change or later read failure still invalidates the
/// entire pass, so callers must treat effects as incomplete until it returns.
#[cfg(feature = "gcs")]
fn inventory_pass<S, F>(
    store: &mut S,
    args: &InventoryArgs,
    descriptor: &runnel_core::attachments::AttachmentDescriptor,
    expected: Option<&[runnel_core::attachments::ParentSummary]>,
    visitor: &mut F,
) -> Result<InventoryReport, &'static str>
where
    S: runnel_core::commit::CommitControlPort,
    F: FnMut(&mut S, &runnel_core::attachments::ParentInventory) -> Result<(), &'static str>,
{
    use runnel_core::commit::CommitError;
    use std::{
        collections::BTreeSet,
        time::{Duration, Instant},
    };
    let started = Instant::now();
    let timeout = Duration::from_secs(args.timeout_seconds);
    let remaining = || {
        timeout
            .checked_sub(started.elapsed())
            .filter(|v| !v.is_zero())
            .ok_or("attachments_timeout")
    };
    let pointer_path = runnel_core::commit::pointer_path(&args.pipeline_id);
    let pointer = store
        .read(&pointer_path, remaining()?)
        .map_err(|_| "attachments_pointer_unavailable")?
        .ok_or("attachments_pointer_unavailable")?;
    if pointer.generation != args.pointer_generation
        || !runnel_core::commit::pointer_bytes_ok(pointer.generation, pointer.bytes.len())
    {
        return Err("attachments_pointer_changed");
    }
    runnel_core::commit::decode_pointer(&pointer.bytes)
        .map_err(|_| "attachments_pointer_invalid")?;
    if let Some(namespace) = store.object_namespace() {
        runnel_core::commit::validate_object_namespace_pointer(&pointer.bytes, namespace)
            .map_err(|_| "attachments_pointer_invalid")?;
    }
    let format = match args.format.as_str() {
        "parquet" => runnel_core::execution::DestinationFormat::Parquet,
        "avro" => runnel_core::execution::DestinationFormat::Avro,
        "csv" => runnel_core::execution::DestinationFormat::Csv,
        "orc" => runnel_core::execution::DestinationFormat::Orc,
        "jsonl" => runnel_core::execution::DestinationFormat::Jsonl,
        _ => return Err("attachments_scope_invalid"),
    };
    let mut report = InventoryReport {
        pointer_generation: pointer.generation,
        input_objects: 0,
        input_bytes: 0,
        rows: 0,
        inventory_complete: true,
        provider_coverage_unverified: true,
        binary_files_copied: false,
        duplicate_parents: 0,
        parents: Vec::new(),
    };
    let mut summary_bytes = 0usize;
    let mut retained_bytes = 0usize;
    let quarter = args.memory_bytes / 4;
    let mut parents = BTreeSet::new();
    let mut schema = None;
    let mut failure = None;
    let result = runnel_core::commit::visit_stream_view_for_read(
        store,
        &args.pipeline_id,
        &args.stream,
        remaining()?,
        |store, identity, objects, history| {
            let mut run = || -> Result<(), &'static str> {
                if schema.is_none() {
                    schema = Some(
                        runnel_core::commit::read_schema_document(
                            store,
                            &args.pipeline_id,
                            &identity.schema,
                            history
                                .timeout(timeout)
                                .map_err(|_| "attachments_timeout")?,
                        )
                        .map_err(|_| "attachments_schema_unavailable")?
                        .ok_or("attachments_schema_unavailable")?,
                    );
                    require_unmapped_schema(
                        schema.as_ref().ok_or("attachments_schema_unavailable")?,
                    )?;
                }
                for object in objects {
                    history.check().map_err(|_| "attachments_timeout")?;
                    report.input_objects = report
                        .input_objects
                        .checked_add(1)
                        .filter(|n| *n <= args.max_objects)
                        .ok_or("attachments_limit_exceeded")?;
                    report.input_bytes = report
                        .input_bytes
                        .checked_add(object.bytes)
                        .filter(|n| *n <= args.max_input_bytes)
                        .ok_or("attachments_limit_exceeded")?;
                    if object.bytes > args.max_object_bytes as u64
                        || object.records > args.max_rows.saturating_sub(report.rows) as u64
                    {
                        return Err("attachments_limit_exceeded");
                    }
                    let bytes = store
                        .read_output(
                            object,
                            args.max_object_bytes,
                            history
                                .timeout(timeout)
                                .map_err(|_| "attachments_timeout")?,
                        )
                        .map_err(|_| "attachments_source_unavailable")?;
                    let records = runnel_formats::decode_committed_records(
                        format,
                        &bytes,
                        schema.as_ref().ok_or("attachments_schema_unavailable")?,
                        identity,
                        args.max_object_bytes,
                        args.max_rows.saturating_sub(report.rows).max(1),
                        quarter,
                    )
                    .map_err(|_| "attachments_decode_failed")?;
                    if records.len() as u64 != object.records {
                        return Err("attachments_source_invalid");
                    }
                    for (row, record) in records.iter().enumerate() {
                        history.check().map_err(|_| "attachments_timeout")?;
                        let payload = record
                            .get(runnel_core::output_contract::PAYLOAD_COLUMN)
                            .and_then(serde_json::Value::as_str)
                            .ok_or("attachments_payload_missing")?;
                        // JSON node and map allocation can be much larger than source text.
                        let payload_reservation = payload
                            .len()
                            .checked_mul(128)
                            .ok_or("attachments_limit_exceeded")?;
                        if payload_reservation > quarter {
                            return Err("attachments_limit_exceeded");
                        }
                        let payload = runnel_core::parse_strict_json(payload.as_bytes())
                            .map_err(|_| "attachments_payload_invalid")?;
                        let provenance_len = object
                            .path
                            .len()
                            .checked_add(args.stream.len())
                            .ok_or("attachments_limit_exceeded")?;
                        let parent_reservation =
                            item_preflight(&payload, descriptor, provenance_len)?;
                        if payload_reservation
                            .checked_add(parent_reservation)
                            .is_none_or(|n| n > quarter)
                            || retained_bytes
                                .checked_add(parent_reservation)
                                .is_none_or(|n| n > quarter)
                            || summary_bytes
                                .checked_add(parent_reservation)
                                .is_none_or(|n| n > args.max_summary_bytes)
                        {
                            return Err("attachments_limit_exceeded");
                        }
                        retained_bytes += parent_reservation;
                        let provenance = runnel_core::attachments::RecordProvenance {
                            pointer_generation: pointer.generation,
                            stream: args.stream.clone(),
                            object_path: object.path.clone(),
                            object_generation: object.generation,
                            object_sha256: object.sha256.clone(),
                            object_bytes: object.bytes,
                            row: row as u64,
                        };
                        let inventory = runnel_core::attachments::inventory_record(
                            &args.pipeline_id,
                            descriptor,
                            provenance,
                            &payload,
                        )
                        .map_err(|_| "attachments_inventory_invalid")?;
                        let parent = inventory.summary();
                        if let Some(expected) = expected {
                            if expected.get(report.rows) != Some(&parent) {
                                return Err("attachments_snapshot_changed");
                            }
                            visitor(store, &inventory)?;
                        }
                        if !parents.insert(parent.parent_identity.clone()) {
                            report.duplicate_parents += 1;
                            report.inventory_complete = false;
                        }
                        if !parent.pending.is_empty()
                            || parent.items.iter().any(|item| !item.pending.is_empty())
                        {
                            report.inventory_complete = false;
                        }
                        let encoded =
                            serde_json::to_vec(&parent).map_err(|_| "attachments_output_failed")?;
                        summary_bytes = summary_bytes
                            .checked_add(encoded.len().saturating_add(1))
                            .filter(|n| *n <= args.max_summary_bytes)
                            .ok_or("attachments_limit_exceeded")?;
                        report.parents.push(parent);
                        report.rows = report
                            .rows
                            .checked_add(1)
                            .filter(|n| *n <= args.max_rows)
                            .ok_or("attachments_limit_exceeded")?;
                    }
                }
                Ok(())
            };
            if let Err(code) = run() {
                failure = Some(code);
                return Err(CommitError::InvalidPreparedOutput);
            }
            Ok(())
        },
    );
    if let Some(code) = failure {
        return Err(code);
    }
    if !result.map_err(|_| "attachments_view_invalid")? {
        return Err("attachments_stream_missing");
    }
    if expected.is_some_and(|expected| expected.len() != report.rows) {
        return Err("attachments_snapshot_changed");
    }
    let after = store
        .read(&pointer_path, remaining()?)
        .map_err(|_| "attachments_pointer_unavailable")?
        .ok_or("attachments_pointer_unavailable")?;
    if after != pointer {
        return Err("attachments_pointer_changed");
    }
    remaining()?;
    Ok(report)
}

#[cfg(all(test, feature = "gcs"))]
#[path = "../../tests/unit/commands/attachments/tests.rs"]
mod tests;

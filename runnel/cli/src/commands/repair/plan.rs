//! `runnel repair plan`: resolve a repair's arguments and print them. The only command that fills in
//! a default; it reads the documents and the commit pointer, writes nothing and claims no lease.
use std::process::ExitCode;

use runnel_core::commit::{
    RepairDedup, RepairEntry, ViewCounts, WriteMode, analyze_days, count_view_by_day, range_days,
    read_pointer_snapshot, stream_label,
};
use runnel_core::execution::{
    DEFAULT_REPAIR_STEP, RepairDataCountError, RepairDefaults, RepairDisposition, RepairOptions,
    RepairRefusal, RepairRefusalCode, RepairRequest, RepairSourceCount, SystemClock,
    count_view_by_data,
};
use runnel_runtime::cancellation::{self, SignalCancellation};
use runnel_runtime::exit::EXIT_SUCCESS;
use runnel_runtime::resources::ResourceArgs;
use runnel_runtime::result::{Console, Process};

use super::report::{CountReport, PartitionsReport, PlanDisposition, PlanReport};
use super::shared::{
    READ_TIMEOUT, RunArguments, dedup_refusal_detail, open_failed, open_refusal_detail, open_store,
    refuse, rfc, snapshot_pipeline,
};
use super::{DedupArg, PipelineArgs};
use crate::commands::open::{Open, Opened, open_pipeline};
use runnel_core::destinations::ControlAccess;

/// Where the counts of the plan come from.
#[derive(Clone, Copy, clap::ValueEnum)]
#[value(rename_all = "snake_case")]
enum CountArg {
    Metadata,
    Data,
    Source,
}

#[derive(clap::Args)]
pub(crate) struct PlanArgs {
    #[command(flatten)]
    target: PipelineArgs,
    /// The stream: its name, or `namespace/name`.
    #[arg(long)]
    stream: String,
    /// First instant of the range, included [default the stream's start date].
    #[arg(long)]
    from: Option<String>,
    /// Instant the range ends before, excluded [default the live cursor].
    #[arg(long)]
    to: Option<String>,
    /// Which rows of a window are written [default `skip_existing` with a primary key, else `none`; with write_mode append_deduped only `none`, and the stream's own rule decides].
    #[arg(long, value_enum)]
    dedup: Option<DedupArg>,
    /// Length of one window, an ISO 8601 duration [default the manifest's step, else `P1D`].
    #[arg(long)]
    step: Option<String>,
    /// Allow a range that starts before the stream's start date.
    #[arg(long)]
    allow_before_start_date: bool,
    /// For an API that takes no window start or end: read each partition to the present in one
    /// window and keep only the rows of the range. The plan cannot bound that read's requests.
    #[arg(long)]
    client_side_range: bool,
    /// Where the counts per day come from.
    #[arg(long, value_enum, default_value = "metadata")]
    count: CountArg,
    /// A day with rows is `low` under this fraction of the median of the days that have rows.
    #[arg(long, default_value_t = 0.5)]
    low_ratio: f64,
    #[arg(long)]
    json: bool,
    #[command(flatten)]
    resources: ResourceArgs,
}

pub(crate) fn run(args: PlanArgs) -> ExitCode {
    cancellation::reset();
    ExitCode::from(execute(args, &mut Process))
}

/// What `plan` took from an argument and what it filled in.
struct Basis {
    from_argument: bool,
    to_argument: bool,
    step: &'static str,
    dedup: &'static str,
}

fn execute(mut args: PlanArgs, console: &mut dyn Console) -> u8 {
    let json = args.json;
    let given = args.target.pipeline.clone();
    let _snapshot = match snapshot_pipeline(&mut args.target.pipeline) {
        Ok(snapshot) => snapshot,
        Err(error) => {
            console.err(&format!("runnel repair plan configuration: {error}"));
            return runnel_runtime::exit::EXIT_NOT_STARTED;
        }
    };
    let Opened {
        mut loaded,
        runtime,
        mut http,
        mut secrets,
        mut clock,
        limits,
        ..
    } = match open_pipeline(&Open {
        pipeline: args.target.pipeline.as_deref(),
        control_database: None,
        resources: &args.resources,
        stream: Some(&args.stream),
        repair: true,
        pipeline_pin: None,
        runs_sharing: 1,
    }) {
        Ok(opened) => opened,
        Err(failure) => return open_failed(console, json, failure),
    };
    let Some(runtime) = runtime else {
        return refuse(console, json, "destination_adapter_unavailable", "");
    };
    if !args.low_ratio.is_finite() || args.low_ratio < 0.0 {
        return refuse(console, json, "low_ratio_invalid", "");
    }
    let supported = true;
    let mut store = match open_store(&*runtime, &loaded, ControlAccess::ReadOnly) {
        Ok(store) => Some(store),
        Err(code) => {
            return refuse(console, json, code, &open_refusal_detail(code, &loaded));
        }
    };
    let pointer = match store.as_mut() {
        Some(store) => match read_pointer_snapshot(store, &loaded.pipeline_id, READ_TIMEOUT) {
            Ok(pointer) => pointer,
            Err(error) => {
                return refuse(
                    console,
                    json,
                    runnel_core::commit::safe_commit_error(&error),
                    "",
                );
            }
        },
        None => None,
    };
    let now = runnel_core::execution::Clock::now(&SystemClock::default());
    let refused = |console: &mut dyn Console, refusal: RepairRefusal| {
        refuse(console, json, refusal.code.code(), &refusal.detail)
    };

    let defaults = match loaded
        .plan
        .repair_defaults(&args.stream, now, pointer.as_ref())
    {
        Ok(defaults) => defaults,
        Err(refusal) => return refused(console, refusal),
    };
    let (from, to, dedup, step, basis) = match resolve_arguments(&args, &defaults) {
        Ok(resolved) => resolved,
        Err(refusal) => return refused(console, refusal),
    };
    let request = RepairRequest {
        pipeline_id: &loaded.pipeline_id,
        stream: &args.stream,
        from: &from,
        to: &to,
        step: &step,
        dedup,
        allow_before_start_date: args.allow_before_start_date,
        destination_supported: supported,
        now,
    };
    let options = RepairOptions {
        client_side_range: args.client_side_range,
    };
    let resolution = match loaded
        .plan
        .resolve_repair_with(&request, pointer.as_ref(), options)
    {
        Ok(resolution) => resolution,
        Err(refusal) => return refused(console, refusal),
    };
    if let Err(code) = super::shared::dedup_supported(
        &*runtime,
        &loaded,
        resolution.dedup,
        &defaults.cursor_field,
        &defaults.primary_key,
    ) {
        return refuse(
            console,
            json,
            code,
            &dedup_refusal_detail(code, resolution.dedup),
        );
    }
    if let Err(refusal) = super::shared::bounds_supported(&*runtime, &loaded, &resolution) {
        return refused(console, refusal);
    }
    // A table destination counts in its table, for `metadata` and `data` alike: there is no commit
    // pointer view to read, and the rows are the table's own.
    let mut daily_unavailable = false;
    let table_view: Option<ViewCounts> = {
        let mut table_secrets = runnel_runtime::composition::LazySecrets::default();
        match runtime.repair_table_counts(runnel_core::destinations::RepairCountRequest {
            loaded: &loaded,
            secrets: &mut table_secrets,
            stream: &resolution.stream,
            cursor_field: &defaults.cursor_field,
            from: resolution.from,
            to: resolution.to,
            key_only: resolution.dedup != RepairDedup::None,
        }) {
            Ok(Some(table)) => {
                daily_unavailable = table.daily_unavailable;
                let in_range: u64 = table.days.values().sum();
                Some(ViewCounts {
                    days: table
                        .days
                        .iter()
                        .map(|(day, rows)| {
                            (
                                *day,
                                runnel_core::commit::DayCount {
                                    objects: 0,
                                    rows: *rows,
                                },
                            )
                        })
                        .collect(),
                    undated: runnel_core::commit::DayCount {
                        objects: 0,
                        rows: table.total_rows.saturating_sub(in_range),
                    },
                })
            }
            Ok(None) => None,
            Err(code) => return refuse(console, json, code, ""),
        }
    };
    let table_counts = table_view.is_some();
    let (basis_label, counts, source_count): (&'static str, ViewCounts, Option<RepairSourceCount>) =
        match args.count {
            CountArg::Metadata | CountArg::Data if table_view.is_some() => (
                if matches!(args.count, CountArg::Data) {
                    "data"
                } else {
                    "metadata"
                },
                table_view.unwrap_or_default(),
                None,
            ),
            CountArg::Metadata => {
                // The counts per day come from the pointer read above and the view's segments: no
                // data file and no request.
                let counts = match (store.as_mut(), pointer.as_ref()) {
                    (Some(store), Some(pointer)) => {
                        match count_view_by_day(
                            store,
                            &loaded.pipeline_id,
                            &resolution.stream,
                            pointer,
                            READ_TIMEOUT,
                        ) {
                            Ok(counts) => counts.unwrap_or_default(),
                            Err(error) => {
                                return refuse(
                                    console,
                                    json,
                                    runnel_core::commit::safe_commit_error(&error),
                                    "",
                                );
                            }
                        }
                    }
                    _ => ViewCounts::default(),
                };
                ("metadata", counts, None)
            }
            CountArg::Data => {
                // Read committed objects' cursor column by decoding each view object; zero API requests.
                let Some(format) = loaded.plan.destination().map(|d| d.format) else {
                    return refuse(console, json, "configuration_invalid", "");
                };
                let counts = match (store.as_mut(), pointer.as_ref()) {
                    (Some(store), Some(pointer)) => {
                        match count_view_by_data(
                            store,
                            &loaded.pipeline_id,
                            &resolution,
                            pointer,
                            format,
                            READ_TIMEOUT,
                            &mut decode_committed_rows,
                        ) {
                            Ok(counts) => counts.unwrap_or_default(),
                            Err(RepairDataCountError::Commit(error)) => {
                                return refuse(
                                    console,
                                    json,
                                    runnel_core::commit::safe_commit_error(&error),
                                    "",
                                );
                            }
                            Err(RepairDataCountError::Decode(error)) => {
                                return refuse(console, json, error.code(), &error.to_string());
                            }
                        }
                    }
                    _ => ViewCounts::default(),
                };
                ("data", counts, None)
            }
            CountArg::Source => {
                if table_counts && resolution.dedup != RepairDedup::None {
                    return refuse(
                        console,
                        json,
                        "RNL-REPAIR-COUNT-UNSUPPORTED",
                        "--count source with skip_existing or when_changed would compare the source's keys with the committed view of an object destination; a table destination compares them in the table, inside the repair's transaction. Use --count metadata, or plan with --dedup none",
                    );
                }
                // First collect existing view metadata counts, then read the range from the source
                // without taking a lease or writing anything.
                let counts = match (store.as_mut(), pointer.as_ref()) {
                    _ if table_view.is_some() => table_view.clone().unwrap_or_default(),
                    (Some(store), Some(pointer)) => {
                        match count_view_by_day(
                            store,
                            &loaded.pipeline_id,
                            &resolution.stream,
                            pointer,
                            READ_TIMEOUT,
                        ) {
                            Ok(counts) => counts.unwrap_or_default(),
                            Err(error) => {
                                return refuse(
                                    console,
                                    json,
                                    runnel_core::commit::safe_commit_error(&error),
                                    "",
                                );
                            }
                        }
                    }
                    _ => ViewCounts::default(),
                };
                loaded.plan.set_repair(resolution.clone());
                let store_port = store
                    .as_mut()
                    .map(|s| s as &mut dyn runnel_core::commit::CommitControlPort);
                let source_count = match loaded.plan.count_repair_from_source(
                    &loaded.pipeline_id,
                    store_port,
                    &mut decode_committed_rows,
                    &mut *http,
                    &mut secrets,
                    &mut clock,
                    &limits,
                    &SignalCancellation,
                ) {
                    Ok(source_count) => source_count,
                    Err(error) => {
                        return refuse(console, json, error.code(), &error.to_string());
                    }
                };
                ("source", counts, Some(source_count))
            }
        };
    let partitioned = defaults.partition_source_path.is_some() || table_counts;
    let has_daily_analysis = partitioned || matches!(args.count, CountArg::Data);
    let count = CountReport {
        basis: basis_label,
        partition_column: if table_counts {
            Some(defaults.cursor_field.clone())
        } else {
            defaults
                .partition_source_path
                .as_ref()
                .map(|path| path.join("."))
        },
        partition_is_cursor: table_counts
            || defaults
                .partition_source_path
                .as_ref()
                .is_some_and(|path| path.join(".") == defaults.cursor_field),
        table: table_counts,
        daily_unavailable,
        analysis: (has_daily_analysis && !daily_unavailable).then(|| {
            analyze_days(
                &counts,
                resolution.from,
                resolution.to,
                Some(resolution.start_date),
                args.low_ratio,
            )
        }),
        days: range_days(resolution.from, resolution.to),
        whole_view: counts.total(),
        partial: source_count.as_ref().is_some_and(|s| s.partial),
        counted_through: source_count.as_ref().and_then(|s| s.counted_through),
        source_days: source_count.map(|s| s.days),
    };
    let windows = resolution
        .windows_from(resolution.from)
        .map_or(0, |windows| windows.len() as u64);
    let partitions = loaded
        .plan
        .repair_partitions(resolution.stream_index)
        .map(|partitions| PartitionsReport {
            known: partitions.known,
            parents: partitions
                .parents
                .iter()
                .map(|parent| stream_label(parent))
                .collect(),
            cursor_per_partition: partitions.cursor_per_partition,
            async_job: partitions.async_job,
        });
    let repairs: Vec<&RepairEntry> = pointer
        .as_ref()
        .and_then(|pointer| pointer.repairs.as_ref())
        .map(|repairs| {
            repairs
                .entries
                .values()
                .filter(|entry| {
                    entry.stream == resolution.stream
                        && entry.overlaps(resolution.from, resolution.to)
                })
                .collect()
        })
        .unwrap_or_default();
    let run_arguments = RunArguments {
        pipeline: given
            .as_deref()
            .map(|path| path.to_string_lossy().into_owned())
            .unwrap_or_default(),
        stream: args.stream.clone(),
        from: resolution.from,
        to: resolution.to,
        dedup: resolution.dedup,
        step: resolution.step.clone(),
        allow_before_start_date: args.allow_before_start_date,
        client_side_range: resolution.whole_range,
    };
    let plan = PlanReport {
        pipeline_id: loaded.pipeline_id.clone(),
        stream: stream_label(&resolution.stream),
        from: resolution.from,
        to: resolution.to,
        from_argument: basis.from_argument,
        to_argument: basis.to_argument,
        start_date: resolution.start_date,
        live_cursor: resolution.live_cursor_text.clone(),
        cursor_field: defaults.cursor_field.clone(),
        step: resolution.step.clone(),
        step_basis: basis.step,
        windows,
        whole_range: resolution.whole_range,
        partitions,
        dedup: resolution.dedup.as_str(),
        dedup_basis: basis.dedup,
        primary_key: (!defaults.primary_key.is_empty()).then(|| {
            defaults
                .primary_key
                .iter()
                .map(|path| path.join("."))
                .collect()
        }),
        count,
        overlapping: repairs.iter().map(|entry| (*entry).clone()).collect(),
        disposition: match &resolution.disposition {
            RepairDisposition::New => PlanDisposition::New,
            RepairDisposition::Continue { id, done_through } => PlanDisposition::Continue {
                id: id.clone(),
                done_through: *done_through,
            },
            RepairDisposition::Complete { id } => PlanDisposition::Complete { id: id.clone() },
        },
        arguments: &run_arguments,
    };
    if json {
        console.out(&plan.value().to_string());
    } else {
        for line in plan.lines() {
            console.out(&line);
        }
    }
    EXIT_SUCCESS
}

fn decode_committed_rows(
    object: &runnel_core::execution::CommittedObject<'_>,
    on_rows: &mut dyn FnMut(
        &[serde_json::Value],
    ) -> Result<(), runnel_core::execution::ExecutionError>,
) -> Result<(), runnel_core::execution::ExecutionError> {
    #[cfg(any(
        feature = "gcs",
        feature = "localfs",
        feature = "s3",
        feature = "azure"
    ))]
    {
        runnel_runtime::object::visit_committed_rows(object, on_rows)
    }
    #[cfg(not(any(
        feature = "gcs",
        feature = "localfs",
        feature = "s3",
        feature = "azure"
    )))]
    {
        let _ = (object, on_rows);
        Err(runnel_core::execution::ExecutionError::Unsupported)
    }
}

/// The range, deduplication and step of the plan: the argument when given, else the default.
fn resolve_arguments(
    args: &PlanArgs,
    defaults: &RepairDefaults,
) -> Result<(String, String, RepairDedup, String, Basis), RepairRefusal> {
    let from = match &args.from {
        Some(from) => from.clone(),
        None => rfc(defaults.start_date.ok_or_else(|| {
            RepairRefusal::new(
                RepairRefusalCode::WindowInvalid,
                "the stream's start date does not resolve with this configuration; give --from",
            )
        })?),
    };
    let to = match &args.to {
        Some(to) => to.clone(),
        None => rfc(defaults
            .live_cursor
            .as_ref()
            .map(|(at, _)| *at)
            .ok_or_else(|| {
                RepairRefusal::new(
                    RepairRefusalCode::NoLiveCursor,
                    "the stream has no committed cursor; run the pipeline first, a repair only fills behind the live cursor",
                )
            })?),
    };
    let (dedup, dedup_basis) = match args.dedup {
        Some(dedup) => (dedup.dedup(), "argument"),
        None if defaults.primary_key.is_empty() => (RepairDedup::None, "no_primary_key"),
        None if defaults.write_mode == WriteMode::AppendDeduped => {
            (RepairDedup::None, "write_mode_append_deduped")
        }
        None => (RepairDedup::SkipExisting, "primary_key"),
    };
    let (step, step_basis) = match (&args.step, &defaults.manifest_step) {
        (Some(step), _) => (step.clone(), "argument"),
        (None, Some(step)) => (step.clone(), "manifest"),
        (None, None) => (DEFAULT_REPAIR_STEP.to_owned(), "default"),
    };
    Ok((
        from,
        to,
        dedup,
        step,
        Basis {
            from_argument: args.from.is_some(),
            to_argument: args.to.is_some(),
            step: step_basis,
            dedup: dedup_basis,
        },
    ))
}

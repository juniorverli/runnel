//! `runnel-ops flat-parts`: finish the flat parts publication of a pipeline whose destination has
//! `layout: flat_parts`, as its next run would, without running it. With `--prune`, it also deletes
//! published names outside each stream's current list, which only a publisher that crashed or lost
//! to another one between two lists can leave. With `--compact`, it merges each closed day of each
//! stream into one Parquet file (see `runnel_gcs::flat_parts::compaction`).
use runnel_runtime::exit::{EXIT_FAILURE, EXIT_NOT_STARTED, EXIT_SUCCESS, Exit};
use std::{path::PathBuf, process::ExitCode};

use runnel_core::diagnostic_registry::with_hint;

#[derive(clap::Args)]
pub(crate) struct FlatPartsArgs {
    /// The Pipeline document, as `run` takes it.
    #[arg(long)]
    pipeline: Option<PathBuf>,
    /// Also delete published names outside each stream's current list.
    #[arg(long)]
    prune: bool,
    /// Also compact each closed day of each stream into one Parquet file.
    #[arg(long)]
    compact: bool,
    /// With --compact: days strictly before this one (YYYY-MM-DD) are closed. Default: today, UTC.
    #[arg(long)]
    closed_before: Option<String>,
    /// With --compact: the most bytes one day's files may hold together (1 MiB to 4 GiB).
    #[arg(long, default_value_t = DEFAULT_MAX_DAY_BYTES)]
    max_day_bytes: u64,
    #[arg(long)]
    json: bool,
}

/// One day's files are read into memory to be merged, so a day is bounded.
const DEFAULT_MAX_DAY_BYTES: u64 = 512 * 1024 * 1024;
#[cfg(feature = "gcs")]
const MAX_DAY_BYTES_RANGE: std::ops::RangeInclusive<u64> = (1 << 20)..=(4 << 30);

fn fail(json: bool, code: &str) -> Exit {
    if json {
        println!("{}", with_hint(serde_json::json!({ "code": code })));
    } else {
        super::eprint_failure(format!("Flat parts publication failed: {code}"), code, &[]);
    }
    Exit::code(EXIT_NOT_STARTED)
}

/// A refusal of the input documents, with the loader's diagnostics: their codes, documents, paths
/// and messages, never a value from the documents.
#[cfg(feature = "gcs")]
fn fail_with_diagnostics(json: bool, code: &str, diagnostics: &[runnel_core::Diagnostic]) -> Exit {
    if json {
        let listed = diagnostics
            .iter()
            .map(|diagnostic| {
                with_hint(serde_json::json!({
                    "code": diagnostic.code,
                    "document": diagnostic.document,
                    "path": diagnostic.path,
                    "message": diagnostic.message,
                }))
            })
            .collect::<Vec<_>>();
        println!(
            "{}",
            with_hint(serde_json::json!({ "code": code, "diagnostics": listed }))
        );
    } else {
        super::eprint_failure(
            format!("Flat parts publication failed: {code}"),
            code,
            diagnostics,
        );
    }
    Exit::code(EXIT_NOT_STARTED)
}

/// The merge of one day's files over `runnel-formats`: their rows in name order, and the rows the
/// written file declares.
#[cfg(feature = "gcs")]
struct ParquetDays;

#[cfg(feature = "gcs")]
impl runnel_gcs::flat_parts::compaction::DayMerge for ParquetDays {
    fn merge(&mut self, inputs: &[Vec<u8>]) -> Result<(Vec<u8>, u64), &'static str> {
        runnel_formats::concatenate_parquet(inputs).map_err(concat_code)
    }

    fn rows(&mut self, file: &[u8]) -> Result<u64, &'static str> {
        runnel_formats::parquet_rows(file).map_err(concat_code)
    }
}

#[cfg(feature = "gcs")]
fn concat_code(error: runnel_formats::ConcatError) -> &'static str {
    match error {
        runnel_formats::ConcatError::SchemaMismatch => "schema_mismatch",
        runnel_formats::ConcatError::Unreadable => "unreadable_parquet",
        runnel_formats::ConcatError::Empty | runnel_formats::ConcatError::Write => "merge_failed",
    }
}

pub(crate) fn flat_parts(args: FlatPartsArgs) -> ExitCode {
    backend(args).unwrap_or_else(|exit| exit.0)
}

#[cfg(not(feature = "gcs"))]
fn backend(args: FlatPartsArgs) -> Result<ExitCode, Exit> {
    Err(fail(args.json, "RNL-COMMAND-NOT-COMPILED"))
}

#[cfg(feature = "gcs")]
fn backend(args: FlatPartsArgs) -> Result<ExitCode, Exit> {
    use runnel_gcs::flat_parts::compaction::{
        CompactionError, CompactionLimits, compact_closed_days,
    };
    use runnel_gcs::flat_parts::{
        EmptyPart, FlatPartsOutcome, FlatPartsTarget, FlatStream, declares_empty_part,
        declares_flat_parts, prune_flat_parts_counted, publish_flat_parts,
    };
    use std::time::Duration;
    const TIMEOUT: Duration = Duration::from_secs(120);

    let closed_before = match &args.closed_before {
        Some(day) => chrono::NaiveDate::parse_from_str(day, "%Y-%m-%d")
            .map_err(|_| fail(args.json, "closed_before_invalid"))?,
        None => chrono::Utc::now().date_naive(),
    }
    .format("%Y-%m-%d")
    .to_string();
    if !MAX_DAY_BYTES_RANGE.contains(&args.max_day_bytes) {
        return Err(fail(args.json, "max_day_bytes_invalid"));
    }
    let loaded = super::load_pipeline(args.pipeline.as_deref()).map_err(|failure| {
        fail_with_diagnostics(
            args.json,
            runnel_runtime::load::operator_configuration_code(&failure),
            &failure.0,
        )
    })?;
    if loaded.destination_type != runnel_gcs::GCS_DESTINATION_TYPE {
        return Err(super::refuse_destination_type(
            args.json,
            &loaded.destination_type,
        ));
    }
    let destination = loaded
        .plan
        .destination()
        .ok_or_else(|| fail(args.json, "RNL-CONFIGURATION-INVALID"))?;
    let destination_doc =
        runnel_core::destinations::destination_document(&loaded.destination_bytes);
    let declared = destination_doc.as_ref().is_some_and(declares_flat_parts);
    if !declared {
        return Err(fail(args.json, "layout_not_flat_parts"));
    }
    let refused_format = match destination.format {
        runnel_core::execution::DestinationFormat::Csv => Some(
            "A csv destination cannot be compacted: flat-parts --compact merges Parquet files only.",
        ),
        runnel_core::execution::DestinationFormat::Orc => Some(
            "An orc destination cannot be compacted: flat-parts --compact merges Parquet files only.",
        ),
        runnel_core::execution::DestinationFormat::Jsonl => Some(
            "A jsonl destination cannot be compacted: flat-parts --compact merges Parquet files only.",
        ),
        runnel_core::execution::DestinationFormat::Avro
        | runnel_core::execution::DestinationFormat::Parquet => None,
    };
    if let (true, Some(message)) = (args.compact, refused_format) {
        let diagnostic = runnel_core::Diagnostic {
            code: "RNL-DESTINATION-FORMAT-FEATURE-UNSUPPORTED",
            document: "destination",
            path: "/format".to_owned(),
            message,
            http_error: None,
        };
        return Err(fail_with_diagnostics(
            args.json,
            "RNL-CONFIGURATION-INVALID",
            &[diagnostic],
        ));
    }
    let empty_part_enabled = destination_doc.as_ref().is_some_and(declares_empty_part);
    let streams = loaded
        .selected_raw_streams()
        .into_iter()
        .map(|(source_index, key, dir)| {
            let empty_part = if empty_part_enabled {
                let bytes = runnel_formats::encode_empty_parquet(
                    destination.schema_of(source_index),
                    destination.compression,
                    &loaded.pipeline_id,
                    source_index,
                )
                .map_err(|_| fail(args.json, "RNL-CONFIGURATION-INVALID"))?;
                Some(EmptyPart {
                    partitioned: destination.date_partitioning_of(source_index).is_some(),
                    bytes,
                })
            } else {
                None
            };
            Ok(FlatStream {
                key,
                dir,
                empty_part,
            })
        })
        .collect::<Result<Vec<_>, Exit>>()?;
    let raw_path = loaded.raw_path();
    let target = FlatPartsTarget {
        pipeline_id: &loaded.pipeline_id,
        prefix: &destination.prefix,
        raw_path: &raw_path,
        streams: &streams,
    };
    // The control records lie under the destination prefix's hidden root, in the same bucket.
    let mut control = runnel_gcs::GcsObjectStore::new(
        destination.bucket.clone(),
        runnel_gcs_client::GoogleStorageClient::default(),
    )
    .in_prefix(&destination.prefix);
    {
        let location = control.control_location();
        runnel_gcs::require_pipeline(&mut control, &location, &loaded.pipeline_id, TIMEOUT)
            .map_err(|missing| {
                eprintln!("{missing}");
                fail(args.json, runnel_gcs::PIPELINE_NOT_FOUND)
            })?;
    }
    let mut data = runnel_gcs::GcsObjectStore::new(
        destination.bucket.clone(),
        runnel_gcs_client::GoogleStorageClient::default(),
    );
    let publications =
        publish_flat_parts(&mut control, &mut data, target, TIMEOUT).map_err(|error| {
            fail(
                args.json,
                runnel_runtime::exit::operator_commit_error(&error),
            )
        })?;
    let mut failed = false;
    let mut report = Vec::with_capacity(publications.len());
    for (publication, stream) in publications.iter().zip(&streams) {
        let pruned = if args.prune && publication.outcome.is_ok() {
            Some(
                prune_flat_parts_counted(&mut control, &mut data, target, stream, TIMEOUT)
                    .map_err(|failure| runnel_runtime::exit::operator_commit_error(&failure.error))
                    .and_then(|pruned| {
                        if pruned.publication_pending {
                            Err("publication_pending")
                        } else {
                            Ok(pruned.deleted)
                        }
                    }),
            )
        } else {
            None
        };
        let compacted = if args.compact && publication.outcome.is_ok() {
            Some(
                compact_closed_days(
                    &mut control,
                    &mut data,
                    target,
                    stream,
                    CompactionLimits {
                        closed_before: &closed_before,
                        max_day_bytes: args.max_day_bytes,
                        timeout: TIMEOUT,
                    },
                    &mut ParquetDays,
                )
                .map_err(|error| match error {
                    CompactionError::PublicationPending => "publication_pending",
                    CompactionError::TooLarge => "day_too_large",
                    CompactionError::Busy => "compaction_busy",
                    CompactionError::PublicationChanged => "publication_changed",
                    CompactionError::Merge(code) | CompactionError::Verification(code) => code,
                    CompactionError::Store(error) => {
                        runnel_runtime::exit::operator_commit_error(&error)
                    }
                }),
            )
        } else {
            None
        };
        failed |= publication.outcome.is_err()
            || pruned.as_ref().is_some_and(Result::is_err)
            || compacted.as_ref().is_some_and(Result::is_err);
        let compacted = match compacted {
            Some(Ok(days)) => serde_json::Value::Array(
                days.iter()
                    .map(|day| {
                        serde_json::json!({
                            "day": day.day, "name": day.name, "merged": day.merged,
                            "rows": day.rows, "deleted": day.deleted,
                        })
                    })
                    .collect(),
            ),
            Some(Err(code)) => serde_json::json!({ "code": code }),
            None => serde_json::Value::Null,
        };
        let outcome = match &publication.outcome {
            Ok(FlatPartsOutcome::Published {
                copied,
                reused,
                retired,
            }) => {
                serde_json::json!({"status":"published","copied":copied,"reused":reused,"retired":retired})
            }
            Ok(FlatPartsOutcome::AlreadyPublished) => {
                serde_json::json!({"status":"already_published"})
            }
            Ok(FlatPartsOutcome::Stale) => serde_json::json!({"status":"stale"}),
            Err(code) => serde_json::json!({"status":"pending","code":code}),
        };
        let pruned = match pruned {
            Some(Ok(count)) => serde_json::json!(count),
            Some(Err(code)) => with_hint(serde_json::json!({"code": code})),
            None => serde_json::Value::Null,
        };
        if !args.json {
            println!(
                "{} {outcome} pruned={pruned} compacted={compacted}",
                publication.stream
            );
        }
        report.push(serde_json::json!({
            "stream": publication.stream,
            "outcome": with_hint(outcome),
            "pruned": with_hint(pruned),
            "compacted": with_hint(compacted),
        }));
    }
    if args.json {
        println!("{}", serde_json::json!({ "streams": report }));
    }
    Ok(if failed {
        ExitCode::from(EXIT_FAILURE)
    } else {
        ExitCode::from(EXIT_SUCCESS)
    })
}

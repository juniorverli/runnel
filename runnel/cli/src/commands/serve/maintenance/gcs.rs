//! The maintenance pass over a GCS destination: the staging collector, the run index collector,
//! for `layout: flat_parts` the published files outside the current list, and, when a selected
//! stream declares a `files` block, the landed files no committed row references (never younger
//! than seven days).
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Instant;

use runnel_core::maintenance::MaintenanceConfig;
use runnel_gcs::files_gc::FilesTarget;
use runnel_gcs::flat_parts::{FlatPartsTarget, FlatStream, declares_flat_parts};
use runnel_gcs::maintenance::{
    CollectorResult, MaintenanceFiles, MaintenanceOptions, MaintenanceTarget, run_maintenance,
};
use runnel_gcs_client::GoogleStorageClient;

use super::{MaintenancePass, PassSummary};
use crate::commands::telemetry::CollectorSummary;

/// The most objects one listing of a pass may hold; a pipeline with more fails that collector
/// before any deletion, and the operator runs `runnel-ops gc --max-objects` instead.
const MAX_LISTED_OBJECTS: usize = 200_000;

/// What the pass works on, read once from the loaded configuration.
pub(in crate::commands::serve) struct GcsMaintenance {
    bucket: String,
    prefix: String,
    pipeline_id: String,
    raw_path: String,
    /// The published streams, when the destination declares `layout: flat_parts`.
    flat_streams: Option<Vec<FlatStream>>,
    /// The streams that land files, and every selected stream key; `None` without a `files` block.
    file_streams: Option<(Vec<FlatStream>, Vec<String>)>,
}

/// The object names the file columns of one committed part reference; an unreadable part is an error.
fn file_paths(name: &str, bytes: &[u8]) -> Result<Vec<String>, ()> {
    runnel_formats::file_reference_values(name, bytes).map_err(|_| ())
}

impl GcsMaintenance {
    /// The pass for the loaded pipeline, or `None` when its destination is not GCS.
    pub(in crate::commands::serve) fn for_loaded(
        loaded: &runnel_core::ValidatedConfiguration,
    ) -> Option<Self> {
        let destination = loaded
            .plan
            .destination()
            .filter(|_| loaded.destination_type == runnel_gcs::GCS_DESTINATION_TYPE)?;
        let file_streams = loaded.file_raw_names();
        let flat = runnel_core::destinations::destination_document(&loaded.destination_bytes)
            .is_some_and(|document| declares_flat_parts(&document));
        let flat_streams = if flat {
            Some(
                runnel_runtime::flat_parts::selected_streams(loaded)
                    .map_err(|_| ())
                    .ok()?,
            )
        } else {
            None
        };
        Some(Self {
            bucket: destination.bucket.clone(),
            prefix: destination.prefix.clone(),
            pipeline_id: loaded.pipeline_id.clone(),
            raw_path: loaded.raw_path(),
            flat_streams,
            file_streams: (!file_streams.is_empty()).then(|| {
                (
                    file_streams
                        .into_iter()
                        .map(|(key, dir)| FlatStream {
                            key,
                            dir,
                            empty_part: None,
                        })
                        .collect(),
                    loaded.raw_names().into_keys().collect(),
                )
            }),
        })
    }
}

/// One collector of the report in the closed names the event and the instruments carry.
fn collector_summary(result: &CollectorResult) -> CollectorSummary {
    CollectorSummary {
        collector: result.collector.as_str(),
        outcome: result.outcome.as_str(),
        reason: result.reason.map(|reason| reason.as_str()),
        listed: result.listed,
        deleted: result.deleted,
        began_after: result.timing.started,
        elapsed: result.timing.elapsed,
    }
}

/// The shutdown flag of the service as the collectors' cancellation signal.
struct Stopping<'a>(&'a AtomicBool);

impl runnel_core::execution::CancellationPort for Stopping<'_> {
    fn is_cancelled(&self) -> bool {
        self.0.load(Ordering::SeqCst)
    }
}

impl MaintenancePass for GcsMaintenance {
    fn run(&self, config: &MaintenanceConfig, stopping: &AtomicBool) -> PassSummary {
        let started = Instant::now();
        // Clients are built per pass: construction is lazy and a pass is an hour apart.
        let mut control =
            runnel_gcs::GcsObjectStore::new(self.bucket.clone(), GoogleStorageClient::default())
                .in_prefix(&self.prefix);
        let mut data =
            runnel_gcs::GcsObjectStore::new(self.bucket.clone(), GoogleStorageClient::default());
        let target = MaintenanceTarget {
            pipeline_id: &self.pipeline_id,
            prefix: &self.prefix,
            flat_parts: self.flat_streams.as_deref().map(|streams| FlatPartsTarget {
                pipeline_id: &self.pipeline_id,
                prefix: &self.prefix,
                raw_path: &self.raw_path,
                streams,
            }),
            files: self
                .file_streams
                .as_ref()
                .map(|(file_streams, selected_keys)| MaintenanceFiles {
                    target: FilesTarget {
                        pipeline_id: &self.pipeline_id,
                        prefix: &self.prefix,
                        raw_path: &self.raw_path,
                        file_streams,
                        selected_keys,
                    },
                    read_paths: &file_paths,
                }),
        };
        let signal = Stopping(stopping);
        let report = run_maintenance(
            &mut control,
            &mut data,
            target,
            &MaintenanceOptions {
                min_age: config.min_age,
                budget: config.time_budget,
                max_listed_objects: MAX_LISTED_OBJECTS,
                cancellation: Some(&signal),
            },
            chrono::Utc::now(),
        );
        PassSummary {
            listed: report.listed(),
            deleted: report.deleted(),
            deleted_bytes: report.deleted_bytes(),
            errors: report.errors(),
            stopped: report.stopped,
            duration: started.elapsed(),
            collectors: report.results.iter().map(collector_summary).collect(),
        }
    }
}

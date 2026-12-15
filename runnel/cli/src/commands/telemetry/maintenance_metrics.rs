//! OpenTelemetry instruments of the maintenance tick of `runnel serve`. They carry the pipeline
//! and the outcome, plus the collector and a closed reason for the collector instruments: never an
//! object name, a path, a URL or an error text.
use super::{MaintenanceCollectors, MaintenanceSummary};
use opentelemetry::KeyValue;
use opentelemetry::metrics::{Counter, Gauge, Histogram, Meter};
use std::time::{SystemTime, UNIX_EPOCH};

pub(super) struct MaintenanceMetrics {
    passes: Counter<u64>,
    skipped: Counter<u64>,
    listed: Counter<u64>,
    deleted: Counter<u64>,
    deleted_bytes: Counter<u64>,
    errors: Counter<u64>,
    duration: Histogram<f64>,
    collector_failures: Counter<u64>,
    collector_not_attempted: Counter<u64>,
    last_success: Gauge<u64>,
    ended: Counter<u64>,
}

impl MaintenanceMetrics {
    pub(super) fn new(meter: &Meter) -> Self {
        Self {
            passes: meter
                .u64_counter("runnel.maintenance.passes")
                .with_unit("{pass}")
                .with_description("Maintenance ticks, by outcome ({pass})")
                .build(),
            skipped: meter
                .u64_counter("runnel.maintenance.skipped")
                .with_unit("{tick}")
                .with_description(
                    "Maintenance ticks skipped because a run held a slot ({tick})",
                )
                .build(),
            listed: meter
                .u64_counter("runnel.maintenance.objects.listed")
                .with_unit("{object}")
                .with_description("Objects the maintenance collectors listed ({object})")
                .build(),
            deleted: meter
                .u64_counter("runnel.maintenance.objects.deleted")
                .with_unit("{object}")
                .with_description("Objects the maintenance collectors deleted ({object})")
                .build(),
            deleted_bytes: meter
                .u64_counter("runnel.maintenance.deleted.bytes")
                .with_unit("By")
                .with_description("Stored size of the objects the maintenance collectors deleted")
                .build(),
            errors: meter
                .u64_counter("runnel.maintenance.errors")
                .with_unit("{error}")
                .with_description(
                    "Maintenance deletions that failed and collectors that failed as a whole ({error})",
                )
                .build(),
            duration: meter
                .f64_histogram("runnel.maintenance.duration")
                .with_unit("s")
                .with_description("Wall time of one maintenance pass (s)")
                .build(),
            collector_failures: meter
                .u64_counter("runnel.maintenance.collector.failures")
                .with_unit("{failure}")
                .with_description(
                    "Maintenance collectors that failed, by collector and reason ({failure})",
                )
                .build(),
            collector_not_attempted: meter
                .u64_counter("runnel.maintenance.collector.not_attempted")
                .with_unit("{collector}")
                .with_description(
                    "Maintenance collectors that did not start because the budget or a shutdown ended the pass ({collector})",
                )
                .build(),
            last_success: meter
                .u64_gauge("runnel.maintenance.last_success")
                .with_unit("s")
                .with_description(
                    "Unix time of the last maintenance pass that ran to its end with no failure (s)",
                )
                .build(),
            ended: meter
                .u64_counter("runnel.maintenance.ended")
                .with_unit("{thread}")
                .with_description(
                    "Maintenance tick threads that ended, by reason: shutdown or panic ({thread})",
                )
                .build(),
        }
    }

    pub(super) fn record(&self, summary: &MaintenanceSummary<'_>) {
        let pipeline = KeyValue::new("pipeline_id", summary.pipeline_id.to_owned());
        let by_pipeline = [pipeline.clone()];
        let by_outcome = [KeyValue::new("outcome", summary.outcome), pipeline];
        self.passes.add(1, &by_outcome);
        if summary.outcome == "skipped" {
            self.skipped.add(1, &by_pipeline);
            return;
        }
        self.listed.add(summary.listed, &by_pipeline);
        self.deleted.add(summary.deleted, &by_pipeline);
        self.deleted_bytes.add(summary.deleted_bytes, &by_pipeline);
        self.errors.add(summary.errors, &by_pipeline);
        self.duration
            .record(summary.duration.as_secs_f64(), &by_outcome);
    }

    pub(super) fn record_collectors(&self, summary: &MaintenanceCollectors<'_>) {
        let pipeline = KeyValue::new("pipeline_id", summary.pipeline_id.to_owned());
        for collector in summary.collectors {
            let labels = [
                pipeline.clone(),
                KeyValue::new("collector", collector.collector),
            ];
            match collector.outcome {
                "failed" => {
                    let reason = KeyValue::new("reason", collector.reason.unwrap_or("other"));
                    self.collector_failures
                        .add(1, &[labels[0].clone(), labels[1].clone(), reason]);
                }
                "not_attempted" => self.collector_not_attempted.add(1, &labels),
                _ => {}
            }
        }
        if summary.succeeded {
            let now = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_or(0, |elapsed| elapsed.as_secs());
            self.last_success.record(now, &[pipeline]);
        }
    }

    pub(super) fn record_ended(&self, pipeline_id: &str, reason: &'static str) {
        self.ended.add(
            1,
            &[
                KeyValue::new("pipeline_id", pipeline_id.to_owned()),
                KeyValue::new("reason", reason),
            ],
        );
    }
}

//! OpenTelemetry instruments of the maintenance tick of `runnel serve`. They carry the connection
//! and the outcome only: never an object name, a path or a URL.
use super::MaintenanceSummary;
use opentelemetry::KeyValue;
use opentelemetry::metrics::{Counter, Histogram, Meter};

pub(super) struct MaintenanceMetrics {
    passes: Counter<u64>,
    listed: Counter<u64>,
    deleted: Counter<u64>,
    deleted_bytes: Counter<u64>,
    errors: Counter<u64>,
    duration: Histogram<f64>,
}

impl MaintenanceMetrics {
    pub(super) fn new(meter: &Meter) -> Self {
        Self {
            passes: meter
                .u64_counter("runnel.maintenance.passes")
                .with_unit("{pass}")
                .with_description("Maintenance ticks, by outcome ({pass})")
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
        }
    }

    pub(super) fn record(&self, summary: &MaintenanceSummary<'_>) {
        let connection = KeyValue::new("connection_id", summary.connection_id.to_owned());
        let by_connection = [connection.clone()];
        let by_outcome = [KeyValue::new("outcome", summary.outcome), connection];
        self.passes.add(1, &by_outcome);
        if summary.outcome == "skipped" {
            return;
        }
        self.listed.add(summary.listed, &by_connection);
        self.deleted.add(summary.deleted, &by_connection);
        self.deleted_bytes
            .add(summary.deleted_bytes, &by_connection);
        self.errors.add(summary.errors, &by_connection);
        self.duration
            .record(summary.duration.as_secs_f64(), &by_outcome);
    }
}

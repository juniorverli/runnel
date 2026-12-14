//! OpenTelemetry instruments of a `runnel serve` that hosts several pipelines. They carry the
//! pipeline, its class and a closed outcome only.
use opentelemetry::KeyValue;
use opentelemetry::metrics::{Counter, Meter};

/// The events of a tick, a request or a chained follow-up that count as starts; the others are run
/// outcomes.
const START_EVENTS: [&str; 5] = [
    "started",
    "skipped_running",
    "skipped_busy",
    "skipped_backoff",
    "coalesced",
];

pub(super) struct ServeMetrics {
    starts: Counter<u64>,
    runs: Counter<u64>,
}

impl ServeMetrics {
    pub(super) fn new(meter: &Meter) -> Self {
        Self {
            starts: meter
                .u64_counter("runnel.serve.starts")
                .with_unit("{start}")
                .with_description(
                    "Ticks, requests and follow-ups of hosted pipelines, started, skipped or coalesced ({start})",
                )
                .build(),
            runs: meter
                .u64_counter("runnel.serve.runs")
                .with_unit("{run}")
                .with_description("Runs of hosted pipelines that ended, by outcome ({run})")
                .build(),
        }
    }

    pub(super) fn record(&self, pipeline_id: &str, class: &str, event: &'static str) {
        let pipeline = KeyValue::new("pipeline_id", pipeline_id.to_owned());
        let outcome = KeyValue::new("outcome", event);
        if START_EVENTS.contains(&event) {
            let class = KeyValue::new("class", class.to_owned());
            self.starts.add(1, &[pipeline, class, outcome]);
        } else {
            self.runs.add(1, &[pipeline, outcome]);
        }
    }
}

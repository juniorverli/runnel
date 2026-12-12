//! OpenTelemetry instruments of a `runnel serve` that hosts several connections. They carry the
//! connection, its class and a closed outcome only.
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
                    "Ticks, requests and follow-ups of hosted connections, started, skipped or coalesced ({start})",
                )
                .build(),
            runs: meter
                .u64_counter("runnel.serve.runs")
                .with_unit("{run}")
                .with_description("Runs of hosted connections that ended, by outcome ({run})")
                .build(),
        }
    }

    pub(super) fn record(&self, connection_id: &str, class: &str, event: &'static str) {
        let connection = KeyValue::new("connection_id", connection_id.to_owned());
        let outcome = KeyValue::new("outcome", event);
        if START_EVENTS.contains(&event) {
            let class = KeyValue::new("class", class.to_owned());
            self.starts.add(1, &[connection, class, outcome]);
        } else {
            self.runs.add(1, &[connection, outcome]);
        }
    }
}

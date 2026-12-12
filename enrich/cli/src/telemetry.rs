#[cfg(feature = "otel-otlp")]
use runnel_runtime::telemetry::{KeyValue, Meter, meter};

#[cfg(all(test, feature = "otel-otlp"))]
#[path = "../tests/unit/telemetry.rs"]
mod tests;

pub(crate) fn usage(mode: &'static str, calls: u64, input: u64, output: u64, cost: f64) {
    #[cfg(feature = "otel-otlp")]
    if let Some(meter) = meter() {
        record(&meter, mode, calls, input, output, cost);
    }
    #[cfg(not(feature = "otel-otlp"))]
    let _ = (mode, calls, input, output, cost);
}

#[cfg(feature = "otel-otlp")]
fn record(meter: &Meter, mode: &'static str, calls: u64, input: u64, output: u64, cost: f64) {
    meter
        .u64_counter("enrich.model.calls")
        .with_unit("{call}")
        .build()
        .add(calls, &[KeyValue::new("mode", mode)]);
    let tokens = meter
        .u64_counter("enrich.model.tokens")
        .with_unit("{token}")
        .build();
    for (direction, count) in [("input", input), ("output", output)] {
        tokens.add(
            count,
            &[
                KeyValue::new("mode", mode),
                KeyValue::new("direction", direction),
            ],
        );
    }
    if cost.is_finite() && cost >= 0.0 {
        meter
            .f64_counter("enrich.model.cost")
            .with_unit("{USD}")
            .build()
            .add(cost, &[KeyValue::new("mode", mode)]);
    }
}

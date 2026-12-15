#[cfg(feature = "otel-otlp")]
use runnel_runtime::telemetry::{KeyValue, Meter, meter};

use runnel_enrich::RetryReasons;

#[cfg(all(test, feature = "otel-otlp"))]
#[path = "../tests/unit/telemetry.rs"]
mod tests;

/// How a command that makes model calls ended: the `outcome` label of the instruments. A closed set.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(not(feature = "otel-otlp"), allow(dead_code))]
pub(crate) enum Outcome {
    /// The command did what it was asked to do.
    Completed,
    /// The run stopped at a token total and published nothing.
    LimitReached,
    /// The run waits for its batch jobs.
    WaitingForBatch,
    /// The run stopped with a failure.
    Failed,
}

#[cfg_attr(not(feature = "otel-otlp"), allow(dead_code))]
impl Outcome {
    pub(crate) const fn name(self) -> &'static str {
        match self {
            Self::Completed => "completed",
            Self::LimitReached => "limit_reached",
            Self::WaitingForBatch => "waiting_for_batch",
            Self::Failed => "failed",
        }
    }
}

/// What a command spent on the model, and how it ended.
#[cfg_attr(not(feature = "otel-otlp"), allow(dead_code))]
pub(crate) struct Usage<'a> {
    /// `plan` (an estimate) or `run` (what the provider reported).
    pub(crate) mode: &'static str,
    pub(crate) pipeline_id: &'a str,
    pub(crate) outcome: Outcome,
    pub(crate) calls: u64,
    pub(crate) input_tokens: u64,
    pub(crate) output_tokens: u64,
    pub(crate) cost: f64,
    /// The retries of the run, by reason.
    pub(crate) retries: RetryReasons,
    /// The name of the first stop of the run, when it stopped.
    pub(crate) stop_reason: Option<&'static str>,
}

pub(crate) fn usage(usage: &Usage<'_>) {
    #[cfg(feature = "otel-otlp")]
    if let Some(meter) = meter() {
        record(&meter, usage);
    }
    #[cfg(not(feature = "otel-otlp"))]
    let _ = usage;
}

#[cfg(feature = "otel-otlp")]
fn record(meter: &Meter, usage: &Usage<'_>) {
    let labels = |extra: &[KeyValue]| {
        let mut labels = vec![
            KeyValue::new("mode", usage.mode),
            KeyValue::new("pipeline_id", usage.pipeline_id.to_owned()),
            KeyValue::new("outcome", usage.outcome.name()),
        ];
        labels.extend_from_slice(extra);
        labels
    };
    meter
        .u64_counter("enrich.model.calls")
        .with_unit("{call}")
        .build()
        .add(usage.calls, &labels(&[]));
    let tokens = meter
        .u64_counter("enrich.model.tokens")
        .with_unit("{token}")
        .build();
    for (direction, count) in [
        ("input", usage.input_tokens),
        ("output", usage.output_tokens),
    ] {
        tokens.add(count, &labels(&[KeyValue::new("direction", direction)]));
    }
    if usage.cost.is_finite() && usage.cost >= 0.0 {
        meter
            .f64_counter("enrich.model.cost")
            .with_unit("{USD}")
            .build()
            .add(usage.cost, &labels(&[]));
    }
    let retries = meter
        .u64_counter("enrich.model.retries")
        .with_unit("{retry}")
        .build();
    for reason in runnel_enrich::RetryReason::ALL {
        let count = usage.retries.get(reason);
        if count > 0 {
            retries.add(
                count,
                &[
                    KeyValue::new("mode", usage.mode),
                    KeyValue::new("pipeline_id", usage.pipeline_id.to_owned()),
                    KeyValue::new("reason", reason.name()),
                ],
            );
        }
    }
    if let Some(stop_reason) = usage.stop_reason {
        meter
            .u64_counter("enrich.run.stops")
            .with_unit("{stop}")
            .build()
            .add(
                1,
                &[
                    KeyValue::new("mode", usage.mode),
                    KeyValue::new("pipeline_id", usage.pipeline_id.to_owned()),
                    KeyValue::new("stop_reason", stop_reason),
                ],
            );
    }
}

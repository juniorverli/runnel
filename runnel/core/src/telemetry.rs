//! Optional phase spans using the run tracer supplied by the composition root.
use opentelemetry::Context;
use opentelemetry::global::{BoxedSpan, BoxedTracer};
use opentelemetry::trace::{Span, TraceContextExt, Tracer};
use std::sync::Arc;

mod features;
pub use features::{
    FeatureMetrics, child_window_partial, cursor_beyond_ceiling, no_progress,
    partition_states_evicted, responses_ignored, secret_fetch, soft_stop, with_feature_metrics,
    with_feature_pipeline,
};
pub(crate) use features::{
    cdc_record, commit_conflict, definition_change, destination_retry, destination_swallowed,
    quality_check, repair_commit, repair_objects_deleted, repair_partition, repair_replace_failure,
    repair_replace_kept, repair_rows_removed, schema_coerced, schema_drift, schema_undeclared,
    schema_validation, streaming_commit, streaming_reconnect,
};

#[derive(Clone)]
struct PhaseTracer(Arc<BoxedTracer>);

/// Carry the run's tracer with its context, without installing a process-global provider.
pub fn with_phase_tracer(context: Context, tracer: BoxedTracer) -> Context {
    context.with_value(PhaseTracer(Arc::new(tracer)))
}

/// A child of the run, ended on every exit from its phase. It does not replace the current run
/// context, so published events always propagate the run's span rather than a phase span.
pub struct Phase(Option<BoxedSpan>);

pub(crate) struct RepairWindow(Option<Phase>);

impl RepairWindow {
    pub(crate) fn start() -> Self {
        Self(Some(Phase::start("runnel.repair.window")))
    }

    pub(crate) fn complete(&mut self) {
        if let Some(phase) = self.0.take() {
            phase.finish(false);
        }
    }
}

/// The span of one partition of a repair: ended as failed unless [`Self::complete`] was called.
pub(crate) struct RepairPartition(Option<Phase>);

impl RepairPartition {
    pub(crate) fn start() -> Self {
        Self(Some(Phase::start("runnel.repair.partition")))
    }

    pub(crate) fn complete(&mut self) {
        if let Some(phase) = self.0.take() {
            phase.finish(false);
        }
    }
}

impl Drop for RepairPartition {
    fn drop(&mut self) {
        if let Some(phase) = self.0.take() {
            phase.finish(true);
        }
    }
}

impl Drop for RepairWindow {
    fn drop(&mut self) {
        if let Some(phase) = self.0.take() {
            phase.finish(true);
        }
    }
}

impl Phase {
    /// Start a phase only when a composition root supplied a valid run and its tracer.
    pub fn start(name: &'static str) -> Self {
        Self::start_with_kind(name, opentelemetry::trace::SpanKind::Internal)
    }

    pub(crate) fn finish(mut self, failed: bool) {
        if failed && let Some(span) = &mut self.0 {
            span.set_status(opentelemetry::trace::Status::error(""));
        }
    }

    /// End the phase as failed, naming the closed `reason` that stopped it.
    pub(crate) fn fail(mut self, reason: &'static str) {
        if let Some(span) = &mut self.0 {
            span.set_attribute(opentelemetry::KeyValue::new("reason", reason));
            span.set_status(opentelemetry::trace::Status::error(""));
        }
    }

    fn start_with_kind(name: &'static str, kind: opentelemetry::trace::SpanKind) -> Self {
        let context = Context::current();
        Self(
            context
                .get::<PhaseTracer>()
                .filter(|_| context.span().span_context().is_valid())
                .map(|tracer| {
                    tracer
                        .0
                        .build_with_context(tracer.0.span_builder(name).with_kind(kind), &context)
                }),
        )
    }
}

impl Drop for Phase {
    fn drop(&mut self) {
        if let Some(span) = &mut self.0 {
            span.end();
        }
    }
}

/// Trace one transport attempt using only the configured stream label and HTTP metadata.
pub(crate) fn request<T>(
    stream: &str,
    method: &'static str,
    send: impl FnOnce() -> Result<T, crate::execution::ExecutionError>,
    status_code: impl FnOnce(&T) -> u16,
) -> Result<T, crate::execution::ExecutionError> {
    request_of(None, Some(stream), method, send, status_code)
}

/// Trace one transport attempt that is not a source request (a file download hop or a call to a
/// token endpoint). The span is the same `runnel.request`, with the closed `runnel.request.purpose`
/// attribute that source requests do not carry. `stream` is absent for a token call.
pub(crate) fn auxiliary_request<T>(
    purpose: crate::execution::RequestPurpose,
    stream: Option<&str>,
    method: &'static str,
    send: impl FnOnce() -> Result<T, crate::execution::ExecutionError>,
    status_code: impl FnOnce(&T) -> u16,
) -> Result<T, crate::execution::ExecutionError> {
    request_of(Some(purpose), stream, method, send, status_code)
}

fn request_of<T>(
    purpose: Option<crate::execution::RequestPurpose>,
    stream: Option<&str>,
    method: &'static str,
    send: impl FnOnce() -> Result<T, crate::execution::ExecutionError>,
    status_code: impl FnOnce(&T) -> u16,
) -> Result<T, crate::execution::ExecutionError> {
    let mut phase =
        Phase::start_with_kind("runnel.request", opentelemetry::trace::SpanKind::Client);
    let result = send();
    if let Some(span) = phase.0.as_mut().filter(|span| span.is_recording()) {
        if let Some(stream) = stream {
            span.set_attribute(opentelemetry::KeyValue::new(
                "runnel.stream",
                stream.to_owned(),
            ));
        }
        if let Some(purpose) = purpose {
            span.set_attribute(opentelemetry::KeyValue::new(
                "runnel.request.purpose",
                purpose.as_str(),
            ));
        }
        span.set_attribute(opentelemetry::KeyValue::new("http.request.method", method));
        let status = match &result {
            Ok(response) => Some(status_code(response)),
            Err(crate::execution::ExecutionError::HttpResponseBudget { status }) => Some(*status),
            Err(_) => None,
        };
        if let Some(status) = status {
            span.set_attribute(opentelemetry::KeyValue::new(
                "http.response.status_code",
                i64::from(status),
            ));
        }
        if matches!(result, Err(crate::execution::ExecutionError::Http))
            && let Some(cause) = crate::execution::peek_transport_cause()
        {
            span.set_attribute(opentelemetry::KeyValue::new(
                "runnel.request.cause",
                cause.as_str(),
            ));
        }
        if result.is_err() || status.is_some_and(|status| status >= 400) {
            span.set_status(opentelemetry::trace::Status::error(""));
        }
    }
    result
}

pub(crate) fn sink_write<T, E>(
    stream: &str,
    count: usize,
    write: impl FnOnce() -> Result<T, E>,
) -> Result<T, E> {
    let mut phase = Phase::start("runnel.sink.write");
    let result = write();
    if let Some(span) = phase.0.as_mut().filter(|span| span.is_recording()) {
        span.set_attribute(opentelemetry::KeyValue::new(
            "runnel.stream",
            stream.to_owned(),
        ));
        span.set_attribute(opentelemetry::KeyValue::new(
            "runnel.record_count",
            i64::try_from(count).unwrap_or(i64::MAX),
        ));
        if result.is_err() {
            span.set_status(opentelemetry::trace::Status::error(""));
        }
    }
    result
}

#[cfg(test)]
#[path = "../tests/unit/telemetry/tests.rs"]
mod tests;

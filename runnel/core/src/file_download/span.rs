//! The spans of a file landing and the trace context its workers run in. Both are empty types
//! when the `otel` feature is off, so the callers carry no feature gates of their own.

/// One span of a file's landing, a child of the run. It ends when it is dropped; it is a no-op
/// when `otel` is off or the run has no tracer.
pub(crate) struct FileSpan {
    #[cfg(feature = "otel")]
    phase: crate::telemetry::Phase,
}

impl FileSpan {
    pub(crate) fn start(name: &'static str) -> Self {
        #[cfg(not(feature = "otel"))]
        let _ = name;
        Self {
            #[cfg(feature = "otel")]
            phase: crate::telemetry::Phase::start(name),
        }
    }

    /// End the span as it is.
    pub(crate) fn end(self) {}

    /// End the span as failed, with the closed `reason` as its attribute.
    pub(crate) fn fail(self, reason: &'static str) {
        #[cfg(feature = "otel")]
        self.phase.fail(reason);
        #[cfg(not(feature = "otel"))]
        let _ = reason;
    }
}

/// The trace context of the thread that took it, to hand to the worker threads of a page.
#[derive(Clone)]
pub(crate) struct TraceContext {
    #[cfg(feature = "otel")]
    context: opentelemetry::Context,
}

/// Keeps a [`TraceContext`] current on the thread until it is dropped.
pub(crate) struct AttachedContext {
    #[cfg(feature = "otel")]
    _guard: opentelemetry::ContextGuard,
}

impl TraceContext {
    pub(crate) fn current() -> Self {
        Self {
            #[cfg(feature = "otel")]
            context: opentelemetry::Context::current(),
        }
    }

    /// Make the context current on the calling thread.
    pub(crate) fn attach(self) -> AttachedContext {
        AttachedContext {
            #[cfg(feature = "otel")]
            _guard: self.context.attach(),
        }
    }
}

//! Shared OTLP setup and command instrumentation.

#[cfg(feature = "otel-otlp")]
mod config;
#[cfg(feature = "otel-otlp")]
mod exporter;
#[cfg(feature = "otel-otlp")]
mod health;
#[cfg(feature = "otel-otlp")]
mod logs;

#[cfg(feature = "otel-otlp")]
pub use config::{
    exporter_failed_warning, metrics_temporality, resource_from_environment, trace_metric_providers,
};
#[cfg(feature = "otel-otlp")]
pub(crate) use logs::export_event;
#[cfg(feature = "otel-otlp")]
pub use logs::{LogExport, shutdown_logs};

#[cfg(not(feature = "otel-otlp"))]
pub struct LogExport;

#[cfg(not(feature = "otel-otlp"))]
impl LogExport {
    pub fn from_environment(_service: &'static str, _version: &'static str) -> Self {
        Self
    }
}

mod command;
mod table;
pub use command::{
    Operation, ProcessTelemetry, command, configure_child, failure_code, observed_command,
    record_start_failure, shutdown,
};
pub use table::{
    CommandTable, CommandTelemetry, invoked_path, observed, operation_name, paths_where,
    telemetry_of, verify_table,
};
#[cfg(feature = "otel-otlp")]
pub use {
    command::meter,
    opentelemetry::{KeyValue, metrics::Meter},
};

#[cfg(feature = "otel")]
mod trace_context;
#[cfg(feature = "otel")]
pub use trace_context::{child_parent, remote_context};

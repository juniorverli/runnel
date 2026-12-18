//! Native interpreter and effect ports. No transport or cloud dependencies.
//!
//! The interpreter is split by concern, and every public item is re-exported
//! here at its `runnel_core::execution::<name>` path:
//!
//! - `error`: the execution error and its result alias.
//! - `ports`: effect ports (HTTP, secrets, objects, clock, cancellation, lease
//!   supervision) and record sinks.
//! - `limits`: run budgets and the execution mode.
//! - `profile`: run defaults derived from the memory and CPUs of the instance.
//! - `plan`: the compiled plan and its stream model, selection, destination
//!   settings, and the offline request preflight.
//! - `compile`: the offline compiler from the component graph to a plan.
//! - `request`: request options and bodies, URL safety, and request building.
//! - `auth`: authenticators, OAuth, JWT, and session token acquisition and
//!   refresh, selective resolution, and secret version pins.
//! - `pagination`: paginator settings.
//! - `retry`: error handlers, response filters, backoff strategies, and the
//!   bounded wait before a retry.
//! - `budget`: the source's `api_budget` call-rate policies and matchers, and the
//!   `budget_group` windows runs of one process share.
//! - `decode`: response decoders.
//! - `cursor`: incremental cursors, partition routers, and cursor observation.
//! - `runner`: secret resolution and the per-stream record path.
//! - `lease`: fenced control-store access and lease supervision during a run.
//! - `execute_commit`: the built-in commit-protocol entry point.
//! - `execute_publish`: the registered-destination entry point.
mod auth;
mod bounded_json;
mod budget;
mod compile;
mod compile_async;
pub(crate) use compile_async::{async_audit_view, is_download_target};
mod compile_common;
mod compile_groups;
mod compile_properties;
mod compile_recovery;
mod compile_selection;
pub(crate) use compile_selection::{
    CompiledStreams, compile_audited, compile_for_audit, compile_selected,
};
mod compile_router;
mod compile_transformations;
pub(crate) mod concurrency;
mod conditional_get;
pub use conditional_get::take_not_modified;
mod continuation;
mod cursor;
mod cursor_boundary;
pub(crate) mod cursor_meaning;
mod decode;
pub(crate) mod destination_secret;
mod download_origin;
mod error;
mod execute_commit;
mod execute_commit_entry;
mod execute_repair;
pub use execute_repair::RepairRunOutcome;
mod execute_publish;
mod extractor;
mod file_stage;
pub use crate::file_download::{FileSinkProvider, FileStreamReport};
pub(crate) use auth::compile_file_credential;
pub use file_stage::{
    AUTH_FAILURE_CIRCUIT_LIMIT, FILE_BUFFER_SLACK_BYTES, FILES_DIRECTORY, MAX_FILE_NAME_BYTES,
    RAW_DIRECTORY,
};
pub(crate) use file_stage::{FileLanding, StreamFiles, column_properties, valid_layout_segment};
mod freshness;
pub use freshness::FreshnessObserver;
mod hidden_parents;
mod insecure_guard;
mod lease;
mod limits;
mod memory;
mod native_metadata;
mod numeric_identity;
mod pagination;
mod plan;
mod ports;
mod preparation;
mod profile;
mod progress_check;
mod quality_plan;
pub(crate) mod quality_sink;
pub use quality_plan::quality_failure;
mod repair_defaults;
mod repair_range;
pub use repair_defaults::{DEFAULT_REPAIR_STEP, RepairDefaults, RepairPartitions};
mod request;
pub use repair_range::{
    RangePosition, RecordVerdict, RepairDataCountError, RepairDisposition, RepairOptions,
    RepairRefusal, RepairRefusalCode, RepairRequest, RepairResolution, RepairSourceCount,
    RepairSourceDayCount, RepairWindow, count_view_by_data, parse_instant,
};
mod request_observer;
mod requester_transport;
#[cfg(feature = "otel")]
pub(crate) use request_observer::peek_transport_cause;
pub(crate) use request_observer::status_class_of;
pub use request_observer::{
    RequestObserver, RequestPurpose, RetryAttempt, RetryReason, StatusClass, TransportCause,
    note_transport_cause, take_transport_cause,
};
mod secret_class;
pub use secret_class::{RotationStage, SecretClass};
pub(crate) mod response_probe;
mod retry;
mod runner;
mod safe_url;
mod schema_fixes;
pub(crate) use schema_fixes::{dedupe_required, dedupe_types as dedupe_schema_types};
mod secret_refs;
mod sync_token;
pub(crate) use compile_common::literal_origin;
pub(crate) use compile_properties::config_path_part;
pub(crate) use download_origin::{
    ASYNC_DOWNLOAD_ORIGINS_FIELD, MAX_ASYNC_DOWNLOAD_ORIGINS, parse_origin,
};
pub(crate) use secret_refs::SecretRefs;
mod source_adapter;
mod source_job;
mod stream_outputs;
mod streaming_read;
mod streaming_webhook;
pub use stream_outputs::{named_stream_dir, stream_dir};
mod transform;
mod window_progress;

#[cfg(test)]
#[path = "../tests/unit/execution/tests.rs"]
mod tests;

pub use crate::dedup::DeduplicationInput;
pub use crate::file_download::check_download_request;
pub use crate::secret_paths::valid_secret_reference;
pub use auth::validate_pin;
pub use auth::{SigV4Credentials, SigV4Error, SigV4Scope, sigv4_headers};
pub use bounded_json::{BoundedJsonSizeError, bounded_json_size};
pub(crate) use continuation::resume_violation;
pub use continuation::{
    ContinuationPolicy, ContinuationReport, ContinuationStreamReport,
    DEFAULT_RESUME_MAX_AGE_SECONDS, MAX_RESUME_MAX_AGE_SECONDS, MIN_RESUME_MAX_AGE_SECONDS,
};
pub use destination_secret::{DestinationSecretPin, resolve_destination_secret};
pub use error::{
    ExecutionError, ExecutionFailure, FailureKind, FailureStep, FileLandingFault, SourceHttpAction,
    SourceHttpDiagnostic, SourceHttpFailureCategory, SourceHttpStopReason, is_retryable,
    retry_class,
};
pub use execute_commit::{CommittedExecution, CommittedExecutionError};
pub use execute_publish::DestinationRunContext;
pub use lease::DestinationRunControl;
pub use limits::{BufferedRows, retained_value_bytes};
pub use limits::{
    DEFAULT_SOFT_STOP, Limits, Mode, PIPELINE_LIMIT_FIELDS, PipelineLimits, SOFT_STOP_FIELD,
    SOFT_STOP_RANGE,
};
pub(crate) use limits::{KEY_SET, OBJECT_MAP, VALUE_BYTES, allocated_bytes, number_text_bytes};
pub(crate) use limits::{
    pipeline_soft_stop, validate_pipeline_limits, validate_pipeline_resources,
};
pub use memory::{
    AdmissionRefusal, DEFAULT_BATCH_BYTES, DEFAULT_BATCH_RECORDS, DEFAULT_BODY_PREFETCH_BYTES,
    DEFAULT_MEMORY_BYTES, DEFAULT_PARENT_CACHE_BYTES, DEFAULT_RECORD_BYTES, InvalidResources,
    MemoryBudget, MemoryMetrics, MemoryPermit, ResourceLimits,
};
pub use pagination::PageSnapshot;
pub use plan::{
    Compression, DestinationConfig, DestinationFormat, DiscoveredStream, ExecutionPlan,
    SelectedStreamDescriptor, StreamDestinationOverride, SyncMode, WriteMode,
};
mod grpc_port;
pub use grpc_port::{GrpcCall, GrpcFailure, GrpcKeepAlive, GrpcMessages, GrpcPoll, GrpcSchema};
pub use ports::{
    BidirectionalStream, BudgetLimit, BudgetRefusal, CancellationPort, Clock, CommittedObject,
    CommittedRowsVisitor, CompletingRecordSink, DeduplicationProgress, DestinationBufferMetrics,
    DestinationRecordSink, DiscardSink, HttpMethod, HttpPort, HttpRequest, HttpResponse,
    HttpStreamResponse, HttpTransportOptions, LeaseSupervisor, MAX_SOURCE_JOB_RECORD_BYTES,
    NeverCancelled, ObjectPort, RecordSink, RepairHold, RepairWindowCommit, RepairWindowCommitted,
    SecretBackend, SecretPort, SecretValue, SecretWritePort, SinkCompletion, SystemClock,
    write_immutable_part,
};
pub use preparation::prepare_record_metadata;
pub use profile::{InstanceLimits, MIB, ResourceProfile};
pub use safe_url::{safe_https_url, safe_url};
mod schema_observation;
pub use schema_observation::{
    MAX_NULLED_FIELDS_LISTED, NulledValues, SchemaValidation, SchemaValidationSlot,
    SourceSchemaObservation,
};

pub use runner::{
    CursorBeyondCeiling, ExecutionOutcome, ExecutionReport, PARTITION_STATE_EVICTION_WARNING,
    PartitionEvictions, RepairRunReport, RepairStop, SourceSampleOutcome,
};
pub use source_job::{
    AsyncPollResult, JobStatusMap, SourceJobIdentity, SourceJobRecord, SourceJobStatus,
    execute_async_job,
};

pub(crate) use auth::fragment_requester;
pub(crate) use auth::{
    AuthIssue, JWT_FIELDS, OAUTH_FIELDS, OAuthForm, OAuthIssue, SELECTIVE_FIELDS, SESSION_FIELDS,
    TokenTemplate, Unselected, api_key_in_body, api_key_parts, api_key_secrets_mapped,
    api_key_token, check as auth_check, check_jwt, effective as effective_authenticator,
    literal_user, oauth_credential_in, oauth_credentials, oauth_endpoint_in,
    oauth_error_classifier, oauth_form, oauth_headers, oauth_scopes, oauth_templates,
    oauth_updater, password_placeholder, selected as selected_authenticator, undefined_password,
    unselected as unselected_authenticators,
};
pub use budget::{BUDGET_GROUP_FIELD, BudgetGroups, MAX_GROUP_WAIT};
pub(crate) use budget::{BudgetIssue, check_api_budget, validate_budget_group};
pub(crate) use compile::compile_with_mapper;
use error::Result;
use plan::Stream;
pub(crate) use request::{credential_header_ok, join_request_path};
pub(crate) use requester_transport::parse as parse_requester_transport;
pub(crate) use response_probe::ProbeSet;
pub(crate) use retry::{
    BackoffIssue, backoff_count_ok, check_backoff, message_fragment_ok, response_predicate,
};
pub(crate) use transform::normalize_source_config;

/// Whether a `RequestOption` that injects into the JSON body names its field the way the
/// compiler reads it, so validation and compilation give one verdict.
pub(crate) fn body_option_valid(option: &serde_json::Value) -> bool {
    compile_common::option(option).is_ok_and(|option| !option.body.is_empty())
}

#[cfg(test)]
#[path = "../tests/unit/execution/selection_load.rs"]
mod selection_load_tests;

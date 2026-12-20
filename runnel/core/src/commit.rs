//! Deterministic single-stream commit-pointer transitions.
//!
//! Storage adapters persist the returned pointer with a generation precondition;
//! this module owns the validation and append/overwrite semantics.
//!
//! The protocol is split by concern, and every public item is re-exported here
//! at its `runnel_core::commit::<name>` path:
//!
//! - `pointer`: the pointer schema and the immutable records it references.
//! - `pointer_capacity`: whether the pointer has room for a run's cursor states, before any request.
//! - `port`: the control-store port and the protocol error.
//! - `archive`: bounded inline history and its immutable archive segments.
//! - `lease`: run claims, lease renewal, and fencing.
//! - `view`: pointer-only stream views and preflight checks.
//! - `publish`: GCS prepared commits and stream-view publication.
//! - `checkpoint`: an active append run's mid-run checkpoint publication.
//! - `continuation`: a full-refresh stream's durable pages and paginator position, so an
//!   interrupted run continues instead of starting over.
//! - `external`: registered destinations' terminal records, recovery hooks,
//!   and publication.
//! - `metadata`: durable record generations and read-only allocation inspection; allocation
//!   identity evidence is retained indefinitely.
//! - `object_revision`: immutable exact data-version bindings on a separate
//!   numeric control store; never a replacement for control CAS/fencing.
//! - `gc`: staging objects no view or history references; never metadata allocations.
//! - `hidden_area`: the `_runnel/` names of staged output and control records.
//! - `recovery`: failed, cancelled, and expired-run terminalization.
//! - `reset`: operator state reset and its audit.
//! - `inspection`: read-only views of a pipeline's committed state per stream and of its recent
//!   runs.
//! - `run_manifest`: terminal records projected into the run record and run
//!   status.
//! - `schema_docs`: recorded output schemas, and when a view may evolve additively.
//! - `store_contract`: the behavior the protocol needs from a store, as a suite any store runs, and
//!   the in-memory reference store it is checked against.
//! - `validation`: the destination-adapter interface for record validation.
//! - `run`: destination-neutral run orchestration (prior outcomes, recovery
//!   before a run, the GCS run) and the stable failure codes entry points report.
mod archive;
mod checkpoint;
#[cfg(feature = "events")]
mod committed_since;
mod conflict;
pub use conflict::ConflictStage;
mod continuation;
mod contract_version;
mod moved_parts;
pub use contract_version::{
    DataVersion, ExternalMigration, MAX_DELETABLE_PARTS, MIGRATION_COMMAND,
    MIGRATION_IDENTITY_UNAVAILABLE, MIGRATION_REQUIRED, MIGRATION_UNSUPPORTED, ObjectMigration,
    PartRewrite, STEPS, Step, StreamMigration, VERSION_NEWER, adopt_external_identities,
    check_current_contract, identity_unavailable_streams, migrate_identity_document,
    migrate_object_streams, migrated_part_path, output_contract_version_path, read_data_version,
    record_version, require_current_contract, require_no_active_run, settle_superseded_parts,
    step_from,
};
pub use moved_parts::{
    MovedPart, current_part, moved_part_path, moved_to, read_moved_part, verify_recorded_output,
    verify_recorded_outputs,
};
mod cursor_state;
pub(crate) use cursor_state::MAX_BOUNDARY_RECORD_DIGESTS;
mod destination_secret;
mod drift;
pub use drift::{
    CommittedOutput, committed_output, read_stream_definition, record_drift_transition,
    record_stream_definition,
};
mod external;
mod external_record;
mod gc;
pub mod hidden_area;
mod history_audit;
mod history_read;
pub mod identity_change;
mod inspection;
mod lease;
mod metadata;
pub mod object_revision;
pub use metadata::{
    LOADED_AT_STEP_MICROS, POINTER_SCHEMA_VERSION_LOADED_AT,
    POINTER_SCHEMA_VERSION_RECORD_METADATA, RecordGeneration, RecordMetadataAllocationInspection,
    RecordMetadataAllocationObject, RecordMetadataInspection, RecordMetadataReference,
    RecordMetadataRetention, RecordReservation, advance_metadata_ordinal, begin_next_metadata_unit,
    first_loaded_at, inspect_record_metadata_allocations, mark_metadata_published,
    read_record_context, record_context_in, reserve_record_metadata,
};
pub use object_revision::{
    IMMUTABLE_OBJECT_REVISION_SCHEMA_VERSION, ImmutableObjectRevision,
    MAX_IMMUTABLE_OBJECT_REVISION_BYTES, POINTER_SCHEMA_VERSION_OBJECT_NAMESPACE,
    bind_object_revision, ensure_object_namespace, object_revision_record_path,
    read_object_revision, validate_object_namespace_pointer, verify_object_namespace,
};
mod pointer;
mod pointer_capacity;
pub(crate) use pointer_capacity::preflight_pointer_capacity;
mod port;
mod publish;
mod publish_idle;
mod recovery;
pub(crate) use recovery::finish_schema_drift_refusal;
mod repair;
mod repair_commit;
mod repair_replace;
mod repair_yield;
pub use repair_commit::{
    AbandonedRepair, RepairClaim, RepairClaimRequest, RepairClaimTarget, RepairProgress,
    abandon_repair, abandon_repair_cleaning, advance_external_repair_window, claim_repair_run,
    commit_repair_window, external_repair_window_pointer, live_cursor_text, read_pointer_snapshot,
};
pub use repair_replace::{
    MAX_SUPERSEDED_OBJECTS, OrphanParts, REPAIR_SUPERSEDED_SCHEMA_VERSION, SettledSuperseded,
    SupersededRecord, commit_repair_replacement, repair_superseded_path, settle_superseded,
    write_superseded,
};
pub use repair_yield::{
    REPAIR_YIELD_SCHEMA_VERSION, YieldRequest, read_yield_request, repair_yield_path,
    wait_for_yield_satisfied, write_yield_request, yield_satisfied,
};
mod repartition;
mod reset;
mod run;
mod run_index;
mod run_manifest;
mod schema_docs;
pub mod store_contract;
mod validation;
mod view;
mod view_counts;
pub use view_counts::{
    DayAnalysis, DayCount, DayFlag, DayRow, Gap, ViewCounts, analyze_days, count_view_by_day,
    object_day, range_days,
};
mod view_cursor;
mod view_segments;

pub(crate) use cursor_state::MAX_SYNC_TOKEN_BYTES;
pub(crate) use cursor_state::http_validators_are_valid;
pub use cursor_state::{carry_previous_cursor, sync_token_state_is_valid};

#[cfg(test)]
#[path = "../tests/unit/commit/historical_inventory.rs"]
mod historical_inventory;
#[cfg(test)]
#[path = "../tests/unit/commit/history_scaling.rs"]
mod history_scaling;
#[cfg(test)]
#[path = "../tests/unit/commit/run_inventory.rs"]
mod run_inventory;
#[cfg(test)]
#[path = "../tests/unit/commit/tests.rs"]
mod tests;
#[cfg(test)]
pub(crate) use tests::{MemoryStore, test_manifest_inputs};

pub use archive::{
    ARCHIVE_SCHEMA_VERSION, ArchiveRef, ArchiveSegment, INLINE_HISTORY_KEEP, INLINE_HISTORY_MAX,
    INLINE_STATE_RESET_AUDITS_KEEP, INLINE_STATE_RESET_AUDITS_MAX, INLINE_TERMINAL_OUTCOMES_KEEP,
    INLINE_TERMINAL_OUTCOMES_MAX, MAX_ARCHIVE_SEGMENT_BYTES, POINTER_ARCHIVE_TARGET_BYTES,
    POINTER_ARCHIVE_TRIGGER_BYTES, POINTER_SCHEMA_VERSION_ARCHIVED, archive_overflow,
    archive_overflow_with_history, archive_segment_path, decode_pointer, find_committed_runs,
    find_committed_runs_with_history, find_run_terminal_outcome,
    find_run_terminal_outcome_with_history, find_state_reset_audit,
    find_state_reset_audit_with_history, find_terminal_outcome, find_terminal_outcome_with_history,
    read_archive_segment,
};
pub use checkpoint::commit_checkpoint;
#[cfg(feature = "events")]
pub use committed_since::{
    HistoryAnchor, committed_runs_after, newest_committed_run, stream_view_before_run,
};
pub use continuation::{
    AttemptScope, Begun, CONTINUATION_SCHEMA_VERSION, ContinuationHandle, ContinuationIdentity,
    ContinuationPosition, ContinuationRecord, ContinuationRef, ContinuationSegment,
    ContinuationStatus, ContinuationSummary, Holder, MAX_CONTINUATION_ATTEMPTS,
    MAX_CONTINUATION_OBJECTS, MAX_CONTINUATION_PAGE_OBJECTS, MaintenancePosition,
    POINTER_SCHEMA_VERSION_CONTINUATIONS, RestartReason, Resumed, Start,
    begin as begin_continuation, carried as carried_continuation, close as close_continuation,
    confirm as confirm_continuation, confirm_repartition_input,
    record_path as continuation_record_path, segment_path as continuation_segment_path,
};
pub use destination_secret::pending_destination_secret_version;
pub use external::{
    BUILT_IN_TERMINAL_PREFIXES, ExpiredRun, ExternalCommittedOutput, ExternalRecovery,
    TerminalRecordReader, advance_external_checkpoint, compare_and_swap_external_publication,
    compare_and_swap_external_publication_with_history, is_terminal_record_prefix,
};
pub use external_record::{
    ExternalRecordFacts, ExternalRecordRules, ExternalRunExtras, external_run_manifest,
    validate_external_record,
};
pub use gc::{
    PartFileReferences, StagedListing, strike_file_references, unreferenced_staging,
    unreferenced_staging_with_history,
};
pub use history_audit::{HistoryAuditReport, audit_history};
pub use history_read::compatibility_error as history_compatibility_error;
pub use history_read::{HistoryReadContext, HistoryReadDiagnostic, HistoryReadFailure};
pub use inspection::{
    ActiveRunSummary, CursorSummary, LastCommit, MAX_RECENT_RUNS, OutputSummary,
    PreviousCursorSummary, RunList, RunSummary, StateView, StreamProgressAt, StreamState,
    inspect_pipeline_state, last_progress_by_stream, list_recent_runs,
};
pub(crate) use lease::claim_run_from_observed_with_history;
#[cfg(test)]
pub(crate) use lease::claim_run_with_initial_secret_versions_with_history;
pub use lease::{
    LeasePolicy, claim_run_with_manifest_inputs, claim_run_with_manifest_inputs_with_history,
    fence_abandoned_run, record_secret_versions, renew_run,
};
pub(crate) use pointer::default_destination_type;
pub use pointer::{
    ActiveRun, CURSOR_STATE_SCHEMA_VERSION, CommitPointer, CommittedRun, CursorCheckpoint,
    CursorIdentity, CursorStateKind, ExternalStreamView, ExternalTableRef, HttpValidators,
    MANIFEST_INPUTS_SCHEMA_VERSION, MAX_CONTROL_SEGMENT_BYTES, MAX_CURSOR_STATE_BYTES,
    MAX_POINTER_BYTES, MAX_SELECTED_STREAMS, ManifestInputs, ObjectRef,
    PARTITIONED_CURSOR_STATE_SCHEMA_VERSION, POINTER_SCHEMA_VERSION, PreparedCommitRecord,
    PreparedStream, PreviousCursor, SourceSyncMode, StateResetAudit, StreamView, TerminalOutcome,
    TerminalStatus, WriteMode, check_pointer_object, is_pointer_path, parse_pointer_object,
    pointer_bytes_ok, pointer_path, terminal_finished_at,
};
pub use port::{
    CasResult, CommitControlPort, CommitError, ListedObject, ListingFailure, MAX_OBJECT_BYTES,
    MAX_OBJECT_RECORDS, UntilDeadline, VersionedObject,
};
pub use publish::{
    CommitReceipt, commit_full_refresh, commit_incremental, commit_selected_streams,
    commit_selected_streams_cancellable, commit_selected_streams_or_release_idle,
    commit_selected_streams_supervised, commit_selected_streams_supervised_with_buffer_peak,
    commit_selected_streams_supervised_with_metrics, commit_selected_streams_with_progress,
};
pub use recovery::{
    MAX_EXPIRED_ATTEMPTS, finish_failed_run, finish_failed_run_with_diagnostic,
    recover_expired_run, recover_expired_run_with_history, release_run_for_retry,
};
pub use repair::{
    MAX_REPAIR_ENTRIES, MAX_REPAIR_ENTRY_BYTES, MAX_REPAIR_LIVE_CURSOR_BYTES, MAX_REPAIR_WINDOWS,
    POINTER_SCHEMA_VERSION_REPAIRS, REPAIR_ENTRY_SCHEMA_VERSION, RepairCounts, RepairDedup,
    RepairEntry, RepairKey, RepairStatus, Repairs, repair_id, repair_of_run_id, repair_run_id,
    repair_sequence,
};
pub use repartition::{
    POINTER_SCHEMA_VERSION_MAINTENANCE, POINTER_SCHEMA_VERSION_RESUMABLE_MAINTENANCE,
    RepartitionCursor, RepartitionOutcome, RepartitionPlan, RepartitionRecord, RepartitionSnapshot,
    decode_repartition_record, next_repartition_batch, next_repartition_input,
    plan_repartition_segmented, repartition_completed_resumable, repartition_plan_digest,
    run_repartition_resumable, validate_repartition_claim, visit_maintenance_objects,
};
pub use reset::{StateResetCleared, StateResetReceipt, reset_stream_state};
pub use run::{
    PriorRun, RUN_ERROR_CLASSES, RunFailure, ended_by_expiry, object_run_lease_policy,
    prior_terminal, prior_terminal_snapshot, prior_terminal_snapshot_with_history,
    prior_terminal_with_history, recover_before_run, recover_before_run_with_destination_pins,
    recover_before_run_with_history, run_error_class, run_object_with_destination_pins,
    run_object_with_ports, run_outcome_state, safe_commit_error, safe_execution_error,
    valid_run_deadline,
};
pub use run_index::{
    CollectOptions, CollectReport, MAX_RUN_INDEX_OBJECT_BYTES, POINTER_SCHEMA_VERSION_RUN_INDEX,
    RUN_INDEX_CLAIM_DEADLINE, RUN_INDEX_DEFAULT_COLLECT_AGE, RUN_INDEX_DIGEST_BYTES,
    RUN_INDEX_DIRECTORY_SEGMENTS, RUN_INDEX_MAX_PAGES, RUN_INDEX_MIN_PAGES,
    RUN_INDEX_PAGE_ENTRIES_TARGET, RUN_INDEX_SCHEMA_VERSION, RunIndexDirectory,
    RunIndexDirectoryRef, RunIndexEntry, RunIndexPage, RunIndexPageRef, RunIndexRef,
    RunIndexReport, RunIndexRoot, RunIndexStatus, collect_run_index, collect_run_index_counted,
    emit_process_event_line, index_run_history, remove_run_index, run_index_digest,
    run_index_directory_path, run_index_min_collect_age, run_index_page_path, run_index_root_path,
    set_run_index_warning_sink,
};
pub use run_manifest::{
    IdleRun, ManifestCounts, ManifestOutput, PersistedStepFailure, RunInspection, RunManifest,
    TerminalRunStatus, inspect_run_status, inspect_run_status_with_history,
    materialize_run_manifest, materialize_run_manifest_with_history, read_idle_manifest,
    read_run_manifest, read_run_manifest_with_history, run_manifest_path,
};
pub use schema_docs::{
    EvolutionProof, evolution_allowed, external_evolution_proof, read_schema_document,
    read_schema_document_unverified, record_external_output_schema, record_output_contract_version,
    record_output_schema, reset_adoption_allowed,
};
pub use validation::{
    labelled_by_stream, manifest_inputs_complete, read_verified_record, secret_versions_are_safe,
    stream_key, stream_key_of_label, stream_label, valid_digest, valid_identity, valid_segment,
    valid_stream_key,
};
pub use view::{
    CursorPreflight, VisibleStream, preflight_full_refresh, preflight_incremental,
    resolve_stream_view, resolve_stream_view_for_read, view_continues_under,
    visit_stream_view_for_read,
};
pub use view_cursor::{VIEW_CURSOR_SCHEMA_VERSION, ViewCursor, ViewStep, read_view_increment};
pub use view_segments::{
    MAX_MATERIALIZED_VIEW_BYTES, MAX_MATERIALIZED_VIEW_OBJECTS,
    POINTER_SCHEMA_VERSION_VIEW_SEGMENTS, VIEW_INLINE_OBJECTS_MAX, VIEW_SEGMENT_SCHEMA_VERSION,
    ViewSegment, ViewSegmentRef, segment_stream_views, view_len, view_objects, view_objects_range,
    view_segment_path,
};

// `archive` names this helper through its parent module.
use external::known_terminal_refs;
// The run-ID lookup that uses a current run index.
pub(crate) use archive::find_run_outcome_with_history;

/// Historical API spelling retained for object-run callers.
pub use run::run_object_with_ports as run_gcs_with_ports;

/// Historical API spelling retained for object-run callers.
pub use run::object_run_lease_policy as gcs_run_lease_policy;

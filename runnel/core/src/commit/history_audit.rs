//! Read-only integrity audit of a pointer snapshot and its complete archive chain.
use serde::Serialize;

use super::{
    CommitControlPort, CommitError, HistoryReadContext, archive, check_pointer_object, pointer_path,
};

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct HistoryAuditReport {
    pub pointer_generation: u64,
    pub pointer_schema_version: u32,
    pub head_sequence: Option<u64>,
    pub segments_verified: u64,
    /// Counts include the pointer's inline entries.
    pub history_entries: u64,
    pub terminal_outcomes: u64,
    pub state_reset_audits: u64,
    pub elapsed_ms: u64,
}

/// Verify one exact pointer snapshot and every reachable archive link, without
/// listing, materializing manifests, repairing state or touching destination data.
/// Terminal payloads, output objects and append-view segments are outside this audit.
pub fn audit_history(
    store: &mut impl CommitControlPort,
    connection_id: &str,
    timeout: std::time::Duration,
    history: &mut HistoryReadContext<'_>,
) -> Result<Option<HistoryAuditReport>, CommitError> {
    if !super::valid_segment(connection_id) {
        return Err(CommitError::InvalidConnectionId);
    }
    let observed = store.read(&pointer_path(connection_id), history.timeout(timeout)?);
    history.check()?;
    let observed = observed.map_err(|error| history.segment_error(error))?;
    let Some(observed) = observed else {
        return Ok(None);
    };
    check_pointer_object(&observed).map_err(|error| history.segment_error(error))?;
    let pointer =
        archive::decode_pointer(&observed.bytes).map_err(|error| history.segment_error(error))?;
    let mut report = HistoryAuditReport {
        pointer_generation: observed.generation,
        pointer_schema_version: pointer.schema_version,
        head_sequence: pointer.archive_head.as_ref().map(|head| head.sequence),
        segments_verified: 0,
        history_entries: pointer.history.len() as u64,
        terminal_outcomes: pointer.terminal_outcomes.len() as u64,
        state_reset_audits: pointer.state_reset_audits.len() as u64,
        elapsed_ms: 0,
    };
    archive::walk_with_history(
        store,
        connection_id,
        pointer.archive_head.as_ref(),
        timeout,
        history,
        |segment| {
            report.history_entries = report
                .history_entries
                .saturating_add(segment.history.len() as u64);
            report.terminal_outcomes = report
                .terminal_outcomes
                .saturating_add(segment.terminal_outcomes.len() as u64);
            report.state_reset_audits = report
                .state_reset_audits
                .saturating_add(segment.state_reset_audits.len() as u64);
            Ok(None::<()>)
        },
    )?;
    report.segments_verified = history.segments_verified();
    report.elapsed_ms = history.elapsed().as_millis().min(u64::MAX as u128) as u64;
    Ok(Some(report))
}

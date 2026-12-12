//! What a run keeps of its quality results: one immutable record in the control store, named by
//! connection, run and attempt, so `runnel status` can show the results of the run it is asked for.
use super::QualityReport;
use crate::commit::CommitControlPort;
use std::time::Duration;

/// The version of the stored record.
pub const RECORD_VERSION: u64 = 1;

/// The logical control path of the record of one attempt.
#[must_use]
pub fn record_path(connection_id: &str, run_id: &str, attempt_id: &str) -> String {
    format!("quality/{connection_id}/{run_id}/{attempt_id}.json")
}

/// The stored record of one attempt.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct QualityRecord {
    pub version: u64,
    pub run_id: String,
    pub attempt_id: String,
    /// `committed` when the attempt published, `stopped` when a failed check stopped its commit.
    pub outcome: String,
    pub report: QualityReport,
}

impl QualityRecord {
    /// Store the record of an attempt, create-only. A store that cannot take it leaves the run as
    /// it is: the results are still in the run's own result.
    pub fn write(
        store: &mut (impl CommitControlPort + ?Sized),
        connection_id: &str,
        run_id: &str,
        attempt_id: &str,
        outcome: &str,
        report: &QualityReport,
        timeout: Duration,
    ) -> bool {
        let record = Self {
            version: RECORD_VERSION,
            run_id: run_id.to_owned(),
            attempt_id: attempt_id.to_owned(),
            outcome: outcome.to_owned(),
            report: report.clone(),
        };
        serde_json::to_vec(&record).is_ok_and(|bytes| {
            store
                .create_immutable(
                    &record_path(connection_id, run_id, attempt_id),
                    bytes,
                    timeout,
                )
                .is_ok()
        })
    }

    /// The stored record of an attempt, or `None` when the attempt kept none or it cannot be read.
    pub fn read(
        store: &mut (impl CommitControlPort + ?Sized),
        connection_id: &str,
        run_id: &str,
        attempt_id: &str,
        timeout: Duration,
    ) -> Option<Self> {
        let stored = store
            .read(&record_path(connection_id, run_id, attempt_id), timeout)
            .ok()??;
        serde_json::from_slice::<Self>(&stored.bytes)
            .ok()
            .filter(|record| record.version == RECORD_VERSION)
    }
}

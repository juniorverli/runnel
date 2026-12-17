//! What a publication reports: each table's outcome and the line it prints, the events a full listing or
//! a pending snapshot logs, and what the publication after a commit leaves for the run.
use runnel_core::commit::CommitPointer;
use runnel_iceberg::publish::{PublishOutcome, RelistReason};

/// One table's publication, by the table's name.
#[derive(Debug)]
pub struct TablePublication {
    pub table: String,
    pub outcome: Result<PublishOutcome, String>,
}

/// The line a table's outcome prints. It names the table and the reason class, no value.
pub fn outcome_line(publication: &TablePublication) -> String {
    let table = &publication.table;
    match &publication.outcome {
        Ok(PublishOutcome::Published { .. }) => {
            format!("iceberg table {table}: snapshot published")
        }
        Ok(PublishOutcome::AlreadyPublished) => {
            format!("iceberg table {table}: snapshot already published")
        }
        Err(reason) => format!(
            "iceberg table {table}: publication pending ({reason}); the next successful run publishes the full view"
        ),
    }
}

/// The event a publication that listed every live file emits, with the reason it did. A full listing writes
/// every file of the table again, so an operator alerts on the unplanned reasons. The event names the run,
/// because only the run ID finds the run that fell back.
pub fn listing_event(run_id: &str, table: &str, reason: RelistReason) -> serde_json::Value {
    let severity = if reason == RelistReason::CarryLimit {
        "INFO"
    } else {
        "WARNING"
    };
    serde_json::json!({
        "severity": severity,
        "message": "runnel_iceberg_full_listing",
        "run_id": run_id,
        "table": table,
        "reason": reason.code(),
    })
}

/// The run that committed the pointer's current generation: the newest history entry, because every commit
/// appends one. A publication records this run, not the one that happens to publish, which can differ when
/// another run committed after it.
pub(super) fn committing_run_id(pointer: &CommitPointer) -> Option<&str> {
    pointer
        .history
        .last()
        .map(|committed| committed.run_id.as_str())
}

/// What the publication after a commit leaves for the run: whether the catalog holds the run's data,
/// which the run's events wait for, and one `runnel_iceberg_full_listing` event per publication that
/// listed every file, for the caller to log.
pub struct AfterCommit {
    pub durable: bool,
    /// The newest run the snapshots cover, when every table published. The run's events go out only through
    /// this run, so a later run's events wait for its own snapshot. `None` when no snapshot was needed, or when
    /// a table is still pending.
    pub durable_through: Option<String>,
    pub listing_events: Vec<serde_json::Value>,
    /// One `runnel_iceberg_publication_pending` event per table whose snapshot is not in the catalog.
    pub pending_events: Vec<serde_json::Value>,
    /// The reason the first pending snapshot names. The run's events log it while they wait.
    #[cfg_attr(not(feature = "events"), allow(dead_code))]
    pub pending_reason: Option<String>,
    /// How many tables took a new snapshot.
    pub published: usize,
}

/// The event a table whose snapshot is not in the catalog logs: the run's events wait for it. `table` is
/// absent when the whole publication failed before any table was read. `step` is where the
/// publication stands (`publish`) and `reason` is the closed class of the sentence the publication
/// gave (see [`super::failure::REASONS`]), never the sentence: the sentence is printed for the
/// operator, and it can name a catalog or a schema.
pub fn pending_event(run_id: &str, table: Option<&str>, reason: &str) -> serde_json::Value {
    serde_json::json!({
        "severity": "WARNING",
        "message": "runnel_iceberg_publication_pending",
        "run_id": run_id,
        "table": table,
        "step": super::failure::step::PUBLISH,
        "reason": super::failure::reason_class(reason),
    })
}

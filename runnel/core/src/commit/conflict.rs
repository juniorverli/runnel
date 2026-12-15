//! Lost control-pointer writes, counted by the stage of the commit protocol that lost them.
//!
//! A write to the pointer is conditional on the generation the writer read. When another writer
//! got there first, the protocol reads again and retries, rebases, or fails. Each of those was
//! silent; the counter `runnel.commit.conflicts` makes them visible.

/// The stage at which a pointer write lost to another writer. A closed set: it is the `stage`
/// label of `runnel.commit.conflicts`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConflictStage {
    /// The claim of the pipeline's lease lost its swap (a second run, or a stale observation).
    Claim,
    /// The reservation of record metadata lost its swap.
    Reserve,
    /// The final publication found the pointer moved and rebased onto it.
    PublishRebase,
}

impl ConflictStage {
    /// Every stage, in the order the documentation lists them.
    pub const ALL: [Self; 3] = [Self::Claim, Self::Reserve, Self::PublishRebase];

    /// The label value of this stage.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Claim => "claim",
            Self::Reserve => "reserve",
            Self::PublishRebase => "publish_rebase",
        }
    }
}

/// Counts one lost pointer write of `pipeline_id` at `stage`. Nothing without the `otel` feature
/// or a run that carries the feature metrics.
pub(super) fn note(pipeline_id: &str, stage: ConflictStage) {
    #[cfg(feature = "otel")]
    crate::telemetry::commit_conflict(pipeline_id, stage.as_str());
    #[cfg(not(feature = "otel"))]
    let _ = (pipeline_id, stage);
}

#[cfg(test)]
#[path = "../../tests/unit/commit/conflict/tests.rs"]
mod tests;

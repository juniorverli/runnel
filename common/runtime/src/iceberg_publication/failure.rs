//! Where an Iceberg publication stops a run or leaves a snapshot pending, as closed labels.
//!
//! The publication reports why with a sentence (`catalog Transport`, `RNL-ICEBERG-PUBLICATION-STALE`,
//! `the table's schema changed during the run`) that its callers print for an operator. A log line
//! or an event carries a class instead: the step the publication was at and one of [`REASONS`],
//! never the sentence, so no table, schema, URL or catalog text reaches a field.
use runnel_core::object_failure;
use runnel_core::sources::failure::note_code;

use crate::budget::BUDGET_EXHAUSTED;

/// The component the publication names in the failure line and the events.
pub const COMPONENT: &str = "iceberg";

/// The steps a run or a publication stops at.
pub mod step {
    /// The catalog could not be opened before the run (its settings, its credential, its client).
    pub const CATALOG_OPEN: &str = "catalog_open";
    /// An idle run could not read the tables' state it needs to publish what an earlier run left.
    pub const PRE_RUN: &str = "pre_run";
    /// The field IDs of the tables could not be loaded before the run writes.
    pub const FIELD_IDS: &str = "field_ids";
    /// The snapshot after the commit is pending.
    pub const PUBLISH: &str = "publish";
    /// Every step above, for the test that checks each is a closed label.
    #[cfg(test)]
    pub const ALL: [&str; 4] = [CATALOG_OPEN, PRE_RUN, FIELD_IDS, PUBLISH];
}

/// The classes of cause a step names as its `reason`.
pub const REASONS: [&str; 9] = [
    "credential",
    "catalog",
    "storage",
    "conflict",
    "schema",
    "config",
    "budget",
    "setup",
    "other",
];

/// The closed class of a reason sentence of the publication: one of [`REASONS`], read from the
/// sentence's registered code or its fixed wording, never copied from it. A sentence this function
/// does not know is `other`.
#[must_use]
pub fn reason_class(reason: &str) -> &'static str {
    let known = |starts: &[&str]| starts.iter().any(|start| reason.starts_with(start));
    if reason == BUDGET_EXHAUSTED {
        "budget"
    } else if reason.contains("credential") {
        "credential"
    } else if known(&["catalog ", "table ", "RNL-ICEBERG-PUBLICATION-CATALOG"]) {
        "catalog"
    } else if known(&[
        "pointer",
        "view ",
        "no committed",
        "RNL-ICEBERG-PUBLICATION-STORAGE",
    ]) {
        "storage"
    } else if known(&[
        "RNL-ICEBERG-PUBLICATION-STALE",
        "RNL-ICEBERG-PUBLICATION-VIEW-MISMATCH",
        "the table's schema changed",
    ]) {
        "conflict"
    } else if known(&[
        "RNL-ICEBERG-PUBLICATION-SCHEMA-CHANGE",
        "date partition schema",
    ]) {
        "schema"
    } else if known(&[
        "RNL-ICEBERG-PUBLICATION-INVALID",
        "RNL-ICEBERG-PUBLICATION-FORMAT-VERSION",
        "RNL-ICEBERG-PUBLICATION-LOCATION-BUCKET",
        "destination unreadable",
        "date_partitioning",
        "selected stream",
        "no selected stream",
    ]) {
        "config"
    } else if known(&[
        "no object store",
        "no catalog",
        "no field IDs",
        "this build has no",
        "warehouse is not",
    ]) {
        "setup"
    } else {
        "other"
    }
}

/// Says that the run stopped at `step` for the class `reason` falls in, without noting a step: the
/// caller notes its own.
pub fn say(step: &'static str, reason: &str) {
    object_failure::failed(COMPONENT, step, reason_class(reason));
}

/// Notes that the run stopped at `step` with the registered `code`, and says why by class.
pub fn failed(step: &'static str, reason: &str, code: &'static str) {
    note_code(COMPONENT, step, code);
    say(step, reason);
}

#[cfg(test)]
#[path = "../../tests/unit/iceberg_publication/failure.rs"]
mod tests;

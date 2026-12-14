//! The logical names of Runnel Enrich's records inside a destination.
//!
//! Every record lies under `enrich/<pipeline>/` (or `enrich/shared/` for the cross-pipeline
//! result cache). A control store maps that logical root to `<hidden>/control/enrich/`; see
//! `runnel_core::commit::hidden_area`. Keeping the prefix here means a change to the logical root
//! is one edit, not one per record kind.

/// The area of one pipeline: `enrich/<pipeline>/`.
pub(crate) fn pipeline_area(pipeline: &str) -> String {
    format!("enrich/{pipeline}/")
}

/// A taxonomy's directory: `enrich/<pipeline>/taxonomies/<name>/`.
pub(crate) fn taxonomy_dir(pipeline: &str, name: &str) -> String {
    format!("{}taxonomies/{name}/", pipeline_area(pipeline))
}

/// A day's stats directory: `enrich/<pipeline>/stats/dt=<day>/`.
pub(crate) fn stats_dir(pipeline: &str, day: &str) -> String {
    format!("{}stats/dt={day}/", pipeline_area(pipeline))
}

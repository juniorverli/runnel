//! The logical names of Runnel Enrich's records inside a destination.
//!
//! Every record lies under `enrich/<connection>/` (or `enrich/shared/` for the cross-connection
//! result cache). A control store maps that logical root to `<hidden>/control/enrich/`; see
//! `runnel_core::commit::hidden_area`. Keeping the prefix here means a change to the logical root
//! is one edit, not one per record kind.

/// The area of one connection: `enrich/<connection>/`.
pub(crate) fn connection_area(connection: &str) -> String {
    format!("enrich/{connection}/")
}

/// A taxonomy's directory: `enrich/<connection>/taxonomies/<name>/`.
pub(crate) fn taxonomy_dir(connection: &str, name: &str) -> String {
    format!("{}taxonomies/{name}/", connection_area(connection))
}

/// A day's stats directory: `enrich/<connection>/stats/dt=<day>/`.
pub(crate) fn stats_dir(connection: &str, day: &str) -> String {
    format!("{}stats/dt={day}/", connection_area(connection))
}

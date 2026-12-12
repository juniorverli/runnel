//! The logical names of Ouzel's records inside a destination.
//!
//! Every record lies under `ouzel/<connection>/` (or `ouzel/shared/` for the cross-connection
//! result cache). A control store maps that logical root to `<hidden>/control/ouzel/`; see
//! `runnel_core::commit::hidden_area`. Keeping the prefix here means a change to the logical root
//! is one edit, not one per record kind.

/// The area of one connection: `ouzel/<connection>/`.
pub(crate) fn connection_area(connection: &str) -> String {
    format!("ouzel/{connection}/")
}

/// A taxonomy's directory: `ouzel/<connection>/taxonomies/<name>/`.
pub(crate) fn taxonomy_dir(connection: &str, name: &str) -> String {
    format!("{}taxonomies/{name}/", connection_area(connection))
}

/// A day's stats directory: `ouzel/<connection>/stats/dt=<day>/`.
pub(crate) fn stats_dir(connection: &str, day: &str) -> String {
    format!("{}stats/dt={day}/", connection_area(connection))
}

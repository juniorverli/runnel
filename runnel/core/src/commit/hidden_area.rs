//! The hidden area of a destination: everything only Runnel reads, under `[<prefix>/]_runnel/`
//! beside the published `[<prefix>/]raw/`. A reader of committed data (an external table, a query
//! engine, a person browsing the bucket) is pointed at `raw/` and never needs these names.
//!
//! The hidden area has three reserved directories and nothing else at its root:
//!
//! - `staging/`: staged output, `[<prefix>/]_runnel/staging/<connection>/<run>/<attempt>/...`.
//! - `control/`: mutable run state (commit pointers, run records, prepared commits, outcomes,
//!   maintenance records, raw-folder owners and Runnel Enrich's records), under
//!   `[<prefix>/]_runnel/control/<logical path>`.
//! - `config/`: the configuration bundle an operator publishes (connections, sources,
//!   destinations and manifests), under `[<prefix>/]_runnel/config/<kind>/...`.
//!
//! The core names control records with logical paths (`connections/...`, `runs/...`,
//! `commits/...`, `outcomes/...`, `maintenance/...`, `owners/...`, `quality/...`, `enrich/...`), and an object
//! store maps a logical path to its object name under the destination's hidden root with
//! [`control_object_name`]. Configuration documents are read, never written, by the runtime.
//!
//! The destination prefix is therefore part of where a connection's records are: every tool opens
//! a control store with the prefix the connection documents name (or an explicit `--prefix`), and
//! a tool that reads a connection refuses when no commit pointer is under that root rather than
//! treating the connection as new.
use std::borrow::Cow;

/// The hidden directory: a leading underscore keeps it apart from published data.
pub const HIDDEN_AREA: &str = "_runnel";
/// The directory of staged output inside the hidden area.
pub const STAGING_DIR: &str = "staging";
/// The directory of mutable run state inside the hidden area.
pub const CONTROL_DIR: &str = "control";
/// The directory of operator-published configuration inside the hidden area.
pub const CONFIG_DIR: &str = "config";

/// The first segment of every logical control path the core writes. `runnel-enrich` holds the enrichment
/// product's records (result cache, taxonomy locks, stats and batch state) in the same control
/// area, so one rule governs every record that is not staged output or configuration.
pub const CONTROL_ROOTS: [&str; 11] = [
    "connections",
    "runs",
    "commits",
    "outcomes",
    "maintenance",
    "owners",
    "enrich",
    "bigquery-commits",
    "duckdb-commits",
    "object-revisions",
    "quality",
];

/// Whether `path` is a logical control path: its first segment is one of [`CONTROL_ROOTS`].
pub fn is_control_path(path: &str) -> bool {
    path.split('/')
        .next()
        .is_some_and(|first| CONTROL_ROOTS.contains(&first))
}

/// `[<prefix>/]_runnel`: the hidden root of a destination with this prefix.
pub fn hidden_root(prefix: &str) -> String {
    join(&[prefix.trim_matches('/'), HIDDEN_AREA])
}

fn join(segments: &[&str]) -> String {
    segments
        .iter()
        .filter(|segment| !segment.is_empty())
        .copied()
        .collect::<Vec<_>>()
        .join("/")
}

/// The object name of a path under the hidden root `root` (see [`hidden_root`]): a logical control
/// path moves under `control/`; any other path (a staged or published object) is already an object
/// name.
pub fn control_object_name<'a>(root: &str, path: &'a str) -> Cow<'a, str> {
    if is_control_path(path) {
        Cow::Owned(format!("{root}/{CONTROL_DIR}/{path}"))
    } else {
        Cow::Borrowed(path)
    }
}

/// The logical control path an object name under `root` stands for, when it is one; the inverse
/// of [`control_object_name`] for control paths.
pub fn logical_control_path<'a>(root: &str, name: &'a str) -> Option<&'a str> {
    name.strip_prefix(root)
        .and_then(|rest| rest.strip_prefix('/'))
        .and_then(|rest| rest.strip_prefix(CONTROL_DIR))
        .and_then(|rest| rest.strip_prefix('/'))
        .filter(|rest| is_control_path(rest))
}

/// `[<prefix>/]_runnel/staging`: the root every staged object of a destination lies under.
pub fn staging_root(prefix: &str) -> String {
    join(&[prefix.trim_matches('/'), HIDDEN_AREA, STAGING_DIR])
}

/// `[<prefix>/]_runnel/control`: the root every control record of a destination lies under.
pub fn control_root(prefix: &str) -> String {
    join(&[prefix.trim_matches('/'), HIDDEN_AREA, CONTROL_DIR])
}

/// `[<prefix>/]_runnel/config`: the root of the operator-published configuration bundle.
pub fn config_root(prefix: &str) -> String {
    join(&[prefix.trim_matches('/'), HIDDEN_AREA, CONFIG_DIR])
}

/// Whether a destination prefix would collide with the hidden area: its first segment is
/// `_runnel` itself. Control, staging and configuration directories live *inside* the hidden
/// area, so a prefix named `control`, `config`, `staging` or `runnel-enrich` cannot collide with them.
pub fn reserved_prefix(prefix: &str) -> bool {
    prefix
        .trim_start_matches('/')
        .split('/')
        .next()
        .is_some_and(|first| first == HIDDEN_AREA)
}

#[cfg(test)]
#[path = "../../tests/unit/commit/hidden_area/tests.rs"]
mod tests;

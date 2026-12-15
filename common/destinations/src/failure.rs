//! The steps the object-store runtimes (Amazon S3, Azure Blob Storage, local directory) name when a
//! run, a check or the opening of a store stops before the commit protocol notes a step of its own.
//!
//! A failed run keeps one closed outcome code, which names no step. The runtime notes its step with
//! [`note_code`], the way a source family does (see [`runnel_core::sources::failure`]), so the
//! terminal event says `component` and `step` instead of `unrecorded`. The first note of a run
//! wins: a step the core already noted (the sink's write, the commit) is not replaced. Every step
//! is a literal of this crate and every code a registered one; no path, bucket, container, URL,
//! secret reference or error text of a store crosses this module.

use runnel_core::commit::{CommitError, RunFailure};
use runnel_core::sources::failure::note_code;

/// The components, as the failure line and the events name them.
pub(crate) mod component {
    /// The Amazon S3 runtime.
    #[cfg(feature = "s3")]
    pub const S3: &str = "s3";
    /// The Azure Blob Storage runtime.
    #[cfg(feature = "azure")]
    pub const AZURE_BLOB: &str = "azure_blob";
    /// The local directory runtime.
    #[cfg(feature = "localfs")]
    pub const LOCAL: &str = "local";
}

/// The steps of a run, a check and the opening of a store. A runtime uses the ones it has.
#[allow(dead_code)] // Each runtime uses the steps it has.
pub(crate) mod step {
    /// The destination document could not be read or its settings were refused.
    pub const CONFIG: &str = "config";
    /// The secret that holds the account key or the signature could not be read.
    pub const SECRET: &str = "secret";
    /// The client of the store that holds the run's data could not be built.
    pub const CLIENT_DATA: &str = "client_data";
    /// The client of the store that holds the Iceberg snapshot's metadata could not be built.
    pub const CLIENT_PUBLICATION: &str = "client_publication";
    /// The client of the store that holds the control records could not be built.
    pub const CLIENT_CONTROL: &str = "client_control";
    /// The directory of a local store could not be opened or created.
    pub const STORE_OPEN: &str = "store_open";
    /// The events baseline of the run could not be recorded.
    pub const EVENTS_PREPARE: &str = "events_prepare";
    /// The lease policy of the run could not be built from its deadline.
    pub const LEASE_POLICY: &str = "lease_policy";
    /// The run's commit protocol stopped, and no finer step was noted.
    pub const RUN: &str = "run";
    /// `open_store`: the destination document could not be read or its settings were refused.
    pub const OPEN_CONFIG: &str = "open_config";
    /// `open_store`: the secret could not be read.
    pub const OPEN_SECRET: &str = "open_secret";
    /// `open_store`: the client could not be built, or the directory could not be opened.
    pub const OPEN_CLIENT: &str = "open_client";
    /// `check`: the destination document was refused.
    pub const CHECK_CONFIG: &str = "check_config";
    /// `check`: the secret could not be read.
    pub const CHECK_SECRET: &str = "check_secret";
    /// `check`: the client could not be built, or the directory could not be opened.
    pub const CHECK_CLIENT: &str = "check_client";
    /// `check`: the write probe was refused.
    pub const CHECK_WRITE: &str = "check_write";

    /// Every step above, for the test that checks each is a closed label.
    #[cfg(test)]
    pub const ALL: [&str; 16] = [
        CONFIG,
        SECRET,
        CLIENT_DATA,
        CLIENT_PUBLICATION,
        CLIENT_CONTROL,
        STORE_OPEN,
        EVENTS_PREPARE,
        LEASE_POLICY,
        RUN,
        OPEN_CONFIG,
        OPEN_SECRET,
        OPEN_CLIENT,
        CHECK_CONFIG,
        CHECK_SECRET,
        CHECK_CLIENT,
        CHECK_WRITE,
    ];
}

/// Notes that `component` stopped at `step` with the registered `code`, and returns the code, for a
/// `map_err` that goes on with the bare code.
pub(crate) fn noted_code(
    component: &'static str,
    step: &'static str,
    code: &'static str,
) -> &'static str {
    note_code(component, step, code);
    code
}

/// Notes that `component` stopped at `step` with the registered `code`, and returns the refusal of
/// the run.
pub(crate) fn refused(
    component: &'static str,
    step: &'static str,
    code: &'static str,
) -> RunFailure {
    RunFailure::Execution(noted_code(component, step, code))
}

/// A `map_err` closure that notes `step` with the code of the failure it passes on.
pub(crate) fn noted(
    component: &'static str,
    step: &'static str,
) -> impl FnOnce(RunFailure) -> RunFailure {
    move |failure| {
        note_code(component, step, failure.safe_code());
        failure
    }
}

/// A `map_err` closure that notes `step` with the code of a commit-protocol error, and makes it
/// the run's failure.
pub(crate) fn noted_commit(
    component: &'static str,
    step: &'static str,
) -> impl FnOnce(CommitError) -> RunFailure {
    move |error| noted(component, step)(RunFailure::Commit(error))
}

#[cfg(test)]
#[path = "../tests/unit/failure.rs"]
mod tests;

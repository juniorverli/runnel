//! The environment variables the product reads, each defined once.
//!
//! Code reads a variable through its constant here, never through a quoted name. The variables are
//! documented in `docs/operations/deployment-contract.md`, and the test `deployment_contract` keeps
//! the page and this table equal. `ALL` lists every constant, so a test can check what holds for
//! the whole table.
//!
//! The variables a test run reads are listed too, because product code reads them: they stay
//! unset in a shipped build, and the table says where each is read.

/// The first characters of every variable the product reads. A variable of a companion executable
/// has its name after this prefix and its own word (`TRANSFORM_`, `ENRICH_`).
pub const PREFIX: &str = "RUNNEL_";

// --- The executables a command starts. ---

/// The absolute path of the `runnel` executable, for the tools that start it.
pub const BIN: &str = "RUNNEL_BIN";
/// The absolute path of the operations executable.
pub const OPS_BIN: &str = "RUNNEL_OPS_BIN";
/// The absolute path of the transform executable.
pub const TRANSFORM_BIN: &str = "RUNNEL_TRANSFORM_BIN";
/// The absolute path of the enrichment executable.
pub const ENRICH_BIN: &str = "RUNNEL_ENRICH_BIN";

// --- Logging, per executable. ---

/// The level of the structured events of `runnel` and `runnel-ops`.
pub const LOG_LEVEL: &str = "RUNNEL_LOG_LEVEL";
/// `1` to suppress progress and info events of `runnel` and `runnel-ops`.
pub const QUIET: &str = "RUNNEL_QUIET";
/// The level of the structured events of `runnel-transform`.
pub const TRANSFORM_LOG_LEVEL: &str = "RUNNEL_TRANSFORM_LOG_LEVEL";
/// `1` to suppress progress and info events of `runnel-transform`.
pub const TRANSFORM_QUIET: &str = "RUNNEL_TRANSFORM_QUIET";
/// The level of the structured events of `runnel-enrich`.
pub const ENRICH_LOG_LEVEL: &str = "RUNNEL_ENRICH_LOG_LEVEL";
/// `1` to suppress progress and info events of `runnel-enrich`.
pub const ENRICH_QUIET: &str = "RUNNEL_ENRICH_QUIET";

// --- Where state and configuration live. ---

/// The control bucket that a hosted run reads its control state from.
pub const CONTROL_BUCKET: &str = "RUNNEL_CONTROL_BUCKET";
/// The bucket that coordinates OAuth token rotation, when it is not the control bucket.
pub const OAUTH_COORDINATION_BUCKET: &str = "RUNNEL_OAUTH_COORDINATION_BUCKET";
/// The directory of a user's configuration and control mirror.
pub const CONFIG_DIR: &str = "RUNNEL_CONFIG_DIR";
/// A file of local secrets, for a run on a developer's machine.
pub const LOCAL_SECRETS_FILE: &str = "RUNNEL_LOCAL_SECRETS_FILE";
/// The address of the sources index `source pull` reads.
pub const SOURCES_URL: &str = "RUNNEL_SOURCES_URL";

// --- Pins an operator sets so a run uses the documents they approved. ---

/// The SHA-256 of the Pipeline document a run must use.
pub const PIPELINE_CONFIG_SHA256: &str = "RUNNEL_PIPELINE_CONFIG_SHA256";
/// The SHA-256 of the manifest a run must use.
pub const MANIFEST_SHA256: &str = "RUNNEL_MANIFEST_SHA256";
/// The SHA-256 of the Pipeline document the MCP server may run an enrichment of.
pub const ENRICH_MCP_PIPELINE_SHA256: &str = "RUNNEL_ENRICH_MCP_PIPELINE_SHA256";

// --- Resources of the instance. ---

/// The memory of the instance, in bytes.
pub const INSTANCE_MEMORY_BYTES: &str = "RUNNEL_INSTANCE_MEMORY_BYTES";
/// The directory a deduplication run spills to.
pub const DEDUP_SPILL_DIR: &str = "RUNNEL_DEDUP_SPILL_DIR";
/// The most bytes a deduplication run spills.
pub const DEDUP_SPILL_MAX_BYTES: &str = "RUNNEL_DEDUP_SPILL_MAX_BYTES";

// --- The token limit of the installation. ---

/// The tokens the installation may spend in a period.
pub const TOKEN_LIMIT: &str = "RUNNEL_TOKEN_LIMIT";
/// The period of [`TOKEN_LIMIT`].
pub const TOKEN_LIMIT_PERIOD: &str = "RUNNEL_TOKEN_LIMIT_PERIOD";
/// The ledger the installation's token use is recorded in.
pub const TOKEN_LEDGER: &str = "RUNNEL_TOKEN_LEDGER";

// --- Trace context, passed from a parent process to a child. ---

/// The W3C `traceparent` of the parent's span.
pub const TRACEPARENT: &str = "RUNNEL_TRACEPARENT";
/// The W3C `tracestate` of the parent's span.
pub const TRACESTATE: &str = "RUNNEL_TRACESTATE";

// --- The serve service. ---

/// The bearer token of `runnel serve`.
pub const SERVE_AUTH_TOKEN: &str = "RUNNEL_SERVE_AUTH_TOKEN";
/// The SHA-256 digest of the bearer token of `runnel serve`.
pub const SERVE_AUTH_TOKEN_SHA256: &str = "RUNNEL_SERVE_AUTH_TOKEN_SHA256";
/// The previous bearer token of `runnel serve`, accepted while the token is rotated.
pub const SERVE_AUTH_PREVIOUS_TOKEN: &str = "RUNNEL_SERVE_AUTH_PREVIOUS_TOKEN";
/// The digest of the previous bearer token of `runnel serve`.
pub const SERVE_AUTH_PREVIOUS_TOKEN_SHA256: &str = "RUNNEL_SERVE_AUTH_PREVIOUS_TOKEN_SHA256";
/// The name of the header that carries the bearer token of `runnel serve`.
pub const SERVE_AUTH_HEADER: &str = "RUNNEL_SERVE_AUTH_HEADER";
/// The bearer token of `runnel-transform serve`.
pub const TRANSFORM_SERVE_TOKEN: &str = "RUNNEL_TRANSFORM_SERVE_TOKEN";
/// The SHA-256 digest of the bearer token of `runnel-transform serve`.
pub const TRANSFORM_SERVE_TOKEN_SHA256: &str = "RUNNEL_TRANSFORM_SERVE_TOKEN_SHA256";
/// The previous bearer token of `runnel-transform serve`.
pub const TRANSFORM_SERVE_PREVIOUS_TOKEN: &str = "RUNNEL_TRANSFORM_SERVE_PREVIOUS_TOKEN";
/// The digest of the previous bearer token of `runnel-transform serve`.
pub const TRANSFORM_SERVE_PREVIOUS_TOKEN_SHA256: &str =
    "RUNNEL_TRANSFORM_SERVE_PREVIOUS_TOKEN_SHA256";
/// The name of the header that carries the bearer token of `runnel-transform serve`.
pub const TRANSFORM_SERVE_TOKEN_HEADER: &str = "RUNNEL_TRANSFORM_SERVE_TOKEN_HEADER";
/// The longest wait, in seconds, after a failed timed run.
pub const SERVE_FAILURE_BACKOFF_MAX_SECONDS: &str = "RUNNEL_SERVE_FAILURE_BACKOFF_MAX_SECONDS";

// --- A destination's own switch. ---

/// The one operation tag an operator confirms as quiescent when the crash recovery of a Databricks
/// destination cannot find a lost statement id.
pub const DATABRICKS_QUIESCENT_OPERATION: &str = "RUNNEL_DATABRICKS_QUIESCENT_OPERATION";

// --- Read by product code in a test run only. ---

/// The named crash point at which a test build stops the process.
pub const TEST_ABORT_AT: &str = "RUNNEL_TEST_ABORT_AT";
/// The named point at which a test build holds the process.
pub const TEST_HOLD_AT: &str = "RUNNEL_TEST_HOLD_AT";
/// The path of a PEM root certificate a debug build adds to its HTTPS client.
pub const TEST_CA_CERT: &str = "RUNNEL_TEST_CA_CERT";
/// Set to make a debug build's source client refuse private, loopback and metadata destinations.
pub const TEST_EGRESS_STRICT: &str = "RUNNEL_TEST_EGRESS_STRICT";

/// Every variable above, for tests of the whole table.
pub const ALL: &[&str] = &[
    BIN,
    OPS_BIN,
    TRANSFORM_BIN,
    ENRICH_BIN,
    LOG_LEVEL,
    QUIET,
    TRANSFORM_LOG_LEVEL,
    TRANSFORM_QUIET,
    ENRICH_LOG_LEVEL,
    ENRICH_QUIET,
    CONTROL_BUCKET,
    OAUTH_COORDINATION_BUCKET,
    CONFIG_DIR,
    LOCAL_SECRETS_FILE,
    SOURCES_URL,
    PIPELINE_CONFIG_SHA256,
    MANIFEST_SHA256,
    ENRICH_MCP_PIPELINE_SHA256,
    INSTANCE_MEMORY_BYTES,
    DEDUP_SPILL_DIR,
    DEDUP_SPILL_MAX_BYTES,
    TOKEN_LIMIT,
    TOKEN_LIMIT_PERIOD,
    TOKEN_LEDGER,
    TRACEPARENT,
    TRACESTATE,
    SERVE_AUTH_TOKEN,
    SERVE_AUTH_TOKEN_SHA256,
    SERVE_AUTH_PREVIOUS_TOKEN,
    SERVE_AUTH_PREVIOUS_TOKEN_SHA256,
    SERVE_AUTH_HEADER,
    TRANSFORM_SERVE_TOKEN,
    TRANSFORM_SERVE_TOKEN_SHA256,
    TRANSFORM_SERVE_PREVIOUS_TOKEN,
    TRANSFORM_SERVE_PREVIOUS_TOKEN_SHA256,
    TRANSFORM_SERVE_TOKEN_HEADER,
    SERVE_FAILURE_BACKOFF_MAX_SECONDS,
    DATABRICKS_QUIESCENT_OPERATION,
    TEST_ABORT_AT,
    TEST_HOLD_AT,
    TEST_CA_CERT,
    TEST_EGRESS_STRICT,
];

#[cfg(test)]
mod tests {
    use super::{ALL, PREFIX};
    use std::collections::BTreeSet;

    #[test]
    fn every_variable_starts_with_the_prefix_and_is_upper_case() {
        for name in ALL {
            assert!(name.starts_with(PREFIX), "{name} lacks the prefix");
            assert!(
                name.bytes()
                    .all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit() || byte == b'_'),
                "{name} holds a character an environment variable name should not"
            );
        }
    }

    #[test]
    fn no_variable_is_listed_twice() {
        let distinct: BTreeSet<&&str> = ALL.iter().collect();
        assert_eq!(distinct.len(), ALL.len());
    }
}

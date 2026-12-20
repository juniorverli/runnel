//! The egress policy of a process, shared by every binary that builds a client for a host an
//! operator names.

use crate::EgressPolicy;

/// The egress policy of this process: [`egress_policy`] with this build's debug flag and the test
/// hook `RUNNEL_TEST_EGRESS_STRICT` read from the environment. Every client that reaches an
/// operator-named host takes it.
pub fn current_egress_policy(allow_hosts: Vec<String>) -> EgressPolicy {
    egress_policy(
        allow_hosts,
        cfg!(debug_assertions),
        std::env::var_os(runnel_core::product::env::TEST_EGRESS_STRICT).is_some(),
    )
}

/// The egress policy of a source client. A release build is always strict, so it refuses a
/// private, loopback, link-local or metadata destination unless the connection names it. A debug
/// build checks nothing, so local fixtures run against loopback, unless `force_strict` (the test
/// hook `RUNNEL_TEST_EGRESS_STRICT`) is set.
pub fn egress_policy(
    allow_hosts: Vec<String>,
    debug_build: bool,
    force_strict: bool,
) -> EgressPolicy {
    if debug_build && !force_strict {
        EgressPolicy::permissive()
    } else {
        EgressPolicy::strict(allow_hosts)
    }
}

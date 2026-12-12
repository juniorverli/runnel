//! The Secret Manager reference rules, as data for the core's secret registry.
//!
//! A reference is `projects/{project}/secrets/{secret}/versions/{version}`. Secret Manager
//! names the project by number in the names it returns, even when a reference names it by
//! ID, so the project segment is the alias.

use runnel_core::secrets::{Segment, SlashPathSyntax, register_syntax};
use std::sync::Arc;

/// The Secret Manager reference syntax.
pub const SECRET_MANAGER_SYNTAX: SlashPathSyntax = SlashPathSyntax::new(
    "secret-manager",
    &[
        Segment::Literal("projects"),
        Segment::Any,
        Segment::Literal("secrets"),
        Segment::Any,
        Segment::Literal("versions"),
        Segment::Any,
    ],
    Some(1),
);

/// Register the Secret Manager syntax with the core. Idempotent.
pub fn register_secret_syntax() {
    register_syntax(Arc::new(SECRET_MANAGER_SYNTAX));
}

#[cfg(test)]
#[path = "../tests/unit/secret_syntax/tests.rs"]
mod tests;

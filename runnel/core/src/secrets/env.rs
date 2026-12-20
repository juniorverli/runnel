//! `env:NAME` references: a value read from the process environment at access time.
//!
//! Environment values are not versioned. Every read reports the version `env:NAME@1`, so a
//! change to the variable between attempts of one run is not detected.

use super::SecretSyntax;
use crate::execution::{ExecutionError, SecretValue};
use std::time::Duration;

const PREFIX: &str = "env:";
const RESOLVED_SUFFIX: &str = "@1";
const MAX_NAME_BYTES: usize = 128;
const MAX_VALUE_BYTES: usize = 65_536;

/// Variables that hold a serve bearer token or its digest. A document must never read them
/// through `env:`: the one who writes a Pipeline, Source or Destination is not the one who holds
/// the token.
pub const RESERVED_VARIABLES: [&str; 8] = [
    crate::product::env::SERVE_AUTH_TOKEN,
    crate::product::env::SERVE_AUTH_TOKEN_SHA256,
    crate::product::env::SERVE_AUTH_PREVIOUS_TOKEN,
    crate::product::env::SERVE_AUTH_PREVIOUS_TOKEN_SHA256,
    crate::product::env::TRANSFORM_SERVE_TOKEN,
    crate::product::env::TRANSFORM_SERVE_TOKEN_SHA256,
    crate::product::env::TRANSFORM_SERVE_PREVIOUS_TOKEN,
    crate::product::env::TRANSFORM_SERVE_PREVIOUS_TOKEN_SHA256,
];

/// Whether `text` is `env:NAME` or `env:NAME@1` with a `NAME` that holds a serve token. The
/// comparison ignores ASCII case, because Windows treats variable names that way.
pub fn names_reserved_variable(text: &str) -> bool {
    let name = text
        .strip_prefix(PREFIX)
        .map(|rest| rest.strip_suffix(RESOLVED_SUFFIX).unwrap_or(rest));
    name.is_some_and(|name| {
        RESERVED_VARIABLES
            .iter()
            .any(|reserved| reserved.eq_ignore_ascii_case(name))
    })
}

/// The variable name in `env:NAME`, or `None` when the name is not well-formed:
/// `[A-Za-z_][A-Za-z0-9_]{0,127}`, or when it names a reserved serve-token variable.
fn name_of(reference: &str) -> Option<&str> {
    let name = reference.strip_prefix(PREFIX)?;
    let mut bytes = name.bytes();
    let first = bytes.next()?;
    let well_formed = (first.is_ascii_alphabetic() || first == b'_')
        && name.len() <= MAX_NAME_BYTES
        && bytes.all(|byte| byte.is_ascii_alphanumeric() || byte == b'_');
    (well_formed && !names_reserved_variable(reference)).then_some(name)
}

/// The variable name in `env:NAME` or in its resolved form `env:NAME@1`.
fn variable_of(text: &str) -> Option<&str> {
    name_of(text).or_else(|| name_of(text.strip_suffix(RESOLVED_SUFFIX)?))
}

/// Reads `env:NAME` references. Stateless.
#[derive(Clone, Copy, Debug, Default)]
pub struct EnvSecrets;

impl EnvSecrets {
    /// Whether this backend owns `reference`. A malformed `env:` reference is owned here too,
    /// so it is refused here instead of reaching another backend.
    pub fn handles(reference: &str) -> bool {
        reference.starts_with(PREFIX)
    }

    /// Whether the variable `reference` names holds a non-empty value now. The value is not copied,
    /// kept or returned: this answers readiness, and an unset, empty or malformed reference is
    /// `false`.
    pub fn is_set(reference: &str) -> bool {
        name_of(reference).is_some_and(|name| std::env::var_os(name).is_some_and(|v| !v.is_empty()))
    }

    /// Read the variable named by `reference`. A zero `timeout` is a deadline failure. A missing,
    /// empty, non-Unicode or oversized value is a secret failure.
    pub fn access(
        &self,
        reference: &str,
        timeout: Duration,
    ) -> Result<SecretValue, ExecutionError> {
        if timeout.is_zero() {
            return Err(ExecutionError::Deadline);
        }
        let name = name_of(reference).ok_or(ExecutionError::Secret)?;
        let value = std::env::var(name).map_err(|_| ExecutionError::Secret)?;
        if value.is_empty() || value.len() > MAX_VALUE_BYTES {
            return Err(ExecutionError::Secret);
        }
        Ok(SecretValue {
            version: format!("{PREFIX}{name}{RESOLVED_SUFFIX}"),
            value,
        })
    }
}

/// The syntax of `env:NAME` and of its resolved form `env:NAME@1`. A pin never names an
/// explicit version here, because environment values are not versioned.
#[derive(Clone, Copy, Debug, Default)]
pub struct EnvSyntax;

impl SecretSyntax for EnvSyntax {
    fn name(&self) -> &'static str {
        "env"
    }

    fn parses(&self, text: &str) -> bool {
        variable_of(text).is_some()
    }

    fn is_pinned(&self, _reference: &str) -> bool {
        false
    }

    fn check_pin(&self, reference: &str, resolved: &str) -> bool {
        variable_of(reference)
            .is_some_and(|name| resolved == format!("{PREFIX}{name}{RESOLVED_SUFFIX}"))
    }

    fn secret_of(&self, reference: &str) -> String {
        reference.to_owned()
    }

    fn latest(&self, reference: &str) -> String {
        reference.to_owned()
    }
}

#[cfg(test)]
#[path = "../../tests/unit/secrets/env/tests.rs"]
mod tests;

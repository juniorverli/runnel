//! The AWS Secrets Manager reference rules, as data for the core's secret registry.
//!
//! A reference is `awssm:{region}/{secret}` for the current version of a secret, or
//! `awssm:{region}/{secret}#{version}` for one explicit version. `{region}` is an AWS region
//! code, `{secret}` is the name of the secret (letters, digits and `/_+=.@-`; an ARN is not a
//! reference), and `{version}` is the `VersionId` the service assigned: 32 to 64 hexadecimal
//! digits and hyphens. A value read reports the resolved reference, always with its version.

use runnel_core::secrets::{SecretSyntax, register_syntax};
use std::sync::Arc;

/// The text every reference starts with.
pub const PREFIX: &str = "awssm:";

const MAX_REGION_BYTES: usize = 32;
const MAX_NAME_BYTES: usize = 256;
const MIN_VERSION_BYTES: usize = 32;
const MAX_VERSION_BYTES: usize = 64;

/// The parts of a well-formed reference: the region, the secret name and the version when one is
/// named.
pub(crate) fn parts(text: &str) -> Option<(&str, &str, Option<&str>)> {
    let rest = text.strip_prefix(PREFIX)?;
    let (region, rest) = rest.split_once('/')?;
    let (name, version) = match rest.split_once('#') {
        Some((name, version)) => (name, Some(version)),
        None => (rest, None),
    };
    let region_ok = !region.is_empty()
        && region.len() <= MAX_REGION_BYTES
        && region.starts_with(|c: char| c.is_ascii_lowercase())
        && region.contains('-')
        && region
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-');
    let name_ok = !name.is_empty()
        && name.len() <= MAX_NAME_BYTES
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"/_+=.@-".contains(&b));
    let version_ok = version.is_none_or(|version| {
        (MIN_VERSION_BYTES..=MAX_VERSION_BYTES).contains(&version.len())
            && version.bytes().all(|b| b.is_ascii_hexdigit() || b == b'-')
    });
    (region_ok && name_ok && version_ok).then_some((region, name, version))
}

/// The resolved reference of a value read: the reference without a version, plus the version.
pub(crate) fn resolved(region: &str, name: &str, version: &str) -> String {
    format!("{PREFIX}{region}/{name}#{version}")
}

/// The AWS Secrets Manager reference syntax.
#[derive(Clone, Copy, Debug, Default)]
pub struct AwsSecretsSyntax;

/// The syntax, as a value.
pub const AWS_SECRETS_SYNTAX: AwsSecretsSyntax = AwsSecretsSyntax;

impl SecretSyntax for AwsSecretsSyntax {
    fn name(&self) -> &'static str {
        "aws-secrets-manager"
    }

    fn parses(&self, text: &str) -> bool {
        parts(text).is_some()
    }

    fn is_pinned(&self, reference: &str) -> bool {
        parts(reference).is_some_and(|(_, _, version)| version.is_some())
    }

    fn check_pin(&self, reference: &str, resolved: &str) -> bool {
        let Some((region, name, pinned)) = parts(reference) else {
            return false;
        };
        let Some((resolved_region, resolved_name, Some(version))) = parts(resolved) else {
            return false;
        };
        region == resolved_region
            && name == resolved_name
            && pinned.is_none_or(|pinned| pinned.eq_ignore_ascii_case(version))
    }

    fn secret_of(&self, reference: &str) -> String {
        parts(reference).map_or_else(
            || reference.to_owned(),
            |(region, name, _)| format!("{PREFIX}{region}/{name}"),
        )
    }

    fn latest(&self, reference: &str) -> String {
        self.secret_of(reference)
    }
}

/// Register the AWS Secrets Manager syntax with the core. Idempotent.
pub fn register_secret_syntax() {
    register_syntax(Arc::new(AWS_SECRETS_SYNTAX));
}

#[cfg(test)]
#[path = "../tests/unit/secret_syntax/tests.rs"]
mod tests;

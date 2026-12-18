//! AWS Secrets Manager for Runnel's secret references. A read-only backend: a reference names a
//! region, a secret and optionally one version, and the value is read with `GetSecretValue`
//! signed with AWS Signature Version 4. Errors never retain the answer of the service.
//!
//! - `aws_secrets`: the read, the version pin check and the closed failure classes.
//! - `secret_syntax`: the `awssm:` reference syntax.
mod aws_secrets;
mod secret_syntax;

pub use aws_secrets::AwsSecrets;
pub use secret_syntax::{AWS_SECRETS_SYNTAX, AwsSecretsSyntax, PREFIX, register_secret_syntax};

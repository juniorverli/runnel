//! Provider selection shared by `runnel` and `runnel-transform`: local and cloud secrets composition
//! plus the GCS loopback/default client factory. Local secrets retain the existing reference/pin
//! contract and never fall back to a cloud backend.
#[cfg(not(feature = "secrets"))]
use std::sync::Arc;
use std::{path::Path, time::Duration};

use runnel_core::execution::{
    ExecutionError, SecretClass, SecretPort, SecretValue, SecretWritePort,
};
use runnel_core::secrets::{EnvSecrets, LocalSecrets};
#[cfg(not(feature = "secrets"))]
use runnel_core::secrets::{Segment, SlashPathSyntax};
#[cfg(feature = "otel")]
use runnel_core::telemetry::secret_fetch;

/// The reference shape the local file accepts in a build without `gcp`. It is the Secret
/// Manager table under the same name, so file keys keep their meaning in that build.
#[cfg(not(feature = "secrets"))]
const LOCAL_FILE_SYNTAX: SlashPathSyntax = SlashPathSyntax::new(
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

/// Bounds the one environment read a preflight makes. Environment reads do not block.
const ENV_PREFLIGHT_TIMEOUT: Duration = Duration::from_secs(1);

/// The prefix of AWS Secrets Manager references. A build with `aws-secrets` reads them; any other
/// build has no route for them, and preflight refuses them.
const AWS_PREFIX: &str = "awssm:";

/// Registers the secret reference syntaxes for this build: environment references in every build,
/// plus Secret Manager references when `gcp` is compiled in (or local file syntax otherwise), and
/// AWS Secrets Manager references with `aws-secrets`. Idempotent.
pub fn register_secret_syntaxes() {
    #[cfg(feature = "aws-secrets")]
    runnel_aws_secrets::register_secret_syntax();
    #[cfg(feature = "secrets")]
    runnel_secret_manager::register_secret_syntax();
    #[cfg(not(feature = "secrets"))]
    runnel_core::secrets::register_syntax(Arc::new(LOCAL_FILE_SYNTAX));
    runnel_core::secrets::register_syntax(std::sync::Arc::new(runnel_core::secrets::EnvSyntax));
}

/// The secret port of a run. An environment reference goes to the environment, and every other
/// reference to the backend.
pub struct Secrets {
    backend: Backend,
    /// The AWS Secrets Manager reader, built when the first `awssm:` reference is read.
    #[cfg(feature = "aws-secrets")]
    aws: Option<Box<runnel_aws_secrets::AwsSecrets>>,
    /// Whether the last read was of an AWS reference, so that its failure is classed by the AWS
    /// reader that failed.
    #[cfg(feature = "aws-secrets")]
    aws_last: bool,
}

/// The backend that serves every reference the environment does not take.
enum Backend {
    #[cfg(feature = "secrets")]
    Cloud(Box<runnel_secret_manager::SecretManager>),
    Local(LocalSecrets),
    #[cfg(not(feature = "secrets"))]
    Unavailable,
}

impl Secrets {
    fn new(backend: Backend) -> Self {
        Self {
            backend,
            #[cfg(feature = "aws-secrets")]
            aws: None,
            #[cfg(feature = "aws-secrets")]
            aws_last: false,
        }
    }
}

/// Constructs the run's secret port from `RUNNEL_LOCAL_SECRETS_FILE` or the compiled cloud backend.
pub fn secrets() -> Result<Secrets, ExecutionError> {
    #[cfg(not(feature = "secrets"))]
    runnel_core::secrets::register_syntax(Arc::new(LOCAL_FILE_SYNTAX));
    if let Some(path) = std::env::var_os(runnel_core::product::env::LOCAL_SECRETS_FILE) {
        return LocalSecrets::read(Path::new(&path))
            .map(|entries| Secrets::new(Backend::Local(entries)));
    }
    #[cfg(feature = "secrets")]
    {
        Ok(Secrets::new(Backend::Cloud(Box::default())))
    }
    #[cfg(not(feature = "secrets"))]
    {
        Ok(Secrets::new(Backend::Unavailable))
    }
}

/// The secret port of an operator command, built when the first secret is asked for. A command
/// on a destination that needs none (an object store, a directory, a database file) never builds
/// a backend, so a missing or unreadable `RUNNEL_LOCAL_SECRETS_FILE` does not fail it.
#[derive(Default)]
pub struct LazySecrets {
    built: Option<Result<Secrets, ExecutionError>>,
}

impl SecretPort for LazySecrets {
    fn access(
        &mut self,
        reference: &str,
        timeout: Duration,
    ) -> Result<SecretValue, ExecutionError> {
        match self.built.get_or_insert_with(secrets) {
            Ok(secrets) => secrets.access(reference, timeout),
            Err(_) => {
                // No backend could be built, so the read never started.
                #[cfg(feature = "otel")]
                secret_fetch(Some(SecretClass::Unavailable));
                Err(ExecutionError::Secret)
            }
        }
    }

    fn failure_class(&self, error: &ExecutionError) -> SecretClass {
        match &self.built {
            Some(Ok(secrets)) => secrets.failure_class(error),
            _ => SecretClass::Unavailable,
        }
    }
}

/// Whether every environment reference in the plan names a variable that holds a value now.
fn env_references_present(plan: &runnel_core::execution::ExecutionPlan) -> bool {
    plan.secret_references()
        .values()
        .filter(|reference| EnvSecrets::handles(reference))
        .all(|reference| EnvSecrets.access(reference, ENV_PREFLIGHT_TIMEOUT).is_ok())
}

/// Whether the plan names no AWS Secrets Manager reference that this build cannot serve. A build
/// without `aws-secrets` has no AWS route, so such a reference would reach no backend.
fn aws_references_absent(plan: &runnel_core::execution::ExecutionPlan) -> bool {
    cfg!(feature = "aws-secrets")
        || plan
            .secret_references()
            .values()
            .all(|reference| !reference.starts_with(AWS_PREFIX))
}

impl Secrets {
    pub fn is_local(&self) -> bool {
        #[cfg(feature = "secrets")]
        if matches!(self.backend, Backend::Cloud(_)) {
            return false;
        }
        true
    }

    /// Local stores are validated before a run opens its destination. Cloud
    /// resolution retains the existing lazy access and rotation semantics.
    pub fn preflight(
        &self,
        plan: &runnel_core::execution::ExecutionPlan,
    ) -> Result<(), &'static str> {
        // An environment reference must name a variable that holds a value now, for every backend.
        if !env_references_present(plan) {
            return Err("RNL-SECRET-BACKEND-UNAVAILABLE");
        }
        if !aws_references_absent(plan) {
            return Err("RNL-SECRET-BACKEND-UNAVAILABLE");
        }
        #[cfg(feature = "secrets")]
        if matches!(self.backend, Backend::Cloud(_)) {
            return Ok(());
        }
        if plan.requires_secret_writer() {
            return Err("RNL-SECRET-WRITER-UNAVAILABLE");
        }
        match &self.backend {
            #[cfg(feature = "secrets")]
            Backend::Cloud(_) => Ok(()),
            Backend::Local(entries)
                if plan.secret_references().values().all(|reference| {
                    EnvSecrets::handles(reference) || entries.contains(reference)
                }) =>
            {
                Ok(())
            }
            #[cfg(not(feature = "secrets"))]
            Backend::Unavailable
                if plan
                    .secret_references()
                    .values()
                    .all(|reference| EnvSecrets::handles(reference)) =>
            {
                Ok(())
            }
            _ => Err("RNL-SECRET-BACKEND-UNAVAILABLE"),
        }
    }
}

impl Secrets {
    /// Whether `reference` can be served now, without reading a secret: its syntax is registered,
    /// an environment reference names a variable that holds a value, a local file holds the
    /// reference, and the cloud backend answers a metadata call within `timeout`. No payload is
    /// read, returned or logged. Used by the service's readiness answer.
    pub fn check_reference(
        &mut self,
        reference: &str,
        timeout: Duration,
    ) -> Result<(), ExecutionError> {
        if timeout.is_zero() {
            return Err(ExecutionError::Deadline);
        }
        if !runnel_core::secrets::reference_is_valid(reference) {
            return Err(ExecutionError::Secret);
        }
        if reference.starts_with(AWS_PREFIX) {
            #[cfg(feature = "aws-secrets")]
            return self
                .aws
                .get_or_insert_with(Box::default)
                .check_reference(reference);
            #[cfg(not(feature = "aws-secrets"))]
            return Err(ExecutionError::Secret);
        }
        if EnvSecrets::handles(reference) {
            return EnvSecrets::is_set(reference)
                .then_some(())
                .ok_or(ExecutionError::Secret);
        }
        match &mut self.backend {
            #[cfg(feature = "secrets")]
            Backend::Cloud(port) => port.check_version(reference, timeout),
            Backend::Local(secrets) => secrets
                .contains(reference)
                .then_some(())
                .ok_or(ExecutionError::Secret),
            #[cfg(not(feature = "secrets"))]
            Backend::Unavailable => Err(ExecutionError::Secret),
        }
    }
}

impl SecretPort for Secrets {
    fn access(
        &mut self,
        reference: &str,
        timeout: Duration,
    ) -> Result<SecretValue, ExecutionError> {
        let result = self.read(reference, timeout);
        // One count for each read, whichever backend answered: `ok`, or the closed class of the
        // failure. The reference, the secret and the store's text are never a label.
        #[cfg(feature = "otel")]
        secret_fetch(
            result
                .as_ref()
                .err()
                .map(|error| self.class_of_read(reference, error)),
        );
        result
    }

    fn writer(&mut self) -> Option<&mut dyn SecretWritePort> {
        match &mut self.backend {
            #[cfg(feature = "secrets")]
            Backend::Cloud(port) => port.writer(),
            _ => None,
        }
    }

    fn failure_class(&self, error: &ExecutionError) -> SecretClass {
        self.backend_class(error)
    }
}

impl Secrets {
    /// The class of a failed read of `reference`: a missing environment variable or local entry is
    /// `not_found`, and the cloud backend tells its own.
    #[cfg(feature = "otel")]
    fn class_of_read(&self, reference: &str, error: &ExecutionError) -> SecretClass {
        if !matches!(error, ExecutionError::Deadline) && EnvSecrets::handles(reference) {
            return SecretClass::NotFound;
        }
        self.backend_class(error)
    }

    fn backend_class(&self, error: &ExecutionError) -> SecretClass {
        if matches!(error, ExecutionError::Deadline) {
            return SecretClass::Deadline;
        }
        #[cfg(feature = "aws-secrets")]
        if self.aws_last {
            return self
                .aws
                .as_ref()
                .map_or(SecretClass::Unavailable, |aws| aws.failure_class(error));
        }
        match &self.backend {
            #[cfg(feature = "secrets")]
            Backend::Cloud(port) => port.failure_class(error),
            Backend::Local(_) => SecretClass::NotFound,
            #[cfg(not(feature = "secrets"))]
            Backend::Unavailable => SecretClass::Unavailable,
        }
    }

    fn read(&mut self, reference: &str, timeout: Duration) -> Result<SecretValue, ExecutionError> {
        if timeout.is_zero() {
            return Err(ExecutionError::Deadline);
        }
        #[cfg(feature = "aws-secrets")]
        {
            self.aws_last = reference.starts_with(AWS_PREFIX);
        }
        // Environment references go to the environment backend before any other backend.
        if EnvSecrets::handles(reference) {
            return EnvSecrets.access(reference, timeout);
        }
        // An AWS reference goes to the AWS reader, in a build that has one; a build without it has
        // no route for the reference, and no AWS call is made to resolve it.
        #[cfg(feature = "aws-secrets")]
        if self.aws_last {
            return self
                .aws
                .get_or_insert_with(Box::default)
                .access(reference, timeout);
        }
        #[cfg(not(feature = "aws-secrets"))]
        if reference.starts_with(AWS_PREFIX) {
            return Err(ExecutionError::Secret);
        }
        match &mut self.backend {
            #[cfg(feature = "secrets")]
            Backend::Cloud(port) => port.access(reference, timeout),
            Backend::Local(secrets) => secrets
                .get(reference)
                .cloned()
                .ok_or(ExecutionError::Secret),
            #[cfg(not(feature = "secrets"))]
            Backend::Unavailable => Err(ExecutionError::Secret),
        }
    }
}

/// The terminal-record prefix retained when the BigQuery adapter is compiled out.
pub const BIGQUERY_COMMIT_PREFIX: &str = "bigquery-commits";

/// Register an unavailable destination with the prefix used by its historical terminal records.
pub fn register_uncompiled_destination(
    destination_type: &'static str,
    feature: &'static str,
) -> Result<bool, runnel_core::destinations::RegistrationError> {
    let terminal_prefix = match destination_type {
        "bigquery" => Some(BIGQUERY_COMMIT_PREFIX),
        "databricks" => Some("databricks-commits"),
        "duckdb" => Some("duckdb-commits"),
        "mssql" => Some("mssql-commits"),
        "mysql" => Some("mysql-commits"),
        "postgres" => Some("postgres-commits"),
        _ => None,
    };
    runnel_core::destinations::register_not_compiled(destination_type, feature, terminal_prefix)
}

/// The GCS client of a run: the ADC client of the real endpoint, or with
/// `RUNNEL_GCS_LOOPBACK_ENDPOINT` set, a client bound to that loopback endpoint (test only).
#[cfg(feature = "gcs")]
pub fn gcs_client() -> Result<runnel_gcs_client::GoogleStorageClient, &'static str> {
    match std::env::var_os(runnel_gcp_auth::LOOPBACK_ENDPOINT_ENV) {
        None => gcs_client_from(None),
        Some(value) => gcs_client_from(Some(value.to_str().ok_or("gcs_endpoint_invalid")?)),
    }
}

/// [`gcs_client`] with the variable's value given. A value that is not a loopback endpoint is
/// refused: the real endpoint is never a fallback.
#[cfg(feature = "gcs")]
pub fn gcs_client_from(
    env: Option<&str>,
) -> Result<runnel_gcs_client::GoogleStorageClient, &'static str> {
    let Some(text) = env else {
        return Ok(runnel_gcs_client::GoogleStorageClient::default());
    };
    let endpoint = runnel_gcp_auth::loopback_endpoint(text).ok_or("gcs_endpoint_invalid")?;
    let client = runnel_gcs_client::GoogleStorageClient::loopback(&endpoint)
        .map_err(|_| "gcs_client_unavailable")?;
    eprintln!(r#"{{"severity":"WARNING","message":"runnel_gcs_loopback_endpoint_active"}}"#);
    Ok(client)
}

#[cfg(all(test, feature = "otel"))]
#[path = "../tests/unit/composition/secret_fetch_tests.rs"]
mod secret_fetch_tests;

#[cfg(all(test, feature = "gcs"))]
#[path = "../tests/unit/composition/gcs_tests.rs"]
mod gcs_tests;

#[cfg(test)]
#[path = "../tests/unit/composition/tests.rs"]
mod tests;

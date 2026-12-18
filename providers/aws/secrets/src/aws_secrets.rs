//! AWS Secrets Manager access with pinned versions. One `GetSecretValue` call for each
//! reference, signed with AWS Signature Version 4 and never retried. Only a closed class of
//! failure leaves this module: the answer of the service, its message and its request id are
//! never read into an error.
use crate::secret_syntax::{AWS_SECRETS_SYNTAX, parts, resolved};
use chrono::Utc;
use runnel_core::execution::{ExecutionError, SecretClass, SecretPort, SecretValue};
use runnel_core::secrets::SecretSyntax;
use runnel_http::{EgressPolicy, HardenedOptions, hardened_blocking_client};
use runnel_s3_client::credentials::{CredentialsProvider, DefaultCredentialsChain};
use runnel_s3_client::sigv4::{SigV4Input, sha256_hex, sign_request};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    io::Read,
    sync::Arc,
    time::{Duration, Instant},
};

/// The service name AWS Signature Version 4 scopes a Secrets Manager request to.
const SERVICE: &str = "secretsmanager";

/// The largest `SecretString` Secrets Manager stores, and the largest Runnel reads back.
const MAX_PAYLOAD_BYTES: usize = 65_536;

/// The largest answer read: a payload at its limit, escaped, and the fields around it.
const MAX_ANSWER_BYTES: usize = 4 * MAX_PAYLOAD_BYTES;

/// A failed call: the value-free error the port answers with, and the closed class it is told by.
type Failure = (ExecutionError, SecretClass);

fn failure(class: SecretClass) -> Failure {
    (ExecutionError::Secret, class)
}

fn deadline() -> Failure {
    (ExecutionError::Deadline, SecretClass::Deadline)
}

/// The class of an answer that was not a success, from its status and its error type alone. The
/// message of the answer is never read.
fn classify(status: u16, error_type: Option<&str>) -> SecretClass {
    match error_type {
        Some("ResourceNotFoundException" | "InvalidRequestException") => SecretClass::NotFound,
        Some(
            "AccessDeniedException"
            | "UnrecognizedClientException"
            | "InvalidSignatureException"
            | "InvalidClientTokenId"
            | "SignatureDoesNotMatch"
            | "MissingAuthenticationToken"
            | "ExpiredTokenException"
            | "ExpiredToken"
            | "DecryptionFailure",
        ) => SecretClass::Denied,
        Some(_) => SecretClass::Unavailable,
        None => match status {
            401 | 403 => SecretClass::Denied,
            404 => SecretClass::NotFound,
            408 | 504 => SecretClass::Deadline,
            _ => SecretClass::Unavailable,
        },
    }
}

/// The error type an answer names, without its namespace or its trailing URL: AWS writes it as
/// `ResourceNotFoundException` or `com.amazonaws.secretsmanager#ResourceNotFoundException`.
fn error_type(body: &[u8]) -> Option<String> {
    let value: Value = serde_json::from_slice(body).ok()?;
    let text = value.get("__type")?.as_str()?;
    let name = text.rsplit('#').next()?.split(':').next()?;
    (!name.is_empty() && name.len() <= 64 && name.bytes().all(|byte| byte.is_ascii_alphanumeric()))
        .then(|| name.to_owned())
}

/// AWS Secrets Manager as a secret backend: a read-only [`SecretPort`].
pub struct AwsSecrets {
    credentials: Arc<dyn CredentialsProvider>,
    /// A loopback endpoint of a test double, over plain HTTP. `None` for the real service.
    loopback: Option<String>,
    client: Option<reqwest::blocking::Client>,
    cache: BTreeMap<String, SecretValue>,
    /// The class of the last call that failed, for [`SecretPort::failure_class`]. Cleared when a
    /// call starts. It holds a closed class only, never an answer of the service.
    failure: Option<SecretClass>,
}

impl Default for AwsSecrets {
    fn default() -> Self {
        Self::with_credentials(Arc::new(DefaultCredentialsChain))
    }
}

impl AwsSecrets {
    /// A backend that resolves its credentials with `credentials` when a secret is first read.
    pub fn with_credentials(credentials: Arc<dyn CredentialsProvider>) -> Self {
        Self {
            credentials,
            loopback: None,
            client: None,
            cache: BTreeMap::new(),
            failure: None,
        }
    }

    /// A backend over a loopback test double at `endpoint` (`http://127.0.0.1:PORT`). Any other
    /// address is refused.
    pub fn loopback(
        endpoint: &str,
        credentials: Arc<dyn CredentialsProvider>,
    ) -> Result<Self, ExecutionError> {
        let url = url::Url::parse(endpoint).map_err(|_| ExecutionError::Http)?;
        let is_loopback = url.scheme() == "http"
            && matches!(
                url.host_str(),
                Some("127.0.0.1" | "localhost" | "[::1]" | "::1")
            );
        if !is_loopback {
            return Err(ExecutionError::Http);
        }
        let mut secrets = Self::with_credentials(credentials);
        secrets.loopback = Some(endpoint.trim_end_matches('/').to_owned());
        Ok(secrets)
    }

    /// Whether `reference` can be served now, without reading a secret: it is well formed and
    /// the credentials resolve. No call is made to the service and no value is read.
    pub fn check_reference(&mut self, reference: &str) -> Result<(), ExecutionError> {
        self.failure = None;
        if parts(reference).is_none() {
            return Err(self.note(failure(SecretClass::Invalid)));
        }
        self.credentials
            .credentials()
            .map(|_| ())
            .map_err(|_| self.note(failure(SecretClass::Denied)))
    }

    fn note(&mut self, (error, class): Failure) -> ExecutionError {
        self.failure = Some(class);
        error
    }

    fn client(&mut self) -> Result<&reqwest::blocking::Client, Failure> {
        if self.client.is_none() {
            let loopback = self.loopback.is_some();
            let client = hardened_blocking_client(&HardenedOptions {
                https_only: !loopback,
                never_retry: true,
                egress: Some(if loopback {
                    EgressPolicy::permissive()
                } else {
                    EgressPolicy::strict(Vec::new())
                }),
                ..HardenedOptions::https()
            })
            .map_err(|_| failure(SecretClass::Unavailable))?;
            self.client = Some(client);
        }
        self.client
            .as_ref()
            .ok_or_else(|| failure(SecretClass::Unavailable))
    }

    /// One `GetSecretValue` call: the value and the reference that names exactly what was read.
    fn fetch(
        &mut self,
        reference: &str,
        timeout: Duration,
        started: Instant,
    ) -> Result<SecretValue, Failure> {
        let (region, name, pinned) =
            parts(reference).ok_or_else(|| failure(SecretClass::Invalid))?;
        let credentials = self
            .credentials
            .credentials()
            .map_err(|_| failure(SecretClass::Denied))?;
        let endpoint = self
            .loopback
            .clone()
            .unwrap_or_else(|| format!("https://{SERVICE}.{region}.amazonaws.com"));
        let host = url::Url::parse(&endpoint)
            .ok()
            .and_then(|url| {
                url.host_str().map(|host| match url.port() {
                    Some(port) => format!("{host}:{port}"),
                    None => host.to_owned(),
                })
            })
            .ok_or_else(|| failure(SecretClass::Unavailable))?;
        let mut request = json!({"SecretId": name});
        if let Some(version) = pinned {
            request["VersionId"] = json!(version);
        }
        let body = serde_json::to_vec(&request).map_err(|_| failure(SecretClass::Invalid))?;
        let amz_date = Utc::now().format("%Y%m%dT%H%M%SZ").to_string();
        let payload_hash = sha256_hex(&body);
        let mut headers = BTreeMap::new();
        headers.insert(
            "content-type".to_owned(),
            "application/x-amz-json-1.1".to_owned(),
        );
        headers.insert("host".to_owned(), host);
        headers.insert("x-amz-date".to_owned(), amz_date.clone());
        headers.insert(
            "x-amz-target".to_owned(),
            "secretsmanager.GetSecretValue".to_owned(),
        );
        if let Some(token) = &credentials.session_token {
            headers.insert("x-amz-security-token".to_owned(), token.clone());
        }
        let authorization = sign_request(&SigV4Input {
            method: "POST",
            canonical_uri: "/",
            query_params: &[],
            headers: &headers,
            payload_hash: &payload_hash,
            amz_date: &amz_date,
            region,
            service: SERVICE,
            access_key_id: &credentials.access_key_id,
            secret_access_key: &credentials.secret_access_key,
        });
        let left = timeout
            .checked_sub(started.elapsed())
            .filter(|left| !left.is_zero())
            .ok_or_else(deadline)?;
        let client = self.client()?;
        let mut call = client.post(format!("{endpoint}/")).timeout(left);
        for (key, value) in &headers {
            if key != "host" {
                call = call.header(key.as_str(), value.as_str());
            }
        }
        let response = call
            .header("authorization", authorization)
            .body(body)
            .send()
            .map_err(|error| {
                if error.is_timeout() {
                    deadline()
                } else {
                    failure(SecretClass::Unavailable)
                }
            })?;
        let status = response.status().as_u16();
        let mut answer = Vec::new();
        response
            .take(MAX_ANSWER_BYTES as u64 + 1)
            .read_to_end(&mut answer)
            .map_err(|_| failure(SecretClass::Unavailable))?;
        if answer.len() > MAX_ANSWER_BYTES {
            return Err(failure(SecretClass::Invalid));
        }
        if status != 200 {
            return Err(failure(classify(status, error_type(&answer).as_deref())));
        }
        decode(&answer, reference, region, name)
    }
}

/// The value of a successful answer, when it is one this port accepts: a text secret of at most
/// 64 KiB that names the version it is, and that version is the pinned one when a pin was given.
fn decode(
    answer: &[u8],
    reference: &str,
    region: &str,
    name: &str,
) -> Result<SecretValue, Failure> {
    let invalid = || failure(SecretClass::Invalid);
    let answer: Value = serde_json::from_slice(answer).map_err(|_| invalid())?;
    let value = answer
        .get("SecretString")
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty() && value.len() <= MAX_PAYLOAD_BYTES)
        .ok_or_else(invalid)?;
    let version = answer
        .get("VersionId")
        .and_then(Value::as_str)
        .ok_or_else(invalid)?;
    let version = resolved(region, name, version);
    if !AWS_SECRETS_SYNTAX.parses(&version) || !AWS_SECRETS_SYNTAX.check_pin(reference, &version) {
        return Err(invalid());
    }
    Ok(SecretValue {
        version,
        value: value.to_owned(),
    })
}

impl SecretPort for AwsSecrets {
    fn access(&mut self, resource: &str, timeout: Duration) -> Result<SecretValue, ExecutionError> {
        self.failure = None;
        if timeout.is_zero() {
            return Err(ExecutionError::Deadline);
        }
        if let Some(value) = self.cache.get(resource) {
            return Ok(value.clone());
        }
        let value = self
            .fetch(resource, timeout, Instant::now())
            .map_err(|fail| self.note(fail))?;
        self.cache.insert(resource.to_owned(), value.clone());
        self.cache.insert(value.version.clone(), value.clone());
        Ok(value)
    }

    fn failure_class(&self, error: &ExecutionError) -> SecretClass {
        match error {
            ExecutionError::Deadline => SecretClass::Deadline,
            _ => self.failure.unwrap_or(SecretClass::Unavailable),
        }
    }
}

#[cfg(test)]
#[path = "../tests/unit/aws_secrets/tests.rs"]
mod tests;

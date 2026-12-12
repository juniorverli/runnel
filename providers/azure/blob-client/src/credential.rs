//! How requests to the Blob service are authorized: Shared Key signing, a shared access signature,
//! or a Microsoft Entra ID bearer token. The Entra ID sources are small providers: workload
//! identity for Kubernetes (a federated token file), and the instance metadata service for a
//! managed identity.
use base64::Engine as _;
use runnel_core::execution::ExecutionError;
use std::path::PathBuf;
use std::time::{Duration, Instant};

/// The Entra ID scope of the Azure Storage data plane.
const STORAGE_SCOPE: &str = "https://storage.azure.com/.default";
/// The Entra ID resource of the Azure Storage data plane, for the metadata service.
const STORAGE_RESOURCE: &str = "https://storage.azure.com/";
/// The instance metadata service's token endpoint. It answers only on this link-local address and
/// only over plain HTTP; the address is fixed and never read from configuration.
const IMDS_TOKEN_URL: &str = "http://169.254.169.254/metadata/identity/oauth2/token";
const IMDS_API_VERSION: &str = "2018-02-01";
/// The default Entra ID authority, when `AZURE_AUTHORITY_HOST` is not set.
const DEFAULT_AUTHORITY: &str = "https://login.microsoftonline.com";
/// A cached token is renewed this long before it expires.
const RENEW_BEFORE_EXPIRY: Duration = Duration::from_secs(300);
const CLIENT_ASSERTION_TYPE: &str = "urn:ietf:params:oauth:client-assertion-type:jwt-bearer";
/// The largest token response read, in bytes.
const MAX_TOKEN_RESPONSE_BYTES: usize = 64 * 1024;

/// A source of bearer tokens for the Blob service.
pub trait TokenSource: Send {
    /// A token valid for longer than the renewal margin. A failure returns `Secret` without the
    /// text of the response, which can contain a token.
    fn access_token(&mut self, timeout: Duration) -> Result<String, ExecutionError>;
}

/// The credential a client signs or authorizes its requests with.
pub enum BlobCredential {
    /// The account key, decoded from its base64 form. Requests carry an `Authorization` header.
    SharedKey { account: String, key: Vec<u8> },
    /// A shared access signature: its query string (`sv=...&sig=...`), appended to each URL.
    SharedAccessSignature(String),
    /// A Microsoft Entra ID bearer token from a token source.
    Token(Box<dyn TokenSource>),
}

impl BlobCredential {
    /// A Shared Key credential from the account's base64 key.
    ///
    /// # Errors
    /// `Configuration` when the key is not base64 or the account name is not valid.
    pub fn shared_key(account: &str, key_base64: &str) -> Result<Self, ExecutionError> {
        if !crate::endpoint::valid_account_name(account) {
            return Err(ExecutionError::Configuration);
        }
        let key = base64::engine::general_purpose::STANDARD
            .decode(key_base64.trim())
            .map_err(|_| ExecutionError::Configuration)?;
        if key.is_empty() {
            return Err(ExecutionError::Configuration);
        }
        Ok(Self::SharedKey {
            account: account.to_owned(),
            key,
        })
    }

    /// A shared access signature from its query string. A leading `?` is removed. The string must
    /// carry a signature (`sig=`) and no whitespace or control characters.
    ///
    /// # Errors
    /// `Configuration` when the query is empty, has no `sig=` parameter or contains a control character.
    pub fn shared_access_signature(query: &str) -> Result<Self, ExecutionError> {
        let query = query.trim().trim_start_matches('?');
        let has_signature = query.split('&').any(|pair| pair.starts_with("sig="));
        if !has_signature
            || query
                .chars()
                .any(|character| character.is_control() || character == ' ')
        {
            return Err(ExecutionError::Configuration);
        }
        Ok(Self::SharedAccessSignature(query.to_owned()))
    }
}

/// A cached token and when it stops being usable without renewal.
struct CachedToken {
    token: String,
    renew_at: Instant,
}

fn cached(cache: &Option<CachedToken>) -> Option<String> {
    cache
        .as_ref()
        .filter(|entry| Instant::now() < entry.renew_at)
        .map(|entry| entry.token.clone())
}

/// The token and lifetime of a token endpoint's JSON response. `expires_in` is a number or a string.
fn parse_token_response(body: &[u8]) -> Result<(String, Duration), ExecutionError> {
    if body.len() > MAX_TOKEN_RESPONSE_BYTES {
        return Err(ExecutionError::Response);
    }
    let value: serde_json::Value =
        serde_json::from_slice(body).map_err(|_| ExecutionError::Response)?;
    let token = value
        .get("access_token")
        .and_then(serde_json::Value::as_str)
        .filter(|token| !token.is_empty())
        .ok_or(ExecutionError::Response)?;
    let lifetime = match value.get("expires_in") {
        Some(serde_json::Value::Number(number)) => number.as_u64(),
        Some(serde_json::Value::String(text)) => text.parse::<u64>().ok(),
        _ => None,
    }
    .ok_or(ExecutionError::Response)?;
    Ok((token.to_owned(), Duration::from_secs(lifetime)))
}

/// Percent-encodes one form or query value.
fn form_value(value: &str) -> String {
    crate::endpoint::percent_encode(value, false)
}

/// A client for an HTTPS token endpoint, which refuses redirects and never reads the proxy
/// environment.
fn https_client() -> Result<reqwest::blocking::Client, ExecutionError> {
    runnel_http::hardened_blocking_client(&runnel_http::HardenedOptions::https())
        .map_err(|_| ExecutionError::Secret)
}

/// Workload identity for Kubernetes: the service account's projected token is exchanged for a
/// Microsoft Entra ID token with a client assertion.
pub struct WorkloadIdentity {
    token_file: PathBuf,
    client_id: String,
    tenant_id: String,
    authority: String,
    client: reqwest::blocking::Client,
    cache: Option<CachedToken>,
}

impl WorkloadIdentity {
    /// Reads `AZURE_FEDERATED_TOKEN_FILE`, `AZURE_CLIENT_ID` and `AZURE_TENANT_ID`, as the Azure
    /// workload identity webhook sets them, and `AZURE_AUTHORITY_HOST` when it is set.
    ///
    /// # Errors
    /// `Secret` when a required variable is missing, or the authority is not an HTTPS origin.
    pub fn from_environment() -> Result<Self, ExecutionError> {
        let variable = |name: &str| std::env::var(name).ok().filter(|value| !value.is_empty());
        let token_file = variable("AZURE_FEDERATED_TOKEN_FILE").ok_or(ExecutionError::Secret)?;
        let client_id = variable("AZURE_CLIENT_ID").ok_or(ExecutionError::Secret)?;
        let tenant_id = variable("AZURE_TENANT_ID").ok_or(ExecutionError::Secret)?;
        let authority =
            variable("AZURE_AUTHORITY_HOST").unwrap_or_else(|| DEFAULT_AUTHORITY.into());
        Self::with_parts(PathBuf::from(token_file), client_id, tenant_id, authority)
    }

    /// The provider over explicit parts. `authority` must be an `https` origin.
    ///
    /// # Errors
    /// `Secret` when the authority is not an `https` origin or the client cannot be built.
    pub fn with_parts(
        token_file: PathBuf,
        client_id: String,
        tenant_id: String,
        authority: String,
    ) -> Result<Self, ExecutionError> {
        if !authority.starts_with("https://") || authority.len() > 256 {
            return Err(ExecutionError::Secret);
        }
        Ok(Self {
            token_file,
            client_id,
            tenant_id,
            authority: authority.trim_end_matches('/').to_owned(),
            client: https_client()?,
            cache: None,
        })
    }
}

impl TokenSource for WorkloadIdentity {
    fn access_token(&mut self, timeout: Duration) -> Result<String, ExecutionError> {
        if let Some(token) = cached(&self.cache) {
            return Ok(token);
        }
        if timeout.is_zero() {
            return Err(ExecutionError::Deadline);
        }
        // The projected token is read on each exchange, because the kubelet rotates it.
        let assertion =
            std::fs::read_to_string(&self.token_file).map_err(|_| ExecutionError::Secret)?;
        let body = [
            ("client_id", self.client_id.as_str()),
            ("scope", STORAGE_SCOPE),
            ("grant_type", "client_credentials"),
            ("client_assertion_type", CLIENT_ASSERTION_TYPE),
            ("client_assertion", assertion.trim()),
        ]
        .iter()
        .map(|(name, value)| format!("{name}={}", form_value(value)))
        .collect::<Vec<_>>()
        .join("&");
        let url = format!("{}/{}/oauth2/v2.0/token", self.authority, self.tenant_id);
        let response = self
            .client
            .post(url)
            .timeout(timeout)
            .header(
                reqwest::header::CONTENT_TYPE,
                "application/x-www-form-urlencoded",
            )
            .body(body)
            .send()
            .map_err(|_| ExecutionError::Http)?;
        if !response.status().is_success() {
            return Err(ExecutionError::Secret);
        }
        let bytes = read_bounded(response)?;
        let (token, lifetime) = parse_token_response(&bytes)?;
        self.cache = Some(CachedToken {
            token: token.clone(),
            renew_at: Instant::now() + lifetime.saturating_sub(RENEW_BEFORE_EXPIRY),
        });
        Ok(token)
    }
}

/// A managed identity of this host, from the instance metadata service.
pub struct ManagedIdentity {
    client_id: Option<String>,
    client: reqwest::blocking::Client,
    cache: Option<CachedToken>,
}

impl ManagedIdentity {
    /// The system-assigned identity of the host, or the user-assigned one named by `client_id`.
    ///
    /// # Errors
    /// `Secret` when the client cannot be built.
    pub fn new(client_id: Option<String>) -> Result<Self, ExecutionError> {
        // The metadata service is plain HTTP on a link-local address. This client only ever
        // requests that one fixed URL, so the HTTPS-only rule is relaxed for it alone.
        let options = runnel_http::HardenedOptions {
            https_only: false,
            ..runnel_http::HardenedOptions::https()
        };
        let client =
            runnel_http::hardened_blocking_client(&options).map_err(|_| ExecutionError::Secret)?;
        Ok(Self {
            client_id,
            client,
            cache: None,
        })
    }
}

impl TokenSource for ManagedIdentity {
    fn access_token(&mut self, timeout: Duration) -> Result<String, ExecutionError> {
        if let Some(token) = cached(&self.cache) {
            return Ok(token);
        }
        if timeout.is_zero() {
            return Err(ExecutionError::Deadline);
        }
        let mut url = format!(
            "{IMDS_TOKEN_URL}?api-version={IMDS_API_VERSION}&resource={}",
            form_value(STORAGE_RESOURCE)
        );
        if let Some(client_id) = &self.client_id {
            url.push_str("&client_id=");
            url.push_str(&form_value(client_id));
        }
        let response = self
            .client
            .get(url)
            .timeout(timeout)
            .header("Metadata", "true")
            .send()
            .map_err(|_| ExecutionError::Http)?;
        if !response.status().is_success() {
            return Err(ExecutionError::Secret);
        }
        let bytes = read_bounded(response)?;
        let (token, lifetime) = parse_token_response(&bytes)?;
        self.cache = Some(CachedToken {
            token: token.clone(),
            renew_at: Instant::now() + lifetime.saturating_sub(RENEW_BEFORE_EXPIRY),
        });
        Ok(token)
    }
}

/// The body of a token response, read up to its bound. A longer body is refused.
fn read_bounded(response: reqwest::blocking::Response) -> Result<Vec<u8>, ExecutionError> {
    use std::io::Read;
    let mut bytes = Vec::new();
    response
        .take((MAX_TOKEN_RESPONSE_BYTES + 1) as u64)
        .read_to_end(&mut bytes)
        .map_err(|_| ExecutionError::Http)?;
    if bytes.len() > MAX_TOKEN_RESPONSE_BYTES {
        return Err(ExecutionError::Response);
    }
    Ok(bytes)
}

#[cfg(test)]
#[path = "../tests/unit/credential.rs"]
mod tests;

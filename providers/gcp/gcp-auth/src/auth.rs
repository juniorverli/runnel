//! Google OAuth access tokens for the Google REST adapters, from ADC or an
//! injected token port.
use crate::lazy_runtime::LazyRuntime;
use google_cloud_auth::credentials::{AccessTokenCredentials, Builder as CredentialsBuilder};
use std::time::Duration;

/// A short-lived Google OAuth token. Debug output is always redacted.
#[derive(Clone)]
pub struct GoogleAccessToken(pub(crate) String);

/// Compatibility alias for BigQuery callers.
pub type BigQueryAccessToken = GoogleAccessToken;

impl GoogleAccessToken {
    /// Wrap a token obtained by an injected credential provider. Invalid or
    /// empty values are rejected before they can reach an HTTP authorization
    /// header.
    pub fn from_value(value: impl Into<String>) -> Result<Self, GoogleAuthError> {
        let value = value.into();
        if value.is_empty()
            || value.len() > 8_192
            || !value
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || b"-._~+/=".contains(&byte))
        {
            return Err(GoogleAuthError::Credentials);
        }
        Ok(Self(value))
    }

    pub fn expose_to_authorization_header(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Debug for GoogleAccessToken {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("GoogleAccessToken([redacted])")
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GoogleAuthError {
    Deadline,
    Credentials,
}

/// The BigQuery adapter's name for the shared token port.
pub use GoogleTokenPort as BigQueryTokenPort;

/// The BigQuery adapter's name for the shared credential error.
pub type BigQueryAuthError = GoogleAuthError;

/// Auth boundary used by the BigQuery REST adapter. Production uses Google's
/// official ADC implementation; tests and alternate runtimes can inject a
/// token port without contacting Google.
pub trait GoogleTokenPort {
    fn access_token(&mut self, timeout: Duration) -> Result<GoogleAccessToken, GoogleAuthError>;
}

/// The OAuth scope the BigQuery adapter requests.
pub const BIGQUERY_SCOPE: &str = "https://www.googleapis.com/auth/bigquery";

/// Application Default Credentials for one set of OAuth scopes. Every Google adapter that needs a
/// bearer token shares this type; the caller chooses its scopes.
pub struct GoogleAdcTokenProvider {
    runtime: LazyRuntime,
    credentials: Option<AccessTokenCredentials>,
    scopes: &'static [&'static str],
}

impl GoogleAdcTokenProvider {
    pub fn with_scopes(scopes: &'static [&'static str]) -> Self {
        Self {
            runtime: LazyRuntime::default(),
            credentials: None,
            scopes,
        }
    }
}

impl Default for GoogleAdcTokenProvider {
    fn default() -> Self {
        Self::with_scopes(&[BIGQUERY_SCOPE])
    }
}

impl GoogleTokenPort for GoogleAdcTokenProvider {
    fn access_token(&mut self, timeout: Duration) -> Result<GoogleAccessToken, GoogleAuthError> {
        if timeout.is_zero() {
            return Err(GoogleAuthError::Deadline);
        }
        let runtime = self
            .runtime
            .get()
            .map_err(|_| GoogleAuthError::Credentials)?;
        let token = runtime.block_on(async {
            tokio::time::timeout(timeout, async {
                if self.credentials.is_none() {
                    self.credentials = Some(
                        CredentialsBuilder::default()
                            .with_scopes(self.scopes.iter().copied())
                            .build_access_token_credentials()
                            .map_err(|_| GoogleAuthError::Credentials)?,
                    );
                }
                self.credentials
                    .as_ref()
                    .ok_or(GoogleAuthError::Credentials)?
                    .access_token()
                    .await
                    .map_err(|_| GoogleAuthError::Credentials)
            })
            .await
            .map_err(|_| GoogleAuthError::Deadline)?
        })?;
        if token.token.is_empty() {
            return Err(GoogleAuthError::Credentials);
        }
        GoogleAccessToken::from_value(token.token)
    }
}

#[cfg(test)]
#[path = "../tests/unit/tests.rs"]
mod tests;

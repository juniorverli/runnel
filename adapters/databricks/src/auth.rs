//! Credentials of the SQL API: a personal access token, or an OAuth client-credentials token that
//! is exchanged for a bearer token and reused until shortly before it expires.

use std::{
    collections::BTreeMap,
    time::{Duration, Instant},
};

use reqwest::blocking::Client;
use runnel_core::execution::{DestinationSecretPin, SecretPort, resolve_destination_secret};
use serde::Deserialize;

use crate::control::{Config, Credentials};
use crate::sql_api::{SqlApi, SqlError, read_json};

/// The bearer-token source of one client.
pub(crate) enum Auth {
    Pat(String),
    OAuth {
        id: String,
        secret: String,
        token: Option<(String, Instant)>,
    },
}

#[derive(Deserialize)]
struct Token {
    access_token: String,
    expires_in: u64,
    token_type: String,
}

/// Longest token lifetime the client accepts. A longer lifetime is cut to this.
const MAX_TOKEN_SECONDS: u64 = 86_400;
/// Time before expiry at which a token is renewed.
const RENEW_MARGIN_SECONDS: u64 = 30;

impl Auth {
    /// The bearer token for the next request. An OAuth token is exchanged when none is held or
    /// the held one is near expiry.
    pub(crate) fn bearer(
        &mut self,
        client: &Client,
        host: &url::Url,
        timeout: Duration,
    ) -> Result<&str, SqlError> {
        match self {
            Self::Pat(token) => Ok(token.as_str()),
            Self::OAuth { id, secret, token } => {
                let expired = token
                    .as_ref()
                    .is_none_or(|(_, expires)| Instant::now() >= *expires);
                if expired {
                    *token = Some(exchange(client, host, id, secret, timeout)?);
                }
                token
                    .as_ref()
                    .map(|(value, _)| value.as_str())
                    .ok_or(SqlError::Authentication)
            }
        }
    }
}

/// One client-credentials exchange at the workspace's token endpoint.
fn exchange(
    client: &Client,
    host: &url::Url,
    id: &str,
    secret: &str,
    timeout: Duration,
) -> Result<(String, Instant), SqlError> {
    let form: String = url::form_urlencoded::Serializer::new(String::new())
        .append_pair("grant_type", "client_credentials")
        .append_pair("scope", "all-apis")
        .finish();
    let endpoint = host
        .join("oidc/v1/token")
        .map_err(|_| SqlError::Authentication)?;
    let response = client
        .post(endpoint)
        .basic_auth(id, Some(secret))
        .timeout(timeout)
        .header("content-type", "application/x-www-form-urlencoded")
        .body(form)
        .send()
        .map_err(|_| SqlError::Authentication)?;
    if !response.status().is_success() {
        return Err(SqlError::Authentication);
    }
    let received: Token = read_json(response, 64 * 1024).map_err(|_| SqlError::Authentication)?;
    if received.access_token.is_empty()
        || received.expires_in == 0
        || !received.token_type.eq_ignore_ascii_case("bearer")
    {
        return Err(SqlError::Authentication);
    }
    let lifetime = received
        .expires_in
        .min(MAX_TOKEN_SECONDS)
        .saturating_sub(RENEW_MARGIN_SECONDS);
    Ok((
        received.access_token,
        Instant::now() + Duration::from_secs(lifetime),
    ))
}

/// Resolve the configured secret references and open a SQL client. The returned pins name the
/// secret versions the run used, so a later recovery reads the same versions.
pub fn connect(
    config: &Config,
    secrets: &mut impl SecretPort,
    pins: Option<&BTreeMap<String, String>>,
    timeout: Duration,
) -> Result<(SqlApi, Vec<DestinationSecretPin>), SqlError> {
    let mut resolved = Vec::new();
    let mut get = |key: &str, reference: &str| -> Result<String, SqlError> {
        let version = match pins {
            Some(versions) => Some(
                versions
                    .get(key)
                    .map(String::as_str)
                    .ok_or(SqlError::Authentication)?,
            ),
            None => None,
        };
        let value = resolve_destination_secret(secrets, reference, version, timeout)
            .map_err(|_| SqlError::Authentication)?;
        if value.value.is_empty() {
            return Err(SqlError::Authentication);
        }
        resolved.push(
            DestinationSecretPin::new(key, reference, &value.version)
                .map_err(|_| SqlError::Authentication)?,
        );
        Ok(value.value)
    };
    let auth = match &config.credentials {
        Credentials::Pat(reference) => Auth::Pat(get("databricks_pat", reference)?),
        Credentials::OAuth { id, secret } => Auth::OAuth {
            id: get("databricks_client_id", id)?,
            secret: get("databricks_client_secret", secret)?,
            token: None,
        },
    };
    let api = SqlApi::new(config.host.clone(), config.warehouse.clone(), auth, true)?;
    Ok((api, resolved))
}

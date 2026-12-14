//! The credential of a REST catalog: the secret a document names, read as the document wrote it and
//! parsed strictly, and the authentication it makes. Every failure names no value: each reads the same
//! whatever the secret held.
use runnel_core::execution::SecretPort;
use runnel_iceberg::CatalogError;
use runnel_iceberg::contract::RestAuth;
use runnel_iceberg::rest::{
    BearerToken, CatalogAuth, CatalogExchange, NoAuth, OAuth2ClientCredentials, StaticBearer,
};
use serde_json::Value;
use std::collections::BTreeMap;
use std::time::Duration;

const SECRET_TIMEOUT: Duration = Duration::from_secs(30);
/// The largest secret text a REST catalog's credential may hold.
const MAX_CREDENTIAL_BYTES: usize = 16_384;
/// Credential failures name no value: each reads the same whatever the secret held.
pub(super) const CREDENTIAL_INVALID: &str = "catalog credential invalid";
const CREDENTIAL_UNAVAILABLE: &str = "catalog credential unavailable";

/// The access key, the secret key and the optional session token of a `sigv4` credential secret: a
/// strict JSON object with `access_key_id` and `secret_access_key`, and `session_token` when the key
/// is temporary. An unknown field, a missing one or a non-string value is refused.
pub(super) fn sigv4_credentials(
    secrets: &mut impl SecretPort,
    reference: &str,
) -> Result<(String, String, Option<String>), String> {
    let invalid = || CREDENTIAL_INVALID.to_owned();
    let text = read_secret(secrets, reference)?;
    if text.len() > MAX_CREDENTIAL_BYTES {
        return Err(invalid());
    }
    let parsed = runnel_core::parse_strict_json(text.as_bytes()).map_err(|_| invalid())?;
    let object = parsed.as_object().ok_or_else(invalid)?;
    if object.keys().any(|key| {
        !matches!(
            key.as_str(),
            "access_key_id" | "secret_access_key" | "session_token"
        )
    }) {
        return Err(invalid());
    }
    let field = |name: &str| {
        object
            .get(name)
            .and_then(Value::as_str)
            .filter(|value| !value.is_empty())
            .map(str::to_owned)
    };
    let token = match object.get("session_token") {
        None => None,
        Some(_) => Some(field("session_token").ok_or_else(invalid)?),
    };
    Ok((
        field("access_key_id").ok_or_else(invalid)?,
        field("secret_access_key").ok_or_else(invalid)?,
        token,
    ))
}

/// The REST catalog's authentication, with its secret read and parsed.
pub(super) fn credential(
    secrets: &mut impl SecretPort,
    auth: &RestAuth,
    allow_insecure_loopback: bool,
) -> Result<ConfiguredAuth, String> {
    Ok(match auth {
        // A signed catalog sends no bearer: its transport signs each request (see `catalog_http`).
        RestAuth::None | RestAuth::SigV4 { .. } => ConfiguredAuth::None(NoAuth),
        RestAuth::Bearer { credentials_ref } => {
            let mut fields = secret_fields(&read_secret(secrets, credentials_ref)?, &["token"])?;
            let token = BearerToken::new(take(&mut fields, "token")?)
                .map_err(|_| CREDENTIAL_INVALID.to_owned())?;
            ConfiguredAuth::Bearer(StaticBearer::new(token))
        }
        RestAuth::OAuth2 {
            credentials_ref,
            scope,
            token_uri,
            client_auth,
        } => {
            let mut fields = secret_fields(
                &read_secret(secrets, credentials_ref)?,
                &["client_id", "client_secret"],
            )?;
            let client_id = take(&mut fields, "client_id")?;
            let client_secret = take(&mut fields, "client_secret")?;
            let auth = if allow_insecure_loopback {
                OAuth2ClientCredentials::new_allowing_loopback(
                    client_id,
                    client_secret,
                    scope.clone(),
                    token_uri.clone(),
                )
            } else {
                OAuth2ClientCredentials::new(
                    client_id,
                    client_secret,
                    scope.clone(),
                    token_uri.clone(),
                )
            }
            .map_err(|_| CREDENTIAL_INVALID.to_owned())?
            .with_client_auth(*client_auth);
            ConfiguredAuth::OAuth2(auth)
        }
    })
}

/// The secret text a reference names, read as the document wrote it. No version is pinned.
fn read_secret(secrets: &mut impl SecretPort, reference: &str) -> Result<String, String> {
    secrets
        .access(reference, SECRET_TIMEOUT)
        .map(|secret| secret.value)
        .map_err(|_| CREDENTIAL_UNAVAILABLE.to_owned())
}

/// The string fields of a strict JSON secret. The secret must hold exactly `names`: an unknown field,
/// a missing one, a non-string value or a duplicate key is refused.
fn secret_fields(secret: &str, names: &[&str]) -> Result<BTreeMap<String, String>, String> {
    let invalid = || CREDENTIAL_INVALID.to_owned();
    if secret.len() > MAX_CREDENTIAL_BYTES {
        return Err(invalid());
    }
    let parsed = runnel_core::parse_strict_json(secret.as_bytes()).map_err(|_| invalid())?;
    let object = parsed
        .as_object()
        .filter(|object| object.len() == names.len())
        .ok_or_else(invalid)?;
    names
        .iter()
        .map(|name| {
            object
                .get(*name)
                .and_then(Value::as_str)
                .map(|value| ((*name).to_owned(), value.to_owned()))
                .ok_or_else(invalid)
        })
        .collect()
}

fn take(fields: &mut BTreeMap<String, String>, name: &str) -> Result<String, String> {
    fields
        .remove(name)
        .ok_or_else(|| CREDENTIAL_INVALID.to_owned())
}

/// The authentication a REST catalog declares, with its credential already read.
pub(super) enum ConfiguredAuth {
    None(NoAuth),
    Bearer(StaticBearer),
    OAuth2(OAuth2ClientCredentials),
}

impl CatalogAuth for ConfiguredAuth {
    fn bearer(
        &mut self,
        exchange: &mut dyn CatalogExchange,
        timeout: Duration,
    ) -> Result<Option<BearerToken>, CatalogError> {
        match self {
            Self::None(auth) => auth.bearer(exchange, timeout),
            Self::Bearer(auth) => auth.bearer(exchange, timeout),
            Self::OAuth2(auth) => auth.bearer(exchange, timeout),
        }
    }

    fn invalidate(&mut self) {
        match self {
            Self::None(auth) => auth.invalidate(),
            Self::Bearer(auth) => auth.invalidate(),
            Self::OAuth2(auth) => auth.invalidate(),
        }
    }

    fn retries_unauthorized(&self) -> bool {
        match self {
            Self::None(auth) => auth.retries_unauthorized(),
            Self::Bearer(auth) => auth.retries_unauthorized(),
            Self::OAuth2(auth) => auth.retries_unauthorized(),
        }
    }
}

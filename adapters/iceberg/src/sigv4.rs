//! AWS Signature Version 4 for the Iceberg REST catalog client. A catalog behind it (the AWS Glue
//! Iceberg endpoint) takes no bearer token: each request carries a signature over its method, path,
//! query, host, time and body. The signing itself is the one `runnel-s3-client` uses for Amazon S3
//! (`sign_request`, the published AWS key-derivation vector in its tests), and the credentials come
//! from the same providers, so the document names the same chain the `s3` destination does.
//!
//! Credentials are resolved for every request, so a session token is never kept past its life. No
//! error, `Debug` output or log line holds a key, a token or a signature.
use crate::catalog::CatalogError;
use crate::rest::{CatalogMethod, RequestSigner};
use chrono::Utc;
use runnel_s3_client::sigv4::{SigV4Input, sha256_hex, sign_request};
pub use runnel_s3_client::{
    CredentialsProvider, DefaultCredentialsChain, S3Credentials, StaticCredentials,
};
use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

/// A request time as SigV4 writes it: `YYYYMMDDTHHMMSSZ`.
type Clock = Box<dyn Fn() -> String + Send>;

/// Signs catalog requests for one AWS service in one region.
pub struct SigV4Signer {
    region: String,
    service: String,
    credentials: Arc<dyn CredentialsProvider>,
    clock: Clock,
}

impl SigV4Signer {
    /// `region` and `service` are lowercase letters, digits and hyphens, 1 to 32 characters. The
    /// credential provider is asked on every request.
    pub fn new(
        region: &str,
        service: &str,
        credentials: Arc<dyn CredentialsProvider>,
    ) -> Result<Self, CatalogError> {
        if !scope_name(region) || !scope_name(service) {
            return Err(CatalogError::InvalidResponse);
        }
        Ok(Self {
            region: region.to_owned(),
            service: service.to_owned(),
            credentials,
            clock: Box::new(|| Utc::now().format("%Y%m%dT%H%M%SZ").to_string()),
        })
    }

    /// A signer over the standard AWS credential chain: environment, shared configuration, web
    /// identity, then instance metadata. The chain the `s3` destination uses.
    pub fn from_default_chain(region: &str, service: &str) -> Result<Self, CatalogError> {
        Self::new(region, service, Arc::new(DefaultCredentialsChain))
    }

    /// A signer over fixed credentials, such as a secret the document references.
    pub fn from_static(
        region: &str,
        service: &str,
        access_key_id: impl Into<String>,
        secret_access_key: impl Into<String>,
        session_token: Option<String>,
    ) -> Result<Self, CatalogError> {
        Self::new(
            region,
            service,
            Arc::new(StaticCredentials::new(
                access_key_id,
                secret_access_key,
                session_token,
            )),
        )
    }

    /// Replaces the clock that stamps each request, which must return `YYYYMMDDTHHMMSSZ`. Production
    /// keeps the system clock.
    pub fn with_clock(mut self, clock: impl Fn() -> String + Send + 'static) -> Self {
        self.clock = Box::new(clock);
        self
    }
}

impl fmt::Debug for SigV4Signer {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("SigV4Signer")
            .field("region", &self.region)
            .field("service", &self.service)
            .finish_non_exhaustive()
    }
}

impl RequestSigner for SigV4Signer {
    /// The `x-amz-date`, `x-amz-security-token` (with a session token) and `authorization` headers.
    /// The signed headers are `host`, `x-amz-date` and the token, as the AWS documents require. The
    /// path is signed as it is sent, so a segment that is percent-encoded on the wire is encoded
    /// again in the canonical request, as every service but Amazon S3 requires.
    fn sign(
        &mut self,
        method: CatalogMethod,
        url: &str,
        body: &[u8],
    ) -> Result<Vec<(String, String)>, CatalogError> {
        let rest = url
            .strip_prefix("https://")
            .ok_or(CatalogError::InvalidResponse)?;
        let (authority, target) = rest.split_once('/').unwrap_or((rest, ""));
        let (path, query) = target.split_once('?').unwrap_or((target, ""));
        if authority.is_empty() || target.contains('#') {
            return Err(CatalogError::InvalidResponse);
        }
        let path = format!("/{path}");
        let params = query_pairs(query)?;
        let credentials = self
            .credentials
            .credentials()
            .map_err(|_| CatalogError::Credentials)?;
        let amz_date = (self.clock)();
        if amz_date.len() != 16 || !amz_date.is_ascii() {
            return Err(CatalogError::InvalidResponse);
        }
        let payload_hash = sha256_hex(body);
        let mut headers = BTreeMap::new();
        headers.insert("host".to_owned(), authority.to_owned());
        headers.insert("x-amz-date".to_owned(), amz_date.clone());
        if let Some(token) = &credentials.session_token {
            headers.insert("x-amz-security-token".to_owned(), token.clone());
        }
        let authorization = sign_request(&SigV4Input {
            method: match method {
                CatalogMethod::Get => "GET",
                CatalogMethod::Post => "POST",
            },
            canonical_uri: &path,
            query_params: &params,
            headers: &headers,
            payload_hash: &payload_hash,
            amz_date: &amz_date,
            region: &self.region,
            service: &self.service,
            access_key_id: &credentials.access_key_id,
            secret_access_key: &credentials.secret_access_key,
        });
        let mut added = vec![
            ("x-amz-date".to_owned(), amz_date),
            ("authorization".to_owned(), authorization),
        ];
        if let Some(token) = credentials.session_token {
            added.push(("x-amz-security-token".to_owned(), token));
        }
        Ok(added)
    }
}

/// 1 to 32 lowercase letters, digits and hyphens.
fn scope_name(name: &str) -> bool {
    (1..=32).contains(&name.len())
        && name
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
}

/// The decoded `(name, value)` pairs of a query string. The signer encodes them again, so the
/// canonical query is the sorted, encoded form whatever the wire spelling was.
fn query_pairs(query: &str) -> Result<Vec<(String, String)>, CatalogError> {
    query
        .split('&')
        .filter(|pair| !pair.is_empty())
        .map(|pair| {
            let (name, value) = pair.split_once('=').unwrap_or((pair, ""));
            Ok((percent_decode(name)?, percent_decode(value)?))
        })
        .collect()
}

/// Decodes `%XX` escapes. A truncated or non-hex escape, or bytes that are not UTF-8, are refused.
fn percent_decode(text: &str) -> Result<String, CatalogError> {
    let bytes = text.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%' {
            let pair = bytes
                .get(index + 1..index + 3)
                .and_then(|pair| std::str::from_utf8(pair).ok())
                .and_then(|pair| u8::from_str_radix(pair, 16).ok())
                .ok_or(CatalogError::InvalidResponse)?;
            decoded.push(pair);
            index += 3;
        } else {
            decoded.push(bytes[index]);
            index += 1;
        }
    }
    String::from_utf8(decoded).map_err(|_| CatalogError::InvalidResponse)
}

#[cfg(test)]
#[path = "../tests/unit/sigv4/tests.rs"]
mod tests;

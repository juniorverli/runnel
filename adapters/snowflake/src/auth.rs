//! Authentication for the Snowflake SQL API v2:
//! - Key-pair JWT (`RS256` via `jsonwebtoken` + `aws_lc_rs`), with `iss` carrying the
//!   `SHA256:<base64>` fingerprint of the public key.
//! - OAuth bearer token (`X-Snowflake-Authorization-Token-Type: OAUTH`).

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use jsonwebtoken::{Algorithm, EncodingKey, Header, encode};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

/// Maximum lifetime of a Snowflake key-pair JWT (59 minutes, under Snowflake's 1-hour limit).
pub const JWT_TTL_SECONDS: i64 = 59 * 60;

/// Authentication method for a Snowflake destination.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SnowflakeAuth {
    /// Key-pair JWT signed with an RSA private key (PKCS#8 PEM).
    KeyPair {
        account: String,
        user: String,
        private_key_pem: String,
        /// Base64-encoded SHA-256 digest of the DER-encoded SubjectPublicKeyInfo (SPKI) public key.
        /// When `None`, the caller must supply it or derive it from the SPKI public key.
        public_key_fingerprint: String,
    },
    /// OAuth 2.0 bearer token.
    OAuth { token: String },
}

/// JWT claims required by Snowflake's key-pair authentication.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SnowflakeJwtClaims {
    /// `<ACCOUNT>.<USER>.SHA256:<base64_fingerprint>`
    pub iss: String,
    /// `<ACCOUNT>.<USER>`
    pub sub: String,
    /// Issued-at UNIX timestamp (seconds).
    pub iat: i64,
    /// Expiration UNIX timestamp (seconds).
    pub exp: i64,
}

/// Errors returned while constructing Snowflake authentication headers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AuthError {
    InvalidPrivateKey(String),
    JwtEncodeFailed(String),
    EmptyAccountOrUser,
    EmptyFingerprint,
    EmptyOAuthToken,
}

impl std::fmt::Display for AuthError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidPrivateKey(msg) => write!(f, "invalid RSA private key: {msg}"),
            Self::JwtEncodeFailed(msg) => write!(f, "failed to sign Snowflake JWT: {msg}"),
            Self::EmptyAccountOrUser => write!(f, "Snowflake account and user must be non-empty"),
            Self::EmptyFingerprint => {
                write!(f, "Snowflake public key fingerprint must be non-empty")
            }
            Self::EmptyOAuthToken => write!(f, "Snowflake OAuth token must be non-empty"),
        }
    }
}

impl std::error::Error for AuthError {}

/// Compute the Snowflake `SHA256:<base64>` public key fingerprint from DER-encoded SPKI bytes.
#[must_use]
pub fn public_key_fingerprint_from_spki_der(spki_der: &[u8]) -> String {
    let digest = Sha256::digest(spki_der);
    BASE64_STANDARD.encode(digest)
}

/// Build the `SnowflakeJwtClaims` for `account`, `user`, `public_key_fingerprint`, and `now_secs`.
pub fn build_jwt_claims(
    account: &str,
    user: &str,
    public_key_fingerprint: &str,
    now_secs: i64,
) -> Result<SnowflakeJwtClaims, AuthError> {
    let account_upper = account.trim().to_ascii_uppercase();
    let user_upper = user.trim().to_ascii_uppercase();
    if account_upper.is_empty() || user_upper.is_empty() {
        return Err(AuthError::EmptyAccountOrUser);
    }
    let fp = public_key_fingerprint.trim();
    if fp.is_empty() {
        return Err(AuthError::EmptyFingerprint);
    }
    let qualified = format!("{account_upper}.{user_upper}");
    Ok(SnowflakeJwtClaims {
        iss: format!("{qualified}.SHA256:{fp}"),
        sub: qualified,
        iat: now_secs,
        exp: now_secs + JWT_TTL_SECONDS,
    })
}

/// Sign a Snowflake key-pair JWT with `RS256`.
pub fn sign_jwt(claims: &SnowflakeJwtClaims, private_key_pem: &str) -> Result<String, AuthError> {
    let der = pem_to_der(private_key_pem)?;
    let key = EncodingKey::from_rsa_der(&der);
    let header = Header::new(Algorithm::RS256);
    encode(&header, claims, &key).map_err(|e| AuthError::JwtEncodeFailed(e.to_string()))
}

fn pem_to_der(pem: &str) -> Result<Vec<u8>, AuthError> {
    let body: String = pem
        .lines()
        .map(str::trim)
        .filter(|l| !l.is_empty() && !l.starts_with("-----"))
        .collect();
    if body.is_empty() {
        return Err(AuthError::InvalidPrivateKey("empty PEM body".to_owned()));
    }
    BASE64_STANDARD
        .decode(body.as_bytes())
        .map_err(|e| AuthError::InvalidPrivateKey(e.to_string()))
}

/// Produce the HTTP `Authorization` header value and optional `X-Snowflake-Authorization-Token-Type`.
pub fn auth_headers(
    auth: &SnowflakeAuth,
    now_secs: i64,
) -> Result<(String, Option<&'static str>), AuthError> {
    match auth {
        SnowflakeAuth::KeyPair {
            account,
            user,
            private_key_pem,
            public_key_fingerprint,
        } => {
            let claims = build_jwt_claims(account, user, public_key_fingerprint, now_secs)?;
            let token = sign_jwt(&claims, private_key_pem)?;
            Ok((format!("Bearer {token}"), Some("KEYPAIR_JWT")))
        }
        SnowflakeAuth::OAuth { token } => {
            if token.trim().is_empty() {
                return Err(AuthError::EmptyOAuthToken);
            }
            Ok((format!("Bearer {token}"), Some("OAUTH")))
        }
    }
}

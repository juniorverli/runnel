//! `JwtAuthenticator`: a JSON Web Token signed in memory with the declared
//! algorithm, headers, and claims, as the pinned CDK builds it. The signing
//! key is a sole `config` reference to a secret reference: the raw
//! secret for the HMAC algorithms (optionally base64-encoded first, as the
//! CDK's `base64_encode_secret_key` does), or an unencrypted PKCS#1 or PKCS#8
//! PEM private key for RSA, ECDSA, and EdDSA. An encrypted PKCS#8 key
//! (`passphrase`, PBES2) is decrypted in memory for the one signing call.
//! The token carries `iat`, `nbf`, and `exp = iat +
//! token_duration`, is cached in memory only, and is signed again once it
//! is within the shared refresh margin of `exp`.
use super::AuthIssue;
use super::pbes2;
use super::token::{MAX_LIFETIME_SECS, Token, refresh_at, usable};
use crate::execution::request::OptionField;
use crate::execution::{ExecutionError, Result};
use crate::expression::{Context, Template, scalar};
use base64::{
    Engine as _,
    engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD},
};
use chrono::{DateTime, Utc};
use jsonwebtoken::{Algorithm, AlgorithmFamily, EncodingKey};
use serde_json::{Map, Value};

/// The `JwtAuthenticator` fields of the pinned CDK v7.32.0 schema. Every
/// one of them runs.
pub(crate) const JWT_FIELDS: &[&str] = &[
    "secret_key",
    "base64_encode_secret_key",
    "algorithm",
    "token_duration",
    "header_prefix",
    "jwt_headers",
    "additional_jwt_headers",
    "jwt_payload",
    "additional_jwt_payload",
    "passphrase",
    "request_option",
];

/// The schema's `token_duration` default, in seconds.
const DEFAULT_DURATION_SECS: i64 = 1_200;
/// Header names `additional_jwt_headers` may not set, as in the CDK.
const RESERVED_HEADERS: &[&str] = &["kid", "alg", "typ", "cty"];
/// Claim names `additional_jwt_payload` may not set, as in the CDK.
const RESERVED_CLAIMS: &[&str] = &["iss", "sub", "aud", "iat", "exp", "nbf"];
/// `rsaEncryption` (1.2.840.113549.1.1.1), DER-encoded.
const RSA_OID: &[u8] = &[0x2a, 0x86, 0x48, 0x86, 0xf7, 0x0d, 0x01, 0x01, 0x01];

/// A header or claim value: a `config`-only template, or a literal number
/// or boolean.
enum Entry {
    Template(Template),
    Literal(Value),
}

impl Entry {
    fn value(&self, context: &Context<'_>) -> Result<Value> {
        match self {
            Self::Template(template) => template.value(context),
            Self::Literal(value) => Ok(value.clone()),
        }
    }
}

pub(in crate::execution) struct Jwt {
    /// The config key of the signing secret.
    key: String,
    /// The field of that secret holding the key, when it is a service-account JSON.
    key_field: Option<String>,
    /// The config key of the passphrase secret of an encrypted key.
    passphrase_key: Option<String>,
    base64: bool,
    algorithm: Algorithm,
    duration: i64,
    prefix: Option<Template>,
    /// `kid`, `typ`, `cty`: omitted when they render empty.
    named_headers: Vec<(String, Template)>,
    extra_headers: Vec<(String, Entry)>,
    /// `iss`, `sub`, `aud`: omitted when they render empty.
    named_claims: Vec<(String, Template)>,
    extra_claims: Vec<(String, Entry)>,
    pub(in crate::execution) option: OptionField,
}

/// The signing algorithms the schema lists that `jsonwebtoken` implements.
/// `ES256K` and `ES512` are rejected.
fn algorithm(name: &str) -> Option<Algorithm> {
    Some(match name {
        "HS256" => Algorithm::HS256,
        "HS384" => Algorithm::HS384,
        "HS512" => Algorithm::HS512,
        "ES256" => Algorithm::ES256,
        "ES384" => Algorithm::ES384,
        "RS256" => Algorithm::RS256,
        "RS384" => Algorithm::RS384,
        "RS512" => Algorithm::RS512,
        "PS256" => Algorithm::PS256,
        "PS384" => Algorithm::PS384,
        "PS512" => Algorithm::PS512,
        "EdDSA" => Algorithm::EdDSA,
        _ => return None,
    })
}

/// The fields of a Google service-account JSON that are not secret: the only ones a secret
/// JSON may put into a cleartext claim. `private_key` is never among them.
const PLAIN_SERVICE_ACCOUNT_FIELDS: &[&str] = &[
    "client_email",
    "token_uri",
    "client_id",
    "project_id",
    "private_key_id",
];

/// A template that reads only non-secret `config`: headers, claims, and the prefix travel in
/// cleartext. The one exception is a claim that is exactly one plain field of a secret JSON
/// (`json_loads(config['credentials']['service_account_info'])['client_email']`), which is
/// how a service account names itself; nothing else of the secret can leave through it.
///
/// An `identifier` slot (`kid`, `iss`, `sub`, `aud`) may instead be exactly one secret
/// `config` read: the spec marks the key id or issuer of some providers `secret`, and
/// the token carries it to the API that issued it. Nothing around the read, no filter and no
/// other slot (`typ`, extra headers and claims, `header_prefix`) may do the same.
fn config_template(
    value: &str,
    is_secret: &dyn Fn(&str) -> bool,
    claim: bool,
    identifier: bool,
) -> std::result::Result<Template, AuthIssue> {
    let template = Template::parse(value)
        .ok()
        .filter(Template::config_only)
        .ok_or(AuthIssue::JwtUnsupported)?;
    if template.config_keys().iter().any(|key| is_secret(key)) {
        let plain_field = template.sole_json_field().is_some_and(|(path, field)| {
            claim && is_secret(&path) && PLAIN_SERVICE_ACCOUNT_FIELDS.contains(&field)
        });
        let sole_read = identifier && template.sole_config_path().is_some();
        if !plain_field && !sole_read {
            return Err(AuthIssue::JwtSecretTemplate);
        }
    }
    Ok(template)
}

/// `jwt_headers` or `jwt_payload`: only the schema's named string fields.
/// The signing secret: a config field mapped to a secret reference, or the `private_key` field
/// of a secret JSON.
fn signing_secret(
    a: &Value,
    is_secret: &dyn Fn(&str) -> bool,
) -> std::result::Result<(String, Option<String>), AuthIssue> {
    if let Ok(key) = super::credential(a, "secret_key", is_secret) {
        return Ok((key, None));
    }
    a.get("secret_key")
        .and_then(Value::as_str)
        .and_then(|text| Template::parse(text).ok())
        .and_then(|template| {
            template
                .sole_json_field()
                .filter(|(path, field)| is_secret(path) && *field == "private_key")
                .map(|(path, field)| (path, Some(field.to_owned())))
        })
        .ok_or(AuthIssue::Secret)
}

fn named(
    a: &Value,
    field: &str,
    names: &[&str],
    is_secret: &dyn Fn(&str) -> bool,
) -> std::result::Result<Vec<(String, Template)>, AuthIssue> {
    let Some(map) = a.get(field) else {
        return Ok(Vec::new());
    };
    map.as_object()
        .ok_or(AuthIssue::JwtUnsupported)?
        .iter()
        .map(|(name, value)| {
            let text = value
                .as_str()
                .filter(|_| names.contains(&name.as_str()))
                .ok_or(AuthIssue::JwtUnsupported)?;
            Ok((
                name.clone(),
                config_template(
                    text,
                    is_secret,
                    field == "jwt_payload",
                    matches!(name.as_str(), "kid" | "iss" | "sub" | "aud"),
                )?,
            ))
        })
        .collect()
}

/// `additional_jwt_headers` or `additional_jwt_payload`: static names that
/// are not reserved, with scalar values.
fn extra(
    a: &Value,
    field: &str,
    reserved: &[&str],
    is_secret: &dyn Fn(&str) -> bool,
) -> std::result::Result<Vec<(String, Entry)>, AuthIssue> {
    let Some(map) = a.get(field) else {
        return Ok(Vec::new());
    };
    map.as_object()
        .ok_or(AuthIssue::JwtUnsupported)?
        .iter()
        .map(|(name, value)| {
            if name.is_empty() || name.contains(['{', '}']) || reserved.contains(&name.as_str()) {
                return Err(AuthIssue::JwtUnsupported);
            }
            let entry = match value {
                Value::String(text) => {
                    Entry::Template(config_template(text, is_secret, false, false)?)
                }
                Value::Number(_) | Value::Bool(_) => Entry::Literal(value.clone()),
                _ => return Err(AuthIssue::JwtUnsupported),
            };
            Ok((name.clone(), entry))
        })
        .collect()
}

/// The shared `JwtAuthenticator` check: validation and the compiler both
/// call it, so both reach one verdict.
pub(in crate::execution) fn check(
    a: &Value,
    is_secret: &dyn Fn(&str) -> bool,
) -> std::result::Result<Jwt, AuthIssue> {
    let object = a.as_object().ok_or(AuthIssue::JwtUnsupported)?;
    if object
        .keys()
        .any(|k| k != "type" && !JWT_FIELDS.contains(&k.as_str()))
    {
        return Err(AuthIssue::JwtUnsupported);
    }
    let (key, key_field) = signing_secret(a, is_secret)?;
    // The passphrase is a credential too: a sole secret reference, as the signing key is.
    let passphrase_key = match a.get("passphrase") {
        None => None,
        Some(_) => Some(super::credential(a, "passphrase", is_secret)?),
    };
    let algorithm = a
        .get("algorithm")
        .and_then(Value::as_str)
        .and_then(algorithm)
        .ok_or(AuthIssue::JwtUnsupported)?;
    let base64 = match a.get("base64_encode_secret_key") {
        None => false,
        Some(Value::Bool(flag)) => *flag,
        Some(_) => return Err(AuthIssue::JwtUnsupported),
    };
    // Encoding a PEM key would break it: the flag only makes sense for HMAC.
    if base64 && algorithm.family() != AlgorithmFamily::Hmac {
        return Err(AuthIssue::JwtUnsupported);
    }
    let duration = match a.get("token_duration") {
        None => DEFAULT_DURATION_SECS,
        Some(value) => value
            .as_i64()
            .filter(|seconds| (1..=MAX_LIFETIME_SECS).contains(seconds))
            .ok_or(AuthIssue::JwtUnsupported)?,
    };
    let prefix = match a.get("header_prefix") {
        None => None,
        Some(Value::String(text)) if text.is_empty() => None,
        Some(Value::String(text)) => Some(config_template(text, is_secret, false, false)?),
        Some(_) => return Err(AuthIssue::JwtUnsupported),
    };
    let option = match a.get("request_option") {
        None => OptionField {
            header: true,
            name: "Authorization".into(),
            ..Default::default()
        },
        Some(o) => super::auth_option(o, AuthIssue::JwtUnsupported)?,
    };
    let named_headers = named(a, "jwt_headers", &["kid", "typ", "cty"], is_secret)?;
    let named_claims = named(a, "jwt_payload", &["iss", "sub", "aud"], is_secret)?;
    // An identifier may be a secret of its own, never the signing key, the passphrase, or an
    // object holding either: a token carries its identifiers in cleartext.
    let holds_key = |path: &str| {
        [Some(key.as_str()), passphrase_key.as_deref()]
            .into_iter()
            .flatten()
            .any(|secret| secret == path || secret.starts_with(&format!("{path}.")))
    };
    if named_headers
        .iter()
        .chain(&named_claims)
        .any(|(_, t)| t.sole_config_path().is_some_and(|path| holds_key(&path)))
    {
        return Err(AuthIssue::JwtSecretTemplate);
    }
    Ok(Jwt {
        key,
        key_field,
        passphrase_key,
        base64,
        algorithm,
        duration,
        prefix,
        named_headers,
        extra_headers: extra(a, "additional_jwt_headers", RESERVED_HEADERS, is_secret)?,
        named_claims,
        extra_claims: extra(a, "additional_jwt_payload", RESERVED_CLAIMS, is_secret)?,
        option,
    })
}

/// Sign with the aws-lc-rs provider named explicitly, never through
/// jsonwebtoken's process-wide default: that default panics when both of
/// its backend features are enabled, and could be replaced by another
/// crate's `install_default`.
fn sign(message: &[u8], key: &EncodingKey, algorithm: Algorithm) -> Result<String> {
    let provider = &jsonwebtoken::crypto::aws_lc::DEFAULT_PROVIDER;
    let signer =
        (provider.signer_factory)(&algorithm, key).map_err(|_| ExecutionError::JwtSigning)?;
    if signer.algorithm() != algorithm {
        return Err(ExecutionError::JwtSigning);
    }
    let signature = signer
        .try_sign(message)
        .map_err(|_| ExecutionError::JwtSigning)?;
    Ok(URL_SAFE_NO_PAD.encode(signature))
}

#[cfg(test)]
pub(super) fn sign_for_test(
    message: &[u8],
    key: &EncodingKey,
    algorithm: Algorithm,
) -> Result<String> {
    sign(message, key, algorithm)
}

/// The label and DER body of one PEM block.
fn pem(text: &str) -> Option<(&str, Vec<u8>)> {
    let rest = text.trim().strip_prefix("-----BEGIN ")?;
    let (label, rest) = rest.split_once("-----")?;
    let body = rest
        .trim_end()
        .strip_suffix(format!("-----END {label}-----").as_str())?;
    let encoded: String = body.chars().filter(|c| !c.is_whitespace()).collect();
    STANDARD.decode(encoded).ok().map(|der| (label, der))
}

/// One DER element: its tag, its contents, and what follows it.
pub(super) fn element(input: &[u8]) -> Option<(u8, &[u8], &[u8])> {
    let (&tag, rest) = input.split_first()?;
    let (&first, mut rest) = rest.split_first()?;
    let length = if first < 0x80 {
        usize::from(first)
    } else {
        let count = usize::from(first & 0x7f);
        if count == 0 || count > 4 || rest.len() < count {
            return None;
        }
        let (bytes, tail) = rest.split_at(count);
        rest = tail;
        bytes
            .iter()
            .fold(0usize, |length, &b| (length << 8) | usize::from(b))
    };
    (rest.len() >= length).then(|| (tag, &rest[..length], &rest[length..]))
}

/// The PKCS#1 `RSAPrivateKey` inside a PKCS#8 `PrivateKeyInfo`.
pub(super) fn pkcs8_rsa(der: &[u8]) -> Option<&[u8]> {
    let (0x30, info, _) = element(der)? else {
        return None;
    };
    let (0x02, _, rest) = element(info)? else {
        return None;
    };
    let (0x30, identifier, rest) = element(rest)? else {
        return None;
    };
    let (0x06, oid, _) = element(identifier)? else {
        return None;
    };
    let (0x04, key, _) = element(rest)? else {
        return None;
    };
    (oid == RSA_OID).then_some(key)
}

impl Jwt {
    /// The signing key from the secret's text, decrypted with `passphrase`
    /// when it is an encrypted PKCS#8 key. Every failure is the same
    /// value-free error.
    fn encoding_key(&self, secret: &str, passphrase: Option<&str>) -> Result<EncodingKey> {
        let family = self.algorithm.family();
        if family == AlgorithmFamily::Hmac {
            // A private key is never an HMAC secret: a misconfigured
            // algorithm must not sign with key material as a shared secret.
            // A passphrase has no meaning for a shared secret either.
            if secret.contains("-----BEGIN") || passphrase.is_some() {
                return Err(ExecutionError::JwtSigning);
            }
            return Ok(if self.base64 {
                EncodingKey::from_secret(STANDARD.encode(secret).as_bytes())
                    .map_err(|_| ExecutionError::JwtSigning)?
            } else {
                EncodingKey::from_secret(secret.as_bytes())
                    .map_err(|_| ExecutionError::JwtSigning)?
            });
        }
        let (label, der) = pem(secret).ok_or(ExecutionError::JwtSigning)?;
        // An encrypted key needs its passphrase, and a passphrase needs an encrypted key.
        let (label, der) = match (label, passphrase) {
            ("ENCRYPTED PRIVATE KEY", Some(passphrase)) => (
                "PRIVATE KEY",
                pbes2::decrypt(&der, passphrase.as_bytes()).ok_or(ExecutionError::JwtSigning)?,
            ),
            ("ENCRYPTED PRIVATE KEY", None) | (_, Some(_)) => {
                return Err(ExecutionError::JwtSigning);
            }
            (label, None) => (label, der),
        };
        Ok(match (family, label) {
            (AlgorithmFamily::Rsa, "RSA PRIVATE KEY") => EncodingKey::from_rsa_der(&der),
            (AlgorithmFamily::Rsa, "PRIVATE KEY") => {
                EncodingKey::from_rsa_der(pkcs8_rsa(&der).ok_or(ExecutionError::JwtSigning)?)
            }
            (AlgorithmFamily::Ec, "PRIVATE KEY") => EncodingKey::from_ec_der(&der),
            (AlgorithmFamily::Ed, "PRIVATE KEY") => EncodingKey::from_ed_der(&der),
            _ => return Err(ExecutionError::JwtSigning),
        })
    }

    /// The header and claims for a token issued at `now`.
    fn parts(
        &self,
        context: &Context<'_>,
        now: i64,
        offline: bool,
    ) -> Result<(Map<String, Value>, Map<String, Value>)> {
        let mut header = Map::new();
        for (name, entry) in &self.extra_headers {
            header.insert(name.clone(), entry.value(context)?);
        }
        for (name, template) in &self.named_headers {
            let value = template.render(context)?;
            if !value.is_empty() {
                header.insert(name.clone(), value.into());
            }
        }
        header.entry("typ").or_insert_with(|| "JWT".into());
        header.insert(
            "alg".into(),
            serde_json::to_value(self.algorithm).map_err(|_| ExecutionError::JwtSigning)?,
        );
        let mut claims = Map::new();
        for (name, entry) in &self.extra_claims {
            claims.insert(name.clone(), entry.value(context)?);
        }
        for (name, template) in &self.named_claims {
            // Offline (`now == 0` with placeholders) a claim read from a secret JSON has no
            // JSON to read yet: it is rendered at the first real signing.
            if offline && template.reads_json() {
                continue;
            }
            let value = template.render(context)?;
            if !value.is_empty() {
                claims.insert(name.clone(), value.into());
            }
        }
        claims.insert("iat".into(), now.into());
        claims.insert("exp".into(), (now + self.duration).into());
        claims.insert("nbf".into(), now.into());
        Ok((header, claims))
    }

    /// Render every header, claim, and prefix template offline, so a missing
    /// config key fails before any effect.
    pub(in crate::execution) fn preflight(&self, context: &Context<'_>) -> Result<()> {
        self.parts(context, 0, true)?;
        self.prefixed(context, "")?;
        Ok(())
    }

    /// The passphrase of an encrypted key, read for one signing call. Empty
    /// is no passphrase, as an empty signing key is no key.
    fn passphrase(&self, context: &Context<'_>) -> Result<Option<String>> {
        let Some(path) = &self.passphrase_key else {
            return Ok(None);
        };
        let held =
            crate::secret_paths::lookup(context.config, path).ok_or(ExecutionError::Secret)?;
        let passphrase = scalar(held)?;
        if passphrase.is_empty() {
            return Err(ExecutionError::Secret);
        }
        Ok(Some(passphrase))
    }

    /// A token signed at `now`, refreshed within the margin of its expiry.
    pub(in crate::execution) fn sign(
        &self,
        context: &Context<'_>,
        now: DateTime<Utc>,
    ) -> Result<Token> {
        let held =
            crate::secret_paths::lookup(context.config, &self.key).ok_or(ExecutionError::Secret)?;
        let secret = match &self.key_field {
            None => scalar(held)?,
            // The key is one field of a JSON text; neither is ever put in an error.
            Some(field) => match held {
                Value::String(text) if text.len() <= 64 * 1024 => {
                    match crate::parse_strict_json(text.as_bytes()) {
                        Ok(Value::Object(mut object)) => match object.remove(field) {
                            Some(Value::String(key)) => key,
                            _ => return Err(ExecutionError::Secret),
                        },
                        _ => return Err(ExecutionError::Secret),
                    }
                }
                _ => return Err(ExecutionError::Secret),
            },
        };
        if secret.is_empty() {
            return Err(ExecutionError::Secret);
        }
        let passphrase = self.passphrase(context)?;
        let key = self.encoding_key(&secret, passphrase.as_deref())?;
        let (header, claims) = self.parts(context, now.timestamp(), false)?;
        let encode = |part: &Map<String, Value>| {
            serde_json::to_vec(part)
                .map(|bytes| URL_SAFE_NO_PAD.encode(bytes))
                .map_err(|_| ExecutionError::JwtSigning)
        };
        let message = format!("{}.{}", encode(&header)?, encode(&claims)?);
        let signature = sign(message.as_bytes(), &key, self.algorithm)?;
        let value = format!("{message}.{signature}");
        if !usable(&value) {
            return Err(ExecutionError::JwtSigning);
        }
        let expires = now + chrono::Duration::seconds(self.duration);
        Ok(Token {
            value,
            refresh_at: Some(refresh_at(now, expires)),
        })
    }

    /// The value sent: `"{header_prefix} {token}"`, or the bare token when
    /// the prefix is absent or renders empty.
    pub(in crate::execution) fn prefixed(
        &self,
        context: &Context<'_>,
        token: &str,
    ) -> Result<String> {
        let prefix = self
            .prefix
            .as_ref()
            .map(|t| t.render(context))
            .transpose()?
            .unwrap_or_default();
        Ok(if prefix.is_empty() {
            token.to_owned()
        } else {
            format!("{prefix} {token}")
        })
    }
}

//! Inbound `runnel serve` authentication & bind security (`51-1`, `51-2`, `51-3`, `43-2`).
use std::{fmt, net::IpAddr};

use serde::{Deserialize, Serialize};

use crate::digest::{is_lowercase_sha256_hex, sha256_hex};
use crate::security_hardening::constant_time_eq;

/// The shortest serve token a service starts with, in bytes.
pub const MIN_TOKEN_BYTES: usize = 32;

/// The diagnostic printed when a serve token is shorter than [`MIN_TOKEN_BYTES`].
pub const TOKEN_TOO_SHORT_CODE: &str = "RNL-SERVE-AUTH-TOKEN-TOO-SHORT";

/// The diagnostic printed when a serve token holds a byte that cannot travel in a header value.
pub const TOKEN_MALFORMED_CODE: &str = "RNL-SERVE-AUTH-TOKEN-MALFORMED";

/// The diagnostic printed when a serve token digest is not `sha256:` followed by 64 lowercase hex
/// digits.
pub const DIGEST_MALFORMED_CODE: &str = "RNL-SERVE-AUTH-DIGEST-MALFORMED";

/// The diagnostic printed when one slot (the current or the previous token) holds both a token and
/// a digest.
pub const TOKEN_AND_DIGEST_CODE: &str = "RNL-SERVE-AUTH-TOKEN-AND-DIGEST";

/// The prefix of a serve token digest: `sha256:<64 lowercase hex digits>`.
pub const DIGEST_PREFIX: &str = "sha256:";

/// The serve token variables of both services, the digest variables included. A child process
/// never needs them.
pub const SERVE_ENV_VARIABLES: [&str; 10] = [
    crate::product::env::SERVE_AUTH_TOKEN,
    crate::product::env::SERVE_AUTH_TOKEN_SHA256,
    crate::product::env::SERVE_AUTH_PREVIOUS_TOKEN,
    crate::product::env::SERVE_AUTH_PREVIOUS_TOKEN_SHA256,
    crate::product::env::SERVE_AUTH_HEADER,
    crate::product::env::TRANSFORM_SERVE_TOKEN,
    crate::product::env::TRANSFORM_SERVE_TOKEN_SHA256,
    crate::product::env::TRANSFORM_SERVE_PREVIOUS_TOKEN,
    crate::product::env::TRANSFORM_SERVE_PREVIOUS_TOKEN_SHA256,
    crate::product::env::TRANSFORM_SERVE_TOKEN_HEADER,
];

/// Remove every serve token and header-name variable from the environment `command` will start
/// with, so that a document or a child cannot read the token of the service that started it.
pub fn remove_serve_variables(command: &mut std::process::Command) {
    for name in SERVE_ENV_VARIABLES {
        command.env_remove(name);
    }
}

/// Refuse a serve token that cannot match any request, or is too short. `variable` is the name of
/// the environment variable that holds it. A token must be printable ASCII without a space: HTTP
/// libraries trim the white space around a header value and refuse control and non-ASCII bytes, so
/// a token with a trailing newline (what `openssl rand -base64 32 | gcloud secrets versions add
/// --data-file=-` stores) would answer `401` to every request. The message names the variable and
/// never the token.
pub fn check_token(variable: &str, token: &str) -> Result<(), String> {
    if !token.bytes().all(|byte| byte.is_ascii_graphic()) {
        return Err(format!(
            "{TOKEN_MALFORMED_CODE}: {variable} must hold only printable ASCII characters, with no \
             space, newline or control byte; see `explain {TOKEN_MALFORMED_CODE}`"
        ));
    }
    if token.len() < MIN_TOKEN_BYTES {
        return Err(format!(
            "{TOKEN_TOO_SHORT_CODE}: {variable} must hold at least {MIN_TOKEN_BYTES} bytes; \
             see `explain {TOKEN_TOO_SHORT_CODE}`"
        ));
    }
    Ok(())
}

/// The digest form of `token`: `sha256:` and 64 lowercase hex digits. The caller has checked the
/// token with [`check_token`].
pub fn token_digest(token: &str) -> String {
    format!("{DIGEST_PREFIX}{}", sha256_hex(token.as_bytes()))
}

/// The 64 lowercase hex digits of a digest `value` that starts with `sha256:`. `variable` names
/// where the value came from. The message never holds the value.
fn parse_digest(variable: &str, value: &str) -> Result<String, String> {
    value
        .strip_prefix(DIGEST_PREFIX)
        .filter(|hex| is_lowercase_sha256_hex(hex))
        .map(str::to_owned)
        .ok_or_else(|| {
            format!(
                "{DIGEST_MALFORMED_CODE}: {variable} must be `{DIGEST_PREFIX}` followed by 64 \
                 lowercase hex digits; see `explain {DIGEST_MALFORMED_CODE}`"
            )
        })
}

/// One token slot of a service: the variable that holds the token, and its sibling that holds the
/// digest of the token instead. An unset or empty value is absent.
#[derive(Clone, Copy)]
pub struct TokenSlot<'a> {
    pub token_variable: &'a str,
    pub token: Option<&'a str>,
    pub digest_variable: &'a str,
    pub digest: Option<&'a str>,
}

impl TokenSlot<'_> {
    /// The digest of the credential this slot holds, or `None` when it holds none. A token is
    /// checked with [`check_token`] and hashed. A slot with both forms is refused.
    fn resolve(&self) -> Result<Option<String>, String> {
        fn present(value: Option<&str>) -> Option<&str> {
            value.filter(|value| !value.is_empty())
        }
        match (present(self.token), present(self.digest)) {
            (None, None) => Ok(None),
            (Some(_), Some(_)) => Err(format!(
                "{TOKEN_AND_DIGEST_CODE}: {} and {} are both set; give the token or its digest, \
                 not both; see `explain {TOKEN_AND_DIGEST_CODE}`",
                self.token_variable, self.digest_variable
            )),
            (None, Some(digest)) => parse_digest(self.digest_variable, digest).map(Some),
            (Some(token), None) => {
                if token.trim().is_empty() {
                    return Err(format!(
                        "{} must contain a non-whitespace token",
                        self.token_variable
                    ));
                }
                check_token(self.token_variable, token)?;
                Ok(Some(sha256_hex(token.as_bytes())))
            }
        }
    }
}

/// The digests of the credentials the `slots` hold, in order. A token in a slot is hashed at once,
/// so the authentication keeps digests only. Empty when no slot holds a credential.
pub fn resolve_slots(slots: &[TokenSlot<'_>]) -> Result<Vec<String>, String> {
    let mut digests = Vec::new();
    for slot in slots {
        digests.extend(slot.resolve()?);
    }
    Ok(digests)
}

/// The header that carries the raw serve token, lower-cased. `configured` is the value of the
/// environment variable that renames it; `None` or an empty value selects `default`.
/// Headers that carry the bearer form, an identity token of a platform proxy, or the framing of
/// the request are refused (`authorization`, `host`, `content-length`, `transfer-encoding`,
/// `connection`, `cookie`, `proxy-authorization`, `x-serverless-authorization`).
pub fn token_header_name(configured: Option<&str>, default: &str) -> Result<String, String> {
    let name = configured
        .filter(|name| !name.is_empty())
        .unwrap_or(default);
    let denied = [
        "authorization",
        "host",
        "content-length",
        "transfer-encoding",
        "connection",
        "cookie",
        "proxy-authorization",
        "x-serverless-authorization",
    ];
    let valid = !name.is_empty()
        && name.len() <= 128
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_');
    if !valid || denied.iter().any(|d| name.eq_ignore_ascii_case(d)) {
        return Err(
            "the serve token header name must be an HTTP header name that is not Authorization, \
             Host, Content-Length, Transfer-Encoding, Connection, Cookie, Proxy-Authorization \
             or X-Serverless-Authorization"
                .to_owned(),
        );
    }
    Ok(name.to_ascii_lowercase())
}

/// Lets at most `max` events through per one-second window and counts the rest, so a flood of
/// refused requests cannot fill a log.
pub struct LogLimiter {
    max: u32,
    state: std::sync::Mutex<LimiterState>,
}

struct LimiterState {
    window: Option<std::time::Instant>,
    logged: u32,
    suppressed: u64,
}

impl LogLimiter {
    pub const fn new(max_per_second: u32) -> Self {
        Self {
            max: max_per_second,
            state: std::sync::Mutex::new(LimiterState {
                window: None,
                logged: 0,
                suppressed: 0,
            }),
        }
    }

    /// `Some(n)` when the event may be logged, with `n` the events suppressed since the last one
    /// that was; `None` when it is suppressed and counted.
    pub fn admit(&self, now: std::time::Instant) -> Option<u64> {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let fresh = state.window.is_none_or(|start| {
            now.saturating_duration_since(start) >= std::time::Duration::from_secs(1)
        });
        if fresh {
            state.window = Some(now);
            state.logged = 0;
        }
        if state.logged < self.max {
            state.logged += 1;
            Some(std::mem::take(&mut state.suppressed))
        } else {
            state.suppressed += 1;
            None
        }
    }
}

/// Multi-token rotatable bearer auth (`51-1`). It holds the SHA-256 digests of the active tokens,
/// never a token: a presented token is hashed and its digest compared in constant time.
#[derive(Clone)]
pub struct RotatableBearerAuth {
    /// Lowercase hex SHA-256, 64 bytes each.
    digests: Vec<String>,
}

impl fmt::Debug for RotatableBearerAuth {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RotatableBearerAuth")
            .finish_non_exhaustive()
    }
}

impl RotatableBearerAuth {
    /// Construct from a list of active tokens (e.g. primary + secondary during rotation). Each is
    /// hashed here and not kept.
    pub fn new<I, S>(tokens: I) -> Result<Self, String>
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        Self::from_digests(
            tokens
                .into_iter()
                .map(Into::into)
                .filter(|t: &String| !t.trim().is_empty())
                .map(|token| sha256_hex(token.as_bytes())),
        )
    }

    /// Construct from the lowercase hex SHA-256 digests of the active tokens, as
    /// [`resolve_slots`] returns them.
    pub fn from_digests<I, S>(digests: I) -> Result<Self, String>
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        let digests: Vec<String> = digests.into_iter().map(Into::into).collect();
        if digests.is_empty() || !digests.iter().all(|d| is_lowercase_sha256_hex(d)) {
            return Err("at least one non-empty bearer token is required".to_string());
        }
        Ok(Self { digests })
    }

    /// Constant-time verification of an `Authorization: Bearer <token>` header value.
    pub fn verify_header(&self, header_value: &str) -> bool {
        let Some((scheme, token)) = header_value.split_once(' ') else {
            return false;
        };
        if !scheme.eq_ignore_ascii_case("bearer") {
            return false;
        }
        self.verify_token(token)
    }

    /// Constant-time verification of a raw token, as a dedicated header such as
    /// `X-Runnel-Token` carries it. The digest of `token` is compared with every active digest.
    pub fn verify_token(&self, token: &str) -> bool {
        let presented = sha256_hex(token.as_bytes());
        let mut matched = false;
        for active in &self.digests {
            matched |= constant_time_eq(active.as_bytes(), presented.as_bytes());
        }
        matched
    }

    /// Whether a request passes: the `Authorization` value holds a valid bearer token, or the
    /// dedicated header holds a valid raw token. Both are always evaluated, so the time taken
    /// does not tell which one matched.
    pub fn verify_request(&self, authorization: Option<&str>, token_header: Option<&str>) -> bool {
        let bearer = authorization.is_some_and(|value| self.verify_header(value));
        let raw = token_header.is_some_and(|value| self.verify_token(value));
        bearer | raw
    }
}

/// Generic OIDC JWT/JWKS verification policy (`51-2`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OidcVerificationPolicy {
    pub issuer: String,
    pub audience: String,
    pub jwks_uri: String,
    pub allowed_algorithms: Vec<String>,
}

/// Minimal decoded JWT header/claims for OIDC policy validation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OidcTokenClaims {
    pub alg: String,
    pub iss: String,
    pub aud: String,
    pub sub: String,
    pub exp: u64,
}

/// Validate OIDC token claims against `policy` at `now_epoch_secs` (`51-2`).
pub fn validate_oidc_claims(
    policy: &OidcVerificationPolicy,
    claims: &OidcTokenClaims,
    now_epoch_secs: u64,
) -> Result<(), String> {
    if claims.alg.eq_ignore_ascii_case("none")
        || !policy.allowed_algorithms.iter().any(|a| a == &claims.alg)
    {
        return Err(format!("disallowed JWT algorithm `{}`", claims.alg));
    }
    if claims.iss != policy.issuer {
        return Err(format!("issuer mismatch: `{}`", claims.iss));
    }
    if claims.aud != policy.audience {
        return Err(format!("audience mismatch: `{}`", claims.aud));
    }
    if claims.sub.trim().is_empty() {
        return Err("missing subject claim".to_string());
    }
    if claims.exp <= now_epoch_secs {
        return Err("token is expired".to_string());
    }
    Ok(())
}

/// Fail-closed guard refusing non-loopback `serve` binds without authentication (`51-3`, `43-2`).
pub fn validate_serve_bind_security(bind_addr: IpAddr, has_auth: bool) -> Result<(), String> {
    if !bind_addr.is_loopback() && !has_auth {
        return Err(format!(
            "refusing non-loopback bind `{bind_addr}` without bearer or OIDC authentication"
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn verifies_rotatable_bearer_oidc_claims_and_bind_guard() {
        let auth = RotatableBearerAuth::new(["tok-old", "tok-new"]).unwrap();
        assert!(!format!("{auth:?}").contains("tok-old"));
        assert!(auth.verify_header("Bearer tok-old"));
        assert!(auth.verify_header("Bearer tok-new"));
        assert!(auth.verify_header("bEaReR tok-new"));
        assert!(!auth.verify_header("Bearer tok-bad"));

        assert!(auth.verify_token("tok-old"));
        assert!(!auth.verify_token("Bearer tok-old"));
        assert!(auth.verify_request(Some("Bearer SIGNATURE_REMOVED_BY_GOOGLE"), Some("tok-new")));
        assert!(auth.verify_request(Some("Bearer tok-old"), None));
        assert!(auth.verify_request(Some("Bearer tok-old"), Some("wrong")));
        assert!(!auth.verify_request(Some("Bearer wrong"), Some("wrong")));
        assert!(!auth.verify_request(None, None));

        let policy = OidcVerificationPolicy {
            issuer: "https://accounts.google.com".to_string(),
            audience: "https://runnel.example.com".to_string(),
            jwks_uri: "https://www.googleapis.com/oauth2/v3/certs".to_string(),
            allowed_algorithms: vec!["RS256".to_string()],
        };
        let valid = OidcTokenClaims {
            alg: "RS256".to_string(),
            iss: "https://accounts.google.com".to_string(),
            aud: "https://runnel.example.com".to_string(),
            sub: "svc@proj.example.invalid".to_string(),
            exp: 2000,
        };
        assert!(validate_oidc_claims(&policy, &valid, 1000).is_ok());
        assert!(validate_oidc_claims(&policy, &valid, 2000).is_err());

        assert!(validate_serve_bind_security("127.0.0.1".parse().unwrap(), false).is_ok());
        assert!(validate_serve_bind_security("0.0.0.0".parse().unwrap(), false).is_err());
        assert!(validate_serve_bind_security("0.0.0.0".parse().unwrap(), true).is_ok());
    }

    #[test]
    fn token_length_and_header_name_rules() {
        let long = "a".repeat(MIN_TOKEN_BYTES);
        assert!(check_token("V", &long).is_ok());
        let short = "a".repeat(MIN_TOKEN_BYTES - 1);
        let message = check_token("V", &short).unwrap_err();
        assert!(message.starts_with(TOKEN_TOO_SHORT_CODE), "{message}");
        assert!(!message.contains(&short));
        assert_eq!(
            token_header_name(None, "X-Runnel-Token").unwrap(),
            "x-runnel-token"
        );
        assert_eq!(
            token_header_name(Some(""), "X-Runnel-Token").unwrap(),
            "x-runnel-token"
        );
        assert_eq!(
            token_header_name(Some("X-My_Tok"), "d").unwrap(),
            "x-my_tok"
        );
        for bad in [
            "Authorization",
            "Host",
            "content-length",
            "Transfer-Encoding",
            "CONNECTION",
            "Cookie",
            "Proxy-Authorization",
            "X-Serverless-Authorization",
            "a b",
            "a:b",
            "é",
        ] {
            assert!(token_header_name(Some(bad), "d").is_err(), "{bad}");
        }
    }

    #[test]
    fn a_token_that_cannot_match_a_request_is_refused() {
        let good = "a".repeat(MIN_TOKEN_BYTES);
        for bad in [
            format!("{good}\n"),
            format!("{good} "),
            format!(" {good}"),
            format!("{good}\r\n"),
            format!("{good}\t"),
            format!("{good} inner"),
            format!("{good}\u{e9}"),
            format!("{good}\0"),
        ] {
            let message = check_token("V", &bad).unwrap_err();
            assert!(message.starts_with(TOKEN_MALFORMED_CODE), "{message:?}");
            assert!(!message.contains(&good), "{message}");
        }
        // The base64 alphabet and the common separators pass.
        assert!(check_token("V", &format!("{good}+/=-_.~")).is_ok());
    }

    const SLOTS: [(&str, &str); 2] = [("TOKEN", "TOKEN_SHA256"), ("PREVIOUS", "PREVIOUS_SHA256")];

    fn slots<'a>(token: [Option<&'a str>; 2], digest: [Option<&'a str>; 2]) -> Vec<TokenSlot<'a>> {
        (0..2)
            .map(|i| TokenSlot {
                token_variable: SLOTS[i].0,
                token: token[i],
                digest_variable: SLOTS[i].1,
                digest: digest[i],
            })
            .collect()
    }

    #[test]
    fn a_digest_authenticates_the_token_it_was_made_from_and_nothing_else() {
        let token = "a".repeat(MIN_TOKEN_BYTES);
        let digest = token_digest(&token);
        assert!(digest.starts_with(DIGEST_PREFIX));
        assert_eq!(digest.len(), DIGEST_PREFIX.len() + 64);
        let digests = resolve_slots(&slots([None, None], [Some(&digest), None])).unwrap();
        let auth = RotatableBearerAuth::from_digests(digests).unwrap();
        assert!(auth.verify_header(&format!("Bearer {token}")));
        assert!(auth.verify_token(&token));
        assert!(!auth.verify_token(&"b".repeat(MIN_TOKEN_BYTES)));
        // The digest string itself is not a credential.
        assert!(!auth.verify_header(&format!("Bearer {digest}")));
        assert!(!auth.verify_token(&digest));
        assert!(!auth.verify_token(digest.trim_start_matches(DIGEST_PREFIX)));
        assert!(!format!("{auth:?}").contains(&digest));
    }

    #[test]
    fn digests_rotate_like_tokens_and_the_two_forms_mix() {
        let old = "o".repeat(MIN_TOKEN_BYTES);
        let new = "n".repeat(MIN_TOKEN_BYTES);
        for (token, digest) in [
            (
                [None, None],
                [Some(token_digest(&new)), Some(token_digest(&old))],
            ),
            ([Some(new.clone()), None], [None, Some(token_digest(&old))]),
        ] {
            let token = [token[0].as_deref(), token[1].as_deref()];
            let digest = [digest[0].as_deref(), digest[1].as_deref()];
            let digests = resolve_slots(&slots(token, digest)).unwrap();
            let auth = RotatableBearerAuth::from_digests(digests).unwrap();
            assert!(auth.verify_token(&old) && auth.verify_token(&new));
            assert!(!auth.verify_token(&"x".repeat(MIN_TOKEN_BYTES)));
        }
    }

    #[test]
    fn a_malformed_digest_is_refused_with_the_registered_code_and_never_echoed() {
        let hex = "0123456789abcdef".repeat(4);
        for bad in [
            hex.clone(),
            format!("sha256:{}", &hex[1..]),
            format!("sha256:{hex}0"),
            format!("sha256:{}", hex.to_uppercase().replace('E', "A")),
            format!("SHA256:{hex}"),
            format!("sha256:{hex}\n"),
            format!("sha256: {hex}"),
            format!("sha512:{hex}"),
            format!("sha256:{}g", &hex[1..]),
            "sha256:".to_owned(),
        ] {
            let message = resolve_slots(&slots([None, None], [Some(&bad), None])).unwrap_err();
            assert!(message.starts_with(DIGEST_MALFORMED_CODE), "{message}");
            assert!(message.contains("TOKEN_SHA256"), "{message}");
            assert!(!message.contains(&hex), "{message}");
        }
        let ok = format!("sha256:{hex}");
        assert!(resolve_slots(&slots([None, None], [None, Some(&ok)])).is_ok());
        assert!(
            resolve_slots(&slots([None, None], [None, Some("")]))
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn a_slot_with_a_token_and_a_digest_is_refused() {
        let token = "a".repeat(MIN_TOKEN_BYTES);
        let digest = token_digest(&token);
        for (t, d) in [
            ([Some(token.as_str()), None], [Some(digest.as_str()), None]),
            ([None, Some(token.as_str())], [None, Some(digest.as_str())]),
        ] {
            let message = resolve_slots(&slots(t, d)).unwrap_err();
            assert!(message.starts_with(TOKEN_AND_DIGEST_CODE), "{message}");
            assert!(
                !message.contains(&token) && !message.contains(&digest),
                "{message}"
            );
        }
        assert!(
            resolve_slots(&slots([None, None], [None, None]))
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn a_plaintext_slot_keeps_its_checks() {
        let short = "a".repeat(MIN_TOKEN_BYTES - 1);
        let message = resolve_slots(&slots([Some(&short), None], [None, None])).unwrap_err();
        assert!(message.starts_with(TOKEN_TOO_SHORT_CODE), "{message}");
        let message = resolve_slots(&slots([None, Some("  ")], [None, None])).unwrap_err();
        assert!(message.contains("PREVIOUS"), "{message}");
    }

    #[test]
    fn the_log_limiter_lets_a_fixed_number_through_per_second_and_counts_the_rest() {
        use std::time::{Duration, Instant};
        let limiter = LogLimiter::new(5);
        let start = Instant::now();
        let admitted: Vec<_> = (0..100).filter_map(|_| limiter.admit(start)).collect();
        assert_eq!(admitted, [0; 5]);
        assert_eq!(limiter.admit(start + Duration::from_millis(999)), None);
        // The next window logs again and reports what was suppressed: 95 + 1.
        assert_eq!(limiter.admit(start + Duration::from_secs(1)), Some(96));
        assert_eq!(limiter.admit(start + Duration::from_secs(1)), Some(0));
    }

    #[test]
    fn serve_variables_are_removed_from_a_child_environment() {
        let mut command = std::process::Command::new("true");
        for name in SERVE_ENV_VARIABLES {
            command.env(name, "x");
        }
        command.env("KEEP_ME", "y");
        remove_serve_variables(&mut command);
        let envs: std::collections::BTreeMap<_, _> = command
            .get_envs()
            .map(|(k, v)| (k.to_string_lossy().into_owned(), v.is_some()))
            .collect();
        for name in SERVE_ENV_VARIABLES {
            assert_eq!(envs.get(name), Some(&false), "{name}");
        }
        assert_eq!(envs.get("KEEP_ME"), Some(&true));
    }
}

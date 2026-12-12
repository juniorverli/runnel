//! The origin policy of a file download: which URL a request may reach, and which headers may go
//! with it.
use crate::execution::{ExecutionError, HttpRequest, safe_url};

/// The part of the policy that decides which URL a request may reach.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct OriginPolicy {
    allowed: Vec<url::Origin>,
}

impl OriginPolicy {
    /// The origins are reviewed configuration, each `https://host[:port]`. An entry that is not a
    /// safe URL is `Err`, so a typo never widens or silently narrows the list.
    ///
    /// # Errors
    /// [`ExecutionError::UnsafeRequest`] for an entry [`safe_url`] refuses.
    pub fn new<S: AsRef<str>>(allowed_origins: &[S]) -> Result<Self, ExecutionError> {
        let allowed = allowed_origins
            .iter()
            .map(|origin| safe_url(origin.as_ref()).map(|url| url.origin()))
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Self { allowed })
    }

    /// Whether `target` is at an allowed origin. A plain `http` target matches an entry with the
    /// same host and the same explicit port (the entry names the origin; the scheme there is the
    /// operator's `https` spelling of it).
    #[must_use]
    pub fn permits(&self, target: &url::Url) -> bool {
        self.allowed.iter().any(|origin| {
            if target.scheme() == "http" {
                matches_plain(origin, target)
            } else {
                *origin == target.origin()
            }
        })
    }
}

fn matches_plain(origin: &url::Origin, target: &url::Url) -> bool {
    let url::Origin::Tuple(_, host, port) = origin else {
        return false;
    };
    target.host().is_some_and(|h| h.to_owned() == *host) && target.port().unwrap_or(80) == *port
}

/// The origin policy of one request, as the attachment transfer states it: the target must be at
/// an allowed origin, and no header may go anywhere but `credential_origin`. `Host` and
/// `Proxy-Authorization` are never allowed. The allow-list must be configured and reviewed by the
/// operator, never derived from payload URLs. An origin check does not block private addresses
/// or DNS rebinding; enforce network egress separately.
///
/// # Errors
/// [`ExecutionError::UnsafeRequest`] when the request breaks the policy.
pub fn check_download_request(
    request: &HttpRequest,
    allowed_origins: &[&str],
    credential_origin: &str,
) -> Result<(), ExecutionError> {
    let target = safe_url(&request.url)?;
    let credential_origin = safe_url(credential_origin)?.origin();
    let policy = OriginPolicy::new(allowed_origins)?;
    let target_origin = target.origin();
    if !policy.allowed.contains(&target_origin)
        || (target_origin != credential_origin && !request.headers.is_empty())
        || request.headers.keys().any(|name| forbidden_header(name))
    {
        return Err(ExecutionError::UnsafeRequest);
    }
    Ok(())
}

pub(super) fn forbidden_header(name: &str) -> bool {
    name.eq_ignore_ascii_case("host") || name.eq_ignore_ascii_case("proxy-authorization")
}

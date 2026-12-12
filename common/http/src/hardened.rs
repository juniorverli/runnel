//! The one hardened blocking reqwest client builder. Every client that sends credentials, or
//! talks to a production endpoint, is built here: no redirects, no proxy, no implicit decoding.
use crate::egress::EgressPolicy;
use std::time::Duration;

/// Per-caller settings for [`hardened_blocking_builder`]. The redirect, proxy and decompression
/// policy is fixed inside the builder and cannot be switched off from here.
#[derive(Clone, Debug)]
pub struct HardenedOptions {
    /// `true` for every production caller. The source client sets it to `false` only when a connection lists `insecure_http_hosts`, and then checks each URL against that list itself. Only a loopback test fixture uses `false` besides.
    pub https_only: bool,
    /// Applied only when `Some`; `None` keeps reqwest's own connect timeout.
    pub connect_timeout: Option<Duration>,
    /// Applied only when `Some`. reqwest exposes it on its async builder only.
    pub read_timeout: Option<Duration>,
    /// `Some(true)`: 60 s idle, 10 s interval, 6 retries. `Some(false)`: off. `None`: reqwest default.
    pub tcp_keepalive: Option<bool>,
    /// `true` applies `reqwest::retry::never()`, so a request is never sent twice.
    pub never_retry: bool,
    /// An extra trust root, for a caller with a private certificate authority.
    pub root_certificate: Option<reqwest::Certificate>,
    /// A client certificate for a server that asks for one. `None` presents none. Its `Debug`
    /// prints only the type name, so deriving `Debug` here cannot print the key.
    pub client_identity: Option<reqwest::Identity>,
    /// `Some(policy)` refuses the destinations the policy refuses, by name and by resolved
    /// address. `None` checks nothing here; a caller checks its URL itself.
    pub egress: Option<EgressPolicy>,
}

impl HardenedOptions {
    /// HTTPS only, with every optional setting left at its default.
    pub fn https() -> Self {
        Self {
            https_only: true,
            connect_timeout: None,
            read_timeout: None,
            tcp_keepalive: None,
            never_retry: false,
            root_certificate: None,
            client_identity: None,
            egress: None,
        }
    }
}

/// The client could not be built. The reqwest error is not kept, so no detail leaks outward.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HardenedClientError;

/// The hardened blocking builder. Redirects are never followed, proxies are never read from the
/// environment, and no body is decoded implicitly, whatever the caller passes.
pub fn hardened_blocking_builder(options: &HardenedOptions) -> reqwest::blocking::ClientBuilder {
    // reqwest 0.13 exposes read_timeout on its async builder, which can be
    // converted to the blocking builder without changing response handling.
    let mut builder = reqwest::Client::builder()
        .https_only(options.https_only)
        .redirect(reqwest::redirect::Policy::none())
        .no_proxy()
        // Feature unification must not enable unbounded decompression.
        .no_gzip()
        .no_brotli()
        .no_deflate()
        .no_zstd();
    if let Some(policy) = options.egress.as_ref().filter(|policy| policy.enforces()) {
        builder = builder.dns_resolver(policy.resolver());
    }
    if let Some(connect_timeout) = options.connect_timeout {
        builder = builder.connect_timeout(connect_timeout);
    }
    if let Some(read_timeout) = options.read_timeout {
        builder = builder.read_timeout(read_timeout);
    }
    builder = match options.tcp_keepalive {
        Some(true) => builder
            .tcp_keepalive(Duration::from_secs(60))
            .tcp_keepalive_interval(Duration::from_secs(10))
            .tcp_keepalive_retries(6),
        Some(false) => builder
            .tcp_keepalive(None::<Duration>)
            .tcp_keepalive_interval(None::<Duration>)
            .tcp_keepalive_retries(None::<u32>),
        None => builder,
    };
    if let Some(root) = &options.root_certificate {
        builder = builder.add_root_certificate(root.clone());
    }
    if let Some(identity) = &options.client_identity {
        builder = builder.identity(identity.clone());
    }
    let builder: reqwest::blocking::ClientBuilder = builder.into();
    if options.never_retry {
        builder.retry(reqwest::retry::never())
    } else {
        builder
    }
}

/// Builds a hardened blocking client from [`hardened_blocking_builder`].
pub fn hardened_blocking_client(
    options: &HardenedOptions,
) -> Result<reqwest::blocking::Client, HardenedClientError> {
    hardened_blocking_builder(options)
        .build()
        .map_err(|_| HardenedClientError)
}

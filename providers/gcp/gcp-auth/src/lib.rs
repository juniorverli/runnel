//! What every Google Cloud adapter shares. The crate holds no service client:
//!
//! - `auth`: Google OAuth access tokens from ADC or an injected token port.
//! - `lazy_runtime`: the blocking runtime an adapter builds on first use.
//! - `loopback`: the loopback-only endpoint check that test hooks of the service adapters use.
mod auth;
mod lazy_runtime;
mod loopback;

pub use auth::{
    BIGQUERY_SCOPE, BigQueryAccessToken, BigQueryAuthError, BigQueryTokenPort, GoogleAccessToken,
    GoogleAdcTokenProvider, GoogleAuthError, GoogleTokenPort,
};
pub use lazy_runtime::{LazyRuntime, LazyRuntimeError};
pub use loopback::{LOOPBACK_ENDPOINT_ENV, loopback_endpoint};

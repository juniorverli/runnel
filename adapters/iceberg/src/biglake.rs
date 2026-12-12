//! The BigLake catalog: the Iceberg REST client of `runnel-iceberg`, with Google's ADC token as its
//! authentication and the `X-Goog-User-Project` quota header. The REST protocol has one owner, in
//! `runnel-iceberg`; this module adds only what BigLake needs.
use crate::TableObjectRead;
use crate::rest::{BearerToken, CatalogAuth, CatalogExchange};
pub use crate::rest::{
    CatalogHttpPort, CatalogHttpResponse, CatalogMethod, ReqwestCatalogHttp, RestCatalog,
};
pub use crate::{CatalogError, CommitOutcome, LoadedTable};
use runnel_core::execution::ExecutionError;
use runnel_gcp_auth::GoogleTokenPort;
use runnel_gcs::GcsObjectStore;
use runnel_gcs::biglake_warehouse::biglake_project;
use runnel_gcs_client::StorageClient;
use std::fmt;
use std::time::Duration;

/// The BigLake authentication: a Google ADC token, sent as a bearer on every call. Any failure to
/// obtain a token is `Credentials`; the token value never leaves this type.
pub struct GoogleCatalogAuth<T> {
    token: T,
}

impl<T> GoogleCatalogAuth<T> {
    pub fn new(token: T) -> Self {
        Self { token }
    }
}

impl<T> fmt::Debug for GoogleCatalogAuth<T> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("GoogleCatalogAuth([redacted])")
    }
}

impl<T: GoogleTokenPort> CatalogAuth for GoogleCatalogAuth<T> {
    fn bearer(
        &mut self,
        _exchange: &mut dyn CatalogExchange,
        timeout: Duration,
    ) -> Result<Option<BearerToken>, CatalogError> {
        let token = self
            .token
            .access_token(timeout)
            .map_err(|_| CatalogError::Credentials)?;
        BearerToken::new(token.expose_to_authorization_header())
            .map(Some)
            .map_err(|_| CatalogError::Credentials)
    }
}

/// A BigLake catalog: the REST client with Google's token as its authentication.
pub type BigLakeCatalog<H, T> = RestCatalog<H, GoogleCatalogAuth<T>>;

/// The HTTP port for a BigLake catalog. The quota project rides in `X-Goog-User-Project`, which is
/// needed when the credential is user ADC, as it has no quota project of its own.
pub fn biglake_http(quota_project: &str) -> Result<ReqwestCatalogHttp, CatalogError> {
    ReqwestCatalogHttp::default().with_header("X-Goog-User-Project", quota_project)
}

/// A BigLake catalog client. `warehouse` must be `bl://projects/PROJECT/catalogs/CATALOG`, and
/// `base_uri` the catalog's REST endpoint, for example
/// `https://biglake.googleapis.com/iceberg/v1/restcatalog`.
pub fn biglake_catalog<H: CatalogHttpPort, T: GoogleTokenPort>(
    base_uri: &str,
    warehouse: &str,
    http: H,
    token: T,
) -> Result<BigLakeCatalog<H, T>, CatalogError> {
    if biglake_project(warehouse).is_none() {
        return Err(CatalogError::InvalidResponse);
    }
    RestCatalog::new(
        base_uri,
        Some(warehouse),
        http,
        GoogleCatalogAuth::new(token),
    )
}

/// The manifest lists and other objects a publication reads back, from the table's own bucket.
impl<C: StorageClient> TableObjectRead for GcsObjectStore<C> {
    fn read_table_object(
        &mut self,
        path: &str,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<Vec<u8>, ExecutionError> {
        self.read_object(path, max_bytes, timeout)
    }
}

#[cfg(test)]
#[path = "../tests/unit/biglake/tests.rs"]
mod tests;

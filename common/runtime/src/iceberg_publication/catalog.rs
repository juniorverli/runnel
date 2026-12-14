//! Opening a run's Iceberg catalog: the REST catalog of a document with its credential read and its
//! transport built, the BigLake catalog with Google's application default credentials (in a build with
//! the `biglake` feature), and the lent catalog the publication hands to the table functions.
//!
//! A REST catalog opened before the run is carried to the publication, so its OAuth2 token is
//! fetched once per run.
use super::Carried;
use super::credential::{CREDENTIAL_INVALID, credential, sigv4_credentials};
use super::table::{settings, stream_targets};
use runnel_core::ValidatedConfiguration;
use runnel_core::execution::SecretPort;
#[cfg(feature = "biglake")]
use runnel_gcp_auth::{GoogleAdcTokenProvider, GoogleTokenPort};
#[cfg(feature = "biglake")]
use runnel_gcs::biglake_warehouse::biglake_project;
#[cfg(feature = "biglake")]
use runnel_iceberg::biglake::{biglake_catalog, biglake_http};
use runnel_iceberg::contract::{CatalogSettings, RestAuth};
use runnel_iceberg::rest::{CatalogHttpPort, ReqwestCatalogHttp, RestCatalog};
use runnel_iceberg::sigv4::SigV4Signer;
use runnel_iceberg::{CatalogError, CommitOutcome, IcebergCatalog, LoadedTable};
use serde_json::Value;
use std::time::Duration;

/// Opens a run's REST catalog before the run starts, with its credential read and parsed. `None` for
/// any other destination; BigLake opens its catalog when the run reads the table. A table name that
/// cannot be made fails here, before the run asks anything of the source or the object store.
pub fn prepare_catalog(
    loaded: &ValidatedConfiguration,
    secrets: &mut impl SecretPort,
) -> Result<Option<Carried>, String> {
    let http = catalog_http(loaded, secrets)?;
    prepare_catalog_with(loaded, secrets, http)
}

/// The production transport for a document's REST catalog: HTTPS only, unless the document sets
/// `allow_insecure_loopback`, which also allows plain http on a loopback address (and no other). A
/// `sigv4` catalog gets its signer here, with the credential read from the document's reference or
/// the AWS credential chain, because the signature belongs to the transport, not to a bearer token.
pub(super) fn catalog_http(
    loaded: &ValidatedConfiguration,
    secrets: &mut impl SecretPort,
) -> Result<ReqwestCatalogHttp, String> {
    let Ok(settings) = settings(loaded) else {
        return Ok(ReqwestCatalogHttp::default());
    };
    Ok(match &settings.catalog {
        CatalogSettings::Rest {
            auth:
                RestAuth::SigV4 {
                    region,
                    service,
                    credentials_ref,
                },
            ..
        } => {
            let signer = match credentials_ref {
                None => SigV4Signer::from_default_chain(region, service),
                Some(reference) => {
                    let (key_id, secret, token) = sigv4_credentials(secrets, reference)?;
                    SigV4Signer::from_static(region, service, key_id, secret, token)
                }
            }
            .map_err(|_| CREDENTIAL_INVALID.to_owned())?;
            ReqwestCatalogHttp::default().with_signer(signer)
        }
        CatalogSettings::Rest {
            allow_insecure_loopback: true,
            ..
        } => ReqwestCatalogHttp::default().with_loopback(),
        _ => ReqwestCatalogHttp::default(),
    })
}

/// `prepare_catalog` over the given transport. Production passes the hardened reqwest port.
pub fn prepare_catalog_with<H>(
    loaded: &ValidatedConfiguration,
    secrets: &mut impl SecretPort,
    http: H,
) -> Result<Option<Carried>, String>
where
    H: CatalogHttpPort + Send + 'static,
{
    if !runnel_iceberg::declares_iceberg_table(&loaded.destination_bytes) {
        return Ok(None);
    }
    let settings = settings(loaded)?;
    stream_targets(loaded, &settings)?;
    let CatalogSettings::Rest {
        uri,
        warehouse,
        auth,
        allow_insecure_loopback,
    } = &settings.catalog
    else {
        return Ok(None);
    };
    let auth = credential(secrets, auth, *allow_insecure_loopback)?;
    let catalog = if *allow_insecure_loopback {
        RestCatalog::new_allowing_loopback(uri, warehouse.as_deref(), http, auth)
    } else {
        RestCatalog::new(uri, warehouse.as_deref(), http, auth)
    }
    .map_err(|error| format!("catalog {error:?}"))?;
    let carried: Carried = Box::new(catalog);
    Ok(Some(carried))
}

/// The BigLake catalog of a document, authenticated by Google's application default credentials.
#[cfg(feature = "biglake")]
pub(super) fn biglake_production(uri: &str, warehouse: &str) -> Result<Carried, String> {
    let project = biglake_project(warehouse).ok_or("warehouse is not a BigLake catalog")?;
    let http = biglake_http(project).map_err(|error| format!("catalog {error:?}"))?;
    open_biglake(uri, warehouse, http, GoogleAdcTokenProvider::default())
}

/// A build without the `biglake` feature has no BigLake client: a document that names one fails
/// the run before any request, with a reason that names the feature.
#[cfg(not(feature = "biglake"))]
pub(super) fn biglake_production(_uri: &str, _warehouse: &str) -> Result<Carried, String> {
    Err("this build has no BigLake catalog client: the biglake feature is off".to_owned())
}

/// The BigLake catalog over the given transport and token. Production passes the ADC token; tests
/// pass fakes.
#[cfg(feature = "biglake")]
pub fn open_biglake<H, T>(uri: &str, warehouse: &str, http: H, token: T) -> Result<Carried, String>
where
    H: CatalogHttpPort + Send + 'static,
    T: GoogleTokenPort + Send + 'static,
{
    let catalog = biglake_catalog(uri, warehouse, http, token)
        .map_err(|error| format!("catalog {error:?}"))?;
    let carried: Carried = Box::new(catalog);
    Ok(carried)
}

/// A boxed catalog lent to the generic publication, which takes a sized catalog. It also gives a new
/// table the location the document names; the publication itself passes none.
pub(super) struct Lent<'a, 'b> {
    pub(super) catalog: &'a mut (dyn IcebergCatalog + Send + 'b),
    pub(super) location: Option<String>,
}

impl IcebergCatalog for Lent<'_, '_> {
    fn ensure_namespace(&mut self, namespace: &str, timeout: Duration) -> Result<(), CatalogError> {
        self.catalog.ensure_namespace(namespace, timeout)
    }

    fn load_table(
        &mut self,
        namespace: &str,
        table: &str,
        timeout: Duration,
    ) -> Result<Option<LoadedTable>, CatalogError> {
        self.catalog.load_table(namespace, table, timeout)
    }

    fn create_table(
        &mut self,
        namespace: &str,
        table: &str,
        location: Option<&str>,
        schema: &Value,
        partition_spec: &Value,
        timeout: Duration,
    ) -> Result<LoadedTable, CatalogError> {
        let location = self.location.as_deref().or(location);
        self.catalog
            .create_table(namespace, table, location, schema, partition_spec, timeout)
    }

    fn commit(
        &mut self,
        namespace: &str,
        table: &str,
        requirements: Vec<Value>,
        updates: Vec<Value>,
        timeout: Duration,
    ) -> Result<CommitOutcome, CatalogError> {
        self.catalog
            .commit(namespace, table, requirements, updates, timeout)
    }
}

//! `runnel iceberg maintain`: expires the old snapshot references of the tables a destination publishes.
use super::catalog::{biglake_production, catalog_http, prepare_catalog_with};
use super::prerun::NO_CATALOG;
use super::table::{settings, stream_targets};
use super::{Carried, TIMEOUT};
use runnel_core::ValidatedConfiguration;
use runnel_core::execution::SecretPort;
use runnel_iceberg::contract::CatalogSettings;
use runnel_iceberg::publish::{MaintenanceOutcome, expire_snapshots};
use runnel_iceberg::rest::CatalogHttpPort;

/// What `runnel iceberg maintain` did: one line per table, and the code of every table the catalog or
/// the table's state refused.
#[derive(Debug, Default)]
pub struct MaintenanceReport {
    pub lines: Vec<String>,
    pub refused: Vec<&'static str>,
}

/// Expires the old snapshot references of every table the destination publishes, keeping `main` and the
/// newest `retain` snapshots. It opens the catalog the way a run does, with the run's credential, and it
/// returns one line per table. A table with nothing to expire is reported and nothing is committed for it.
pub fn maintain_destination(
    loaded: &ValidatedConfiguration,
    secrets: &mut impl SecretPort,
    retain: usize,
) -> Result<MaintenanceReport, String> {
    let http = catalog_http(loaded, secrets)?;
    maintain_destination_with(loaded, secrets, http, retain)
}

/// `maintain_destination` over the given transport. Production passes the hardened reqwest port.
pub fn maintain_destination_with<H>(
    loaded: &ValidatedConfiguration,
    secrets: &mut impl SecretPort,
    http: H,
    retain: usize,
) -> Result<MaintenanceReport, String>
where
    H: CatalogHttpPort + Send + 'static,
{
    if !runnel_iceberg::declares_iceberg_table(&loaded.destination_bytes) {
        return Err("the destination does not declare table: iceberg".to_owned());
    }
    let settings = settings(loaded)?;
    let targets = stream_targets(loaded, &settings)?;
    let mut catalog: Carried = match (
        &settings.catalog,
        prepare_catalog_with(loaded, secrets, http)?,
    ) {
        (_, Some(catalog)) => catalog,
        (CatalogSettings::BigLake { uri, warehouse }, None) => biglake_production(uri, warehouse)?,
        (CatalogSettings::Rest { .. }, None) => return Err(NO_CATALOG.to_owned()),
    };
    let mut report = MaintenanceReport::default();
    // A refused table does not stop the run: the tables after it still get their expiry, and the
    // caller exits non-zero at the end for the refusals.
    for target in &targets {
        let outcome = expire_snapshots(
            &mut *catalog,
            &settings.namespace,
            &target.table,
            retain,
            TIMEOUT,
        );
        report.lines.push(match &outcome {
            Ok(outcome) => maintenance_line(&target.table, outcome),
            Err(error) => format!("iceberg table {}: refused ({})", target.table, error.code()),
        });
        if let Err(error) = outcome {
            report.refused.push(error.code());
        }
    }
    Ok(report)
}

/// The line a table's expiry prints. It names the table and the number of references removed, no value.
pub(super) fn maintenance_line(table: &str, outcome: &MaintenanceOutcome) -> String {
    match outcome {
        MaintenanceOutcome::Unchanged => format!("iceberg table {table}: no snapshot to expire"),
        MaintenanceOutcome::NotPublished => {
            format!("iceberg table {table}: warning: not published yet, nothing to expire")
        }
        MaintenanceOutcome::Expired { removed, .. } => {
            format!("iceberg table {table}: expired {removed} snapshot references")
        }
    }
}

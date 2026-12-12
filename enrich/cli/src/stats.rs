//! The stats of the runs of a connection, kept in its store (slice S8).
//!
//! `runnel-enrich run` writes them after output commit ([`write_run`]). The drift check reads a window's
//! stats ([`read_days`]). The daily caps use the separate spend records.

use runnel_core::commit::CommitControlPort;
use runnel_enrich::CreateOutcome;
use runnel_enrich::stats::{OperationRunStats, day_prefix, stats_path};

use crate::store::ResultStore;

/// Writes the stats of one committed run, each create-only, and returns how many objects this call
/// wrote. A name that is already there is the same run's stats and stays as it is.
///
/// # Errors
/// The store's failure. Objects before it were written.
pub fn write_run<C: CommitControlPort>(
    store: &ResultStore<C>,
    connection: &str,
    stats: &[OperationRunStats],
) -> Result<usize, String> {
    let mut written = 0;
    for stat in stats {
        let path = stats_path(
            connection,
            &stat.day,
            &stat.table,
            &stat.operation,
            &stat.run_id,
        );
        if store.create_object(&path, &stat.to_json())? == CreateOutcome::Created {
            written += 1;
        }
    }
    Ok(written)
}

/// The stats of the days `days` (`YYYY-MM-DD`). An object that is not run stats is left out.
///
/// # Errors
/// The store's failure.
pub fn read_days<C: CommitControlPort>(
    store: &ResultStore<C>,
    connection: &str,
    days: &[String],
) -> Result<Vec<OperationRunStats>, String> {
    let mut found = Vec::new();
    for day in days {
        for path in store.list_objects(&day_prefix(connection, day))? {
            if let Some(stat) = store
                .read_object(&path)?
                .and_then(|text| OperationRunStats::from_json(&text))
            {
                found.push(stat);
            }
        }
    }
    Ok(found)
}

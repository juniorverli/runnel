//! Durable, digest-verified staging of a completed extraction.
//!
//! Extraction writes to a connection-local temporary table. Once it completes,
//! the rows are copied here under the run's `run_id` with a digest, so a
//! publication that fails can be retried without calling the source again.
//! Staging exists only for a complete extraction; a retry that cannot verify it
//! discards it and extracts again from the last committed cursor.

use crate::{SharedConnection, durable_schema};
use duckdb::Connection;
use runnel_core::commit::CursorCheckpoint;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

/// Reserved names; a stream table cannot take them.
pub(crate) const RESERVED_TABLES: [&str; 2] = ["runnel_staging_manifest", "runnel_staging_rows"];

/// What a verified staging carries besides its rows.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StagingManifest {
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub source_schema_observations:
        BTreeMap<usize, runnel_core::execution::SourceSchemaObservation>,
    pub destination_identity: String,
    pub rows: u64,
    pub digest: String,
    /// The committed-cursor digests of the attempt that extracted. A retry
    /// whose boundaries differ would publish against newer state, so it must
    /// not reuse this staging.
    pub cursor_boundaries: BTreeMap<String, String>,
    pub cursor_checkpoints: BTreeMap<usize, CursorCheckpoint>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub windows_remaining: bool,
    #[serde(default, skip_serializing_if = "is_zero_evictions")]
    pub partition_states_evicted: usize,
}

/// Progress observations captured with a completed extraction's durable rows.
pub(crate) struct StagingProgress<'a> {
    pub windows_remaining: bool,
    pub partition_states_evicted: usize,
    pub source_schema_observations:
        &'a BTreeMap<usize, runnel_core::execution::SourceSchemaObservation>,
}

fn is_zero_evictions(value: &usize) -> bool {
    *value == 0
}

/// Staging written by an earlier release holds rows without the contract's raw id. It only ever
/// caches an extraction that was not yet published, so it is dropped and the run extracts again.
fn migrate_in(connection: &Connection, durable: &str) -> Result<(), String> {
    let stale = crate::apply::has_column(connection, "runnel_staging_rows", "run_id")?
        && !crate::apply::has_column(connection, "runnel_staging_rows", "raw_id")?;
    if stale {
        connection
            .execute_batch(&format!(
                "DROP TABLE {durable}.runnel_staging_rows; DROP TABLE {durable}.runnel_staging_manifest;"
            ))
            .map_err(|_| "database_schema_failed".to_owned())?;
    }
    Ok(())
}

fn create_sql(durable: &str) -> String {
    format!(
        "CREATE TABLE IF NOT EXISTS {durable}.runnel_staging_manifest (run_id VARCHAR NOT NULL, manifest VARCHAR NOT NULL); CREATE TABLE IF NOT EXISTS {durable}.runnel_staging_rows (run_id VARCHAR NOT NULL, stream_index INTEGER NOT NULL, row_ordinal BIGINT NOT NULL, data VARCHAR NOT NULL, raw_id VARCHAR NOT NULL);"
    )
}

/// Row count and SHA-256 over `(stream, ordinal, data, raw id)` in stable order.
fn digest(
    connection: &Connection,
    from: &str,
    params: &[&dyn duckdb::ToSql],
) -> Result<(u64, String), String> {
    let mut statement = connection
        .prepare(&format!(
            "SELECT stream_index, row_ordinal, data, raw_id FROM {from} ORDER BY stream_index, row_ordinal"
        ))
        .map_err(|_| "database_read_failed".to_owned())?;
    let mut rows = statement
        .query(params)
        .map_err(|_| "database_read_failed".to_owned())?;
    let mut hasher = Sha256::new();
    let mut count = 0_u64;
    while let Some(row) = rows.next().map_err(|_| "database_read_failed".to_owned())? {
        let stream: i32 = row.get(0).map_err(|_| "database_read_failed".to_owned())?;
        let ordinal: i64 = row.get(1).map_err(|_| "database_read_failed".to_owned())?;
        let data: String = row.get(2).map_err(|_| "database_read_failed".to_owned())?;
        let raw_id: String = row.get(3).map_err(|_| "database_read_failed".to_owned())?;
        hasher.update(stream.to_be_bytes());
        hasher.update(ordinal.to_be_bytes());
        hasher.update((data.len() as u64).to_be_bytes());
        hasher.update(data.as_bytes());
        hasher.update((raw_id.len() as u64).to_be_bytes());
        hasher.update(raw_id.as_bytes());
        count += 1;
    }
    Ok((count, hex::encode(hasher.finalize())))
}

/// Copy the completed temporary staging under `run_id`, replacing any earlier
/// copy, in one transaction.
pub(crate) fn persist(
    connection: &SharedConnection,
    run_id: &str,
    destination_identity: &str,
    cursor_boundaries: &BTreeMap<String, String>,
    cursor_checkpoints: &BTreeMap<usize, CursorCheckpoint>,
    progress: StagingProgress<'_>,
) -> Result<(), String> {
    let connection = connection
        .lock()
        .map_err(|_| "database_lock_failed".to_owned())?;
    let durable = durable_schema(&connection).map_err(|_| "database_schema_failed".to_owned())?;
    let transaction = connection
        .unchecked_transaction()
        .map_err(|_| "database_transaction_failed".to_owned())?;
    ensure_in(&transaction, &durable)?;
    delete_in(&transaction, &durable, run_id)?;
    transaction
        .execute(
            &format!("INSERT INTO {durable}.runnel_staging_rows SELECT ?, stream_index, row_ordinal, data, raw_id FROM runnel_stage"),
            duckdb::params![run_id],
        )
        .map_err(|_| "database_write_failed".to_owned())?;
    let (rows, digest) = digest(&transaction, "runnel_stage", &[])?;
    let manifest = serde_json::to_string(&StagingManifest {
        source_schema_observations: progress.source_schema_observations.clone(),
        destination_identity: destination_identity.to_owned(),
        rows,
        digest,
        cursor_boundaries: cursor_boundaries.clone(),
        cursor_checkpoints: cursor_checkpoints.clone(),
        windows_remaining: progress.windows_remaining,
        partition_states_evicted: progress.partition_states_evicted,
    })
    .map_err(|_| "staging_invalid".to_owned())?;
    transaction
        .execute(
            &format!("INSERT INTO {durable}.runnel_staging_manifest VALUES (?, ?)"),
            duckdb::params![run_id, manifest],
        )
        .map_err(|_| "database_write_failed".to_owned())?;
    transaction
        .commit()
        .map_err(|_| "database_commit_failed".to_owned())
}

/// Load the verified staging of `run_id` into the temporary stage table.
///
/// Staging that is missing, was written for another destination, or fails its
/// digest is discarded and yields `None`, so the run extracts again.
pub(crate) fn restore(
    connection: &SharedConnection,
    run_id: &str,
    destination_identity: &str,
) -> Result<Option<StagingManifest>, String> {
    let connection = connection
        .lock()
        .map_err(|_| "database_lock_failed".to_owned())?;
    let durable = durable_schema(&connection).map_err(|_| "database_schema_failed".to_owned())?;
    ensure_in(&connection, &durable)?;
    let stored: Result<String, _> = connection.query_row(
        &format!("SELECT manifest FROM {durable}.runnel_staging_manifest WHERE run_id = ?"),
        duckdb::params![run_id],
        |row| row.get(0),
    );
    let manifest = match stored {
        Ok(text) => serde_json::from_str::<StagingManifest>(&text).ok(),
        Err(duckdb::Error::QueryReturnedNoRows) => return Ok(None),
        Err(_) => return Err("database_read_failed".to_owned()),
    };
    let verified = match manifest {
        Some(manifest) if manifest.destination_identity == destination_identity => {
            let observed = digest(
                &connection,
                &format!("{durable}.runnel_staging_rows WHERE run_id = ?"),
                &[&run_id],
            )?;
            (observed == (manifest.rows, manifest.digest.clone())).then_some(manifest)
        }
        _ => None,
    };
    let Some(manifest) = verified else {
        delete_in(&connection, &durable, run_id)?;
        return Ok(None);
    };
    connection
        .execute(
            &format!("INSERT INTO runnel_stage SELECT stream_index, row_ordinal, data, raw_id FROM {durable}.runnel_staging_rows WHERE run_id = ?"),
            duckdb::params![run_id],
        )
        .map_err(|_| "database_write_failed".to_owned())?;
    Ok(Some(manifest))
}

/// Drop the staging of every run except `keep`: a staging that is not the one
/// being retried was abandoned and its cursor state is already stale.
pub(crate) fn discard_except(connection: &SharedConnection, keep: &str) -> Result<(), String> {
    let connection = connection
        .lock()
        .map_err(|_| "database_lock_failed".to_owned())?;
    let durable = durable_schema(&connection).map_err(|_| "database_schema_failed".to_owned())?;
    ensure_in(&connection, &durable)?;
    for table in ["runnel_staging_manifest", "runnel_staging_rows"] {
        connection
            .execute(
                &format!("DELETE FROM {durable}.{table} WHERE run_id <> ?"),
                duckdb::params![keep],
            )
            .map_err(|_| "database_write_failed".to_owned())?;
    }
    Ok(())
}

/// Drop the staging of one run.
pub(crate) fn discard(connection: &SharedConnection, run_id: &str) -> Result<(), String> {
    let connection = connection
        .lock()
        .map_err(|_| "database_lock_failed".to_owned())?;
    let durable = durable_schema(&connection).map_err(|_| "database_schema_failed".to_owned())?;
    delete_in(&connection, &durable, run_id)
}

/// Delete the staging of `run_id` on `connection`, which may be a transaction.
/// The tables must exist.
pub(crate) fn delete_in(
    connection: &Connection,
    durable: &str,
    run_id: &str,
) -> Result<(), String> {
    for table in ["runnel_staging_manifest", "runnel_staging_rows"] {
        connection
            .execute(
                &format!("DELETE FROM {durable}.{table} WHERE run_id = ?"),
                duckdb::params![run_id],
            )
            .map_err(|_| "database_write_failed".to_owned())?;
    }
    Ok(())
}

/// Create the staging tables when absent, inside a publishing transaction.
pub(crate) fn ensure_in(connection: &Connection, durable: &str) -> Result<(), String> {
    migrate_in(connection, durable)?;
    connection
        .execute_batch(&create_sql(durable))
        .map_err(|_| "database_schema_failed".to_owned())
}

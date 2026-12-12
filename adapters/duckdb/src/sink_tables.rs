use duckdb::Connection;

use crate::{DestinationConfig, quote_identifier};

/// Store the committed cursor of one stream, in the caller's transaction.
pub(super) fn write_cursor_state(
    transaction: &Connection,
    state_table: &str,
    connection_id: &str,
    stream: &str,
    checkpoint: &runnel_core::commit::CursorCheckpoint,
) -> Result<(), String> {
    let checkpoint =
        serde_json::to_string(checkpoint).map_err(|_| "cursor_state_invalid".to_owned())?;
    transaction
        .execute(
            &format!("INSERT INTO {state_table} VALUES (?, ?, CAST(? AS JSON)) ON CONFLICT (connection_id, stream_name) DO UPDATE SET cursor_state = excluded.cursor_state"),
            duckdb::params![connection_id, stream, checkpoint],
        )
        .map_err(|_| "cursor_state_write_failed".to_owned())?;
    Ok(())
}

/// The cursor state table of a destination, created on first use.
pub(super) fn ensure_state_table(
    transaction: &Connection,
    durable: &str,
    config: &DestinationConfig,
) -> Result<String, String> {
    let state_table = format!(
        "{durable}.{}",
        quote_identifier(&format!("{}__runnel_state", config.table_prefix))
    );
    transaction
        .execute_batch(&format!(
            "CREATE TABLE IF NOT EXISTS {state_table} (connection_id VARCHAR NOT NULL, stream_name VARCHAR NOT NULL, cursor_state JSON NOT NULL, PRIMARY KEY (connection_id, stream_name));"
        ))
        .map_err(|_| "database_schema_failed".to_owned())?;
    Ok(state_table)
}

//! The tables of a run, and the staging statements that fill them.
//!
//! A run replaces or extends the table of every selected stream. The order that keeps the
//! previous result in place until its replacement is complete, and the cursor with it, lives in
//! [`crate::runtime`]:
//!
//! 1. The layout of every table that already exists is read and compared with the columns the
//!    run would write, before the source is read. A table with another layout is refused.
//! 2. The rows of each stream are loaded into a staging table of this attempt alone, page by
//!    page, and read back against a count and a digest.
//! 3. One `BatchExecuteStatement`, which the service runs as a single transaction, moves the
//!    commit pointer, inserts the run receipt and, for each stream, deletes the old rows of an
//!    overwrite and inserts the staged rows. A statement that fails, among them the guard that a
//!    run which lost its lease fails, rolls the whole batch back. `TRUNCATE` is never used: it
//!    commits the transaction it runs in.
//! 4. The staging tables are dropped.
//!
//! The Data API takes at most 40 statements in one batch, which bounds how many streams one run
//! can publish: see [`crate::store::MAX_BATCH_STATEMENTS`].

use std::collections::BTreeSet;

use runnel_core::mapping::RUNNEL_COLUMN_PREFIX;

use crate::columns::{Column, column_list, identifier_error};
use crate::planner::client_token_for_run;

pub use crate::store::MAX_BATCH_STATEMENTS;

/// The size one staging `INSERT` is kept under, unless a single row is larger.
pub const MAX_INSERT_BYTES: usize = 64 * 1024;
/// Prefix of the staging tables. A stream table cannot take it.
pub const STAGE_PREFIX: &str = "_runnel_stage_";

/// Why the tables of a run were refused.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PublishError {
    /// A stream's table name cannot be an identifier, or is reserved.
    TableNameInvalid,
    /// Two selected streams would write the same table.
    TableNameConflict,
}

/// The table name of a stream: its name, with the namespace in front when it has one, so that two
/// streams of the same name in different namespaces never share a table.
#[must_use]
pub fn target_table(stream_key: &str) -> String {
    match serde_json::from_str::<(Option<String>, String)>(stream_key) {
        Ok((Some(namespace), name)) => format!("{namespace}_{name}"),
        Ok((None, name)) => name,
        Err(_) => stream_key.to_owned(),
    }
}

/// The target and staging table of every stream key, in the order given. `salt` makes the staging
/// names those of one attempt.
///
/// # Errors
/// Refuses a name that cannot be an identifier or that takes the reserved prefix, and two streams
/// whose names are equal once the service folds case. Nothing was sent when it refuses.
pub fn plan_tables(
    stream_keys: &[String],
    salt: &str,
) -> Result<Vec<(String, String)>, PublishError> {
    let mut seen = BTreeSet::new();
    let mut tables = Vec::with_capacity(stream_keys.len());
    for key in stream_keys {
        let target = target_table(key);
        let folded = target.to_lowercase();
        if identifier_error(&target).is_some() || folded.starts_with(RUNNEL_COLUMN_PREFIX) {
            return Err(PublishError::TableNameInvalid);
        }
        if !seen.insert(folded) {
            return Err(PublishError::TableNameConflict);
        }
        let digest = client_token_for_run(&format!("{salt}:stage:{key}")).replace('-', "");
        tables.push((target, format!("{STAGE_PREFIX}{digest}")));
    }
    Ok(tables)
}

/// The staging `INSERT` statements of one stream, each under [`MAX_INSERT_BYTES`] unless one row
/// alone is larger.
#[must_use]
pub fn staging_inserts(stage: &str, columns: &[Column], rows: &[String]) -> Vec<String> {
    let head = format!("INSERT INTO {stage} ({}) VALUES ", column_list(columns));
    let mut statements = Vec::new();
    let mut current = String::new();
    for row in rows {
        if !current.is_empty() && current.len() + row.len() + 2 > MAX_INSERT_BYTES {
            statements.push(std::mem::take(&mut current));
        }
        if current.is_empty() {
            current.push_str(&head);
        } else {
            current.push_str(", ");
        }
        current.push_str(row);
    }
    if !current.is_empty() {
        statements.push(current);
    }
    statements
}

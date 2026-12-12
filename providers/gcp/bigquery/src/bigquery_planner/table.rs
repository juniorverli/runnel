//! Safe identifiers, connection-scoped table and staging names, and the
//! ownership labels that guard every publication.
use sha2::{Digest, Sha256};

use crate::bigquery_planner::{DestinationConfig, SchemaError};

/// Quote one BigQuery identifier component. Dots are not accepted here:
/// project, dataset, and table names must be validated and quoted separately.
pub fn quote_identifier(value: &str) -> Result<String, SchemaError> {
    if value.is_empty()
        || value.len() > 1024
        || !value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
    {
        return Err(SchemaError {
            path: "/identifier".to_owned(),
        });
    }
    Ok(format!("`{value}`"))
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TableRef {
    pub project: String,
    pub dataset: String,
    pub table: String,
}

impl DestinationConfig {
    /// Derive the permanent target for one connection's stream. The name is
    /// connection-scoped so connections that share a dataset and prefix never
    /// write the same table.
    pub fn table_for_stream(
        &self,
        connection_id: &str,
        stream_key: &str,
    ) -> Result<TableRef, SchemaError> {
        if stream_key.is_empty() || stream_key.len() > 4096 {
            return Err(SchemaError {
                path: "/stream_key".to_owned(),
            });
        }
        validate_connection_id(connection_id)?;
        let mut digest = Sha256::new();
        digest.update(b"runnel-bigquery-table-v2\n");
        digest.update(connection_id.as_bytes());
        digest.update(b"\n");
        digest.update(stream_key.as_bytes());
        let suffix = digest
            .finalize()
            .iter()
            .take(16)
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>();
        let table = format!("{}_{}", self.table_prefix, suffix);
        quote_identifier(&table)?;
        Ok(TableRef {
            project: self.project_id.clone(),
            dataset: self.dataset_id.clone(),
            table,
        })
    }

    /// Derive the permanent target for one control-store deployment,
    /// connection, and stream. The control bucket is a stable deployment
    /// namespace: deployments sharing a BigQuery dataset but using separate
    /// control buckets cannot overwrite one another's tables.
    pub fn table_for_scoped_stream(
        &self,
        control_scope: &str,
        connection_id: &str,
        stream_key: &str,
    ) -> Result<TableRef, SchemaError> {
        if stream_key.is_empty() || stream_key.len() > 4096 {
            return Err(SchemaError {
                path: "/stream_key".to_owned(),
            });
        }
        validate_control_scope(control_scope)?;
        validate_connection_id(connection_id)?;
        let mut digest = Sha256::new();
        digest.update(b"runnel-bigquery-table-v3\n");
        digest.update(control_scope.as_bytes());
        digest.update(b"\n");
        digest.update(connection_id.as_bytes());
        digest.update(b"\n");
        digest.update(stream_key.as_bytes());
        let suffix = digest
            .finalize()
            .iter()
            .take(16)
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>();
        let table = format!("{}_{}", self.table_prefix, suffix);
        quote_identifier(&table)?;
        Ok(TableRef {
            project: self.project_id.clone(),
            dataset: self.dataset_id.clone(),
            table,
        })
    }

    pub fn staging_table_for_attempt(
        &self,
        run_id: &str,
        attempt_id: &str,
        stream_key: &str,
    ) -> Result<String, SchemaError> {
        if [run_id, attempt_id, stream_key]
            .iter()
            .any(|part| part.is_empty() || part.len() > 4096)
        {
            return Err(SchemaError {
                path: "/attempt_identity".to_owned(),
            });
        }
        let mut digest = Sha256::new();
        digest.update(b"runnel-bigquery-stage-v1\0");
        for part in [run_id, attempt_id, stream_key] {
            digest.update((part.len() as u64).to_be_bytes());
            digest.update(part.as_bytes());
        }
        let suffix = digest
            .finalize()
            .iter()
            .take(16)
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>();
        Ok(format!("stage_{suffix}"))
    }
}

/// BigQuery label key that records which Runnel connection owns a table.
pub const CONNECTION_LABEL_KEY: &str = "runnel-connection";

/// Stable diagnostic for a table that exists without this connection's label.
pub const TABLE_NOT_OWNED_CODE: &str = "RNL-BIGQUERY-TABLE-NOT-OWNED";

/// Stable diagnostic for a committed stream whose table differs from the
/// connection-scoped target; the operator must reset or re-point the stream.
pub const TABLE_ADOPTION_REQUIRED_CODE: &str = "RNL-BIGQUERY-TABLE-ADOPTION-REQUIRED";

fn validate_connection_id(connection_id: &str) -> Result<(), SchemaError> {
    if connection_id.is_empty() || connection_id.len() > 4096 || connection_id.contains('\n') {
        return Err(SchemaError {
            path: "/connection_id".to_owned(),
        });
    }
    Ok(())
}

/// Label value identifying the owning connection: a lowercase hex digest,
/// always within BigQuery's 63-character label-value limit.
pub fn connection_label_value(connection_id: &str) -> Result<String, SchemaError> {
    validate_connection_id(connection_id)?;
    let mut digest = Sha256::new();
    digest.update(b"runnel-bigquery-connection-v1\n");
    digest.update(connection_id.as_bytes());
    Ok(digest
        .finalize()
        .iter()
        .take(16)
        .map(|byte| format!("{byte:02x}"))
        .collect())
}

/// Stable ownership value for a connection within a control-store deployment.
pub fn scoped_connection_label_value(
    control_scope: &str,
    connection_id: &str,
) -> Result<String, SchemaError> {
    validate_control_scope(control_scope)?;
    validate_connection_id(connection_id)?;
    let mut digest = Sha256::new();
    digest.update(b"runnel-bigquery-connection-v2\n");
    digest.update(control_scope.as_bytes());
    digest.update(b"\n");
    digest.update(connection_id.as_bytes());
    Ok(digest
        .finalize()
        .iter()
        .take(16)
        .map(|byte| format!("{byte:02x}"))
        .collect())
}

fn validate_control_scope(control_scope: &str) -> Result<(), SchemaError> {
    if control_scope.is_empty() || control_scope.len() > 4096 || control_scope.contains('\n') {
        return Err(SchemaError {
            path: "/control_scope".to_owned(),
        });
    }
    Ok(())
}

fn valid_label_value(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 63
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

/// Script statement that aborts the publication unless the target still
/// carries this connection's ownership label. Only validated identifiers and
/// a hex label value reach the SQL text.
pub(crate) fn ownership_assertion(
    target: &TableRef,
    owner_label: &str,
) -> Result<String, SchemaError> {
    if !valid_label_value(owner_label) {
        return Err(SchemaError {
            path: "/owner_label".to_owned(),
        });
    }
    let project = quote_identifier(&target.project)?;
    let dataset = quote_identifier(&target.dataset)?;
    // `quote_identifier` limits the table name to [A-Za-z0-9_-], so it is
    // safe inside a single-quoted string literal.
    quote_identifier(&target.table)?;
    Ok(format!(
        "ASSERT (SELECT COUNT(*) FROM {project}.{dataset}.INFORMATION_SCHEMA.TABLE_OPTIONS WHERE table_name = '{table}' AND option_name = 'labels' AND option_value LIKE '%STRUCT(\"{CONNECTION_LABEL_KEY}\", \"{owner_label}\")%') = 1 AS '{TABLE_NOT_OWNED_CODE}';",
        table = target.table
    ))
}

impl TableRef {
    pub(crate) fn sql(&self) -> Result<String, SchemaError> {
        Ok(format!(
            "{}.{}.{}",
            quote_identifier(&self.project)?,
            quote_identifier(&self.dataset)?,
            quote_identifier(&self.table)?
        ))
    }
}

#[cfg(test)]
#[path = "../../tests/unit/bigquery_planner/table/tests.rs"]
mod tests;

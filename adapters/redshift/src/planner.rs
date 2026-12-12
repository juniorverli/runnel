//! Pure SQL planner for Amazon Redshift: identifier quoting, type mapping,
//! S3 manifest generation, schema evolution, and `BatchExecuteStatement` plans.

use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};

/// Maximum `VARCHAR` length in Amazon Redshift.
pub const REDSHIFT_MAX_VARCHAR: usize = 65_535;
/// Default `VARCHAR` length when a string schema has no `maxLength`.
pub const REDSHIFT_DEFAULT_VARCHAR: usize = 65_535;

/// Redshift column types mapped from Runnel JSON schema types.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RedshiftType {
    Boolean,
    Int64,
    Float64,
    Decimal { scale: u8 },
    String { max_len: usize },
    Timestamp,
    TimestampTz,
    Binary,
    Super,
}

impl RedshiftType {
    /// Render the Redshift SQL type name.
    pub fn to_sql(&self) -> String {
        match self {
            Self::Boolean => "BOOLEAN".to_owned(),
            Self::Int64 => "BIGINT".to_owned(),
            Self::Float64 => "DOUBLE PRECISION".to_owned(),
            Self::Decimal { scale } => format!("DECIMAL(38, {})", (*scale).min(38)),
            Self::String { max_len } => {
                let len = (*max_len).clamp(1, REDSHIFT_MAX_VARCHAR);
                format!("VARCHAR({len})")
            }
            Self::Timestamp => "TIMESTAMP".to_owned(),
            Self::TimestampTz => "TIMESTAMPTZ".to_owned(),
            Self::Binary => "VARBYTE".to_owned(),
            Self::Super => "SUPER".to_owned(),
        }
    }
}

/// Column definition for a Redshift target table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColumnDef {
    pub name: String,
    pub data_type: RedshiftType,
    pub nullable: bool,
}

/// Write mode for a stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WriteMode {
    Append,
    Overwrite,
    DedupAppend,
    DedupHistory,
}

/// Plan for loading one stream's staged Parquet files from S3 into Redshift.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamLoadPlan {
    pub stream_name: String,
    pub write_mode: WriteMode,
    pub primary_key: Vec<String>,
    pub columns: Vec<ColumnDef>,
    pub existing_columns: Vec<ColumnDef>,
    /// S3 URI of the manifest file listing this run's exact Parquet files.
    pub manifest_s3_uri: String,
    /// IAM role ARN Redshift assumes to read from S3.
    pub iam_role_arn: String,
}

/// Entry in an S3 `COPY ... MANIFEST` JSON file.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct S3ManifestEntry {
    pub url: String,
    pub mandatory: bool,
}

/// S3 manifest JSON document for `COPY ... MANIFEST`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct S3Manifest {
    pub entries: Vec<S3ManifestEntry>,
}

/// Build an S3 manifest listing exact staged Parquet file URIs.
pub fn build_s3_manifest(s3_uris: &[String]) -> S3Manifest {
    S3Manifest {
        entries: s3_uris
            .iter()
            .map(|u| S3ManifestEntry {
                url: u.clone(),
                mandatory: true,
            })
            .collect(),
    }
}

/// Output of [`plan_commit_batch`]: pre-batch DDL and transactional batch statements.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlannedBatch {
    pub pre_batch_ddl: Vec<String>,
    pub batch_sqls: Vec<String>,
}

/// Errors from the Redshift SQL planner.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PlannerError {
    MissingPrimaryKey { stream: String },
    EmptyStreams,
    InvalidIdentifier(String),
}

impl std::fmt::Display for PlannerError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::MissingPrimaryKey { stream } => {
                write!(
                    f,
                    "stream '{stream}' uses deduplicating write mode without a primary key"
                )
            }
            Self::EmptyStreams => write!(f, "cannot plan a Redshift batch with no streams"),
            Self::InvalidIdentifier(id) => write!(f, "invalid Redshift identifier: '{id}'"),
        }
    }
}

impl std::error::Error for PlannerError {}

/// Quote a Redshift SQL identifier with double quotes, escaping embedded `"` as `""`.
pub fn quote_ident(ident: &str) -> String {
    let escaped = ident.replace('"', "\"\"");
    format!("\"{escaped}\"")
}

/// Format a schema-qualified Redshift table name `"schema"."table"`.
pub fn qualified_table(schema: &str, table: &str) -> String {
    format!("{}.{}", quote_ident(schema), quote_ident(table))
}

/// Escape a single-quoted SQL string literal.
fn quote_literal(s: &str) -> String {
    let escaped = s.replace('\'', "''");
    format!("'{escaped}'")
}

/// Derive a deterministic `ClientToken` (36-char UUID-like string) from `run_key`.
pub fn client_token_for_run(run_key: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(run_key.as_bytes());
    let digest = hasher.finalize();
    let hex_str = hex_encode(&digest[..16]);
    format!(
        "{}-{}-{}-{}-{}",
        &hex_str[0..8],
        &hex_str[8..12],
        &hex_str[12..16],
        &hex_str[16..20],
        &hex_str[20..32]
    )
}

fn hex_encode(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

/// Map a JSON Schema property definition to a [`RedshiftType`].
pub fn map_json_type(prop: &Value) -> RedshiftType {
    let format = prop.get("format").and_then(Value::as_str);
    let ty = prop.get("type").and_then(Value::as_str).or_else(|| {
        prop.get("type")
            .and_then(Value::as_array)
            .and_then(|arr| arr.iter().filter_map(Value::as_str).find(|t| *t != "null"))
    });

    match (ty, format) {
        (Some("boolean"), _) => RedshiftType::Boolean,
        (Some("integer"), _) => RedshiftType::Int64,
        (Some("number"), Some("decimal")) => {
            let scale = prop
                .get("scale")
                .and_then(Value::as_u64)
                .unwrap_or(9)
                .min(38) as u8;
            RedshiftType::Decimal { scale }
        }
        (Some("number"), _) => RedshiftType::Float64,
        (Some("string"), Some("date-time")) => RedshiftType::TimestampTz,
        (Some("string"), Some("timestamp")) => RedshiftType::Timestamp,
        (Some("string"), Some("byte") | Some("binary")) => RedshiftType::Binary,
        (Some("string"), _) => {
            let max_len = prop
                .get("maxLength")
                .and_then(Value::as_u64)
                .map(|n| (n as usize).clamp(1, REDSHIFT_MAX_VARCHAR))
                .unwrap_or(REDSHIFT_DEFAULT_VARCHAR);
            RedshiftType::String { max_len }
        }
        (Some("object") | Some("array"), _) => RedshiftType::Super,
        _ => RedshiftType::Super,
    }
}

/// Plan `ALTER TABLE ... ADD COLUMN` statements for newly appeared columns.
pub fn plan_schema_evolution(
    schema: &str,
    table: &str,
    existing: &[ColumnDef],
    desired: &[ColumnDef],
) -> Vec<String> {
    let target = qualified_table(schema, table);
    desired
        .iter()
        .filter(|col| !existing.iter().any(|e| e.name == col.name))
        .map(|col| {
            format!(
                "ALTER TABLE {target} ADD COLUMN {} {}",
                quote_ident(&col.name),
                col.data_type.to_sql()
            )
        })
        .collect()
}

/// Plan pre-batch DDL and the transactional `BatchExecuteStatement` SQL list.
pub fn plan_commit_batch(
    schema: &str,
    control_table: &str,
    connection_id: &str,
    run_key: &str,
    prior_committed_run_key: Option<&str>,
    streams: &[StreamLoadPlan],
) -> Result<PlannedBatch, PlannerError> {
    if streams.is_empty() {
        return Err(PlannerError::EmptyStreams);
    }

    let mut pre_batch_ddl = Vec::new();
    let mut batch_sqls = Vec::new();

    // 1. Pre-batch DDL: schema, control table, target tables, and schema evolution.
    pre_batch_ddl.push(format!(
        "CREATE SCHEMA IF NOT EXISTS {}",
        quote_ident(schema)
    ));
    let control_fq = qualified_table(schema, control_table);
    pre_batch_ddl.push(format!(
        "CREATE TABLE IF NOT EXISTS {control_fq} (\
         \"connection_id\" VARCHAR(512) NOT NULL, \
         \"run_key\" VARCHAR(512), \
         \"committed_at\" TIMESTAMPTZ, \
         PRIMARY KEY (\"connection_id\"))"
    ));

    for (idx, stream) in streams.iter().enumerate() {
        if matches!(
            stream.write_mode,
            WriteMode::DedupAppend | WriteMode::DedupHistory
        ) && stream.primary_key.is_empty()
        {
            return Err(PlannerError::MissingPrimaryKey {
                stream: stream.stream_name.clone(),
            });
        }

        let target_fq = qualified_table(schema, &stream.stream_name);
        let cols_ddl: Vec<String> = stream
            .columns
            .iter()
            .map(|c| {
                let null_sql = if c.nullable { "" } else { " NOT NULL" };
                format!(
                    "{} {}{}",
                    quote_ident(&c.name),
                    c.data_type.to_sql(),
                    null_sql
                )
            })
            .collect();
        pre_batch_ddl.push(format!(
            "CREATE TABLE IF NOT EXISTS {target_fq} ({})",
            cols_ddl.join(", ")
        ));
        pre_batch_ddl.extend(plan_schema_evolution(
            schema,
            &stream.stream_name,
            &stream.existing_columns,
            &stream.columns,
        ));

        // 2. Batch statements for this stream.
        let stg_name = format!("_runnel_stg_{idx}_{}", stream.stream_name);
        let stg_q = quote_ident(&stg_name);
        batch_sqls.push(format!("CREATE TEMP TABLE {stg_q} (LIKE {target_fq})"));
        batch_sqls.push(format!(
            "COPY {stg_q} FROM {} IAM_ROLE {} FORMAT AS PARQUET MANIFEST",
            quote_literal(&stream.manifest_s3_uri),
            quote_literal(&stream.iam_role_arn),
        ));

        let col_list: Vec<String> = stream
            .columns
            .iter()
            .map(|c| quote_ident(&c.name))
            .collect();
        let col_list_sql = col_list.join(", ");

        match stream.write_mode {
            WriteMode::Append => {
                batch_sqls.push(format!(
                    "INSERT INTO {target_fq} ({col_list_sql}) SELECT {col_list_sql} FROM {stg_q}"
                ));
            }
            WriteMode::Overwrite => {
                // Use DELETE + INSERT instead of TRUNCATE because TRUNCATE commits implicitly in Redshift.
                batch_sqls.push(format!("DELETE FROM {target_fq}"));
                batch_sqls.push(format!(
                    "INSERT INTO {target_fq} ({col_list_sql}) SELECT {col_list_sql} FROM {stg_q}"
                ));
            }
            WriteMode::DedupAppend | WriteMode::DedupHistory => {
                let join_pred: Vec<String> = stream
                    .primary_key
                    .iter()
                    .map(|pk| {
                        let pk_q = quote_ident(pk);
                        format!("{target_fq}.{pk_q} = {stg_q}.{pk_q}")
                    })
                    .collect();
                batch_sqls.push(format!(
                    "DELETE FROM {target_fq} USING {stg_q} WHERE {}",
                    join_pred.join(" AND ")
                ));
                batch_sqls.push(format!(
                    "INSERT INTO {target_fq} ({col_list_sql}) SELECT {col_list_sql} FROM {stg_q}"
                ));
            }
        }
    }

    // 3. Control-row CAS update and lost-race divide-by-zero guard.
    let conn_lit = quote_literal(connection_id);
    let run_lit = quote_literal(run_key);
    batch_sqls.push(format!(
        "INSERT INTO {control_fq} (\"connection_id\", \"run_key\", \"committed_at\") \
         SELECT {conn_lit}, NULL, NULL \
         WHERE NOT EXISTS (SELECT 1 FROM {control_fq} WHERE \"connection_id\" = {conn_lit})"
    ));

    let prior_cond = match prior_committed_run_key {
        Some(prior) => format!(
            "(\"run_key\" IS NULL OR \"run_key\" = {})",
            quote_literal(prior)
        ),
        None => "\"run_key\" IS NULL".to_owned(),
    };
    batch_sqls.push(format!(
        "UPDATE {control_fq} SET \"run_key\" = {run_lit}, \"committed_at\" = GETDATE() \
         WHERE \"connection_id\" = {conn_lit} AND {prior_cond}"
    ));

    // Redshift has no RAISE in plain SQL; divide by zero when the expected holder is absent
    // so BatchExecuteStatement fails and rolls back the entire transaction.
    batch_sqls.push(format!(
        "SELECT 1 / CASE WHEN EXISTS (\
         SELECT 1 FROM {control_fq} WHERE \"connection_id\" = {conn_lit} AND \"run_key\" = {run_lit}\
         ) THEN 1 ELSE 0 END"
    ));

    Ok(PlannedBatch {
        pre_batch_ddl,
        batch_sqls,
    })
}

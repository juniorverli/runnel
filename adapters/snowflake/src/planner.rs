//! Pure Snowflake SQL planner: identifier quoting, type mapping, schema evolution,
//! pre-transaction DDL, and multi-statement transactional DML with bind variables.

use std::collections::BTreeMap;

/// Snowflake write modes matching Runnel's SQL destination semantics.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WriteMode {
    Append,
    Overwrite,
    IncrementalDedup,
    OverwriteDeduped,
}

/// Snowflake column types.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SnowflakeType {
    Varchar,
    Number { precision: u8, scale: u8 },
    Float,
    Boolean,
    TimestampNtz,
    TimestampTz,
    Binary,
    Variant,
}

impl SnowflakeType {
    /// Render the SQL type name.
    #[must_use]
    pub fn to_sql(&self) -> String {
        match self {
            Self::Varchar => "VARCHAR".to_owned(),
            Self::Number { precision, scale } => format!("NUMBER({precision}, {scale})"),
            Self::Float => "FLOAT".to_owned(),
            Self::Boolean => "BOOLEAN".to_owned(),
            Self::TimestampNtz => "TIMESTAMP_NTZ".to_owned(),
            Self::TimestampTz => "TIMESTAMP_TZ".to_owned(),
            Self::Binary => "BINARY".to_owned(),
            Self::Variant => "VARIANT".to_owned(),
        }
    }

    /// Whether `self` can widen to `target` without data loss.
    #[must_use]
    pub fn can_widen_to(&self, target: &Self) -> bool {
        if self == target {
            return true;
        }
        match (self, target) {
            (
                Self::Number {
                    precision: p1,
                    scale: s1,
                },
                Self::Number {
                    precision: p2,
                    scale: s2,
                },
            ) => p2 >= p1 && s2 >= s1,
            (Self::Number { .. }, Self::Float | Self::Varchar) => true,
            (Self::Float, Self::Varchar) => true,
            (Self::Boolean, Self::Varchar) => true,
            (Self::TimestampNtz, Self::TimestampTz | Self::Varchar) => true,
            (Self::TimestampTz, Self::Varchar) => true,
            (_, Self::Variant) => true,
            _ => false,
        }
    }
}

/// A column definition in a Snowflake table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColumnDef {
    pub name: String,
    pub data_type: SnowflakeType,
    pub nullable: bool,
}

/// A bind variable value for the Snowflake SQL API v2 `bindings` object.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BindParam {
    pub type_name: &'static str,
    pub value: String,
}

impl BindParam {
    #[must_use]
    pub fn text(value: impl Into<String>) -> Self {
        Self {
            type_name: "TEXT",
            value: value.into(),
        }
    }

    #[must_use]
    pub fn fixed(value: i64) -> Self {
        Self {
            type_name: "FIXED",
            value: value.to_string(),
        }
    }
}

/// Quote a Snowflake identifier with double quotes, preserving case and escaping `"` as `""`.
///
/// Rejects NUL bytes.
pub fn quote_ident(ident: &str) -> Result<String, PlannerError> {
    if ident.is_empty() {
        return Err(PlannerError::EmptyIdentifier);
    }
    if ident.contains('\0') {
        return Err(PlannerError::InvalidIdentifier(ident.to_owned()));
    }
    let escaped = ident.replace('"', "\"\"");
    Ok(format!("\"{escaped}\""))
}

/// Quote a three-part Snowflake table name: `"DB"."SCHEMA"."TABLE"`.
pub fn qualified_table(database: &str, schema: &str, table: &str) -> Result<String, PlannerError> {
    Ok(format!(
        "{}.{}.{}",
        quote_ident(database)?,
        quote_ident(schema)?,
        quote_ident(table)?
    ))
}

/// Quote a single-quoted SQL string literal, escaping `'` as `''`.
#[must_use]
pub fn quote_string_literal(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

/// Map a Runnel/JSON-schema type description to a Snowflake type.
#[must_use]
pub fn map_json_type(json_type: &str, format: Option<&str>, scale: Option<u8>) -> SnowflakeType {
    match json_type {
        "boolean" => SnowflakeType::Boolean,
        "integer" => SnowflakeType::Number {
            precision: 38,
            scale: 0,
        },
        "number" => {
            if let Some(s) = scale {
                SnowflakeType::Number {
                    precision: 38,
                    scale: s.min(37),
                }
            } else {
                SnowflakeType::Number {
                    precision: 38,
                    scale: 9,
                }
            }
        }
        "string" => match format {
            Some("date-time") => SnowflakeType::TimestampTz,
            Some("date-time-ntz" | "timestamp_ntz") => SnowflakeType::TimestampNtz,
            Some("binary" | "byte") => SnowflakeType::Binary,
            _ => SnowflakeType::Varchar,
        },
        "object" | "array" => SnowflakeType::Variant,
        _ => SnowflakeType::Variant,
    }
}

/// Errors from the Snowflake SQL planner.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PlannerError {
    EmptyIdentifier,
    InvalidIdentifier(String),
    MissingPrimaryKey {
        stream: String,
    },
    EmptyFileList {
        stream: String,
    },
    IncompatibleTypeEvolution {
        column: String,
        from: SnowflakeType,
        to: SnowflakeType,
    },
}

impl std::fmt::Display for PlannerError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::EmptyIdentifier => write!(f, "Snowflake identifier must not be empty"),
            Self::InvalidIdentifier(id) => write!(f, "invalid Snowflake identifier: {id}"),
            Self::MissingPrimaryKey { stream } => {
                write!(
                    f,
                    "deduplicating write mode requires a primary key for stream {stream}"
                )
            }
            Self::EmptyFileList { stream } => {
                write!(
                    f,
                    "COPY INTO requires an explicit non-empty file list for stream {stream}"
                )
            }
            Self::IncompatibleTypeEvolution { column, from, to } => write!(
                f,
                "cannot evolve column {column} from {} to {}",
                from.to_sql(),
                to.to_sql()
            ),
        }
    }
}

impl std::error::Error for PlannerError {}

/// Compute `ALTER TABLE ... ADD COLUMN` statements for schema evolution.
///
/// These are DDL statements and must run **before** `BEGIN` because Snowflake auto-commits DDL.
pub fn plan_schema_evolution(
    qualified_target: &str,
    existing: &[ColumnDef],
    incoming: &[ColumnDef],
) -> Result<Vec<String>, PlannerError> {
    let existing_map: BTreeMap<&str, &ColumnDef> =
        existing.iter().map(|c| (c.name.as_str(), c)).collect();
    let mut ddl = Vec::new();
    for col in incoming {
        if let Some(prev) = existing_map.get(col.name.as_str()) {
            if !prev.data_type.can_widen_to(&col.data_type) {
                return Err(PlannerError::IncompatibleTypeEvolution {
                    column: col.name.clone(),
                    from: prev.data_type.clone(),
                    to: col.data_type.clone(),
                });
            }
        } else {
            let qcol = quote_ident(&col.name)?;
            ddl.push(format!(
                "ALTER TABLE {qualified_target} ADD COLUMN {qcol} {}",
                col.data_type.to_sql()
            ));
        }
    }
    Ok(ddl)
}

/// A planned stream load inside the commit transaction.
#[derive(Debug, Clone)]
pub struct StreamLoadPlan {
    pub stream: String,
    pub target_table: String,
    pub staging_table: String,
    pub stage_name: String,
    pub staged_files: Vec<String>,
    pub columns: Vec<ColumnDef>,
    pub primary_key: Vec<String>,
    pub write_mode: WriteMode,
}

/// A planned multi-statement Snowflake request with numbered statements and bind parameters.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlannedTransaction {
    /// DDL statements that must execute **before** `BEGIN` (Snowflake auto-commits DDL).
    pub pre_transaction_ddl: Vec<String>,
    /// Multi-statement SQL string (`BEGIN; ...; COMMIT;`).
    pub transaction_sql: String,
    /// Number of statements in `transaction_sql` (for `X-Snowflake-Statement-Count` / `MULTI_STATEMENT_COUNT`).
    pub statement_count: usize,
    /// Bind parameters for the control-row CAS update.
    pub bindings: BTreeMap<String, BindParam>,
}

/// Build the pre-transaction DDL and the transactional `BEGIN ... COMMIT` multi-statement request.
pub fn plan_commit_transaction(
    database: &str,
    schema: &str,
    control_table: &str,
    connection_id: &str,
    run_key: &str,
    streams: &[StreamLoadPlan],
) -> Result<PlannedTransaction, PlannerError> {
    let q_db = quote_ident(database)?;
    let q_schema = quote_ident(schema)?;
    let q_control = qualified_table(database, schema, control_table)?;

    let mut pre_ddl = vec![
        format!("CREATE SCHEMA IF NOT EXISTS {q_db}.{q_schema}"),
        format!(
            "CREATE TABLE IF NOT EXISTS {q_control} (\
             \"connection_id\" VARCHAR NOT NULL, \
             \"run_key\" VARCHAR, \
             \"status\" VARCHAR NOT NULL, \
             \"updated_at\" TIMESTAMP_TZ NOT NULL, \
             PRIMARY KEY (\"connection_id\"))"
        ),
    ];

    let mut stmts: Vec<String> = vec!["BEGIN".to_owned()];

    for s in streams {
        if s.staged_files.is_empty() {
            return Err(PlannerError::EmptyFileList {
                stream: s.stream.clone(),
            });
        }
        if matches!(
            s.write_mode,
            WriteMode::IncrementalDedup | WriteMode::OverwriteDeduped
        ) && s.primary_key.is_empty()
        {
            return Err(PlannerError::MissingPrimaryKey {
                stream: s.stream.clone(),
            });
        }

        let q_target = qualified_table(database, schema, &s.target_table)?;
        let q_staging = qualified_table(database, schema, &s.staging_table)?;
        let col_defs: Vec<String> = s
            .columns
            .iter()
            .map(|c| {
                let q = quote_ident(&c.name)?;
                Ok(format!("{q} {}", c.data_type.to_sql()))
            })
            .collect::<Result<_, PlannerError>>()?;
        let cols_sql = col_defs.join(", ");

        pre_ddl.push(format!(
            "CREATE TABLE IF NOT EXISTS {q_target} ({cols_sql})"
        ));
        pre_ddl.push(format!(
            "CREATE TRANSIENT TABLE IF NOT EXISTS {q_staging} ({cols_sql})"
        ));

        /// Snowflake `COPY INTO ... FILES = (...)` accepts at most 1,000 files per statement.
        pub const MAX_FILES_PER_COPY_INTO: usize = 1_000;

        let stage_ref = format!("@{}", quote_ident(&s.stage_name)?);
        for chunk in s.staged_files.chunks(MAX_FILES_PER_COPY_INTO) {
            let files_list = chunk
                .iter()
                .map(|f| quote_string_literal(f))
                .collect::<Vec<_>>()
                .join(", ");
            stmts.push(format!(
                "COPY INTO {q_staging} FROM {stage_ref} FILES = ({files_list}) \
                 FILE_FORMAT = (TYPE = PARQUET) MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE"
            ));
        }

        let col_names: Vec<String> = s
            .columns
            .iter()
            .map(|c| quote_ident(&c.name))
            .collect::<Result<_, PlannerError>>()?;
        let col_list = col_names.join(", ");

        match s.write_mode {
            WriteMode::Append => {
                stmts.push(format!(
                    "INSERT INTO {q_target} ({col_list}) SELECT {col_list} FROM {q_staging}"
                ));
            }
            WriteMode::Overwrite => {
                // INSERT OVERWRITE INTO is DML in Snowflake and executes inside an explicit
                // BEGIN ... COMMIT transaction without an implicit commit.
                stmts.push(format!(
                    "INSERT OVERWRITE INTO {q_target} ({col_list}) SELECT {col_list} FROM {q_staging}"
                ));
            }
            WriteMode::IncrementalDedup | WriteMode::OverwriteDeduped => {
                if s.write_mode == WriteMode::OverwriteDeduped {
                    stmts.push(format!("DELETE FROM {q_target}"));
                }
                let on_clause = s
                    .primary_key
                    .iter()
                    .map(|pk| {
                        let q = quote_ident(pk)?;
                        Ok(format!("t.{q} = s.{q}"))
                    })
                    .collect::<Result<Vec<_>, PlannerError>>()?
                    .join(" AND ");
                let update_set = col_names
                    .iter()
                    .map(|c| format!("t.{c} = s.{c}"))
                    .collect::<Vec<_>>()
                    .join(", ");
                let insert_vals = col_names
                    .iter()
                    .map(|c| format!("s.{c}"))
                    .collect::<Vec<_>>()
                    .join(", ");
                stmts.push(format!(
                    "MERGE INTO {q_target} AS t USING {q_staging} AS s ON {on_clause} \
                     WHEN MATCHED THEN UPDATE SET {update_set} \
                     WHEN NOT MATCHED THEN INSERT ({col_list}) VALUES ({insert_vals})"
                ));
            }
        }
    }

    // Control-row CAS update inside the same transaction.
    stmts.push(format!(
        "MERGE INTO {q_control} AS c \
         USING (SELECT ? AS \"connection_id\", ? AS \"run_key\") AS r \
         ON c.\"connection_id\" = r.\"connection_id\" \
         WHEN MATCHED AND (c.\"run_key\" IS NULL OR c.\"run_key\" <> r.\"run_key\") \
         THEN UPDATE SET c.\"run_key\" = r.\"run_key\", c.\"status\" = 'COMMITTED', c.\"updated_at\" = CURRENT_TIMESTAMP() \
         WHEN NOT MATCHED \
         THEN INSERT (\"connection_id\", \"run_key\", \"status\", \"updated_at\") \
         VALUES (r.\"connection_id\", r.\"run_key\", 'COMMITTED', CURRENT_TIMESTAMP())"
    ));
    stmts.push("COMMIT".to_owned());

    let mut bindings = BTreeMap::new();
    bindings.insert("1".to_owned(), BindParam::text(connection_id));
    bindings.insert("2".to_owned(), BindParam::text(run_key));

    let statement_count = stmts.len();
    let transaction_sql = stmts.join(";\n");

    Ok(PlannedTransaction {
        pre_transaction_ddl: pre_ddl,
        transaction_sql,
        statement_count,
        bindings,
    })
}

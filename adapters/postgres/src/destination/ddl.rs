//! Creating and checking the stream tables, inside the publication transaction.
//!
//! PostgreSQL DDL is transactional, so a table created or widened here exists only if the run
//! commits. The destination creates tables and adds columns; it never drops or retypes anything.
use super::sql::{
    add_column_sql, alter_type_sql, comment_sql, create_key_index_sql, create_table_sql,
    drop_not_null_sql, ownership_marker, qualified, quote_ident,
};
use super::types::{Column, ColumnKind, PAYLOAD_COLUMN};
use postgres::Transaction;
use runnel_core::output_contract::CONTROL_COLUMNS;
use runnel_core::schema_drift::{Change, DriftClass};
use std::collections::BTreeMap;

/// Create the target schema when it is absent. Serialized by an advisory lock that guards this DDL
/// only. An existing schema is used as it is.
pub(crate) fn ensure_schema(
    transaction: &mut Transaction<'_>,
    schema: &str,
) -> Result<(), &'static str> {
    transaction
        .query_one(
            "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))",
            &[&format!("runnel:ddl:{schema}")],
        )
        .map_err(|error| super::refusal::saw(&error, "database_schema_failed"))?;
    let exists = transaction
        .query_opt("SELECT 1 FROM pg_namespace WHERE nspname = $1", &[&schema])
        .map_err(|error| super::refusal::saw(&error, "database_schema_failed"))?
        .is_some();
    if !exists {
        transaction
            .batch_execute(&format!("CREATE SCHEMA {}", quote_ident(schema)))
            .map_err(|error| super::refusal::saw(&error, "database_schema_failed"))?;
    }
    Ok(())
}

/// What the catalog says about one existing column.
#[derive(Clone, Debug)]
pub(crate) struct ExistingColumn {
    pub(crate) type_name: String,
    pub(crate) not_null: bool,
}

/// Make the stream table fit the record schema, or refuse.
///
/// * A table that is absent is created and marked with the pipeline that owns it.
/// * A table that exists must carry that mark: a table somebody else made, or another pipeline's,
///   is never written.
/// * A column the schema declares and the table lacks is added, nullable; a column of the output
///   contract that the table lacks is a conflict. A column whose type
///   differs is refused (nothing is converted), unless the schema drift policy approved the
///   change as a widening (`changes`), when its type is changed and every value cast; one whose
///   `NOT NULL` the schema no longer asks for is relaxed.
/// * A column the table has and the schema does not declare is left alone and receives null. When
///   it is `NOT NULL`, the schema drift policy must have approved its removal (`changes`), and the
///   constraint is dropped; otherwise this destination could not fill it.
/// * When rows are deduplicated by key, a unique index on the key columns is created.
pub(crate) fn ensure_table(
    transaction: &mut Transaction<'_>,
    schema: &str,
    table: &str,
    pipeline_id: &str,
    columns: &[Column],
    key_columns: &[String],
    changes: &[Change],
) -> Result<(), &'static str> {
    let target = qualified(schema, table);
    let marker = ownership_marker(pipeline_id);
    let found = transaction
        .query_opt(
            "SELECT c.relkind::text, obj_description(c.oid, 'pg_class') FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = $1 AND c.relname = $2",
            &[&schema, &table],
        )
        .map_err(|error| super::refusal::saw(&error, "database_schema_failed"))?;
    match found {
        None => {
            transaction
                .batch_execute(&create_table_sql(&target, columns, key_columns))
                .map_err(|error| super::refusal::saw(&error, "database_schema_failed"))?;
            transaction
                .batch_execute(&comment_sql(&target, &marker))
                .map_err(|error| super::refusal::saw(&error, "database_schema_failed"))?;
        }
        Some(row) => {
            let relkind: String = row.get(0);
            let comment: Option<String> = row.get(1);
            if relkind != "r" || comment.as_deref() != Some(marker.as_str()) {
                return Err("table_not_owned");
            }
            evolve(transaction, &target, columns, changes)?;
        }
    }
    if !key_columns.is_empty() {
        transaction
            .batch_execute(&create_key_index_sql(&target, table, key_columns))
            .map_err(|_| "deduplication_key_conflict")?;
    }
    Ok(())
}

/// One statement that brings an existing table to the record schema.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Step {
    AddColumn(Column),
    AlterType { name: String, kind: ColumnKind },
    DropNotNull(String),
}

/// What the catalog says about the table, as [`plan_evolution`] reads it.
pub(crate) type Existing = BTreeMap<String, ExistingColumn>;

/// The statements that make the table fit `columns`, or the reason it cannot. Nothing is dropped
/// or retyped except what `changes` approved: a widening retypes, a removal relaxes `NOT NULL`.
pub(crate) fn plan_evolution(
    mut existing: Existing,
    columns: &[Column],
    changes: &[Change],
) -> Result<Vec<Step>, &'static str> {
    let approved = |name: &str, class: DriftClass| {
        changes
            .iter()
            .any(|change| change.class == class && change.field == name)
    };
    let mut wanted: Vec<(String, ColumnKind, bool)> = columns
        .iter()
        .map(|column| (column.name.clone(), column.kind, column.not_null))
        .collect();
    wanted.push((PAYLOAD_COLUMN.to_owned(), ColumnKind::Jsonb, false));
    wanted.extend(CONTROL_COLUMNS.iter().map(|column| {
        (
            column.name.to_owned(),
            ColumnKind::of_contract(column),
            false,
        )
    }));
    let mut steps = Vec::new();
    for (name, kind, not_null) in &wanted {
        match existing.remove(name.as_str()) {
            Some(found) => {
                if found.type_name != kind.sql() {
                    if !approved(name, DriftClass::Widening) {
                        return Err("schema_type_conflict");
                    }
                    steps.push(Step::AlterType {
                        name: name.clone(),
                        kind: *kind,
                    });
                }
                if found.not_null && !not_null {
                    steps.push(Step::DropNotNull(name.clone()));
                }
            }
            // A table without a column of the output contract was not made by this build: it is
            // refused, never given the column.
            None if is_contract_column(name) => return Err("schema_type_conflict"),
            // A column the schema declares and the table lacks is added, nullable: rows written
            // before it read null there.
            None => steps.push(Step::AddColumn(Column {
                name: name.clone(),
                kind: *kind,
                not_null: false,
            })),
        }
    }
    // A column the schema no longer declares keeps its rows and receives null from now on.
    for (name, found) in existing {
        if found.not_null {
            if !approved(&name, DriftClass::Removal) {
                return Err("schema_column_unfillable");
            }
            steps.push(Step::DropNotNull(name));
        }
    }
    Ok(steps)
}

/// Whether `name` is the payload or a control column of the output contract.
fn is_contract_column(name: &str) -> bool {
    name == PAYLOAD_COLUMN || CONTROL_COLUMNS.iter().any(|column| column.name == name)
}

fn evolve(
    transaction: &mut Transaction<'_>,
    target: &str,
    columns: &[Column],
    changes: &[Change],
) -> Result<(), &'static str> {
    let rows = transaction
        .query(
            "SELECT a.attname::text, format_type(a.atttypid, a.atttypmod), a.attnotnull FROM pg_attribute a WHERE a.attrelid = to_regclass($1::text) AND a.attnum > 0 AND NOT a.attisdropped",
            &[&target],
        )
        .map_err(|error| super::refusal::saw(&error, "database_schema_failed"))?;
    let mut existing = Existing::new();
    for row in rows {
        let name: String = row.get(0);
        existing.insert(
            name,
            ExistingColumn {
                type_name: row.get(1),
                not_null: row.get(2),
            },
        );
    }
    for step in plan_evolution(existing, columns, changes)? {
        let statement = match &step {
            Step::AddColumn(column) => add_column_sql(target, column),
            Step::AlterType { name, kind } => alter_type_sql(target, name, *kind),
            Step::DropNotNull(name) => drop_not_null_sql(target, name),
        };
        transaction
            .batch_execute(&statement)
            .map_err(|error| super::refusal::saw(&error, "database_schema_failed"))?;
    }
    Ok(())
}

#[cfg(test)]
#[path = "../../tests/unit/destination/ddl_tests.rs"]
mod tests;

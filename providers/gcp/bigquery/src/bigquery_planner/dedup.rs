//! BigQuery SQL for the deduplication winner rule shared with GCS (owned by
//! `runnel_core::dedup`). For each primary key the kept row has:
//! 1. the highest typed cursor (`DESC NULLS LAST`), when the stream has one;
//! 2. then current-run rows over committed rows (`_runnel_source_priority`);
//! 3. then the later extraction position (`_runnel_stage_ordinal`).
//!
//! A canonical row hash breaks any remaining tie deterministically. Only
//! validated, quoted identifiers reach the SQL text.
use crate::bigquery_planner::{ROW_ORDINAL_COLUMN, SchemaError, quote_identifier};

/// Staged rows with replayed `insertAll` rows collapsed to one per ordinal.
/// Rows sharing an ordinal are retries of one extracted record, so no winner
/// rule applies here.
pub(crate) fn staged_rows_source(
    staging_sql: &str,
    columns: &[String],
) -> Result<String, SchemaError> {
    let fields = columns
        .iter()
        .map(|name| quote_identifier(name))
        .collect::<Result<Vec<_>, _>>()?;
    let ordinal = quote_identifier(ROW_ORDINAL_COLUMN)?;
    Ok(format!(
        "(SELECT {}, {ordinal} FROM {staging_sql} QUALIFY ROW_NUMBER() OVER (PARTITION BY {ordinal} ORDER BY TO_JSON_STRING(STRUCT({})) DESC) = 1)",
        fields.join(", "),
        fields.join(", ")
    ))
}

/// Keep one row per primary key of `source` by the winner rule. `incremental`
/// sources union committed rows (`_runnel_source_priority` 0) with staged rows
/// (priority 1); other sources hold current-run rows only.
pub(crate) fn deduped_select(
    source: &str,
    columns: &[String],
    primary_key: &[String],
    cursor: Option<&str>,
    incremental: bool,
) -> Result<String, SchemaError> {
    let fields = columns
        .iter()
        .map(|name| quote_identifier(name))
        .collect::<Result<Vec<_>, _>>()?;
    let keys = primary_key
        .iter()
        .map(|name| quote_identifier(name))
        .collect::<Result<Vec<_>, _>>()?;
    if cursor.is_some_and(|cursor| !columns.iter().any(|column| column == cursor)) {
        return Err(SchemaError {
            path: "/cursor_field".to_owned(),
        });
    }
    let mut order = runnel_core::dedup::winner_order(cursor.is_some(), incremental)
        .into_iter()
        .map(|criterion| match criterion {
            runnel_core::dedup::WinnerCriterion::CursorDescendingNullsLast => {
                quote_identifier(cursor.expect("cursor criterion requires a cursor"))
                    .map(|column| format!("{column} DESC NULLS LAST"))
            }
            runnel_core::dedup::WinnerCriterion::CurrentRunFirst => {
                Ok("`_runnel_source_priority` DESC".to_owned())
            }
            runnel_core::dedup::WinnerCriterion::ExtractionPositionDescending => {
                Ok(format!("`{ROW_ORDINAL_COLUMN}` DESC"))
            }
        })
        .collect::<Result<Vec<_>, SchemaError>>()?;
    order.push(format!(
        "TO_JSON_STRING(STRUCT({})) DESC",
        fields.join(", ")
    ));
    Ok(format!(
        "SELECT {} FROM {source} QUALIFY ROW_NUMBER() OVER (PARTITION BY {} ORDER BY {}) = 1",
        fields.join(", "),
        keys.join(", "),
        order.join(", ")
    ))
}

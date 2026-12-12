//! What an output run would refuse, found before the first output commits.
//!
//! Outputs commit one by one, so a failure inside the second output's run happens after the first
//! has committed, and a window that fails there fails the same way on every retry. Everything a
//! nested run can know to refuse is therefore checked here, on the stage's result, while nothing
//! has committed: a NULL in a primary key column, a non-finite float that the row conversion would turn into NULL,
//! the row count against the run's record limit, and the committed view the new
//! rows merge into against the dedup budget.

use arrow::array::{Array, Float32Array, Float64Array, RecordBatch};
use arrow::datatypes::DataType;
use runnel_core::Diagnostic;

use super::{Block, diagnostic};

fn column_path(block: Block, table: &str, column: &str) -> String {
    format!("{}/columns/{column}", block.output_path(table))
}

/// Checks one output's batches: every primary key column exists and holds no NULL, and the rows
/// fit `max_rows`.
pub fn check_output(
    block: Block,
    table: &str,
    primary_key: &[String],
    batches: &[RecordBatch],
    max_rows: u64,
) -> Result<(), Diagnostic> {
    let rows: u64 = batches.iter().map(|batch| batch.num_rows() as u64).sum();
    if rows > max_rows {
        return Err(diagnostic(
            "RNL-TRANSFORM-LIMIT-EXCEEDED",
            block.output_path(table),
            "The transform input or one output exceeded its row or memory limit, so it stopped without output.",
        ));
    }
    for batch in batches {
        for column in primary_key {
            let holds_null = batch
                .column_by_name(column)
                .is_none_or(|array| array.null_count() > 0);
            if holds_null {
                return Err(diagnostic(
                    "RNL-TRANSFORM-PRIMARY-KEY-NULL",
                    column_path(block, table, column),
                    "A primary key column of an output is missing or holds NULL, so a retry could not deduplicate the row.",
                ));
            }
        }
        for (field, array) in batch.schema().fields().iter().zip(batch.columns()) {
            let finite = match field.data_type() {
                DataType::Float64 => array
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .is_none_or(|values| values.iter().flatten().all(f64::is_finite)),
                DataType::Float32 => array
                    .as_any()
                    .downcast_ref::<Float32Array>()
                    .is_none_or(|values| values.iter().flatten().all(f32::is_finite)),
                _ => true,
            };
            if !finite {
                return Err(diagnostic(
                    "RNL-TRANSFORM-NON-FINITE-NUMBER",
                    column_path(block, table, field.name()),
                    "An output column holds NaN or an infinity, which the destination cannot store: the row would lose the value.",
                ));
            }
        }
    }
    Ok(())
}

/// Refuses `held_bytes` over `budget`: the stage's buffers (the origin rows, a query's output as
/// Arrow, the rows of an output) are held against one budget, so the process is not killed for lack
/// of memory with no word said.
pub fn check_memory(path: &str, held_bytes: u64, budget: u64) -> Result<(), Diagnostic> {
    if held_bytes > budget {
        return Err(diagnostic(
            "RNL-TRANSFORM-LIMIT-EXCEEDED",
            path.to_owned(),
            "The transform buffers passed their memory budget, so the run stopped before any output committed.",
        ));
    }
    Ok(())
}

/// What the nested run's merge budget allows, against the view the output already committed:
/// the merge reads the committed rows and the new rows together, at most `max_records`, and the
/// committed objects at most `max_bytes`.
pub fn check_merge_budget(
    block: Block,
    table: &str,
    new_rows: u64,
    view_records: u64,
    view_bytes: u64,
    max_records: u64,
    max_bytes: u64,
) -> Result<(), Diagnostic> {
    if view_records.saturating_add(new_rows) > max_records || view_bytes > max_bytes {
        return Err(diagnostic(
            "RNL-TRANSFORM-LIMIT-EXCEEDED",
            block.output_path(table),
            "The transform input or one output exceeded its row or memory limit, so it stopped without output.",
        ));
    }
    Ok(())
}

#[cfg(test)]
#[path = "../../tests/unit/derived/guard/tests.rs"]
mod tests;

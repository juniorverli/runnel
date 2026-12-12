//! The extraction-time column of a BigQuery final table, which its table is partitioned by.
use runnel_core::mapping::RUNNEL_EXTRACTED_AT_COLUMN;

/// The extraction-time column of a BigQuery output, which its table is partitioned by.
pub(super) fn bigquery_extracted_at_column() -> &'static str {
    RUNNEL_EXTRACTED_AT_COLUMN
}

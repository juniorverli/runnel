//! The one owner of the repartition and maintenance object paths. These strings are persisted
//! names: changing one changes what a stored record or staged object is called.

/// `maintenance/{pipeline}/{run}/{attempt}.json`, the immutable maintenance record.
pub(in crate::commit) fn maintenance_record_path(
    pipeline_id: &str,
    run_id: &str,
    attempt_id: &str,
) -> String {
    format!("maintenance/{pipeline_id}/{run_id}/{attempt_id}.json")
}

/// True for any path under the maintenance record prefix.
pub(in crate::commit) fn is_maintenance_path(path: &str) -> bool {
    path.starts_with("maintenance/")
}

/// `[<target_prefix>/]_runnel/staging/{pipeline}/`, the staging prefix of one pipeline.
pub(in crate::commit) fn staging_prefix(target_prefix: &str, pipeline_id: &str) -> String {
    format!(
        "{}/{pipeline_id}/",
        crate::commit::hidden_area::staging_root(target_prefix)
    )
}

/// `[<target_prefix>/]_runnel/staging/{pipeline}/{run}/{attempt}/`, the staging prefix of one attempt.
pub(in crate::commit) fn attempt_staging_prefix(
    target_prefix: &str,
    pipeline_id: &str,
    run_id: &str,
    attempt_id: &str,
) -> String {
    format!(
        "{}{run_id}/{attempt_id}/",
        staging_prefix(target_prefix, pipeline_id)
    )
}

#[cfg(test)]
#[path = "../../../tests/unit/commit/repartition/paths/tests.rs"]
mod tests;

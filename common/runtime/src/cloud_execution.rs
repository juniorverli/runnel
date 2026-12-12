//! Safe Cloud Run execution identity projection.
pub fn cloud_run_execution_reference() -> Option<String> {
    cloud_run_execution_reference_from(
        std::env::var("CLOUD_RUN_JOB").ok().as_deref(),
        std::env::var("CLOUD_RUN_EXECUTION").ok().as_deref(),
        std::env::var("K_SERVICE").ok().as_deref(),
        std::env::var("K_REVISION").ok().as_deref(),
    )
}

pub fn attach_cloud_run_execution(
    loaded: &mut runnel_core::ValidatedConfiguration,
    identity: Option<String>,
) {
    loaded.plan.set_runtime_execution_id(identity);
}

pub fn cloud_run_execution_reference_from(
    job: Option<&str>,
    execution: Option<&str>,
    service: Option<&str>,
    revision: Option<&str>,
) -> Option<String> {
    let identity = if let (Some(job), Some(execution)) = (job, execution) {
        format!("job:{job}/execution:{execution}")
    } else if let (Some(service), Some(revision)) = (service, revision) {
        format!("service:{service}/revision:{revision}")
    } else {
        return None;
    };
    let valid = !identity.is_empty()
        && identity.len() <= 512
        && identity.bytes().all(|byte| {
            byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b':' | b'/')
        });
    valid.then_some(identity)
}

#[cfg(test)]
#[path = "../tests/unit/cloud_execution/tests.rs"]
mod tests;

use super::cloud_run_execution_reference_from as reference;

#[test]
fn a_job_execution_or_a_service_revision_names_the_identity() {
    assert_eq!(
        reference(Some("j"), Some("e1"), None, None).as_deref(),
        Some("job:j/execution:e1")
    );
    assert_eq!(
        reference(None, None, Some("s"), Some("r-1")).as_deref(),
        Some("service:s/revision:r-1")
    );
    assert_eq!(reference(Some("j"), None, None, None), None);
    assert_eq!(reference(Some("j e"), Some("1"), None, None), None);
}

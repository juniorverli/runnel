use super::*;

#[test]
fn the_least_output_run_deadline_is_the_least_the_core_accepts() {
    assert!(runnel_core::commit::valid_run_deadline(
        OUTPUT_RUN_MIN.as_secs()
    ));
    assert!(!runnel_core::commit::valid_run_deadline(
        OUTPUT_RUN_MIN.as_secs() - 1
    ));
}

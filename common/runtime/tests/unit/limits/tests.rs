use super::*;

#[test]
fn pipeline_limits_override_run_and_probe_defaults() {
    let pipeline = PipelineLimits {
        deadline_seconds: Some(900),
        records: Some(5),
        ..PipelineLimits::default()
    };
    let run = run_limits(&pipeline);
    assert_eq!(run.elapsed, Duration::from_secs(900));
    assert_eq!(run.records, 5);
    assert_eq!(run.pages, Limits::run_default().pages);

    let probe = probe_limits(&pipeline);
    assert_eq!(probe.elapsed, Duration::from_secs(900));
    assert_eq!(probe.records, 5);
    assert_eq!(probe.pages, Limits::default().pages);

    let default_probe = probe_limits(&PipelineLimits::default());
    assert_eq!(default_probe.elapsed, Limits::default().elapsed);
    let default_run = run_limits(&PipelineLimits::default());
    assert_eq!(default_run.elapsed, Limits::run_default().elapsed);
}

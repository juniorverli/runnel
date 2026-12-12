use super::DiscoverArgs;
use clap::Parser;
use runnel_core::execution::ConnectionLimits;
use std::time::Duration;

#[derive(clap::Parser)]
struct Cli {
    #[command(flatten)]
    args: DiscoverArgs,
}

#[test]
fn probe_limits_default_and_connection_override_fill_all_nine_fields() {
    let limits = runnel_runtime::limits::probe_limits(&ConnectionLimits::default());
    assert_eq!(limits.requests, 100);
    assert_eq!(limits.pages, 100);
    assert_eq!(limits.records, 100_000);
    assert_eq!(limits.response_bytes, 8_388_608);
    assert_eq!(limits.total_bytes, 67_108_864);
    assert_eq!(limits.partitions, 1000);
    assert_eq!(limits.retries, 20);
    assert_eq!(limits.retry_delay, Duration::from_secs(30));
    assert_eq!(limits.elapsed, Duration::from_secs(60));

    let connection = ConnectionLimits {
        requests: Some(7),
        pages: Some(8),
        records: Some(9),
        response_bytes: Some(10),
        total_bytes: Some(11),
        partitions: Some(12),
        retries: Some(13),
        retry_delay_seconds: Some(14),
        deadline_seconds: Some(15),
    };
    let limits = runnel_runtime::limits::probe_limits(&connection);
    assert_eq!(limits.requests, 7);
    assert_eq!(limits.pages, 8);
    assert_eq!(limits.records, 9);
    assert_eq!(limits.response_bytes, 10);
    assert_eq!(limits.total_bytes, 11);
    assert_eq!(limits.partitions, 12);
    assert_eq!(limits.retries, 13);
    assert_eq!(limits.retry_delay, Duration::from_secs(14));
    assert_eq!(limits.elapsed, Duration::from_secs(15));
}

#[test]
fn discover_refuses_removed_limit_flags() {
    for (flag, _) in runnel_runtime::limits::REMOVED_LIMIT_FLAGS {
        assert!(
            Cli::try_parse_from(["runnel", flag, "10"]).is_err(),
            "{flag} must be refused"
        );
    }
}

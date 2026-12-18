use super::*;

fn metrics(buffered_bytes: usize, limit_bytes: usize) -> DestinationBufferMetrics {
    DestinationBufferMetrics {
        buffered_bytes,
        peak_buffered_bytes: buffered_bytes,
        limit_bytes,
    }
}

#[test]
fn dedup_read_cap_keeps_the_quota_when_the_sink_reports_no_limit() {
    let quota = 8 * 1024 * 1024;
    assert_eq!(
        dedup_read_cap(quota, DestinationBufferMetrics::default(), false),
        quota
    );
    assert_eq!(
        dedup_read_cap(usize::MAX, DestinationBufferMetrics::default(), false),
        crate::dedup::MAX_DEDUP_BYTES
    );
}

#[test]
fn dedup_read_cap_stops_at_the_sink_room_when_that_is_smaller() {
    assert_eq!(dedup_read_cap(1024, metrics(10, 64), false), 54);
    assert_eq!(dedup_read_cap(16, metrics(10, 64), false), 16);
    // A buffer already at or past its limit leaves no room to read.
    assert_eq!(dedup_read_cap(1024, metrics(64, 64), false), 0);
    assert_eq!(dedup_read_cap(1024, metrics(80, 64), false), 0);
}

#[test]
fn dedup_read_cap_keeps_the_quota_for_a_sink_that_spills() {
    assert_eq!(dedup_read_cap(1024, metrics(10, 64), true), 1024);
    assert_eq!(dedup_read_cap(1024, metrics(80, 64), true), 1024);
    // A spilling merge is not held to the process cap: only the response quota bounds it.
    let beyond = 4 * crate::dedup::MAX_DEDUP_BYTES;
    assert_eq!(dedup_read_cap(beyond, metrics(80, 64), true), beyond);
    assert_eq!(dedup_merge_cap(beyond, true), beyond);
    assert_eq!(
        dedup_read_cap(beyond, metrics(0, 0), false),
        crate::dedup::MAX_DEDUP_BYTES
    );
    assert_eq!(
        dedup_merge_cap(beyond, false),
        crate::dedup::MAX_DEDUP_BYTES
    );
}

use super::*;
use serde_json::json;

#[test]
fn the_cdks_three_digit_millisecond_directive_is_read_and_accepted() {
    let format = "%Y-%m-%dT%H:%M:%S.%_msZ";
    assert!(cursor_format_ok(format));
    assert!(cursor_format_ok("%Y-%m-%dT%H:%M:%S.%_ms%z"));
    let at = parse_one(format, &json!("2024-01-02T03:04:05.123Z")).unwrap();
    assert_eq!(at.timestamp_millis(), 1_704_164_645_123);
}

#[test]
fn a_space_separated_datetime_with_microseconds_is_read() {
    let at = parse_one("%Y-%m-%d %H:%M:%S.%f", &json!("2024-01-02 03:04:05.123456")).unwrap();
    assert_eq!(at.timestamp_micros(), 1_704_164_645_123_456);
}

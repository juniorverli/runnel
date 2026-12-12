use super::*;

#[test]
fn timestamp_and_time_results_are_unchanged() {
    // (text, parse_timestamp, parse_time), captured before `runnel_core::time`.
    const GOLDEN: &[(&str, Option<i64>, Option<i64>)] = &[
        ("2026-09-29T08:00:00Z", Some(1_790_668_800_000_000), None),
        (
            "2026-09-29T10:00:00+02:00",
            Some(1_790_668_800_000_000),
            None,
        ),
        ("2026-09-29T08:00:00", Some(1_790_668_800_000_000), None),
        (
            "2026-09-29 08:00:00.250000",
            Some(1_790_668_800_250_000),
            None,
        ),
        ("2026-09-29T08:00:00.25", Some(1_790_668_800_250_000), None),
        ("2026-09-29", None, None),
        ("12:30:00", None, Some(45_000_000_000)),
        ("12:30:00.5", None, Some(45_000_500_000)),
        ("12:30:00+02:00", None, Some(37_800_000_000)),
        ("not a time", None, None),
        ("", None, None),
        ("24:00:00", None, None),
        ("2026-02-30T00:00:00", None, None),
    ];
    let mut mismatches = Vec::new();
    for (text, timestamp, time) in GOLDEN {
        let actual = (parse_timestamp(text), parse_time(text));
        if actual != (*timestamp, *time) {
            mismatches.push(format!("{text:?}: {actual:?}"));
        }
    }
    assert!(mismatches.is_empty(), "\n{}", mismatches.join("\n"));
}

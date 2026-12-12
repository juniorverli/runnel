use super::*;

fn span(months: i64, micros: i64) -> IsoDuration {
    IsoDuration { months, micros }
}

// The grammar the template engine's `duration` macro reads.
#[test]
fn durations_read_iso_8601() {
    assert_eq!(parse_iso_duration("P1D"), Ok(span(0, 86_400_000_000)));
    assert_eq!(parse_iso_duration("P1Y2M"), Ok(span(14, 0)));
    assert_eq!(parse_iso_duration("PT1H30M"), Ok(span(0, 5_400_000_000)));
    assert_eq!(parse_iso_duration("P2W"), Ok(span(0, 14 * 86_400_000_000)));
    for bad in ["", "P", "1D", "PT", "P1X", "P1DT", "PD"] {
        assert_eq!(
            parse_iso_duration(bad),
            Err(IsoDurationError::Malformed),
            "{bad}"
        );
    }
}

// Ported from `pycompat.rs`, where the grammar lived before this module owned it.
#[test]
fn the_parts_are_read_as_isodate_reads_them() {
    assert_eq!(parse_iso_duration("P1DT12H"), Ok(span(0, 129_600_000_000)));
    assert_eq!(parse_iso_duration("PT0.001S"), Ok(span(0, 1_000)));
    assert_eq!(parse_iso_duration("P1Y2M"), Ok(span(14, 0)));
}

#[test]
fn empty_and_overlong_texts_are_malformed() {
    assert_eq!(parse_iso_duration("P"), Err(IsoDurationError::Malformed));
    assert_eq!(parse_iso_duration("PT"), Err(IsoDurationError::Malformed));
    // 65 characters with no unit.
    let no_unit = format!("P{}", "1".repeat(64));
    assert_eq!(no_unit.len(), 65);
    assert_eq!(
        parse_iso_duration(&no_unit),
        Err(IsoDurationError::Malformed)
    );
    // A body of 65 characters is over the 64-character limit.
    let long = format!("P{}D", "1".repeat(64));
    assert_eq!(long.len(), 66);
    assert_eq!(parse_iso_duration(&long), Err(IsoDurationError::Malformed));
}

// Results of the grammar before this module (captured on the unchanged code).
#[test]
fn duration_results_are_unchanged() {
    use IsoDurationError::{Malformed, OutOfRange};
    type Golden = (&'static str, Result<(i64, i64), IsoDurationError>);
    const GOLDEN: &[Golden] = &[
        ("P1D", Ok((0, 86_400_000_000))),
        ("P2W", Ok((0, 1_209_600_000_000))),
        ("PT1H30M", Ok((0, 5_400_000_000))),
        ("P1Y2M", Ok((14, 0))),
        ("P1Y", Ok((12, 0))),
        ("P1M", Ok((1, 0))),
        ("P3M", Ok((3, 0))),
        ("P1M1D", Ok((1, 86_400_000_000))),
        ("P1.5Y", Ok((18, 0))),
        ("PT0.001S", Ok((0, 1_000))),
        ("PT0.0000001S", Ok((0, 0))),
        ("P1DT12H", Ok((0, 129_600_000_000))),
        ("P0.5D", Ok((0, 43_200_000_000))),
        ("PT", Err(Malformed)),
        ("PT0S", Ok((0, 0))),
        ("P", Err(Malformed)),
        ("P 1D", Err(Malformed)),
        ("P1X", Err(Malformed)),
        ("P1DT", Err(Malformed)),
        ("PD", Err(Malformed)),
        ("P1D1Y", Ok((12, 86_400_000_000))),
        (
            "P1111111111111111111111111111111111111111111111111111111111111111",
            Err(Malformed),
        ),
        ("P9999999999999999D", Err(OutOfRange)),
        ("P-1D", Err(Malformed)),
        ("", Err(Malformed)),
    ];
    let mut mismatches = Vec::new();
    for (text, expected) in GOLDEN {
        let actual = parse_iso_duration(text).map(|dur| (dur.months, dur.micros));
        if actual != *expected {
            mismatches.push(format!("{text:?}: {actual:?}"));
        }
    }
    assert!(mismatches.is_empty(), "\n{}", mismatches.join("\n"));
}

#[test]
fn naive_timestamps_read_with_or_without_a_fraction() {
    let at = |text| parse_naive_timestamp(text).map(|t| t.to_string());
    assert_eq!(
        at("2026-09-29T08:00:00").as_deref(),
        Some("2026-09-29 08:00:00")
    );
    assert_eq!(
        at("2026-09-29 08:00:00.250000").as_deref(),
        Some("2026-09-29 08:00:00.250")
    );
    assert_eq!(
        at("2026-09-29T08:00:00.25").as_deref(),
        Some("2026-09-29 08:00:00.250")
    );
    assert_eq!(at("2026-09-29"), None);
    assert_eq!(at("2026-09-29T08:00:00Z"), None);
    assert_eq!(at("2026-02-30T00:00:00"), None);
}

#[test]
fn naive_times_read_a_fraction_and_no_offset() {
    assert_eq!(
        parse_naive_time("12:30:00").map(|t| t.to_string()),
        Some("12:30:00".to_owned())
    );
    assert_eq!(
        parse_naive_time("12:30:00.5").map(|t| t.to_string()),
        Some("12:30:00.500".to_owned())
    );
    assert_eq!(parse_naive_time("12:30:00+02:00"), None);
    assert_eq!(parse_naive_time("24:00:00"), None);
}

use super::*;
use serde_json::json;

#[test]
fn an_expiry_time_is_read_as_the_cdk_reads_it_whatever_the_declared_format() {
    let at = |value: Value| parse_expiry(&value).map(|t| t.to_rfc3339());
    let expected = Some("2026-01-02T03:04:05+00:00".to_owned());
    for text in [
        "2026-01-02T03:04:05Z",
        "2026-01-02T03:04:05",
        "2026-01-02 03:04:05",
        "2026-01-02T05:04:05+02:00",
        "2026-01-02T03:04:05.000+0000",
    ] {
        assert_eq!(at(json!(text)), expected, "{text}");
    }
    assert_eq!(
        at(json!("2026-01-02")),
        Some("2026-01-02T00:00:00+00:00".to_owned())
    );
    assert_eq!(at(json!(1_767_323_045)), expected);
    assert_eq!(at(json!("not a time")), None);
}

#[test]
fn expiry_results_are_unchanged() {
    // (text, the expiry as RFC 3339 in UTC, or None), captured before `crate::time`.
    const GOLDEN: &[(&str, Option<&str>)] = &[
        ("2026-09-29T08:00:00Z", Some("2026-09-29T08:00:00+00:00")),
        (
            "2026-09-29T10:00:00+02:00",
            Some("2026-09-29T08:00:00+00:00"),
        ),
        ("2026-09-29T08:00:00", Some("2026-09-29T08:00:00+00:00")),
        (
            "2026-09-29 08:00:00.250000",
            Some("2026-09-29T08:00:00.250+00:00"),
        ),
        (
            "2026-09-29T08:00:00.25",
            Some("2026-09-29T08:00:00.250+00:00"),
        ),
        ("2026-09-29", Some("2026-09-29T00:00:00+00:00")),
        ("12:30:00", None),
        ("12:30:00.5", None),
        ("12:30:00+02:00", None),
        ("not a time", None),
        ("", None),
        ("24:00:00", None),
        ("2026-02-30T00:00:00", None),
    ];
    let mut mismatches = Vec::new();
    for (text, expected) in GOLDEN {
        let actual = parse_expiry(&json!(text)).map(|at| at.to_rfc3339());
        if actual.as_deref() != *expected {
            mismatches.push(format!("{text:?}: {actual:?}"));
        }
    }
    assert!(mismatches.is_empty(), "\n{}", mismatches.join("\n"));
}

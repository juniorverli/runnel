//! Counts per day from the pointer: which day an object names, the empty and low days, the gaps
//! as ranges, and the figures before the start date.
use super::*;
use crate::commit::StreamView;
use crate::commit::tests::{MemoryStore, identity};

const TIMEOUT: Duration = Duration::from_secs(1);

fn day(text: &str) -> NaiveDate {
    NaiveDate::parse_from_str(text, "%Y-%m-%d").unwrap()
}

fn at(text: &str) -> DateTime<Utc> {
    format!("{text}T00:00:00Z").parse().unwrap()
}

fn object(path: &str, records: u64) -> ObjectRef {
    ObjectRef {
        path: path.to_owned(),
        generation: 1,
        sha256: "a".repeat(64),
        bytes: 10,
        records,
    }
}

fn part(day: &str, n: u32, records: u64) -> ObjectRef {
    object(
        &format!("staging/conn/run/attempt/items/partition_date={day}/part-{n:05}.avro"),
        records,
    )
}

fn counts(parts: &[(&str, u64)]) -> ViewCounts {
    let mut counts = ViewCounts::default();
    for (n, (text, rows)) in parts.iter().enumerate() {
        counts
            .days
            .entry(day(text))
            .or_default()
            .add(&part(text, n as u32, *rows));
    }
    counts
}

#[test]
fn a_path_names_a_day_only_by_one_canonical_segment() {
    assert_eq!(
        object_day("staging/c/r/a/items/partition_date=2026-03-04/part-00000.avro"),
        Some(day("2026-03-04"))
    );
    for path in [
        "staging/c/r/a/stream-00000/part-00000.avro",
        "staging/partition_date=2026-03-04/x/partition_date=2026-03-05/part-00000.avro",
        "staging/partition_date=2026-3-4/part-00000.avro",
        "staging/partition_date=2026-02-30/part-00000.avro",
        "staging/partition_date=2026-03-04x/part-00000.avro",
        "staging/dt=2026-03-04/part-00000.avro",
    ] {
        assert_eq!(object_day(path), None, "{path}");
    }
}

#[test]
fn the_view_is_summed_by_the_day_its_objects_name_and_the_rest_is_undated() {
    let mut pointer = CommitPointer::empty();
    pointer.streams.insert(
        "items".to_owned(),
        StreamView {
            identity: identity("schema", "avro"),
            objects: vec![
                part("2026-03-01", 0, 5),
                part("2026-03-01", 1, 3),
                part("2026-03-03", 2, 7),
                object("staging/c/r/a/stream-00000/part-00003.avro", 11),
            ],
            segments: Vec::new(),
            identity_reset: false,
            previous_identities: Vec::new(),
        },
    );
    let mut store = MemoryStore::default();
    let counted = count_view_by_day(&mut store, "conn", "items", &pointer, TIMEOUT)
        .unwrap()
        .unwrap();
    assert_eq!(
        counted.days[&day("2026-03-01")],
        DayCount {
            objects: 2,
            rows: 8
        }
    );
    assert_eq!(counted.days.len(), 2);
    assert_eq!(
        counted.undated,
        DayCount {
            objects: 1,
            rows: 11
        }
    );
    assert_eq!(
        counted.total(),
        DayCount {
            objects: 4,
            rows: 26
        }
    );
    assert!(
        count_view_by_day(&mut store, "conn", "other", &pointer, TIMEOUT)
            .unwrap()
            .is_none()
    );
}

#[test]
fn a_range_touches_every_day_up_to_the_last_instant_before_its_end() {
    let days = |from: &str, to: &str| range_days(from.parse().unwrap(), to.parse().unwrap());
    assert_eq!(
        days("2026-03-01T00:00:00Z", "2026-03-04T00:00:00Z"),
        [day("2026-03-01"), day("2026-03-02"), day("2026-03-03")]
    );
    assert_eq!(
        days("2026-03-01T06:00:00Z", "2026-03-02T06:00:00Z"),
        [day("2026-03-01"), day("2026-03-02")]
    );
    assert!(days("2026-03-01T00:00:00Z", "2026-03-01T00:00:00Z").is_empty());
}

#[test]
fn empty_and_low_days_are_flagged_against_the_median_of_the_days_that_have_rows() {
    // Rows: 100, 0, 10, 0, 0, 90, 110; the days with rows are 10, 90, 100 and 110: median 95.
    let counted = counts(&[
        ("2026-03-01", 100),
        ("2026-03-03", 10),
        ("2026-03-06", 90),
        ("2026-03-07", 110),
    ]);
    let analysis = analyze_days(
        &counted,
        at("2026-03-01"),
        at("2026-03-08"),
        Some(at("2026-03-01")),
        0.5,
    );
    assert_eq!(analysis.median_rows, Some(95));
    let flags: Vec<_> = analysis.days.iter().map(|row| row.flag).collect();
    assert_eq!(
        flags,
        [
            None,
            Some(DayFlag::Empty),
            Some(DayFlag::Low),
            Some(DayFlag::Empty),
            Some(DayFlag::Empty),
            None,
            None
        ]
    );
    assert_eq!(
        analysis.totals,
        DayCount {
            objects: 4,
            rows: 310
        }
    );
    // The empty, low, empty and empty days run together: one gap, a range to plan on its own.
    assert_eq!(
        analysis.gaps,
        [Gap {
            from: at("2026-03-02"),
            to: at("2026-03-06"),
            days: 4
        }]
    );
}

#[test]
fn consecutive_flagged_days_are_one_gap_clipped_to_the_range() {
    let counted = counts(&[("2026-03-01", 50), ("2026-03-02", 50)]);
    let analysis = analyze_days(
        &counted,
        "2026-03-01T06:00:00Z".parse().unwrap(),
        "2026-03-05T12:00:00Z".parse().unwrap(),
        None,
        0.5,
    );
    assert_eq!(
        analysis.gaps,
        [Gap {
            from: at("2026-03-03"),
            to: "2026-03-05T12:00:00Z".parse().unwrap(),
            days: 3
        }]
    );
    assert_eq!(analysis.rows_before_start_date, None);
    assert_eq!(analysis.days_missing_before_first, None);
}

#[test]
fn the_start_date_splits_the_view_into_what_lies_before_it_and_what_is_missing_after_it() {
    let counted = counts(&[
        ("2026-02-27", 4),
        ("2026-02-28", 6),
        ("2026-03-05", 20),
        ("2026-03-06", 20),
    ]);
    let analysis = analyze_days(
        &counted,
        at("2026-03-01"),
        at("2026-03-07"),
        Some(at("2026-03-01")),
        0.5,
    );
    assert_eq!(analysis.first_day_with_rows, Some(day("2026-02-27")));
    assert_eq!(analysis.rows_before_start_date, Some(10));
    assert_eq!(analysis.days_missing_before_first, Some(0));
    // A view that starts later than the start date misses the days between them.
    let later = counts(&[("2026-03-05", 20)]);
    let analysis = analyze_days(
        &later,
        at("2026-03-01"),
        at("2026-03-07"),
        Some(at("2026-03-01")),
        0.5,
    );
    assert_eq!(analysis.first_day_with_rows, Some(day("2026-03-05")));
    assert_eq!(analysis.days_missing_before_first, Some(4));
    assert_eq!(analysis.rows_before_start_date, Some(0));
}

#[test]
fn a_range_without_rows_has_no_median_and_every_day_is_empty() {
    let analysis = analyze_days(
        &ViewCounts::default(),
        at("2026-03-01"),
        at("2026-03-04"),
        None,
        0.5,
    );
    assert_eq!(analysis.median_rows, None);
    assert_eq!(analysis.first_day_with_rows, None);
    assert!(
        analysis
            .days
            .iter()
            .all(|row| row.flag == Some(DayFlag::Empty))
    );
    assert_eq!(analysis.gaps.len(), 1);
    assert_eq!(analysis.gaps[0].days, 3);
}

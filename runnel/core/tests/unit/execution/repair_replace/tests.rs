//! The selection of a replacing repair's period: which objects of the view the window can touch, and
//! how a mixed object splits into the rows it loses and the rows its rewrite keeps.
use super::*;
use serde_json::json;

fn at(text: &str) -> DateTime<Utc> {
    format!("{text}T00:00:00Z").parse().unwrap()
}

fn day(text: &str) -> NaiveDate {
    NaiveDate::parse_from_str(text, "%Y-%m-%d").unwrap()
}

#[test]
fn a_day_inside_the_window_is_not_outside_it() {
    let (begin, end) = (at("2026-03-02"), at("2026-03-05"));
    for inside in ["2026-03-02", "2026-03-03", "2026-03-04"] {
        assert!(!day_outside(day(inside), begin, end), "{inside}");
    }
}

#[test]
fn a_day_before_the_begin_or_from_the_end_on_is_outside_the_window() {
    let (begin, end) = (at("2026-03-02"), at("2026-03-05"));
    for outside in ["2026-03-01", "2026-03-05", "2026-03-06", "2025-12-31"] {
        assert!(day_outside(day(outside), begin, end), "{outside}");
    }
}

#[test]
fn a_window_that_cuts_a_day_leaves_that_day_to_the_rows_inside() {
    // A window of hours: the day it lies in is read, and the days around it are not.
    let (begin, end) = (
        "2026-03-02T06:00:00Z".parse().unwrap(),
        "2026-03-02T18:00:00Z".parse().unwrap(),
    );
    assert!(!day_outside(day("2026-03-02"), begin, end));
    assert!(day_outside(day("2026-03-01"), begin, end));
    assert!(day_outside(day("2026-03-03"), begin, end));
}

#[test]
fn the_rows_of_the_period_are_counted_and_the_others_are_kept_in_order() {
    let rows = vec![
        json!({"id": 1, "date": "2026-03-01"}),
        json!({"id": 2, "date": "2026-03-02"}),
        json!({"id": 3, "date": "2026-03-09"}),
        json!({"id": 4, "date": "2026-03-03"}),
        json!({"id": 5, "date": null}),
    ];
    let in_period = |row: &Value| {
        row["date"]
            .as_str()
            .is_some_and(|date| ("2026-03-02".."2026-03-04").contains(&date))
    };
    let (inside, rest) = split_rows(&rows, &in_period);
    assert_eq!(inside, 2);
    // A row outside the window, in another window of the range, or with no date stays.
    assert_eq!(
        rest.iter()
            .map(|row| row["id"].as_i64().unwrap())
            .collect::<Vec<_>>(),
        [1, 3, 5]
    );
}

#[test]
fn an_object_with_no_row_of_the_period_has_nothing_to_rewrite() {
    let rows = vec![json!({"id": 1, "date": "2026-03-01"})];
    let (inside, rest) = split_rows(&rows, &|_| false);
    assert_eq!((inside, rest.len()), (0, 1));
}

#[test]
fn an_object_of_the_period_alone_leaves_no_row_for_a_rewrite() {
    let rows = vec![
        json!({"id": 1, "date": "2026-03-02"}),
        json!({"id": 2, "date": "2026-03-03"}),
    ];
    let (inside, rest) = split_rows(&rows, &|_| true);
    assert_eq!(inside, 2);
    assert!(
        rest.is_empty(),
        "the whole object is superseded, with no rewrite"
    );
}

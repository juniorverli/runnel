//! The records at the committed value of an incrementing cursor are skipped by digest, as those
//! of a datetime cursor are: a filter that includes the value sent does not repeat its rows.
use super::*;
use crate::digest::canonical_sha256_hex;
use crate::execution::cursor_boundary::{BoundaryPoint, CursorBoundary, boundary_point};
use serde_json::json;
use std::collections::BTreeMap;

fn counter() -> Cursor {
    let empty = Map::new();
    let context = Context {
        config: &empty,
        partition: &empty,
        interval: &empty,
        state: &empty,
        now: chrono::DateTime::UNIX_EPOCH,
    };
    incrementing_cursor(
        &json!({"type":"IncrementingCountCursor","cursor_field":"id"}),
        &context,
    )
    .unwrap()
}

#[test]
fn a_committed_number_or_text_is_a_point_on_the_cursor() {
    let cursor = counter();
    assert_eq!(
        boundary_point(&cursor, &json!(5)),
        Some(BoundaryPoint::Count(5))
    );
    assert_eq!(
        boundary_point(&cursor, &json!("90071992547409930")),
        Some(BoundaryPoint::Count(90071992547409930))
    );
    assert_eq!(boundary_point(&cursor, &json!("not a number")), None);
}

#[test]
fn the_row_at_the_committed_value_is_skipped_once_and_newer_rows_are_kept() {
    let cursor = counter();
    let published = json!({"id": 5, "name": "five"});
    let digest = canonical_sha256_hex(&published).unwrap();
    let mut boundary = CursorBoundary::restore(
        BoundaryPoint::Count(5),
        BTreeMap::from([(digest.clone(), 1)]),
    );
    assert!(
        !boundary.retain(&cursor, &published, &published),
        "the published row comes back and is skipped"
    );
    assert!(
        boundary.retain(&cursor, &published, &published),
        "a second row with the same payload was not published and is kept"
    );
    let newer = json!({"id": 6, "name": "six"});
    assert!(boundary.retain(&cursor, &newer, &newer));
    assert!(boundary.retain(
        &cursor,
        &json!({"id": 5, "name": "late"}),
        &json!({"id": 5, "name": "late"})
    ));
    // The newest value now is 6, with its one row counted.
    let at_six = boundary.records_at(BoundaryPoint::Count(6));
    assert_eq!(at_six.len(), 1);
    assert!(boundary.records_at(BoundaryPoint::Count(5)).is_empty());
}

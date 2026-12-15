use super::*;
use serde_json::json;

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

fn key(n: usize) -> String {
    format!("{n:064x}")
}

#[test]
fn a_parents_cursor_is_never_evicted_from_a_child_state_past_its_bound() {
    let mut values: Map<String, Value> = (0..1_000).map(|n| (key(n), json!(n))).collect();
    let parent = parent_state_key("items");
    // A value the child's cursor cannot read sorts as the oldest: it is still kept.
    values.insert(parent.clone(), json!("2024-03-01"));
    let resolved: std::collections::BTreeSet<String> = (400..1_000).map(key).collect();
    let (kept, evictions) = fit_partition_states_keeping(
        values,
        Some(&resolved),
        &[Some(key(999).as_str()), Some(parent.as_str())],
        &counter(),
    )
    .unwrap();
    assert!(serde_json::to_vec(&kept).unwrap().len() <= crate::commit::MAX_CURSOR_STATE_BYTES);
    assert_eq!(kept[&parent], json!("2024-03-01"));
    assert_eq!(evictions.total(), 1_001 - kept.len());
}

#[test]
fn a_partition_map_past_its_bound_drops_gone_partitions_then_the_oldest() {
    // ~71 bytes an entry (a quoted 64-hex key, a colon, the value, a comma): 1,000
    // partitions are past the 64 KiB bound.
    let values: Map<String, Value> = (0..1_000).map(|n| (key(n), json!(n))).collect();
    assert!(serde_json::to_vec(&values).unwrap().len() > crate::commit::MAX_CURSOR_STATE_BYTES);
    // The run resolved only partitions 400..1000: the others are dropped first.
    let resolved: std::collections::BTreeSet<String> = (400..1_000).map(key).collect();
    let (kept, evictions) =
        fit_partition_states(values.clone(), Some(&resolved), &key(999), &counter()).unwrap();
    assert!(serde_json::to_vec(&kept).unwrap().len() <= crate::commit::MAX_CURSOR_STATE_BYTES);
    assert!((0..400).all(|n| !kept.contains_key(&key(n))));
    // The 400 gone partitions are `unresolved` evictions; none was evicted for being the oldest.
    assert_eq!(evictions.unresolved, 400);
    assert_eq!(evictions.oldest, 0);
    assert_eq!(evictions.total(), 400);
    assert!(evictions.state_bytes <= crate::commit::MAX_CURSOR_STATE_BYTES);
    // Dropping the gone partitions was enough: every resolved one stays.
    assert!((400..1_000).all(|n| kept.contains_key(&key(n))));
    // Still too many: the oldest cursors go, the newest stay, and the one being read always.
    let (kept, evictions) = fit_partition_states(values, None, &key(0), &counter()).unwrap();
    assert!(serde_json::to_vec(&kept).unwrap().len() <= crate::commit::MAX_CURSOR_STATE_BYTES);
    // With no set of resolved partitions nothing is `unresolved`: every eviction is the oldest.
    assert_eq!(evictions.unresolved, 0);
    assert_eq!(evictions.oldest, 1_000 - kept.len());
    assert!(evictions.oldest > 0);
    assert!(kept.contains_key(&key(0)));
    assert!(kept.contains_key(&key(999)));
    assert!(!kept.contains_key(&key(1)));
}

#[test]
fn datetime_cursors_age_by_their_instant_and_unreadable_ones_go_first() {
    let empty = Map::new();
    let context = Context {
        config: &empty,
        partition: &empty,
        interval: &empty,
        state: &empty,
        now: chrono::DateTime::UNIX_EPOCH,
    };
    let cursor = super::cursor(
        &json!({"type":"DatetimeBasedCursor","cursor_field":"at","datetime_format":"%Y-%m-%d","start_datetime":"2020-01-01"}),
        &context,
    )
    .unwrap();
    // Day strings sort by instant, not text: 2021-01-31 is older than 2021-02-01.
    let mut values: Map<String, Value> = (0..1_000)
        .map(|n| {
            let day = chrono::NaiveDate::from_ymd_opt(2021, 1, 1).unwrap()
                + chrono::Duration::days(n as i64);
            (key(n), json!(day.format("%Y-%m-%d").to_string()))
        })
        .collect();
    values.insert(key(5_000), json!("not a date"));
    // The partition being read stays even when the run did not resolve it.
    let (kept, evictions) =
        fit_partition_states(values, Some(&Default::default()), &key(3), &cursor).unwrap();
    assert!(kept.contains_key(&key(3)));
    assert_eq!(
        evictions.unresolved, 1_000,
        "the unreadable one and 999 days"
    );
    assert_eq!(evictions.oldest, 0);
    assert!(
        !kept.contains_key(&key(5_000)),
        "an unreadable value goes first"
    );
    assert_eq!(kept.len(), 1, "nothing else was resolved");
}

#[test]
fn a_single_partition_past_the_bound_still_fails() {
    let huge = json!("x".repeat(crate::commit::MAX_CURSOR_STATE_BYTES));
    let values: Map<String, Value> = [(key(0), huge)].into_iter().collect();
    // Nothing can be evicted: the error carries the size that did not fit, for the event.
    assert!(matches!(
        fit_partition_states(values, None, &key(0), &counter()).err(),
        Some(PartitionStateError::Budget { state_bytes })
            if state_bytes > crate::commit::MAX_CURSOR_STATE_BYTES
    ));
}

#[test]
fn a_state_that_does_not_fit_is_reported_to_the_sink_and_fails_as_a_budget_error() {
    #[derive(Default)]
    struct Recording(Vec<(usize, usize, usize)>);
    impl RecordSink for Recording {
        fn page(&mut self, _: usize, _: &[Value]) -> Result<()> {
            Ok(())
        }
        fn partition_state_budget_exceeded(&mut self, stream: usize, state: usize, limit: usize) {
            self.0.push((stream, state, limit));
        }
    }
    let mut sink = Recording::default();
    let error = PartitionStateError::Budget {
        state_bytes: 70_000,
    }
    .into_execution_error(&mut sink, 4);
    assert_eq!(error, ExecutionError::Budget);
    assert_eq!(
        sink.0,
        vec![(4, 70_000, crate::commit::MAX_CURSOR_STATE_BYTES)]
    );
    // Any other failure is passed on and reports nothing.
    let error =
        PartitionStateError::Failed(ExecutionError::Response).into_execution_error(&mut sink, 4);
    assert_eq!(error, ExecutionError::Response);
    assert_eq!(sink.0.len(), 1);
}

#[test]
fn a_map_within_its_bound_is_left_alone() {
    let values: Map<String, Value> = (0..10).map(|n| (key(n), json!(n))).collect();
    assert_eq!(
        fit_partition_states(
            values.clone(),
            Some(&Default::default()),
            &key(0),
            &counter()
        )
        .unwrap(),
        (values, PartitionEvictions::default())
    );
}

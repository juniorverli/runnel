use super::*;
use serde_json::json;

fn usage() -> Arc<RunUsage> {
    Arc::new(RunUsage::default())
}

#[test]
fn rows_are_charged_once_and_released_when_the_last_holder_drops() {
    let usage = usage();
    let row = json!({"id":1});
    let each = retained_value_bytes(&row);
    let mut rows = ParentRows::new(Arc::clone(&usage), each * 2);
    rows.push(row.clone()).unwrap();
    rows.push(row.clone()).unwrap();
    assert_eq!(usage.parent_bytes(), each * 2);
    // The exact budget is held; one more row is refused and retains nothing.
    assert_eq!(
        rows.push(row.clone()),
        Err(crate::execution::ExecutionError::Budget)
    );
    assert_eq!((rows.len(), usage.parent_bytes()), (2, each * 2));
    // Sharing the rows adds no charge, and the last holder's drop releases it.
    let shared = Arc::new(rows);
    let second_holder = Arc::clone(&shared);
    drop(shared);
    assert_eq!(usage.parent_bytes(), each * 2);
    drop(second_holder);
    assert_eq!(usage.parent_bytes(), 0);
}

#[test]
fn workers_share_one_budget_and_a_failed_collection_returns_its_charge() {
    let usage = usage();
    let row = json!({"id":1});
    let each = retained_value_bytes(&row);
    let mut first = ParentRows::new(Arc::clone(&usage), each * 2);
    let mut second = ParentRows::new(Arc::clone(&usage), each * 2);
    first.push(row.clone()).unwrap();
    second.push(row.clone()).unwrap();
    // The budget is the run's, not each collection's.
    assert!(first.push(row.clone()).is_err());
    assert!(second.push(row.clone()).is_err());
    drop(second);
    first.push(row.clone()).unwrap();
    assert_eq!(first.into_rows().len(), 2);
    assert_eq!(usage.parent_bytes(), 0);
}

#[test]
fn an_empty_collection_charges_nothing() {
    let usage = usage();
    let rows = ParentRows::new(Arc::clone(&usage), 0);
    assert!(rows.is_empty());
    assert_eq!(rows.rows().len(), 0);
    drop(rows);
    assert_eq!(usage.parent_bytes(), 0);
}

#[test]
fn a_projection_keeps_the_key_and_the_extra_paths_only() {
    let projection = ParentProjection::new(vec![
        vec!["id".into()],
        vec!["owner".into(), "id".into()],
        vec!["owner".into(), "id".into()],
        vec!["meta".into()],
        // Under `meta`, which is kept whole.
        vec!["meta".into(), "x".into()],
        vec!["missing".into()],
    ]);
    let row = json!({
        "id":1,"owner":{"id":9,"name":"n"},"meta":{"x":1,"y":2},"blob":"payload","other":[1]
    });
    assert_eq!(
        projection.apply(&row),
        json!({"id":1,"owner":{"id":9},"meta":{"x":1,"y":2}})
    );
    // A row that is no object is left as it is, for the children to refuse as before.
    assert_eq!(projection.apply(&json!([1, 2])), json!([1, 2]));
}

#[test]
fn path_counts_of_a_deep_diamond_take_bounded_work_and_saturate() {
    // 70 layers of two streams, each reading both streams of the layer below: 2^70 paths.
    // Walking each path would never finish and would overflow a `usize`.
    let layers = 70usize;
    let edges = std::cell::Cell::new(0usize);
    let counts = path_counts(&[2 * layers], |index| {
        edges.set(edges.get() + 1);
        // Stream 2k and 2k+1 are layer k; layer 0 reads nothing.
        match index / 2 {
            0 => Vec::new(),
            layer => vec![2 * (layer - 1), 2 * (layer - 1) + 1],
        }
    });
    assert_eq!(counts[&(2 * (layers - 1))], 1);
    assert_eq!(counts[&(2 * (layers - 2))], 2);
    assert_eq!(counts[&(2 * (layers - 11))], 1 << 10);
    assert_eq!(counts[&0], usize::MAX);
    assert_eq!(counts.len(), 2 * layers);
    // Each stream is expanded at most twice (the walk and the count): bounded work.
    assert!(edges.get() <= 4 * (2 * layers + 1), "{}", edges.get());
}

#[test]
fn path_counts_follow_roots_and_survive_cycles() {
    let parents = |index: usize| match index {
        0 => vec![1, 2],
        1 => vec![3],
        2 => vec![3],
        // A cycle never compiles; it is counted once and not followed.
        3 => vec![3],
        _ => Vec::new(),
    };
    let counts = path_counts(&[0], parents);
    assert_eq!(counts[&1], 1);
    assert_eq!(counts[&2], 1);
    // Reached by both paths (2) and by its own edge, counted once per read of it (2): never
    // fewer than the paths, and finite.
    assert_eq!(counts[&3], 4);
    // The same root twice is read twice.
    assert_eq!(path_counts(&[0, 0], parents)[&1], 2);
    assert!(path_counts(&[], parents).is_empty());
}

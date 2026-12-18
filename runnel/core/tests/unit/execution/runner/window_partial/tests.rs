use super::super::partitions::{PartitionProduct, RouterStorage, RouterValues};
use super::*;
use serde_json::json;

fn slices() -> Vec<(Value, Map<String, Value>)> {
    vec![
        (json!(1), Map::new()),
        (json!("b"), Map::new()),
        // A parent's own slice is part of the partition's identity; its extra fields are not.
        (
            json!(3),
            Map::from_iter([
                (crate::expression::PARENT_SLICE.to_owned(), json!({"id": 9})),
                ("name".to_owned(), json!("kept out of the key")),
            ]),
        ),
    ]
}

fn product() -> PartitionProduct {
    PartitionProduct::new(vec![RouterValues {
        field: "item_id".into(),
        values: RouterStorage::Materialized(slices()),
    }])
}

#[test]
fn the_key_of_a_parents_slice_is_the_key_of_the_partition_it_gives() {
    let product = product();
    for (ordinal, slice) in slices().iter().enumerate() {
        assert_eq!(
            slice_partition_key("item_id", slice).unwrap(),
            partition_state_key(&product.partition(ordinal)).unwrap(),
            "slice {ordinal}"
        );
    }
}

#[test]
fn the_progress_after_a_run_counts_the_carried_partitions_and_digests_all_of_them() {
    let product = product();
    let start = json!("2026-09-01");
    let end = json!("2026-09-04");
    let first =
        window_progress_after(&WindowCarry::default(), (Some(&start), &end), &product, 2).unwrap();
    assert_eq!(first.count, 2);
    assert!(first.is_of(Some(&start), &end));
    // A later run that carried those two and read the third ends with the digest of all three,
    // as a run that read three at once does.
    let mut digest = PrefixDigest::default();
    digest.push(&partition_state_key(&product.partition(0)).unwrap());
    digest.push(&partition_state_key(&product.partition(1)).unwrap());
    let carry = WindowCarry { count: 2, digest };
    let rest = PartitionProduct::new(vec![RouterValues {
        field: "item_id".into(),
        values: RouterStorage::Materialized(slices().split_off(2)),
    }]);
    let later = window_progress_after(&carry, (Some(&start), &end), &rest, 1).unwrap();
    let whole =
        window_progress_after(&WindowCarry::default(), (Some(&start), &end), &product, 3).unwrap();
    assert_eq!(later.count, 3);
    assert_eq!(later, whole);
}

#[test]
fn a_progress_with_no_start_is_the_progress_of_a_child_with_no_cursor_yet() {
    let end = json!("2026-09-04");
    let progress =
        window_progress_after(&WindowCarry::default(), (None, &end), &product(), 1).unwrap();
    assert_eq!(progress.start, None);
    assert_eq!(WindowProgress::decode(&progress.encode()), Some(progress));
}

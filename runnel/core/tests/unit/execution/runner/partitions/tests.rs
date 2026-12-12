use super::*;
use serde_json::json;

fn router(field: &str, values: Vec<(Value, Value)>) -> RouterValues {
    RouterValues {
        field: field.into(),
        values: RouterStorage::Materialized(
            values
                .into_iter()
                .map(|(value, extra)| (value, extra.as_object().cloned().unwrap_or_default()))
                .collect(),
        ),
    }
}

#[test]
fn the_product_is_generated_in_order_with_the_first_router_outermost() {
    let product = PartitionProduct::new(vec![
        router("a", vec![(json!(1), json!({})), (json!(2), json!({}))]),
        router(
            "b",
            vec![
                (json!("x"), json!({})),
                (json!("y"), json!({})),
                (json!("z"), json!({})),
            ],
        ),
    ]);
    assert_eq!(product.len(), 6);
    let all: Vec<_> = (0..product.len())
        .map(|ordinal| {
            let partition = product.partition(ordinal);
            (partition["a"].clone(), partition["b"].clone())
        })
        .collect();
    assert_eq!(
        all,
        [
            (json!(1), json!("x")),
            (json!(1), json!("y")),
            (json!(1), json!("z")),
            (json!(2), json!("x")),
            (json!(2), json!("y")),
            (json!(2), json!("z")),
        ]
    );
}

#[test]
fn extras_merge_outside_the_identity_and_an_empty_router_empties_the_product() {
    let product = PartitionProduct::new(vec![
        router(
            "a",
            vec![(json!(1), json!({"k": 1, "parent_slice": {"p": 9}}))],
        ),
        router("b", vec![(json!(2), json!({"m": 2}))]),
    ]);
    let partition = product.partition(0);
    assert_eq!(partition["extra_fields"], json!({"k":1,"m":2}));
    assert_eq!(partition["parent_slice"], json!({"p":9}));
    assert!(
        PartitionProduct::new(vec![
            router("a", vec![(json!(1), json!({}))]),
            router("b", vec![])
        ])
        .len()
            == 0
    );
    // No routers: one empty partition, as a stream without a router reads.
    let none = PartitionProduct::new(Vec::new());
    assert_eq!((none.len(), none.partition(0)), (1, Map::new()));
}

#[test]
fn a_wide_product_costs_the_sum_of_its_factors() {
    let wide = |field: &str| {
        router(
            field,
            (0..100)
                .map(|n| (json!(n), json!({"blob": "x".repeat(1000)})))
                .collect(),
        )
    };
    let product = PartitionProduct::new(vec![wide("a"), wide("b")]);
    assert_eq!(product.len(), 10_000);
    let held = product.retained_bytes();
    // Held whole, the product repeats each factor's extras once per combination.
    assert!(held < 2 * 100 * 2200, "{held}");
}

#[test]
fn lazy_parents_preserve_source_order_extras_and_parent_slice() {
    use execution::concurrency::RunUsage;
    let usage = Arc::new(RunUsage::default());
    let mut first = ParentRows::new(Arc::clone(&usage), usize::MAX);
    let mut row = json!({"id": 1, "owner": {"id": 9}});
    row[crate::expression::PARENT_SLICE_TAG] = json!({"ancestor": 7});
    first.push(row).unwrap();
    first.push(json!({"id": 2})).unwrap();
    let mut second = ParentRows::new(usage, usize::MAX);
    second.push(json!({"id": 3, "owner": {"id": 10}})).unwrap();
    let sources = vec![first, second]
        .into_iter()
        .map(|rows| ParentSource {
            rows: Arc::new(rows),
            key: "id".into(),
            paths: vec![vec!["owner".into(), "id".into()]],
        })
        .collect();
    let product = PartitionProduct::new(vec![RouterValues {
        field: "pid".into(),
        values: RouterStorage::Parents {
            sources,
            len: 3,
            largest: 1000,
        },
    }]);
    assert_eq!(
        product.partition(0),
        json!({"pid":1,"parent_slice":{"ancestor":7},"extra_fields":{"owner.id":9}})
            .as_object()
            .unwrap()
            .clone()
    );
    assert_eq!(
        product.partition(1),
        json!({"pid":2}).as_object().unwrap().clone()
    );
    assert_eq!(
        product.partition(2),
        json!({"pid":3,"extra_fields":{"owner.id":10}})
            .as_object()
            .unwrap()
            .clone()
    );
    assert!(product.retained_bytes() >= 2000);
}

#[test]
fn small_extra_fields_include_tree_nodes_and_temporary_overlap() {
    let mut row = Map::new();
    row.insert("id".into(), json!(1));
    let mut paths = Vec::new();
    for index in 0..100 {
        let name = format!("field-{index:03}");
        row.insert(name.clone(), json!(true));
        paths.push(vec![name]);
    }
    let row = Value::Object(row);
    let (value, extra) = parent_slice(&row, "id", &paths).unwrap();
    let estimated = parent_slice_bytes(&row, "id", &paths).unwrap();
    // The estimate covers the actual derived map shape, not just 100 small values.
    assert!(estimated >= slice_bytes(&value, &extra));
    assert!(estimated >= OBJECT_MAP.bytes(100));
    let usage = Arc::new(execution::concurrency::RunUsage::default());
    let mut rows = ParentRows::new(usage, usize::MAX);
    rows.push(row).unwrap();
    let product = PartitionProduct::new(vec![RouterValues {
        field: "pid".into(),
        values: RouterStorage::Parents {
            sources: vec![ParentSource {
                rows: Arc::new(rows),
                key: "id".into(),
                paths,
            }],
            len: 1,
            largest: estimated,
        },
    }]);
    // A source map and the merged partition map can coexist. The parent row itself is
    // already charged separately, so only source metadata and derived copies are included.
    assert!(product.retained_bytes() >= 2 * estimated);
}

#[test]
fn materialized_factors_respect_a_tight_derived_memory_limit() {
    // Materialized factors are still used for lists, groups and incremental parent keys.
    for value in [json!("tenant"), json!(["a", "b"]), json!(42)] {
        let product =
            PartitionProduct::new(vec![router("id", vec![(value, json!({"region":"west"}))])]);
        let estimated = product.retained_bytes();
        assert!(estimated > 1);
        assert!(matches!(
            execution::MemoryBudget::new(estimated - 1).reserve_or_fail(estimated),
            Err(ExecutionError::Budget)
        ));
        assert!(
            execution::MemoryBudget::new(estimated)
                .reserve_or_fail(estimated)
                .is_ok()
        );
    }
}

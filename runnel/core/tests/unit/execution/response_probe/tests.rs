use super::*;
use serde_json::json;
use std::collections::BTreeMap;

fn path(keys: &[&str]) -> Vec<String> {
    keys.iter().map(|key| (*key).to_owned()).collect()
}

#[test]
fn probe_sets_are_order_independent_unique_and_prefix_free() {
    let set = ProbeSet::new(vec![path(&["a", "b"]), path(&["a"])]);
    assert_eq!(set.paths(), &[path(&["a"])]);
    assert_eq!(
        ProbeSet::new(vec![path(&["a"]), path(&["a", "b"])]),
        ProbeSet::new(vec![path(&["a", "b"]), path(&["a"])])
    );
    assert_eq!(
        ProbeSet::new(vec![path(&["x"]), path(&["x"])]).paths(),
        &[path(&["x"])]
    );
    // Siblings and unrelated paths all stay.
    let set = ProbeSet::new(vec![
        path(&["meta", "next"]),
        path(&["meta", "count"]),
        path(&["data"]),
        path(&["meta"]),
    ]);
    assert_eq!(set.paths(), &[path(&["data"]), path(&["meta"])]);
    assert!(!set.is_empty());
    assert!(ProbeSet::default().is_empty());
}

#[test]
fn a_probe_set_is_disjoint_only_from_selections_it_neither_contains_nor_is_contained_by() {
    let selection = path(&["data", "items"]);
    assert!(ProbeSet::new(vec![path(&["meta"])]).disjoint_from(&selection));
    assert!(ProbeSet::default().disjoint_from(&selection));
    assert!(!ProbeSet::new(vec![path(&["data"])]).disjoint_from(&selection));
    assert!(!ProbeSet::new(vec![path(&["data", "items", "x"])]).disjoint_from(&selection));
    assert!(!ProbeSet::new(vec![path(&["data", "items"])]).disjoint_from(&selection));
    assert!(ProbeSet::new(vec![path(&["data", "other"])]).disjoint_from(&selection));
}

#[test]
fn the_trie_branches_on_shared_keys_and_captures_at_each_end() {
    let set = ProbeSet::new(vec![
        path(&["meta", "next"]),
        path(&["meta", "count"]),
        path(&["data"]),
    ]);
    assert_eq!(
        set.trie(),
        ProbeNode::Branch(BTreeMap::from([
            ("data".to_owned(), ProbeNode::Capture),
            (
                "meta".to_owned(),
                ProbeNode::Branch(BTreeMap::from([
                    ("count".to_owned(), ProbeNode::Capture),
                    ("next".to_owned(), ProbeNode::Capture),
                ])),
            ),
        ]))
    );
    assert_eq!(
        ProbeSet::default().trie(),
        ProbeNode::Branch(BTreeMap::new())
    );
}

#[test]
fn insert_sparse_builds_and_merges_objects_along_a_path() {
    let mut document = Value::Null;
    insert_sparse(&mut document, &path(&["meta", "next"]), json!("abc"));
    assert_eq!(document, json!({"meta": {"next": "abc"}}));
    insert_sparse(&mut document, &path(&["meta", "count"]), json!(3));
    assert_eq!(document, json!({"meta": {"next": "abc", "count": 3}}));
    // A parent that is not an object is replaced by one.
    insert_sparse(
        &mut document,
        &path(&["meta", "next", "deeper"]),
        json!(true),
    );
    assert_eq!(
        document,
        json!({"meta": {"next": {"deeper": true}, "count": 3}})
    );
    let mut scalar = json!(5);
    insert_sparse(&mut scalar, &path(&["a"]), json!(1));
    assert_eq!(scalar, json!({"a": 1}));
}

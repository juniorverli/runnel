use super::*;
use serde_json::json;

fn row() -> Map<String, Value> {
    json!({
        "body": "text",
        "customer_email": "a@example.test",
        "payload": {"customer": {"note": "late", "phone": "555"}, "items": [1, 2]},
    })
    .as_object()
    .unwrap()
    .clone()
}

fn allow(entries: &[&str]) -> Vec<String> {
    entries.iter().map(|e| (*e).to_owned()).collect()
}

#[test]
fn only_the_named_columns_remain() {
    let sent = project(&row(), &allow(&["body"]));
    assert_eq!(Value::Object(sent), json!({"body": "text"}));
}

#[test]
fn a_path_keeps_that_value_and_its_ancestors_only() {
    let sent = project(&row(), &allow(&["payload.customer.note"]));
    assert_eq!(
        Value::Object(sent),
        json!({"payload": {"customer": {"note": "late"}}})
    );
}

#[test]
fn a_whole_column_wins_over_a_path_into_it() {
    let sent = project(&row(), &allow(&["payload.customer.note", "payload"]));
    assert_eq!(sent.get("payload"), row().get("payload"));
}

#[test]
fn a_missing_path_adds_nothing_and_an_array_is_not_walked() {
    let sent = project(
        &row(),
        &allow(&["payload.customer.name", "payload.items.0", "nothing"]),
    );
    assert!(sent.is_empty(), "{sent:?}");
}

#[test]
fn entries_are_names_joined_by_dots() {
    assert_eq!(segments("a.b_c.d1"), Some(vec!["a", "b_c", "d1"]));
    for bad in ["", "a..b", "a b", "1a", ".a", "a.", "a-b"] {
        assert_eq!(segments(bad), None, "{bad}");
    }
    assert_eq!(segments(&["a"; 9].join(".")), None);
}

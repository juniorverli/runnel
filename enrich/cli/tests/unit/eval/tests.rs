use super::*;
use serde_json::json;

fn item(id: &str, label: &str) -> Labelled {
    Labelled {
        id: id.to_owned(),
        input: Map::new(),
        label: json!(label),
    }
}

fn row(key: &str, status: &str, column: &str, value: Value) -> EnrichedRow {
    let mut columns = BTreeMap::new();
    columns.insert("_runnel_enrich_status".to_owned(), json!(status));
    columns.insert(column.to_owned(), value);
    EnrichedRow {
        key: key.to_owned(),
        columns,
    }
}

#[test]
fn a_set_is_one_object_per_line_with_three_keys() {
    let text = "{\"id\":\"a\",\"input\":{\"body\":\"x\"},\"label\":\"billing\"}\n\n{\"id\":\"b\",\"input\":{},\"label\":3}\n";
    let items = parse_set(text).unwrap();
    assert_eq!(items.len(), 2);
    assert_eq!(items[0].id, "a");
    assert_eq!(items[1].label, json!(3));
}

#[test]
fn a_bad_set_is_refused_with_the_line_and_without_the_value() {
    for (text, needle) in [
        ("", "no item"),
        ("not json", "line 1"),
        ("[1]", "line 1"),
        ("{\"id\":\"a\",\"input\":{},\"label\":null}", "`label`"),
        ("{\"id\":\"\",\"input\":{},\"label\":\"x\"}", "`id`"),
        ("{\"id\":\"a\",\"input\":[],\"label\":\"x\"}", "`input`"),
        (
            "{\"id\":\"a\",\"input\":{},\"label\":\"x\",\"extra\":1}",
            "`extra`",
        ),
        (
            "{\"id\":\"a\",\"input\":{},\"label\":\"x\"}\n{\"id\":\"a\",\"input\":{},\"label\":\"y\"}",
            "twice",
        ),
    ] {
        let message = parse_set(text).unwrap_err();
        assert!(message.contains(needle), "{text}: {message}");
    }
    let secret = "{\"id\":\"a\",\"input\":{\"body\":\"canary-77\"},\"label\":null}";
    assert!(!parse_set(secret).unwrap_err().contains("canary-77"));
}

#[test]
fn agreement_counts_labels_that_match_and_names_the_rest() {
    let items = [
        item("a", "x"),
        item("b", "y"),
        item("c", "z"),
        item("d", "x"),
    ];
    let rows = [
        row("a", "succeeded", "topic", json!("x")),
        row("b", "succeeded", "topic", json!("wrong")),
        row("c", "failed", "topic", Value::Null),
    ];
    let scored = score(&items, &rows, "topic");
    assert_eq!(scored.labelled, 4);
    assert_eq!(scored.agreed, 1);
    assert_eq!(scored.answered, 2);
    // `c` failed and `d` has no row: both are failures, and neither agrees.
    assert_eq!(scored.failed, 2);
    assert_eq!(scored.disagreeing, ["b", "c", "d"]);
    assert_eq!(scored.agreement(), Some(0.25));
}

#[test]
fn the_models_are_two_or_more_plain_distinct_names() {
    let names = |list: &[&str]| list.iter().map(|m| (*m).to_owned()).collect::<Vec<_>>();
    assert!(check_models(&names(&["a-1", "b-2"])).is_ok());
    for bad in [
        names(&["a-1"]),
        names(&["a-1", "a-1"]),
        names(&["a-1", "b 2"]),
        names(&["a-1", ""]),
    ] {
        assert_eq!(
            check_models(&bad).unwrap_err().code,
            "ENR-EVAL-SELECTION-INVALID"
        );
    }
}

#[test]
fn an_unpriced_model_reports_its_cost_as_unknown_and_never_as_zero() {
    let scored = Score {
        labelled: 2,
        answered: 2,
        agreed: 1,
        failed: 0,
        disagreeing: vec!["b".to_owned()],
    };
    let spent = Spent {
        provider_calls: 2,
        input_tokens: 10,
        output_tokens: 4,
        cost_usd: 0.0,
    };
    let unpriced = model_value("m", &scored, &spent, false);
    assert_eq!(unpriced["cost_usd"], Value::Null);
    assert!(model_line(&unpriced).contains("cost unknown"));
    let priced = model_value(
        "m",
        &scored,
        &Spent {
            cost_usd: 0.5,
            ..spent
        },
        true,
    );
    assert_eq!(priced["cost_per_agreed_usd"], 0.5);
}

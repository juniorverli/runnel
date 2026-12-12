use super::*;
use crate::curation::IncrementalMode;
use serde_json::json;

#[test]
fn a_name_is_the_path_after_the_prefix_in_snake_case() {
    assert_eq!(
        stream_name("/garden/v1/plots/trays", "/garden/v1/"),
        "plots_trays"
    );
    assert_eq!(stream_name("/garden/v1/a-b/c.d/", "/garden/v1/"), "a_b_c_d");
    assert_eq!(
        stream_name("/garden/v1/Specimens", "/garden/v1/"),
        "specimens"
    );
}

#[test]
fn a_documented_maximum_is_read_from_the_schema_or_the_text() {
    assert_eq!(documented_maximum(&json!({"maximum": 50})), Some(50));
    for (text, max) in [
        ("Seed trays per page. Maximum of 200.", Some(200)),
        ("Choose between 10 and 200 specimens per page.", Some(200)),
        ("Page size, max 25", Some(25)),
        ("Page size", None),
    ] {
        assert_eq!(
            documented_maximum(&json!({"description": text})),
            max,
            "{text}"
        );
    }
}

#[test]
fn per_user_text_and_conditional_requirements_are_found() {
    let query = BTreeMap::new();
    let skip = |path: &str, operation: Value| rule_skip(path, &operation, &query);
    assert_eq!(
        skip("/garden/v1/gardens/me", json!({})),
        Some(Skip::PerUser)
    );
    assert_eq!(
        skip(
            "/garden/v1/x",
            json!({"summary": "Show the logged in user’s saved specimens"})
        ),
        Some(Skip::PerUser)
    );
    assert_eq!(
        skip(
            "/garden/v1/x",
            json!({"description": "Either plotKey or seedKey is required."})
        ),
        Some(Skip::ConditionallyRequired)
    );
    assert_eq!(
        skip("/garden/v1/x", json!({"summary": "List the seed trays"})),
        None
    );
}

/// A listing with a time field, a sort that takes it, and a listing with no sort at all.
fn incremental_document() -> Value {
    let listing = json!({"type": "object", "properties": {
        "entities": {"type": "array", "items": {"type": "object", "properties": {
            "id": {"type": "string"}, "observed_at": {"type": "string", "format": "date-time"}
        }}},
        "pageCount": {"type": "integer"}
    }});
    let page_parameters = json!([
        {"name": "pageNumber", "in": "query", "type": "integer"},
        {"name": "pageSize", "in": "query", "type": "integer", "maximum": 100}
    ]);
    let mut sorted = page_parameters.as_array().unwrap().clone();
    sorted.push(
        json!({"name": "sortBy", "in": "query", "type": "string", "enum": ["name", "observed_at"]}),
    );
    sorted.push(json!({"name": "sortOrder", "in": "query", "type": "string", "enum": ["ascending", "descending"]}));
    json!({
        "paths": {
            "/garden/v1/observations/seedlings": {"get": {
                "parameters": sorted,
                "responses": {"200": {"schema": {"$ref": "#/definitions/Listing"}}}
            }},
            "/garden/v1/observations/soil": {"get": {
                "parameters": page_parameters,
                "responses": {"200": {"schema": {"$ref": "#/definitions/Listing"}}}
            }}
        },
        "definitions": {"Listing": listing}
    })
}

fn incremental_errors(rules: &str) -> Vec<String> {
    let curation =
        Curation::parse(&format!("path_prefix: /garden/v1/\nincremental:\n{rules}")).unwrap();
    select(&incremental_document(), &curation)
        .err()
        .unwrap_or_default()
}

#[test]
fn an_incremental_filter_carries_its_cursor_into_the_stream() {
    let curation = Curation::parse(
        "path_prefix: /garden/v1/\nincremental:\n  - {path: /garden/v1/observations/seedlings, cursor_field: observed_at, mode: filter, reason: r}\n",
    )
    .unwrap();
    let selection = select(&incremental_document(), &curation).unwrap();
    let stream = selection
        .streams
        .iter()
        .find(|s| s.path == "/garden/v1/observations/seedlings")
        .unwrap();
    assert_eq!(
        stream.incremental,
        Some(Incremental {
            mode: IncrementalMode::Filter,
            cursor_field: "observed_at".to_owned()
        })
    );
    assert!(
        selection
            .streams
            .iter()
            .find(|s| s.path == "/garden/v1/observations/soil")
            .unwrap()
            .incremental
            .is_none()
    );
}

#[test]
fn a_data_feed_needs_a_sort_by_the_cursor_field_newest_first() {
    let ok = "  - {path: /garden/v1/observations/seedlings, cursor_field: observed_at, mode: data_feed, reason: r}\n";
    assert!(
        select(
            &incremental_document(),
            &Curation::parse(&format!("path_prefix: /garden/v1/\nincremental:\n{ok}")).unwrap()
        )
        .is_ok()
    );
    let plain = "  - {path: /garden/v1/observations/soil, cursor_field: observed_at, mode: data_feed, reason: r}\n";
    let errors = incremental_errors(plain);
    assert!(
        errors.iter().any(|e| e
            == "/garden/v1/observations/soil: incremental: no sortBy parameter takes observed_at"),
        "{errors:?}"
    );
    let unlisted = "  - {path: /garden/v1/observations/seedlings, cursor_field: id, mode: data_feed, reason: r}\n";
    let errors = incremental_errors(unlisted);
    assert_eq!(
        errors,
        ["/garden/v1/observations/seedlings: incremental: sortBy does not take id"],
        "{errors:?}"
    );
}

#[test]
fn an_incremental_entry_must_be_a_generated_stream_with_its_field() {
    let missing_field = "  - {path: /garden/v1/observations/seedlings, cursor_field: watered_at, mode: filter, reason: r}\n";
    let errors = incremental_errors(missing_field);
    assert!(errors.iter().any(|e| e == "/garden/v1/observations/seedlings: incremental: the record has no field watered_at"), "{errors:?}");
    let not_generated = "  - {path: /garden/v1/observations/absent, cursor_field: observed_at, mode: filter, reason: r}\n";
    let errors = incremental_errors(not_generated);
    assert!(
        errors
            .iter()
            .any(|e| e == "incremental: /garden/v1/observations/absent is not a generated stream"),
        "{errors:?}"
    );
}

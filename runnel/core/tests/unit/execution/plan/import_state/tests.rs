use super::*;
use serde_json::json;

/// An incremental `items` stream on a day cursor, and a full-refresh `other` stream.
fn plan() -> ExecutionPlan {
    let (mut source, mut connection) = crate::execution::tests::documents();
    let items = source["streams"][0].clone();
    let mut other = items.clone();
    other["name"] = json!("other");
    other["retriever"]["requester"]["path"] = json!("other");
    source["streams"] = json!([items, other]);
    source["streams"][0]["incremental_sync"] = json!({
        "type":"DatetimeBasedCursor",
        "cursor_field":"updated_at",
        "datetime_format":"%Y-%m-%d",
        "cursor_datetime_formats":["%Y-%m-%d"],
        "start_datetime":"2020-01-01"
    });
    connection["streams"] = json!([
        {"name":"items","sync_mode":"incremental"},
        {"name":"other","sync_mode":"full_refresh"}
    ]);
    crate::execution::compile::compile(&source, &connection).unwrap()
}

fn input(name: &str, day: &str) -> StreamStateInput {
    StreamStateInput {
        namespace: None,
        name: name.into(),
        cursor_state: json!({ "updated_at": day }).as_object().unwrap().clone(),
    }
}

#[test]
fn import_stream_states_matches_valid_unknown_duplicate_and_full_refresh_inputs() {
    let plan = plan();
    assert_eq!(
        plan.import_stream_states(&[input("items", "2026-09-27")], true),
        Ok(BTreeMap::from([(0, json!("2026-09-27"))]))
    );
    assert_eq!(
        plan.import_stream_states(&[input("items", "2026-09-27")], false),
        Err(ExecutionError::Configuration)
    );
    assert_eq!(
        plan.import_stream_states(&[input("unknown", "2026-09-27")], true),
        Err(ExecutionError::Configuration)
    );
    assert_eq!(
        plan.import_stream_states(
            &[input("items", "2026-09-27"), input("items", "2026-09-28")],
            true
        ),
        Err(ExecutionError::Collision)
    );
    assert_eq!(
        plan.import_stream_states(&[input("other", "2026-09-27")], true),
        Err(ExecutionError::Unsupported)
    );
}

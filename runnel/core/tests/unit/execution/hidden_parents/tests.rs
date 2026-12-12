use super::*;
use serde_json::json;

fn stream(name: &str, path: &str) -> Value {
    json!({"type":"DeclarativeStream", "name":name,
        "retriever":{"type":"SimpleRetriever", "requester":{"path":path}}})
}

fn child(name: &str, parent: Value) -> Value {
    let mut child = stream(name, name);
    child["retriever"]["partition_router"] = json!({
        "type":"SubstreamPartitionRouter", "parent_stream_configs":[{
            "type":"ParentStreamConfig", "stream":parent,
            "parent_key":"id", "partition_field":"parent_id"
        }]
    });
    child
}

fn parent_of(stream: &Value) -> &Value {
    &stream["retriever"]["partition_router"]["parent_stream_configs"][0]["stream"]
}

#[test]
fn repeated_renamed_parent_is_added_once_and_each_child_points_to_it() {
    let mut unfiltered = stream("parents", "/parents");
    // A business field with this name is not a router flag.
    unfiltered["schema_loader"] = json!({"schema":{"properties":{
        "incremental_dependency":{"type":"boolean"}
    }}});
    unfiltered["retriever"]["requester"]["request_parameters"] =
        json!({"incremental_dependency":"business-value"});
    let mut selected = unfiltered.clone();
    selected["incremental_sync"] = json!({"cursor_field":"updated_at"});
    let mut declarations = vec![selected];
    declarations.extend((0..80).map(|i| child(&format!("child_{i}"), unfiltered.clone())));
    let first_link =
        declarations[1]["retriever"]["partition_router"]["parent_stream_configs"][0].clone();
    declarations[1]["retriever"]["partition_router"]["parent_stream_configs"]
        .as_array_mut()
        .unwrap()
        .push(first_link);
    let source = json!({"streams":declarations});
    let normalized = with_hidden_parents(&source).unwrap();
    let streams = normalized["streams"].as_array().unwrap();
    assert_eq!(streams.len(), 82);
    let hidden = streams.last().unwrap();
    assert_eq!(hidden["name"], "parents__parent_1");
    assert!(hidden.get("incremental_sync").is_none());
    for child in &streams[1..81] {
        assert_eq!(parent_of(child), hidden);
    }
    assert_eq!(
        streams[1]["retriever"]["partition_router"]["parent_stream_configs"][1]["stream"],
        *hidden
    );
}

#[test]
fn reuse_preserves_distinct_nested_parent_contexts_and_link_options() {
    let left = child("shared", stream("grandparent", "/left"));
    let right = child("shared", stream("grandparent", "/right"));
    let mut left_child = child("left_child", left.clone());
    let mut left_again = child("left_again", left);
    left_child["retriever"]["partition_router"]["parent_stream_configs"][0]["extra_fields"] =
        json!([["left_scope"]]);
    left_again["retriever"]["partition_router"]["parent_stream_configs"][0]["extra_fields"] =
        json!([["other_scope"]]);
    let source = json!({"streams":[
        stream("shared", "/selected"), left_child, child("right_child", right), left_again
    ]});
    let normalized = with_hidden_parents(&source).unwrap();
    let streams = normalized["streams"].as_array().unwrap();
    let left_parent = parent_of(&streams[1]);
    let right_parent = parent_of(&streams[2]);
    assert_eq!(left_parent["name"], parent_of(&streams[3])["name"]);
    assert_ne!(left_parent["name"], right_parent["name"]);
    assert_eq!(
        parent_of(left_parent)["retriever"]["requester"]["path"],
        "/left"
    );
    assert_eq!(
        parent_of(right_parent)["retriever"]["requester"]["path"],
        "/right"
    );
    assert_eq!(
        streams[1]["retriever"]["partition_router"]["parent_stream_configs"][0]["extra_fields"],
        json!([["left_scope"]])
    );
    assert_eq!(
        streams[3]["retriever"]["partition_router"]["parent_stream_configs"][0]["extra_fields"],
        json!([["other_scope"]])
    );
}

#[test]
fn distinct_hidden_parents_still_obey_the_limit() {
    let declarations = |count| {
        let mut all = vec![stream("parent", "/selected")];
        all.extend((0..count).map(|i| {
            child(
                &format!("child_{i}"),
                stream("parent", &format!("/parent/{i}")),
            )
        }));
        json!({"streams":all})
    };
    let at_limit = declarations(MAX_HIDDEN);
    assert_eq!(
        with_hidden_parents(&at_limit).unwrap()["streams"]
            .as_array()
            .unwrap()
            .len(),
        1 + 2 * MAX_HIDDEN
    );
    let over_limit = declarations(MAX_HIDDEN + 1);
    assert!(matches!(
        with_hidden_parents(&over_limit),
        Err(ExecutionError::Budget)
    ));
}

#[test]
fn incremental_dependency_keeps_legacy_aliases_for_repeated_parents() {
    for flag in [json!(true), Value::Null, json!("unrecognized")] {
        let parent = stream("parent", "/unfiltered");
        let mut dependent = child("dependent", parent.clone());
        dependent["retriever"]["partition_router"]["parent_stream_configs"][0]["incremental_dependency"] =
            flag;
        let source = json!({"streams":[
            stream("parent", "/selected"), child("earlier", parent), dependent
        ]});
        let normalized = with_hidden_parents(&source).unwrap();
        let streams = normalized["streams"].as_array().unwrap();
        assert_eq!(streams.len(), 5);
        assert_eq!(parent_of(&streams[1])["name"], "parent__parent_1");
        assert_eq!(parent_of(&streams[2])["name"], "parent__parent_2");
    }
}

#[test]
fn hidden_aliases_avoid_occupied_descriptors_without_consuming_parent_numbers() {
    let parent = stream("parent", "/unfiltered");
    for dependency in [false, true] {
        let mut first = child("first", parent.clone());
        first["retriever"]["partition_router"]["parent_stream_configs"][0]["incremental_dependency"] =
            json!(dependency);
        let source = json!({"streams":[
            stream("parent", "/selected"),
            stream("parent__parent_1", "/occupied"),
            stream("parent__parent_1_1", "/also-occupied"),
            first,
            child("second", parent.clone())
        ]});
        let normalized = with_hidden_parents(&source).unwrap();
        let streams = normalized["streams"].as_array().unwrap();
        assert_eq!(parent_of(&streams[3])["name"], "parent__parent_1_2");
        assert_eq!(
            parent_of(&streams[4])["name"],
            if dependency {
                "parent__parent_2"
            } else {
                "parent__parent_1_2"
            }
        );
    }
}

#[test]
fn alias_in_a_different_namespace_keeps_the_legacy_name() {
    let mut other = stream("parent__parent_1", "/other");
    other["namespace"] = json!("other");
    let mut dependent = child("dependent", stream("parent", "/unfiltered"));
    dependent["retriever"]["partition_router"]["parent_stream_configs"][0]["incremental_dependency"] =
        json!(true);
    let source = json!({"streams":[stream("parent", "/selected"), other, dependent]});
    let normalized = with_hidden_parents(&source).unwrap();
    assert_eq!(
        parent_of(&normalized["streams"][2])["name"],
        "parent__parent_1"
    );
}

#[test]
fn over_bound_dependency_reuse_avoids_an_occupied_alias() {
    let parent = stream("parent", "/unfiltered");
    let mut declarations = vec![
        stream("parent", "/selected"),
        stream("parent__parent_1", "/occupied"),
    ];
    declarations.extend((0..=MAX_HIDDEN).map(|i| child(&format!("child_{i}"), parent.clone())));
    declarations[MAX_HIDDEN + 2]["retriever"]["partition_router"]["parent_stream_configs"][0]["incremental_dependency"] =
        json!(true);
    let source = json!({"streams":declarations});
    let normalized = with_hidden_parents(&source).unwrap();
    let streams = normalized["streams"].as_array().unwrap();
    assert_eq!(streams.len(), MAX_HIDDEN + 4);
    for child in &streams[2..MAX_HIDDEN + 3] {
        assert_eq!(parent_of(child)["name"], "parent__parent_1_1");
    }
}

#[test]
fn dependency_expansion_at_the_bound_keeps_the_legacy_last_alias() {
    let parent = stream("parent", "/unfiltered");
    let mut declarations = vec![stream("parent", "/selected")];
    declarations.extend((0..MAX_HIDDEN).map(|i| child(&format!("child_{i}"), parent.clone())));
    declarations[MAX_HIDDEN]["retriever"]["partition_router"]["parent_stream_configs"][0]["incremental_dependency"] =
        json!(true);
    let source = json!({"streams":declarations});
    let normalized = with_hidden_parents(&source).unwrap();
    let streams = normalized["streams"].as_array().unwrap();
    assert_eq!(streams.len(), 1 + 2 * MAX_HIDDEN);
    assert_eq!(
        parent_of(&streams[MAX_HIDDEN])["name"],
        format!("parent__parent_{MAX_HIDDEN}")
    );
}

#[test]
fn over_bound_dependency_graph_reuses_equivalent_parents_but_not_distinct_ones() {
    let parent = stream("parent", "/unfiltered");
    let mut declarations = vec![stream("parent", "/selected")];
    declarations.extend((0..=MAX_HIDDEN).map(|i| child(&format!("child_{i}"), parent.clone())));
    declarations[MAX_HIDDEN + 1]["retriever"]["partition_router"]["parent_stream_configs"][0]["incremental_dependency"] =
        json!(true);
    let source = json!({"streams":declarations});
    let normalized = with_hidden_parents(&source).unwrap();
    let streams = normalized["streams"].as_array().unwrap();
    assert_eq!(streams.len(), MAX_HIDDEN + 3);
    assert_eq!(parent_of(&streams[1]), parent_of(&streams[MAX_HIDDEN + 1]));
    assert_eq!(parent_of(&streams[1])["name"], "parent__parent_1");
    assert_eq!(
        streams[MAX_HIDDEN + 1]["retriever"]["partition_router"]["parent_stream_configs"][0]["incremental_dependency"],
        true
    );

    let mut distinct = vec![stream("parent", "/selected")];
    distinct.extend((0..=MAX_HIDDEN).map(|i| {
        child(
            &format!("child_{i}"),
            stream("parent", &format!("/parent/{i}")),
        )
    }));
    distinct[1]["retriever"]["partition_router"]["parent_stream_configs"][0]["incremental_dependency"] =
        json!(true);
    assert!(matches!(
        with_hidden_parents(&json!({"streams":distinct})),
        Err(ExecutionError::Budget)
    ));
}

#[test]
fn nested_router_flag_also_keeps_legacy_aliases() {
    let parent = stream("parent", "/unfiltered");
    let mut nested = child("middle", parent.clone());
    nested["retriever"]["partition_router"]["parent_stream_configs"][0]["incremental_dependency"] =
        json!(true);
    let source = json!({"streams":[
        stream("parent", "/selected"), child("earlier", parent.clone()),
        child("again", parent), child("outer", nested)
    ]});
    let normalized = with_hidden_parents(&source).unwrap();
    let streams = normalized["streams"].as_array().unwrap();
    assert_eq!(parent_of(&streams[1])["name"], "parent__parent_1");
    assert_eq!(parent_of(&streams[2])["name"], "parent__parent_2");
}

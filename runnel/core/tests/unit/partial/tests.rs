use super::*;
use serde_json::json;

fn stream(name: &str, paginator: Value) -> Value {
    json!({"type":"DeclarativeStream","name":name,
        "retriever":{"type":"SimpleRetriever",
            "requester":{"type":"HttpRequester","url":"https://api.example.invalid/items"},
            "record_selector":{"type":"RecordSelector","extractor":{"type":"DpathExtractor","field_path":["items"]}},
            "paginator": paginator},
        "schema_loader":{"type":"InlineSchemaLoader","schema":{"type":"object","properties":{"class_name":{"type":"string"}}}}})
}

#[test]
fn a_registered_extension_and_a_schema_property_are_not_custom() {
    let source = json!({"streams":[
        stream("a", json!({"type":"NoPagination"})),
        {"type":"DeclarativeStream","name":"b","retriever":{"record_selector":{"extractor":{
            "type":"CustomRecordExtractor","class_name":"runnel.ext.object_values"}}}}
    ]});
    let mut document = source.clone();
    let support = partition(&mut document, &Map::new());
    assert_eq!(support.supported, ["a", "b"]);
    assert!(support.ignored.is_empty());
    assert_eq!(document, source);
}

fn custom_paginator() -> Value {
    json!({"type":"CustomPaginationStrategy","class_name":"x.Y"})
}

#[test]
fn conditional_children_and_group_members_are_split_one_by_one() {
    let clean = || stream("a", json!({"type":"NoPagination"}));
    let custom = || stream("b", custom_paginator());
    let mut document = json!({
        "check":{"type":"CheckStream","stream_names":["a","b","c"]},
        "streams":[
            {"type":"ConditionalStreams","condition":"{{ true }}","streams":[clean(), custom()]},
            stream("c", json!({"type":"NoPagination"}))
        ],
        "stream_groups":{"g":{"streams":[clean(), custom()],"action":{}}}
    });
    let support = partition(&mut document, &Map::new());
    assert_eq!(support.supported, ["a", "c"]);
    assert_eq!(
        support
            .ignored
            .iter()
            .map(|s| s.name.as_str())
            .collect::<Vec<_>>(),
        ["b"]
    );
    assert_eq!(
        document["streams"][0]["streams"].as_array().unwrap().len(),
        1
    );
    assert_eq!(
        document["stream_groups"]["g"]["streams"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    assert_eq!(document["check"]["stream_names"], json!(["a", "c"]));
}

#[test]
fn a_conditional_entry_with_only_custom_children_disappears() {
    let mut document = json!({"streams":[
        {"type":"ConditionalStreams","condition":"x","streams":[stream("b", custom_paginator())]},
        stream("a", json!({"type":"NoPagination"}))
    ]});
    let support = partition(&mut document, &Map::new());
    assert_eq!(support.supported, ["a"]);
    assert_eq!(document["streams"].as_array().unwrap().len(), 1);
}

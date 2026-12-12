use super::*;
use crate::execution::compile_properties;
use serde_json::json;

fn expander(extra: Value) -> RecordExpander {
    let mut spec = json!({"type":"RecordExpander","expand_records_from_field":["children"]});
    for (key, value) in extra.as_object().unwrap() {
        spec[key] = value.clone();
    }
    RecordExpander::compile(&spec).unwrap()
}

/// What `extract` makes of a whole page, and what `extract_each` hands on item by item.
fn both(
    extractor: &RecordExtractor,
    items: Vec<Value>,
    limit: usize,
) -> (Result<Vec<Value>>, Result<Vec<Value>>) {
    let whole = extractor.extract(&Value::Array(items.clone()), limit);
    let mut each = Vec::new();
    let mut emitted = 0;
    let streamed = items
        .into_iter()
        .try_for_each(|item| {
            extractor.extract_each(item, &mut emitted, limit, &mut |record| {
                each.push(record);
                Ok(())
            })
        })
        .map(|()| each);
    (whole, streamed)
}

#[test]
fn handing_children_on_one_at_a_time_yields_what_extracting_the_page_yields() {
    let items = vec![
        json!({"id":1,"children":[{"c":1},{"c":2}],"keep":true}),
        json!({"id":2,"children":[]}),
        json!({"id":3}),
        json!({"id":4,"children":[{"c":9}]}),
    ];
    for extra in [
        json!({}),
        json!({"remain_original_record":true}),
        json!({"merge_parent":true}),
        json!({"merge_parent":true,"remain_original_record":true}),
        json!({"on_no_records":"emit_parent"}),
        json!({"on_no_records":"emit_parent","remain_original_record":true}),
    ] {
        let extractor = RecordExtractor::Dpath {
            path: Vec::new(),
            expander: Some(expander(extra.clone())),
        };
        let (whole, each) = both(&extractor, items.clone(), 100);
        assert_eq!(each, whole, "{extra}");
    }
    let plain = RecordExtractor::Dpath {
        path: Vec::new(),
        expander: None,
    };
    let (whole, each) = both(&plain, items.clone(), 100);
    assert_eq!(each, whole);
}

#[test]
fn both_ways_refuse_the_same_fan_out_past_the_record_limit() {
    let items = vec![json!({"children":[{"c":1},{"c":2},{"c":3}]})];
    let extractor = RecordExtractor::Dpath {
        path: Vec::new(),
        expander: Some(expander(json!({}))),
    };
    let (whole, each) = both(&extractor, items, 2);
    assert_eq!(whole, Err(ExecutionError::Budget));
    assert_eq!(each, Err(ExecutionError::Budget));
}

#[test]
fn only_an_empty_path_reads_the_decoded_items() {
    assert!(
        RecordExtractor::Dpath {
            path: vec![],
            expander: None
        }
        .reads_items()
    );
    assert!(
        !RecordExtractor::Dpath {
            path: vec!["items".into()],
            expander: None
        }
        .reads_items()
    );
    assert!(
        !RecordExtractor::Combined {
            extractors: vec![],
            first_match: false,
            skip_empty: false
        }
        .reads_items()
    );
}

fn parent_field_expander(parent_fields: Value) -> RecordExtractor {
    RecordExtractor::Dpath {
        path: Vec::new(),
        expander: Some(expander(json!({"parent_fields": parent_fields}))),
    }
}

#[test]
fn record_expander_copies_parent_fields_onto_each_item() {
    let url = "https://example.test/pulls/7";
    let parent = json!({"id":7,"url":url,"children":[{"c":1},{"c":2}]});

    let (whole, each) = both(
        &parent_field_expander(json!([
            {"type":"ParentFieldPath","parent_path":["url"],"record_path":["pull_request_url"]}
        ])),
        vec![parent.clone()],
        100,
    );
    assert_eq!(
        whole,
        Ok(vec![
            json!({"c":1,"pull_request_url":url}),
            json!({"c":2,"pull_request_url":url}),
        ])
    );
    assert_eq!(each, whole);

    // An intermediate object on the item is created for a nested record_path.
    let (whole, each) = both(
        &parent_field_expander(json!([{"parent_path":["id"],"record_path":["parent","id"]}])),
        vec![parent.clone()],
        100,
    );
    assert_eq!(
        whole,
        Ok(vec![
            json!({"c":1,"parent":{"id":7}}),
            json!({"c":2,"parent":{"id":7}}),
        ])
    );
    assert_eq!(each, whole);

    // A numeric segment creates an array, and the item object goes at index 0 of it.
    let (whole, each) = both(
        &parent_field_expander(json!([{"parent_path":["id"],"record_path":["refs","0","id"]}])),
        vec![parent.clone()],
        100,
    );
    assert_eq!(
        whole,
        Ok(vec![
            json!({"c":1,"refs":[{"id":7}]}),
            json!({"c":2,"refs":[{"id":7}]}),
        ])
    );
    assert_eq!(each, whole);

    // Writing through a scalar the item already holds rejects the page, both ways.
    let scalar_on_item = json!({"id":7,"children":[{"c":1,"meta":"x"}]});
    let (whole, each) = both(
        &parent_field_expander(json!([{"parent_path":["id"],"record_path":["meta","id"]}])),
        vec![scalar_on_item],
        100,
    );
    assert_eq!(whole, Err(ExecutionError::Response));
    assert_eq!(each, whole);

    // A numeric segment past the end of the array is refused, not padded.
    let (whole, each) = both(
        &parent_field_expander(json!([{"parent_path":["id"],"record_path":["tags","1"]}])),
        vec![parent],
        100,
    );
    assert_eq!(whole, Err(ExecutionError::Response));
    assert_eq!(each, whole);
}

#[test]
fn record_expander_parent_fields_deep_copy_and_null_for_missing() {
    let parent = json!({
        "meta": {"labels": ["a"]},
        "children": [{"c": 1}, {"c": 2}]
    });
    let parent_fields = json!([
        {"parent_path":["meta","labels"],"record_path":["labels"]},
        {"parent_path":["meta","labels","0"],"record_path":["first_label"]},
        {"parent_path":["absent","deeper"],"record_path":["absent"]},
        {"parent_path":["meta","labels","0","nested"],"record_path":["through_scalar"]},
        {"parent_path":["meta"],"record_path":["meta_copy"]}
    ]);
    let (whole, each) = both(
        &parent_field_expander(parent_fields),
        vec![parent.clone()],
        100,
    );
    let expected = |c: u64| {
        json!({
            "c": c,
            "labels": ["a"],
            "first_label": "a",
            "absent": null,
            "through_scalar": null,
            "meta_copy": {"labels": ["a"]}
        })
    };
    assert_eq!(whole, Ok(vec![expected(1), expected(2)]));
    assert_eq!(each, whole);

    // Each item owns its copy: changing one leaves the other and the parent alone.
    let mut items = whole.unwrap();
    items[0]["meta_copy"]["labels"][0] = json!("changed");
    items[0]["labels"] = json!(["changed"]);
    assert_eq!(items[1], expected(2));
    assert_eq!(parent["meta"], json!({"labels": ["a"]}));
}

#[test]
fn record_expander_parent_fields_order_is_merge_copy_original() {
    let parent = json!({
        "id": 7,
        "name": "parent-name",
        "children": [{"name": "item-name", "c": 1}]
    });
    let extractor = RecordExtractor::Dpath {
        path: Vec::new(),
        expander: Some(expander(json!({
            "merge_parent": true,
            "remain_original_record": true,
            "parent_fields": [
                {"parent_path":["id"],"record_path":["name"]},
                {"parent_path":["id"],"record_path":["original_record"]},
                {"parent_path":["children"],"record_path":["siblings"]}
            ]
        }))),
    };
    let (whole, each) = both(&extractor, vec![parent.clone()], 100);
    // The merge gives `name` the item's value, the copy then overwrites it with the parent's
    // `id`, and `original_record` is embedded last, replacing the copy at that key. The copy
    // reads the parent as it was before the merge dropped `children`.
    assert_eq!(
        whole,
        Ok(vec![json!({
            "id": 7,
            "name": 7,
            "c": 1,
            "siblings": [{"name": "item-name", "c": 1}],
            "original_record": parent
        })])
    );
    assert_eq!(each, whole);
}

#[test]
fn record_expander_parent_fields_refusals_are_offline() {
    let refused = |parent_fields: Value| {
        RecordExpander::compile(&json!({
            "type": "RecordExpander",
            "expand_records_from_field": ["children"],
            "parent_fields": parent_fields
        }))
        .err()
    };
    let entry = |parent_path: Value, record_path: Value| json!({"type": "ParentFieldPath", "parent_path": parent_path, "record_path": record_path});
    let one_entry =
        |parent_path: Value, record_path: Value| refused(json!([entry(parent_path, record_path)]));
    let unsupported = Some(ExecutionError::Unsupported);

    assert!(refused(json!([entry(json!(["url"]), json!(["x"]))])).is_none());
    let sixteen: Vec<Value> = (0..16)
        .map(|index| entry(json!(["url"]), json!([format!("f{index}")])))
        .collect();
    assert!(refused(Value::Array(sixteen)).is_none());

    // Entry count: 1 to 16.
    assert_eq!(refused(json!([])), unsupported);
    let seventeen: Vec<Value> = (0..17)
        .map(|index| entry(json!(["url"]), json!([format!("f{index}")])))
        .collect();
    assert_eq!(refused(Value::Array(seventeen)), unsupported);
    assert_eq!(refused(json!("url")), Some(ExecutionError::Configuration));

    // Keys and type of an entry: only type, parent_path and record_path, type ParentFieldPath.
    assert_eq!(
        refused(json!([{
            "type": "ParentFieldPath",
            "parent_path": ["url"],
            "record_path": ["x"],
            "$parameters": {}
        }])),
        unsupported
    );
    assert_eq!(
        refused(json!([{
            "type": "ParentFieldPath",
            "parent_path": ["url"],
            "record_path": ["x"],
            "description": "copied"
        }])),
        unsupported
    );
    assert_eq!(
        refused(json!([{"type": "Other", "parent_path": ["url"], "record_path": ["x"]}])),
        unsupported
    );
    assert_eq!(refused(json!(["url"])), Some(ExecutionError::Configuration));
    assert_eq!(
        refused(json!([{"type": "ParentFieldPath", "parent_path": ["url"]}])),
        Some(ExecutionError::Configuration)
    );

    // Path shape: 1 to 16 non-empty strings, no glob or template characters.
    assert_eq!(one_entry(json!([]), json!(["x"])), unsupported);
    let seventeen_segments: Vec<String> = (0..17).map(|index| format!("s{index}")).collect();
    assert_eq!(
        one_entry(json!(seventeen_segments), json!(["x"])),
        unsupported
    );
    for part in ["{{ config.url }}", "a}", "*", "?", "[0]", ""] {
        assert_eq!(
            one_entry(json!([part]), json!(["x"])),
            unsupported,
            "{part}"
        );
        assert_eq!(
            one_entry(json!(["url"]), json!([part])),
            unsupported,
            "{part}"
        );
    }
    assert_eq!(one_entry(json!([1]), json!(["x"])), unsupported);

    // Two record paths may not be equal or one a prefix of the other, in either order.
    assert_eq!(
        refused(json!([
            entry(json!(["a"]), json!(["x"])),
            entry(json!(["b"]), json!(["x"]))
        ])),
        unsupported
    );
    assert_eq!(
        refused(json!([
            entry(json!(["a"]), json!(["x"])),
            entry(json!(["b"]), json!(["x", "y"]))
        ])),
        unsupported
    );
    assert_eq!(
        refused(json!([
            entry(json!(["b"]), json!(["x", "y"])),
            entry(json!(["a"]), json!(["x"]))
        ])),
        unsupported
    );
    assert!(
        refused(json!([
            entry(json!(["a"]), json!(["x", "y"])),
            entry(json!(["b"]), json!(["x", "z"]))
        ]))
        .is_none()
    );
}

/// The records `object_values` yields for `body`, read at `path` with an optional injection.
fn values(
    body: Value,
    path: &[&str],
    inject_key: Option<&str>,
    limit: usize,
) -> Result<Vec<Value>> {
    let extractor = RecordExtractor::ObjectValues {
        path: path.iter().map(|part| (*part).to_owned()).collect(),
        inject_key: inject_key.map(str::to_owned),
    };
    extractor.extract(&body, limit)
}

#[test]
fn object_values_matches_the_upstream_class() {
    let list = json!({"a":{"items":[{"id":1},{"id":2}]}});
    let mapping = json!({"y":{"v":2},"x":{"v":1}});
    assert_eq!(
        values(list.clone(), &["a", "items"], None, 10),
        Ok(vec![json!({"id":1}), json!({"id":2})])
    );
    // Records come in key order: the connector's order is not kept (no `preserve_order`).
    assert_eq!(
        values(mapping.clone(), &[], None, 10),
        Ok(vec![json!({"v":1}), json!({"v":2})])
    );
    assert_eq!(
        values(mapping.clone(), &[], Some("symbol"), 10),
        Ok(vec![
            json!({"symbol":"x","v":1}),
            json!({"symbol":"y","v":2})
        ])
    );
    // The value's own field of the injected name wins.
    assert_eq!(
        values(json!({"x":{"symbol":"own","v":1}}), &[], Some("symbol"), 10),
        Ok(vec![json!({"symbol":"own","v":1})])
    );
    // A mapping of one empty mapping is one record per value: the injected key alone.
    assert_eq!(
        values(json!({"x":{}}), &[], Some("symbol"), 10),
        Ok(vec![json!({"symbol":"x"})])
    );
    assert_eq!(values(json!({}), &[], Some("symbol"), 10), Ok(vec![]));
    // A mapping with a value that is not a mapping is one record: the mapping itself.
    assert_eq!(
        values(json!({"a":{"v":1},"b":5}), &[], None, 10),
        Ok(vec![json!({"a":{"v":1},"b":5})])
    );
    assert_eq!(
        values(json!("text"), &[], None, 10),
        Ok(vec![json!("text")])
    );
    for falsy in [json!(0), json!(null), json!(false), json!("")] {
        assert_eq!(values(falsy.clone(), &[], None, 10), Ok(vec![]), "{falsy}");
    }
    assert_eq!(values(json!({"a":1}), &["missing"], None, 10), Ok(vec![]));
    assert_eq!(
        values(mapping, &[], None, 1),
        Err(ExecutionError::Budget),
        "a page past the record limit"
    );
    assert_eq!(
        values(list, &["a", "items"], None, 1),
        Err(ExecutionError::Budget)
    );
    assert_eq!(
        values(json!("text"), &[], None, 0),
        Err(ExecutionError::Budget)
    );
    // It reads the whole body: no expander, no streamed selection, never per item.
    let extractor = RecordExtractor::ObjectValues {
        path: Vec::new(),
        inject_key: None,
    };
    assert!(!extractor.combined());
    assert!(!extractor.has_expander());
    assert!(!extractor.reads_items());
    assert!(extractor.selection().is_none());
    assert_eq!(
        extractor.extract_each(json!({}), &mut 0, 10, &mut |_| Ok(())),
        Err(ExecutionError::Unsupported)
    );
}

#[test]
fn field_path_config_template_is_rendered_once() {
    let config = json!({"interval":"5min","api_key":"s3cret","ratio":5,"glob":"a[b"});
    let config = config.as_object().unwrap();
    let no_secret = |_: &str| false;
    let secret = |key: &str| key == "api_key";
    let part = "Time Series ({{ config['interval'] }})";
    let dpath = json!({"type":"DpathExtractor","field_path":[part]});
    match compile_properties::compile_extractor(&dpath, 0, config, &no_secret).unwrap() {
        RecordExtractor::Dpath { path, .. } => assert_eq!(path, ["Time Series (5min)"]),
        _ => panic!("a DpathExtractor compiles to a Dpath"),
    }
    let object_values = json!({
        "type":"CustomRecordExtractor",
        "class_name":"runnel.ext.object_values",
        "field_path":[part]
    });
    match compile_properties::compile_extractor(&object_values, 0, config, &no_secret).unwrap() {
        RecordExtractor::ObjectValues { path, .. } => {
            assert_eq!(path, ["Time Series (5min)"]);
        }
        _ => panic!("an extension compiles to its own variant"),
    }
    for refused in [
        "{{ config['api_key'] }}",
        "{{ config['missing'] }}",
        "{{ config['ratio'] }}",
        "{{ config['glob'] }}",
        "{{ config['interval'] }}*",
        "{{ stream_partition['id'] }}",
    ] {
        let dpath = json!({"type":"DpathExtractor","field_path":[refused]});
        assert!(
            compile_properties::compile_extractor(&dpath, 0, config, &secret).is_err(),
            "{refused}"
        );
        let object_values = json!({
            "type":"CustomRecordExtractor",
            "class_name":"runnel.ext.object_values",
            "field_path":[refused]
        });
        assert!(
            compile_properties::compile_extractor(&object_values, 0, config, &secret).is_err(),
            "{refused}"
        );
    }
}

/// The extractor a node compiles to, with no config and no secret.
fn compiled(node: Value) -> RecordExtractor {
    let config = serde_json::Map::new();
    let no_secret = |_: &str| false;
    compile_properties::compile_extractor(&node, 0, &config, &no_secret).unwrap()
}

/// The compile refusal of a node, with no config and no secret.
fn refused(node: Value) -> Option<ExecutionError> {
    let config = serde_json::Map::new();
    let no_secret = |_: &str| false;
    compile_properties::compile_extractor(&node, 0, &config, &no_secret).err()
}

fn jsonapi_node() -> Value {
    json!({"type":"CustomRecordExtractor","class_name":"runnel.ext.jsonapi_flatten"})
}

fn dotnet_node(field_path: Value) -> Value {
    json!({
        "type":"CustomRecordExtractor",
        "class_name":"runnel.ext.dotnet_dates",
        "field_path":field_path
    })
}

#[test]
fn jsonapi_flatten_matches_the_upstream_class() {
    let extractor = compiled(jsonapi_node());
    let example = json!({"data":[{
        "id":7,
        "attributes":{"name":"a","id":99},
        "relationships":{
            "owner":{"data":{"id":3,"type":"u"}},
            "tags":{"data":[{"id":1},{"id":2}]},
            "empty":{"data":[]}
        }
    }]});
    assert_eq!(
        extractor.extract(&example, 10),
        Ok(vec![json!({"name":"a","id":7,"owner":[3],"tags":[1,2]})])
    );
    // A relationship named as an attribute overwrites it. A falsy `data` leaves its name out,
    // so the attribute stays. An item without `id` is `null`. A relationship named `id`
    // overwrites the element id.
    let overwrite = json!({"data":[{
        "id":7,
        "attributes":{"owner":"x","kept":"y"},
        "relationships":{
            "owner":{"data":[{"id":3}]},
            "kept":{"data":null},
            "none":{"data":{}},
            "bare":{"data":[{"type":"z"}]}
        }
    }, {
        "id":8,
        "attributes":{},
        "relationships":{"id":{"data":{"id":5}}}
    }]});
    assert_eq!(
        extractor.extract(&overwrite, 10),
        Ok(vec![
            json!({"owner":[3],"kept":"y","id":7,"bare":[null]}),
            json!({"id":[5]}),
        ])
    );
    // A missing or falsy top-level `data` gives no records.
    for body in [
        json!({}),
        json!({"data":null}),
        json!({"data":[]}),
        json!({"data":{}}),
        json!({"data":false}),
        json!({"data":""}),
    ] {
        assert_eq!(extractor.extract(&body, 10), Ok(vec![]), "{body}");
    }
    // Records past the limit are refused, and the mapping adds none.
    let two = json!({"data":[{"id":1,"attributes":{}},{"id":2,"attributes":{}}]});
    assert_eq!(extractor.extract(&two, 1), Err(ExecutionError::Budget));
    assert_eq!(
        extractor.extract(&two, 2).map(|records| records.len()),
        Ok(2)
    );
    // The same page gives the same bytes on every call.
    let once = extractor.extract(&two, 2).unwrap();
    let twice = extractor.extract(&two, 2).unwrap();
    assert_eq!(
        serde_json::to_vec(&once).unwrap(),
        serde_json::to_vec(&twice).unwrap()
    );
    // A field the class does not carry is refused at compile time. A plain `field_path` is not
    // refused: the shared registry reads it as an inert stray field.
    assert_eq!(
        refused(json!({
            "type":"CustomRecordExtractor",
            "class_name":"runnel.ext.jsonapi_flatten",
            "bogus":"x"
        })),
        Some(ExecutionError::Unsupported)
    );
}

#[test]
fn jsonapi_flatten_structural_errors_are_response_errors() {
    let extractor = compiled(jsonapi_node());
    for body in [
        json!({"data":[5]}),
        json!({"data":["x"]}),
        json!({"data":"x"}),
        json!({"data":5}),
        json!({"data":[{"attributes":{}}]}),
        json!({"data":[{"id":1}]}),
        json!({"data":[{"id":1,"attributes":5}]}),
        json!({"data":[{"id":1,"attributes":{},"relationships":null}]}),
        json!({"data":[{"id":1,"attributes":{},"relationships":"x"}]}),
        json!({"data":[{"id":1,"attributes":{},"relationships":{"owner":5}}]}),
        json!({"data":[{"id":1,"attributes":{},"relationships":{"owner":["x"]}}]}),
        json!({"data":[{"id":1,"attributes":{},"relationships":{"owner":{"data":"x"}}}]}),
        json!({"data":[{"id":1,"attributes":{},"relationships":{"owner":{"data":5}}}]}),
        json!({"data":[{"id":1,"attributes":{},"relationships":{"owner":{"data":[5]}}}]}),
        json!({"data":[{"id":1,"attributes":{},"relationships":{"owner":{"data":[null]}}}]}),
        // One bad element rejects the whole page.
        json!({"data":[{"id":1,"attributes":{}},{"id":2}]}),
    ] {
        assert_eq!(
            extractor.extract(&body, 10),
            Err(ExecutionError::Response),
            "{body}"
        );
    }
}

#[test]
fn dotnet_dates_vectors() {
    let extractor = compiled(dotnet_node(json!(["items"])));
    let vectors: [(&str, Result<&str>); 9] = [
        (
            "/Date(1419937200000+0000)/",
            Ok("2014-12-30T11:00:00+00:00"),
        ),
        (
            "/Date(1419937200000+0100)/",
            Ok("2014-12-30T12:00:00+00:00"),
        ),
        (
            "/Date(1419937200000-0530)/",
            Ok("2014-12-30T05:30:00+00:00"),
        ),
        ("/Date(-62135596800000)/", Ok("0001-01-01T00:00:00+00:00")),
        ("/Date(1419937200000)/", Ok("2014-12-30T11:00:00+00:00")),
        ("x /Date(86400000)/ y", Ok("1970-01-02T00:00:00+00:00")),
        ("/Date(1419937200999)/", Ok("2014-12-30T11:00:00+00:00")),
        ("2014-12-30T11:00:00", Ok("2014-12-30T11:00:00")),
        ("/Date(1419937200000+1)/", Err(ExecutionError::Response)),
    ];
    for (input, expected) in vectors {
        let page = json!({"items": [{"v": input}]});
        let got = extractor
            .extract(&page, 10)
            .map(|records| records[0]["v"].clone());
        assert_eq!(got, expected.map(|text| json!(text)), "{input}");
    }
    // An instant past year 9999 is refused, and so is the page holding it.
    let far = json!({"items": [{"v": "/Date(253402300800000)/"}, {"v": "x"}]});
    assert_eq!(extractor.extract(&far, 10), Err(ExecutionError::Response));
    assert_eq!(
        refused(json!({
            "type":"CustomRecordExtractor",
            "class_name":"runnel.ext.dotnet_dates",
            "field_path":["items"],
            "bogus":"x"
        })),
        Some(ExecutionError::Unsupported)
    );
    // Records past the limit are refused, and the conversion adds none.
    let two = json!({"items": [{"v": "/Date(86400000)/"}, {"v": "/Date(86400000)/"}]});
    assert_eq!(extractor.extract(&two, 1), Err(ExecutionError::Budget));
    // The same page gives the same bytes on every call.
    let once = extractor.extract(&two, 2).unwrap();
    let twice = extractor.extract(&two, 2).unwrap();
    assert_eq!(
        serde_json::to_vec(&once).unwrap(),
        serde_json::to_vec(&twice).unwrap()
    );
}

#[test]
fn dotnet_dates_traversal_skips_array_strings() {
    let extractor = compiled(dotnet_node(json!(["items"])));
    // A string that is a direct array item stays, also one inside a nested array. A string
    // inside an object in an array converts, and so does a string value of the record.
    let page = json!({"items": [{
        "a": ["/Date(86400000)/"],
        "b": [{"c": "/Date(86400000)/"}],
        "d": [["/Date(86400000)/"]],
        "v": "/Date(86400000)/",
        "n": 5
    }]});
    assert_eq!(
        extractor.extract(&page, 10),
        Ok(vec![json!({
            "a": ["/Date(86400000)/"],
            "b": [{"c": "1970-01-02T00:00:00+00:00"}],
            "d": [["/Date(86400000)/"]],
            "v": "1970-01-02T00:00:00+00:00",
            "n": 5
        })])
    );
    // A record that is not an object is untouched.
    let bare = compiled(dotnet_node(json!(["list"])));
    let page = json!({"list": ["/Date(86400000)/", {"x": "/Date(86400000)/"}]});
    assert_eq!(
        bare.extract(&page, 10),
        Ok(vec![
            json!("/Date(86400000)/"),
            json!({"x": "1970-01-02T00:00:00+00:00"}),
        ])
    );
    // Traversal reaches an object under an object, under a wildcard path.
    let wildcard = compiled(dotnet_node(json!(["*", "rec"])));
    let page = json!({
        "a": {"rec": {"n": {"s": "/Date(86400000)/"}}},
        "b": {"rec": {"t": "2014-12-30T11:00:00"}}
    });
    assert_eq!(
        wildcard.extract(&page, 10),
        Ok(vec![
            json!({"n": {"s": "1970-01-02T00:00:00+00:00"}}),
            json!({"t": "2014-12-30T11:00:00"}),
        ])
    );
}

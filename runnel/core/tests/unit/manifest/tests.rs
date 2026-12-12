use super::*;
use serde_json::json;
#[test]
fn a_request_path_may_read_a_config_key_nobody_set() {
    // The audit accepts an unset key in the path because the request layer renders it empty.
    let source = |path: &str| {
        json!({"type":"DeclarativeSource","streams":[{"type":"DeclarativeStream","name":"items",
            "retriever":{"requester":{"type":"HttpRequester","url_base":"https://example.invalid/",
                "path": path}}}]})
    };
    let config = Map::new();
    let secrets = std::collections::BTreeSet::new();
    let audited = |path: &str| audit(&resolve(&source(path)).unwrap(), "", &config, &secrets);
    assert!(audited("/news?category={{ config['unset'] }}").is_ok());
    assert!(audited("/news/{{ config['unset'] }}/items").is_ok());
    // A key that is set, and a path with no template, stay as they were.
    assert!(audited("/news").is_ok());
}

#[test]
fn references_override_shallowly_and_prefer_literal_remaining_keys() {
    let v = json!({"a/b":{"x":1,"nested":{"a":1}},"a":{"b":0},"chain":"#/a/b","copy":{"$ref":"#/chain","nested":{"b":2}}});
    let r = resolve(&v).unwrap();
    assert_eq!(r["copy"], json!({"x":1,"nested":{"b":2}}));
    assert_eq!(v["chain"], "#/a/b");
}

#[test]
fn referenced_oauth_message_override_keeps_literal_references() {
    let source = json!({
        "definitions":{"oauth":{"type":"OAuthAuthenticator"},"other":"expanded"},
        "authenticator":{"$ref":"#/definitions/oauth", "refresh_token_error_messages":{
            "$ref":"literal message", "invalid_grant":"#/literal"
        }}
    });
    let resolved = resolve(&source).unwrap();
    assert_eq!(resolved["authenticator"]["type"], "OAuthAuthenticator");
    assert_eq!(
        resolved["authenticator"]["refresh_token_error_messages"],
        source["authenticator"]["refresh_token_error_messages"]
    );

    // A local type override is authoritative; the OAuth field is not opaque there.
    let source = json!({"definitions":{"oauth":{"type":"OAuthAuthenticator"},"value":"expanded"},
        "component":{"$ref":"#/definitions/oauth","type":"Other", "refresh_token_error_messages":{"x":"#/definitions/value"}}});
    assert_eq!(
        resolve(&source).unwrap()["component"]["refresh_token_error_messages"]["x"],
        "expanded"
    );
}
#[test]
fn missing_cycles_depth_and_expansion_fail() {
    for v in [json!({"a":"#/b"}), json!({"a":"#/b","b":"#/a"})] {
        assert!(resolve(&v).is_err());
    }
    let mut root = json!({"a0":"leaf"});
    for n in 1..25 {
        root[format!("a{n}")] = json!([format!("#/a{}", n - 1), format!("#/a{}", n - 1)]);
    }
    assert!(resolve(&root).is_err());
}
#[test]
fn default_types_depend_on_parent_and_leave_schemas_alone() {
    let v = json!({"type":"DeclarativeSource","check":{},"streams":[{"retriever":{"requester":{},"record_selector":{"extractor":{}}},"schema_loader":{"type":"InlineSchemaLoader","schema":{"properties":{"secret":{"type":"string"}}}}}]});
    let r = resolve(&v).unwrap();
    assert_eq!(
        r["streams"][0]["retriever"]["requester"]["type"],
        "HttpRequester"
    );
    assert_eq!(
        r["streams"][0]["schema_loader"]["schema"],
        v["streams"][0]["schema_loader"]["schema"]
    );

    let grouped = json!({
        "type":"DeclarativeSource",
        "streams":[{"name":"items","retriever":{"requester":{},"record_selector":{"extractor":{}}}}],
        "stream_groups":{"shared":{"streams":[{"name":"items","retriever":{"requester":{},"record_selector":{"extractor":{}}}}],"action":{}}}
    });
    let resolved = resolve(&grouped).unwrap();
    assert_eq!(
        resolved["stream_groups"]["shared"]["streams"][0]["type"],
        "DeclarativeStream"
    );
    assert_eq!(
        resolved["stream_groups"]["shared"]["action"]["type"],
        "BlockSimultaneousSyncsAction"
    );
}
#[test]
fn inert_metadata_and_json_schema_local_refs_are_preserved() {
    let source = json!({
        "type":"DeclarativeSource",
        "description":"#/missing-is-descriptive",
        "metadata":{"note":"#/missing-is-descriptive"},
        "version":"#/literal-version",
        "schemas":{"item":{"type":"object","$defs":{"item_id":{"type":"integer"}},"properties":{"id":{"$ref":"#/$defs/item_id"}}}},
        "spec":{"type":"Spec","connection_specification":{"type":"object","$defs":{"name":{"type":"string"}},"properties":{"name":{"$ref":"#/$defs/name"}}},"advanced_auth":{"auth_flow_type":"oauth2.0","predicate_key":["credentials","auth_type"],"predicate_value":"OAuth","oauth_config_specification":{"complete_oauth_output_specification":{"refresh_token":{"type":"string"}}}}},
        "streams":[{"type":"DeclarativeStream","schema_loader":{"type":"InlineSchemaLoader","schema":"#/schemas/item"}}]
    });
    let resolved = resolve(&source).unwrap();
    assert_eq!(resolved["description"], source["description"]);
    assert_eq!(resolved["metadata"], source["metadata"]);
    assert_eq!(resolved["version"], source["version"]);
    assert_eq!(
        resolved["spec"]["connection_specification"],
        source["spec"]["connection_specification"]
    );
    assert_eq!(
        resolved["spec"]["advanced_auth"],
        source["spec"]["advanced_auth"]
    );
    audit(
        &source,
        "",
        &serde_json::Map::new(),
        &std::collections::BTreeSet::new(),
    )
    .expect("advanced auth is inert source-spec metadata");
    // The legacy `authSpecification` and a `changelog_url` (lever-hiring) are inert too, and an
    // unknown field of the spec is not.
    let mut with_legacy = source.clone();
    with_legacy["spec"]["authSpecification"] = json!({"auth_type":"oauth2.0"});
    with_legacy["spec"]["changelog_url"] = json!("https://docs.example.invalid/changelog");
    audit(
        &with_legacy,
        "",
        &serde_json::Map::new(),
        &std::collections::BTreeSet::new(),
    )
    .expect("legacy spec metadata is inert");
    with_legacy["spec"]["unknown_field"] = json!("x");
    assert!(
        audit(
            &with_legacy,
            "",
            &serde_json::Map::new(),
            &std::collections::BTreeSet::new(),
        )
        .is_err()
    );
    assert_eq!(
        resolved["streams"][0]["schema_loader"]["schema"],
        source["schemas"]["item"]
    );
    assert_eq!(
        resolved["streams"][0]["schema_loader"]["schema"]["properties"]["id"]["$ref"],
        "#/$defs/item_id"
    );
}

#[test]
fn stream_groups_reject_unknown_fields_during_offline_audit() {
    let source = json!({
        "type":"DeclarativeSource",
        "stream_groups": {
            "shared": {
                "streams": [],
                "action": {"type":"BlockSimultaneousSyncsAction"},
                "ignored_behavior": true
            }
        }
    });
    let error = audit(&source, "", &Map::new(), &BTreeSet::new()).unwrap_err();
    assert_eq!(error.code, "RNL-MANIFEST-COMPONENT-UNSUPPORTED");
    assert_eq!(error.path, "/stream_groups/0");
}

#[test]
fn request_map_scalars_are_not_interpreted_as_component_references() {
    let source = json!({
        "type":"DeclarativeSource",
        "definitions":{"literal":"expanded-only-for-components"},
        "streams":[{"type":"DeclarativeStream","name":"items","retriever":{
            "type":"SimpleRetriever",
            "requester":{"type":"HttpRequester","url":"https://example.invalid/","request_parameters":{"filter":"#/definitions/literal"}},
            "record_selector":{"type":"RecordSelector","extractor":{"type":"DpathExtractor","field_path":[]}}
        }}]
    });
    let resolved = resolve(&source).unwrap();
    assert_eq!(
        resolved["streams"][0]["retriever"]["requester"]["request_parameters"]["filter"],
        "#/definitions/literal"
    );
}

#[test]
fn a_large_manifest_whose_references_expand_past_the_old_budget_resolves_and_a_bomb_does_not() {
    let big: serde_json::Map<String, Value> = (0..10_000)
        .map(|i| (format!("k{i}"), json!(format!("value-{i}"))))
        .collect();
    let with_refs = |count: usize| {
        let mut source = json!({"type":"DeclarativeSource","definitions":{"big":big},"streams":[]});
        for i in 0..count {
            source[format!("copy{i}")] = json!({"$ref":"#/definitions/big"});
        }
        source
    };
    // Real catalog manifests of 600 KB expand to several times the old 200 000-node budget.
    assert!(resolve(&with_refs(20)).is_ok());
    assert_eq!(
        resolve(&with_refs(400)).unwrap_err().code,
        "RNL-MANIFEST-REFERENCE-INVALID",
        "a reference fan-out stays bounded"
    );
}

#[test]
fn parameters_may_carry_the_request_options_of_the_requester_below() {
    let source = json!({"type":"DeclarativeSource","streams":[{
        "type":"DeclarativeStream","name":"a",
        "$parameters":{"request_parameters":{"limit":"25","since":"{{ config['since'] }}"},
            "request_headers":{"X-Group":"a"}},
        "retriever":{"type":"SimpleRetriever","requester":{"type":"HttpRequester",
            "url_base":"https://example.invalid/","path":"x"}}},
        {"type":"DeclarativeStream","name":"b",
        "$parameters":{"request_parameters":{"limit":"25"}},
        "retriever":{"type":"SimpleRetriever","requester":{"type":"HttpRequester",
            "url_base":"https://example.invalid/","path":"y",
            "request_parameters":{"limit":"5"}}}}]});
    let resolved = resolve(&source).unwrap();
    let requester = |i: usize| resolved["streams"][i]["retriever"]["requester"].clone();
    assert_eq!(
        requester(0)["request_parameters"],
        json!({"limit":"25","since":"{{ config['since'] }}"})
    );
    assert_eq!(requester(0)["request_headers"], json!({"X-Group":"a"}));
    assert_eq!(
        requester(1)["request_parameters"],
        json!({"limit":"5"}),
        "the requester's own options win"
    );
    let refused = json!({"type":"DeclarativeSource","streams":[{"type":"DeclarativeStream",
        "name":"a","$parameters":{"request_parameters":{"limit":{"nested":1}}},
        "retriever":{"type":"SimpleRetriever","requester":{"type":"HttpRequester",
            "url_base":"https://example.invalid/","path":"x"}}}]});
    assert!(resolve(&refused).is_err());
    // A delegating stream takes its name from a bag as a plain stream does.
    let delegating = json!({"type":"DeclarativeSource","streams":[{
        "type":"StateDelegatingStream","$parameters":{"name":"events"},
        "api_retention_period":"P30D",
        "full_refresh_stream":{"type":"DeclarativeStream","retriever":{"type":"SimpleRetriever"}},
        "incremental_stream":{"type":"DeclarativeStream","retriever":{"type":"SimpleRetriever"}}}]});
    let resolved = resolve(&delegating).unwrap();
    assert_eq!(resolved["streams"][0]["name"], "events");
    assert_eq!(
        resolved["streams"][0]["full_refresh_stream"]["name"],
        "events"
    );
    let filtered = json!({"type":"DeclarativeSource","streams":[{"type":"DeclarativeStream",
        "name":"a","$parameters":{"record_filter":{"condition":"{{ record['object'] == 'x' }}"},
            "request_parameters":{"statistics":1,"with_stats":true}},
        "retriever":{"type":"SimpleRetriever",
            "record_selector":{"type":"RecordSelector","extractor":{"type":"DpathExtractor","field_path":[]}},
            "requester":{"type":"HttpRequester","url_base":"https://example.invalid/","path":"x"}}}]});
    let resolved = resolve(&filtered).unwrap();
    let selector = &resolved["streams"][0]["retriever"]["record_selector"];
    assert_eq!(selector["record_filter"]["type"], "RecordFilter");
    assert_eq!(
        selector["record_filter"]["condition"],
        "{{ record['object'] == 'x' }}"
    );
    assert_eq!(
        resolved["streams"][0]["retriever"]["requester"]["request_parameters"],
        json!({"statistics":1,"with_stats":true})
    );
}

#[test]
fn a_whole_parameter_reference_in_any_text_field_takes_the_bag_value() {
    let source = json!({"type":"DeclarativeSource","streams":[{"type":"DeclarativeStream","name":"a",
        "$parameters":{"records_field":"Accounts","cursor_filter":"modified_after","page":2},
        "retriever":{"type":"SimpleRetriever",
            "record_selector":{"type":"RecordSelector","extractor":{"type":"DpathExtractor",
                "field_path":["{{ parameters['records_field'] }}","{{ parameters.page }}","plain"]}},
            "requester":{"type":"HttpRequester","url_base":"https://example.invalid/","path":"x",
                "request_parameters":{"q":"{{ parameters.cursor_filter }}"}}},
        "incremental_sync":{"type":"DatetimeBasedCursor","cursor_field":"d","datetime_format":"%Y-%m-%d",
            "start_datetime":"2026-01-01",
            "start_time_option":{"type":"RequestOption","inject_into":"request_parameter",
                "field_name":"{{ parameters['cursor_filter'] }}"}}}]});
    let resolved = resolve(&source).unwrap();
    let stream = &resolved["streams"][0];
    assert_eq!(
        stream["retriever"]["record_selector"]["extractor"]["field_path"],
        json!(["Accounts", "2", "plain"])
    );
    assert_eq!(
        stream["incremental_sync"]["start_time_option"]["field_name"],
        "modified_after"
    );
    // A list in a JSON body stays a list.
    let body = json!({"type":"DeclarativeSource","streams":[{"type":"DeclarativeStream","name":"a",
        "$parameters":{"dimensions":["country","date"]},
        "retriever":{"type":"SimpleRetriever","requester":{"type":"HttpRequester",
            "url_base":"https://example.invalid/","path":"x","http_method":"POST",
            "request_body_json":{"dimensions":"{{ parameters['dimensions'] }}"}}}}]});
    assert_eq!(
        resolve(&body).unwrap()["streams"][0]["retriever"]["requester"]["request_body_json"]["dimensions"],
        json!(["country", "date"])
    );
    // Text around the reference keeps it: the reference is filled where it stands.
    let mut mixed = source.clone();
    mixed["streams"][0]["retriever"]["record_selector"]["extractor"]["field_path"] =
        json!(["x{{ parameters.records_field }}"]);
    assert_eq!(
        resolve(&mixed).unwrap()["streams"][0]["retriever"]["record_selector"]["extractor"]["field_path"],
        json!(["xAccounts"])
    );
}

#[test]
fn component_reference_failures_still_reject_before_effects() {
    let source =
        json!({"type":"DeclarativeSource","definitions":{"requester":"#/missing"},"streams":[]});
    assert_eq!(
        resolve(&source).unwrap_err().code,
        "RNL-MANIFEST-REFERENCE-INVALID"
    );
}

#[test]
fn safe_parameters_inherit_and_local_values_override_with_explicit_fields_first() {
    let source = json!({
        "type":"DeclarativeSource",
        "streams":[{
            "type":"DeclarativeStream", "name":"items",
            "$parameters":{"path":"from-parent","url_base":"https://example.invalid/"},
            "retriever":{"requester":{
                "$parameters":{"path":"from-child"}, "path":"explicit"
            },"record_selector":{"extractor":{"field_path":[]}}}
        }]
    });
    let resolved = resolve(&source).unwrap();
    let requester = &resolved["streams"][0]["retriever"]["requester"];
    assert_eq!(requester["type"], "HttpRequester");
    assert_eq!(requester["url_base"], "https://example.invalid/");
    assert_eq!(requester["path"], "explicit");
    assert!(requester.get("$parameters").is_none());
    assert_eq!(source["streams"][0]["$parameters"]["path"], "from-parent");
    let mut inherited_fallback = source.clone();
    inherited_fallback["streams"][0]["retriever"]["requester"]
        .as_object_mut()
        .unwrap()
        .remove("path");
    assert_eq!(
        resolve(&inherited_fallback).unwrap()["streams"][0]["retriever"]["requester"]["path"],
        "from-child"
    );
    inherited_fallback["streams"][0]["retriever"]["requester"]
        .as_object_mut()
        .unwrap()
        .remove("$parameters");
    assert_eq!(
        resolve(&inherited_fallback).unwrap()["streams"][0]["retriever"]["requester"]["path"],
        "from-parent"
    );
}

#[test]
fn every_supported_component_type_passes_the_field_audit() {
    // `Spec` is audited only at `/spec`; `JsonFileSchemaLoader` is hydrated
    // into an `InlineSchemaLoader` before the audit runs.
    let missing: Vec<&str> = crate::SUPPORTED_COMPONENTS
        .iter()
        .copied()
        .filter(|kind| !matches!(*kind, "Spec" | "JsonFileSchemaLoader"))
        .filter(|kind| {
            let mut component = json!({ "type": kind });
            if *kind == "WaitTimeFromResponse" {
                // This component delegates context auditing to the shared compiler,
                // which also checks its required expression.
                component["wait_time_in_seconds"] = json!("1");
            }
            audit(
                &component,
                "",
                &Map::new(),
                &std::collections::BTreeSet::new(),
            )
            .is_err()
        })
        .collect();
    assert!(
        missing.is_empty(),
        "audit rejects supported types: {missing:?}"
    );
}

#[test]
fn a_parameter_fills_any_field_a_component_beneath_declares_and_nothing_else() {
    let with = |bag: Value| {
        json!({"type":"DeclarativeSource","streams":[{"type":"DeclarativeStream","name":"items",
            "retriever":{"type":"SimpleRetriever","requester":{"type":"HttpRequester","url_base":"https://example.invalid/","path":"/items"},
            "record_selector":{"type":"RecordSelector","$parameters":bag,"extractor":{"type":"DpathExtractor","field_path":[]}}}}]})
    };
    // `name` is a real field of other components, but nothing under a record selector has
    // it: the CDK fills nothing, and neither does Runnel (intercom writes this).
    assert!(resolve(&with(json!({"name":"companies"}))).is_ok());
    // A key that names no field anywhere sets an attribute nothing reads, as in the CDK.
    assert!(resolve(&with(json!({"unused_name":"x"}))).is_ok());
    // A key a component beneath declares is filled there, as the CDK fills it.
    assert_eq!(
        resolve(&with(json!({"field_path":"x"}))).unwrap()["streams"][0]["retriever"]["record_selector"]
            ["extractor"]["field_path"],
        "x"
    );
    let beneath = json!({"type":"DeclarativeSource","streams":[{"type":"DeclarativeStream",
        "$parameters":{"cursor_field":"x"},
        "retriever":{"type":"SimpleRetriever","requester":{"type":"HttpRequester","url_base":"https://example.invalid/","path":"/items"},
        "record_selector":{"type":"RecordSelector","extractor":{"type":"DpathExtractor","field_path":[]}}},
        "incremental_sync":{"type":"DatetimeBasedCursor","datetime_format":"%Y-%m-%d","start_datetime":"2026-01-01"}}]});
    assert_eq!(
        resolve(&beneath).unwrap()["streams"][0]["incremental_sync"]["cursor_field"],
        "x",
        "a bag fills any field a component beneath declares"
    );
}

#[test]
fn a_parameter_list_of_plain_values_is_kept_for_membership_tests() {
    let stream = |value: Value| {
        json!({"type":"DeclarativeSource","streams":[{"type":"DeclarativeStream","name":"items",
            "$parameters":{"serviceNames": value},
            "retriever":{"type":"SimpleRetriever","requester":{"type":"HttpRequester","url_base":"https://example.invalid/","path":"/items"},
            "record_selector":{"type":"RecordSelector","extractor":{"type":"DpathExtractor","field_path":[]},
            "record_filter":{"type":"RecordFilter","condition":"{{ record.serviceName in parameters.serviceNames }}"}}}}]})
    };
    let ok = resolve(&stream(json!(["a", "b", 3])));
    assert!(ok.is_ok(), "{:?}", ok.err());
    // The filter and the stream that holds it may leave their types to the
    // defaults, and may sit in a parent stream of a partition router.
    let parent = json!({"type":"DeclarativeSource","streams":[{"type":"DeclarativeStream","name":"items",
        "$parameters":{"serviceNames":["a"]},
        "retriever":{"requester":{"url_base":"https://example.invalid/","path":"/items"},
        "partition_router":{"type":"SubstreamPartitionRouter","parent_stream_configs":[{"type":"ParentStreamConfig","parent_key":"id","partition_field":"p",
          "stream":{"name":"parents","retriever":{"requester":{"url_base":"https://example.invalid/","path":"/p"},
          "record_selector":{"extractor":{"field_path":[]},"record_filter":{"condition":"{{ record.serviceName in parameters.serviceNames }}"}}}}}]}}}]});
    let nested = resolve(&parent);
    assert!(nested.is_ok(), "{:?}", nested.err());
    // A list aimed at a scalar field is refused, not injected.
    let scalar = json!({"type":"DeclarativeSource","streams":[{"type":"DeclarativeStream","name":"items",
        "$parameters":{"path":["a"]},
        "retriever":{"requester":{"url_base":"https://example.invalid/"}}}]});
    assert_eq!(
        resolve(&scalar).unwrap_err().code,
        "RNL-MANIFEST-COMPONENT-UNSUPPORTED"
    );
    // `parameters.get('k', default)` reads the declared list too.
    let got = json!({"type":"DeclarativeSource","streams":[{"type":"DeclarativeStream","name":"items",
        "$parameters":{"ids":["a"]},
        "retriever":{"requester":{"url_base":"https://example.invalid/","path":"/items"},
        "record_selector":{"extractor":{"field_path":[]},"record_filter":{"condition":"{{ record.id in parameters.get('ids', []) }}"}}}}]});
    let resolved = resolve(&got).unwrap();
    assert_eq!(
        resolved["streams"][0]["retriever"]["record_selector"]["record_filter"]["$parameters"],
        json!({"ids":["a"]})
    );
    for rejected in [
        json!(["{{ config['x'] }}"]),
        json!([["a"]]),
        json!([{"a": 1}]),
        json!({"a": 1}),
    ] {
        assert_eq!(
            resolve(&stream(rejected.clone())).unwrap_err().code,
            "RNL-MANIFEST-COMPONENT-UNSUPPORTED",
            "{rejected}"
        );
    }
}

#[test]
fn a_parameter_names_a_record_key_and_fills_a_request_parameter() {
    let source = |key: Value| {
        json!({"type":"DeclarativeSource","streams":[{"type":"DeclarativeStream","name":"items",
            "$parameters":{"cursor_field": key},
            "retriever":{"requester":{"url_base":"https://example.invalid/","path":"/items",
              "request_parameters":{"orderBy":"{{ parameters.cursor_field }}","fixed":"x"}},
            "record_selector":{"extractor":{"field_path":[]},
              "record_filter":{"condition":"{{ record[parameters.cursor_field] >= config['start'] }}"}}}}]})
    };
    let resolved = resolve(&source(json!("updatedAt"))).unwrap();
    let retriever = &resolved["streams"][0]["retriever"];
    assert_eq!(
        retriever["requester"]["request_parameters"]["orderBy"],
        "updatedAt"
    );
    assert_eq!(
        retriever["record_selector"]["record_filter"]["condition"],
        "{{ record['updatedAt'] >= config['start'] }}"
    );
    // Only a plain name is substituted: nothing that would change the expression.
    for rejected in [json!("{{ x }}"), json!(["a"]), json!("")] {
        assert!(resolve(&source(rejected.clone())).is_err(), "{rejected}");
    }
    // A name that is not plain is never put inside the record expression;
    // the reference stays, and the filter grammar refuses it at compile time.
    let kept = resolve(&source(json!("a'] or record['b"))).unwrap();
    assert_eq!(
        kept["streams"][0]["retriever"]["record_selector"]["record_filter"]["condition"],
        "{{ record[parameters.cursor_field] >= config['start'] }}"
    );
}

#[test]
fn a_parameter_inside_a_larger_text_is_filled_where_it_stands() {
    let resolved = resolve(&json!({"type":"DeclarativeSource","streams":[{
        "type":"DeclarativeStream","name":"items",
        "$parameters":{"resource":"campaigns","version":2},
        "retriever":{"requester":{
            "url_base":"https://example.invalid/v{{ parameters['version'] }}/",
            "path":"/{{ parameters.resource }}/{{ config['account'] }}/items",
            "request_parameters":{"fields":"id,{{ parameters.resource }}_name"}},
          "record_selector":{"extractor":{"field_path":[]}}}}]}))
    .unwrap();
    let requester = &resolved["streams"][0]["retriever"]["requester"];
    assert_eq!(requester["url_base"], "https://example.invalid/v2/");
    // Other blocks (here a config read) stay templates.
    assert_eq!(
        requester["path"],
        "/campaigns/{{ config['account'] }}/items"
    );
    assert_eq!(
        requester["request_parameters"]["fields"],
        "id,campaigns_name"
    );
}

#[test]
fn oauth_messages_do_not_consume_or_substitute_inherited_parameters() {
    let source = json!({"type":"DeclarativeSource","streams":[{
        "type":"DeclarativeStream","name":"items",
        "$parameters":{"display_hint":"CANARY","resource":"items"},
        "retriever":{"requester":{
            "url_base":"https://example.invalid/",
            "request_parameters":{"resource":"{{ parameters.resource }}"},
            "authenticator":{"type":"OAuthAuthenticator","refresh_token_error_messages":{
                "invalid_grant":"{{ parameters.display_hint }}"
            }}
        },"record_selector":{"extractor":{"field_path":[]}}}
    }]});
    let resolved = resolve(&source).unwrap();
    let requester = &resolved["streams"][0]["retriever"]["requester"];
    assert_eq!(requester["request_parameters"]["resource"], "items");
    assert_eq!(
        requester["authenticator"]["refresh_token_error_messages"]["invalid_grant"],
        "{{ parameters.display_hint }}"
    );
}

#[test]
fn named_parameters_fill_request_values_as_the_cdk_prints_them() {
    let source = |parameters: Value, requester: Value, condition: &str| {
        let mut requester = requester.as_object().cloned().unwrap();
        requester.insert("url_base".into(), json!("https://example.invalid/"));
        requester.insert("path".into(), json!("/items"));
        json!({"type":"DeclarativeSource","streams":[{"type":"DeclarativeStream","name":"items",
            "$parameters": parameters,
            "retriever":{"requester":requester,
            "record_selector":{"extractor":{"field_path":[]},
              "record_filter":{"condition":condition}}}}]})
    };
    let resolved = resolve(&source(
        json!({"flag": true, "n": 3, "since": "2024-01-01T00:00:00Z", "cursor_field": "a", "cursor_field2": "b"}),
        json!({"request_parameters":{"f":"{{ parameters.flag }}","n":"{{ parameters['n'] }}","s":"{{ parameters[\"since\"] }}"},
               "request_headers":{"X-Since":"{{ parameters.since }}"}}),
        "{{ record[parameters.cursor_field2] == record[parameters['cursor_field']] }}",
    ))
    .unwrap();
    let retriever = &resolved["streams"][0]["retriever"];
    let requester = &retriever["requester"];
    assert_eq!(requester["request_parameters"]["f"], "True");
    assert_eq!(requester["request_parameters"]["n"], "3");
    assert_eq!(requester["request_parameters"]["s"], "2024-01-01T00:00:00Z");
    assert_eq!(
        requester["request_headers"]["X-Since"],
        "2024-01-01T00:00:00Z"
    );
    assert_eq!(
        retriever["record_selector"]["record_filter"]["condition"],
        "{{ record['b'] == record['a'] }}"
    );
    // Text that could read as a template, or a line break of any kind, is refused.
    for text in ["a }} b", "a {# b", "a\u{2028}b", "a\nb"] {
        assert!(
            resolve(&source(
                json!({"v": text}),
                json!({"request_parameters":{"q":"{{ parameters.v }}"}}),
                ""
            ))
            .is_err(),
            "{text:?}"
        );
    }
    // A list aimed at a scalar target (`path`) is refused.
    assert!(resolve(&source(json!({"path":["a"]}), json!({}), "")).is_err());
    // The nearest `$parameters` wins over an inherited one.
    let nearest = json!({"type":"DeclarativeSource","$parameters_unused":null,"streams":[{"type":"DeclarativeStream","name":"items",
        "$parameters":{"cursor_field":"outer"},
        "retriever":{"requester":{"url_base":"https://example.invalid/","path":"/items"},
        "record_selector":{"extractor":{"field_path":[]},
          "record_filter":{"$parameters":{"cursor_field":"inner"},"condition":"{{ record[parameters.cursor_field] }}"}}}}]});
    let mut nearest = nearest;
    nearest
        .as_object_mut()
        .unwrap()
        .remove("$parameters_unused");
    let resolved = resolve(&nearest);
    let resolved = resolved.unwrap();
    assert_eq!(
        resolved["streams"][0]["retriever"]["record_selector"]["record_filter"]["condition"],
        "{{ record['inner'] }}"
    );
}

#[test]
fn parameters_reject_unknown_or_executable_values() {
    for value in [
        json!({"path":"{{ dangerous() }}"}),
        json!({"type":"NoAuth"}),
    ] {
        let source = json!({"type":"DeclarativeSource","streams":[{"type":"DeclarativeStream","name":"items","$parameters":value,"retriever":{"requester":{"url_base":"https://example.invalid/"}}}]});
        assert_eq!(
            resolve(&source).unwrap_err().code,
            "RNL-MANIFEST-COMPONENT-UNSUPPORTED"
        );
    }
    // A Custom component in a bag is not refused here: it lands in the stream, and the
    // partition leaves that stream out (or the audit refuses the manifest when none is left).
    let custom = json!({"type":"DeclarativeSource","streams":[{"type":"DeclarativeStream","name":"items","$parameters":{"path":{"type":"CustomRequester"}},"retriever":{"requester":{"url_base":"https://example.invalid/"}}}]});
    assert_eq!(
        resolve(&custom).unwrap()["streams"][0]["retriever"]["requester"]["path"]["type"],
        "CustomRequester"
    );
    let root_bag = json!({"type":"DeclarativeSource","$parameters":{"path":"items"},"streams":[]});
    assert_eq!(
        resolve(&root_bag).unwrap_err().code,
        "RNL-MANIFEST-COMPONENT-UNSUPPORTED"
    );
}

#[test]
fn cursor_pagination_keeps_referenced_parameters_and_audits_page_expressions() {
    let source = |cursor_value: &str| {
        json!({
            "type":"DeclarativeSource",
            "streams":[{"type":"DeclarativeStream","name":"items","$parameters":{"next_field":"next"},"retriever":{
                "type":"SimpleRetriever",
                "requester":{"type":"HttpRequester","url_base":"https://example.invalid/"},
                "paginator":{"type":"DefaultPaginator",
                    "pagination_strategy":{"type":"CursorPagination","cursor_value":cursor_value,"stop_condition":"{{ last_page_size == 0 }}"},
                    "page_token_option":{"type":"RequestPath"}},
                "record_selector":{"type":"RecordSelector","extractor":{"type":"DpathExtractor","field_path":[]}}
            }}]
        })
    };
    let resolved = resolve(&source(
        "{{ response[parameters.next_field] if false else response.get(parameters['next_field']) }}",
    ));
    // A key read from the parameters is a template the engine reads.
    assert!(resolved.is_ok());
    let resolved = resolve(&source(
        "{{ response.next if parameters.next_field else none }}",
    ))
    .unwrap();
    let strategy = &resolved["streams"][0]["retriever"]["paginator"]["pagination_strategy"];
    assert_eq!(strategy["$parameters"], json!({"next_field":"next"}));
    let secrets = BTreeSet::new();
    assert!(audit(&resolved, "", &Map::new(), &secrets).is_ok());
    for unsupported in ["{{ response.next(1) }}", "{{ config['missing'] }}"] {
        let mut source = source("{{ response.next }}");
        source["streams"][0]["$parameters"] = json!({});
        source["streams"][0]["retriever"]["paginator"]["pagination_strategy"]["cursor_value"] =
            unsupported.into();
        let resolved = resolve(&source).unwrap();
        assert!(
            audit(&resolved, "", &Map::new(), &secrets).is_err(),
            "expected unsupported expression to fail audit: {unsupported}"
        );
    }
}

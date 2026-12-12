use super::*;
use serde_json::json;

fn schema() -> SchemaIndex {
    SchemaIndex::pinned()
}

fn count(manifest: Value) -> ManifestCounts {
    count_manifest(&manifest, &schema(), Limits::default()).unwrap()
}

fn map(pairs: &[(&str, u64)]) -> BTreeMap<String, u64> {
    pairs.iter().map(|(k, v)| ((*k).to_owned(), *v)).collect()
}

fn stream(name: &str, retriever: Value) -> Value {
    json!({"type": "DeclarativeStream", "name": name, "retriever": retriever})
}

#[test]
fn schema_index_matches_the_runtime_component_vocabulary() {
    let index = schema();
    assert_eq!(index.definitions().len(), 140);
    assert_eq!(
        index.definitions().len(),
        runnel_core::pinned_schema_definition_count()
    );
    assert!(index.definitions().contains("SyncTokenCursor"));
    assert!(index.definitions().contains("WaitTimeFromResponse"));
    assert_eq!(
        index.component_types(),
        runnel_core::schema_component_types()
    );
    assert_eq!(
        index.definition_for_type("ApiKey"),
        Some("SessionTokenRequestApiKeyAuthenticator")
    );
    assert_eq!(
        index.type_for_definition("SessionTokenRequestBearerAuthenticator"),
        Some("Bearer")
    );
    assert_eq!(
        index.default_type("DeclarativeSource", "dynamic_streams"),
        Some("DynamicDeclarativeStream")
    );
    assert_eq!(
        index.default_type("RecordSelector", "record_filter"),
        Some("RecordFilter")
    );
    // Map-valued fields and custom components never get an inferred type.
    assert_eq!(
        index.default_type("HttpRequester", "request_parameters"),
        None
    );
    assert_eq!(
        index.default_type("RecordSelector", "schema_normalization"),
        None
    );
}

#[test]
fn cdk_default_types_match_the_runtime_table() {
    for (parent, field, kind) in CDK_DEFAULT_TYPES {
        assert_eq!(
            runnel_core::default_component_type(parent, field),
            Some(*kind),
            "{parent}.{field}"
        );
    }
    // The runtime defines no pair the table lacks: probe every
    // (component, property) pair of the pinned schema plus the root.
    let pinned = runnel_core::pinned_schema();
    let index = schema();
    let mut parents = vec![("DeclarativeSource".to_owned(), &pinned)];
    for (name, definition) in pinned["definitions"].as_object().unwrap() {
        let kind = index.type_for_definition(name).unwrap_or(name).to_owned();
        parents.push((kind, definition));
    }
    for (parent, definition) in parents {
        for field in definition["properties"]
            .as_object()
            .into_iter()
            .flatten()
            .map(|p| p.0)
        {
            if let Some(kind) = runnel_core::default_component_type(&parent, field) {
                assert!(
                    CDK_DEFAULT_TYPES.contains(&(parent.as_str(), field.as_str(), kind)),
                    "runtime default {parent}.{field} -> {kind} missing from CDK_DEFAULT_TYPES"
                );
            }
        }
    }
}

#[test]
fn long_reference_chains_are_bounded() {
    let chain = |length: usize| {
        let mut definitions = serde_json::Map::new();
        definitions.insert("r0".into(), json!({"type": "NoAuth"}));
        for hop in 1..length {
            definitions.insert(
                format!("r{hop}"),
                json!(format!("#/definitions/r{}", hop - 1)),
            );
        }
        json!({
            "definitions": definitions,
            "streams": [format!("#/definitions/r{}", length - 1)]
        })
    };
    // Within bounds the chain resolves.
    assert_eq!(count(chain(50)).components, map(&[("NoAuth", 1)]));
    // Past the depth limit it is skipped with the depth warning.
    let deep = count(chain(400));
    assert!(deep.components.is_empty());
    assert_eq!(deep.warnings, map(&[(WARN_DEPTH, 1)]));
    // Hops consume the node budget.
    let tight = Limits {
        max_nodes: 20,
        max_depth: 200,
    };
    assert_eq!(
        count_manifest(&chain(50), &schema(), tight),
        Err(CountError::ExpansionBudget)
    );
}

#[test]
fn untyped_locations_cover_every_untyped_definition_and_match_the_schema() {
    let pinned = runnel_core::pinned_schema();
    let index = schema();
    let typed: BTreeSet<String> = index
        .definitions()
        .iter()
        .filter(|name| index.type_for_definition(name).is_some())
        .cloned()
        .collect();
    let untyped: BTreeSet<&str> = index
        .definitions()
        .iter()
        .filter(|name| !typed.contains(*name))
        .map(String::as_str)
        .collect();
    let covered: BTreeSet<&str> = UNTYPED_LOCATIONS.iter().map(|l| l.definition).collect();
    assert_eq!(covered, untyped);
    for location in UNTYPED_LOCATIONS {
        let parent_schema = if location.parent == "DeclarativeSource" {
            &pinned
        } else {
            let name = index
                .definition_for_type(location.parent)
                .unwrap_or(location.parent);
            &pinned["definitions"][name]
        };
        let property = &parent_schema["properties"][location.field];
        assert!(
            property
                .to_string()
                .contains(&format!("\"#/definitions/{}\"", location.definition)),
            "{location:?} no longer references its definition"
        );
    }
}

#[test]
fn nested_typed_components_count_presence_and_occurrences() {
    let requester = json!({
        "type": "HttpRequester",
        "url_base": "https://example.invalid",
        "authenticator": {"type": "BearerAuthenticator", "api_token": "x"}
    });
    let retriever = |paginator: Value| {
        json!({
            "type": "SimpleRetriever",
            "requester": requester,
            "record_selector": {
                "type": "RecordSelector",
                "extractor": {"type": "DpathExtractor", "field_path": []}
            },
            "paginator": paginator
        })
    };
    let counts = count(json!({
        "type": "DeclarativeSource",
        "version": "6.0.0",
        "check": {"type": "CheckStream", "stream_names": ["a"]},
        "streams": [
            stream("a", retriever(json!({"type": "NoPagination"}))),
            stream("b", retriever(json!({
                "type": "DefaultPaginator",
                "pagination_strategy": {"type": "CursorPagination", "cursor_value": "x"}
            })))
        ]
    }));
    assert_eq!(
        counts.components,
        map(&[
            ("BearerAuthenticator", 2),
            ("CheckStream", 1),
            ("CursorPagination", 1),
            ("DeclarativeStream", 2),
            ("DefaultPaginator", 1),
            ("DpathExtractor", 2),
            ("HttpRequester", 2),
            ("NoPagination", 1),
            ("RecordSelector", 2),
            ("SimpleRetriever", 2),
        ])
    );
    assert!(counts.unknown_types.is_empty());
    assert!(counts.warnings.is_empty());
}

#[test]
fn references_count_where_they_resolve_and_the_definitions_block_is_not_walked() {
    let counts = count(json!({
        "definitions": {
            "base_requester": {"type": "HttpRequester", "url_base": "https://example.invalid"},
            "unused": {"type": "XmlDecoder"},
            "streams": {
                "a": {
                    "type": "DeclarativeStream",
                    "retriever": {
                        "type": "SimpleRetriever",
                        "requester": {"$ref": "#/definitions/base_requester", "path": "/a"}
                    }
                }
            }
        },
        "streams": [
            "#/definitions/streams/a",
            {"$ref": "#/definitions/streams/a", "name": "copy"}
        ]
    }));
    assert_eq!(counts.components["DeclarativeStream"], 2);
    assert_eq!(counts.components["SimpleRetriever"], 2);
    assert_eq!(counts.components["HttpRequester"], 2);
    assert!(!counts.components.contains_key("XmlDecoder"));
    assert_eq!(
        counts.unreferenced_only,
        BTreeSet::from(["XmlDecoder".to_owned()])
    );
    assert!(counts.warnings.is_empty());
}

#[test]
fn cyclic_and_missing_references_are_skipped_with_warnings() {
    let counts = count(json!({
        "definitions": {
            "loop": {
                "type": "DeclarativeStream",
                "retriever": {"$ref": "#/definitions/loop"}
            }
        },
        "streams": [
            "#/definitions/loop",
            "#/definitions/missing",
            {"$ref": "https://remote.invalid/schema.json"}
        ]
    }));
    assert_eq!(counts.components, map(&[("DeclarativeStream", 1)]));
    assert_eq!(
        counts.warnings,
        map(&[(WARN_CYCLE, 1), (WARN_MISSING, 1), (WARN_UNSUPPORTED, 1)])
    );
}

#[test]
fn reusing_a_reference_in_override_keys_is_not_a_cycle() {
    let counts = count(json!({
        "definitions": {
            "base": {"type": "DeclarativeStream", "retriever": {"type": "SimpleRetriever"}},
            "chained": {"$ref": "#/definitions/base", "name": "chained"}
        },
        "streams": [{
            "$ref": "#/definitions/chained",
            "retriever": {
                "type": "SimpleRetriever",
                "partition_router": {
                    "type": "SubstreamPartitionRouter",
                    "parent_stream_configs": [{
                        "type": "ParentStreamConfig",
                        "stream": {"$ref": "#/definitions/chained"}
                    }]
                }
            }
        }]
    }));
    assert!(counts.warnings.is_empty(), "{:?}", counts.warnings);
    assert_eq!(counts.components["DeclarativeStream"], 2);
    assert_eq!(counts.components["SimpleRetriever"], 2);
    assert_eq!(counts.components["ParentStreamConfig"], 1);
}

#[test]
fn explicit_labels_on_untyped_definitions_and_parameter_maps_are_handled() {
    let counts = count(json!({
        "streams": [{
            "type": "DeclarativeStream",
            "schema_loader": {
                "type": "DynamicSchemaLoader",
                "schema_type_identifier": {
                    "type": "SchemaTypeIdentifier",
                    "types_mapping": [
                        {"type": "TypesMap", "target_type": {"field_type": "array"}},
                        {"target_type": "string"}
                    ]
                }
            },
            "retriever": {
                "type": "SimpleRetriever",
                "requester": {
                    "type": "HttpRequester",
                    "request_parameters": {
                        "type": "Invoice",
                        "fields": {"type": "QueryProperties", "property_list": ["a"]}
                    },
                    "request_headers": {"type": "Header"}
                }
            }
        }]
    }));
    assert_eq!(counts.components["TypesMap"], 2);
    assert_eq!(counts.components["ComplexFieldType"], 1);
    assert_eq!(counts.components["QueryProperties"], 1);
    assert!(
        counts.unknown_types.is_empty(),
        "{:?}",
        counts.unknown_types
    );
}

#[test]
fn unknown_types_are_named_and_json_schema_types_are_ignored() {
    let counts = count(json!({
        "streams": [{
            "type": "DeclarativeStream",
            "schema_loader": {
                "type": "InlineSchemaLoader",
                "schema": {"type": "object", "properties": {"x": {"type": "SchemaWord"}}}
            },
            "retriever": {
                "type": "SimpleRetriever",
                "record_selector": {
                    "type": "RecordSelector",
                    "extractor": {"type": "FutureCdkExtractor"}
                },
                "requester": {
                    "type": "HttpRequester",
                    "request_body_json": {"type": "BodyWord"},
                    "request_body": {"type": "OtherBodyWord"}
                }
            },
            "transformations": [{"type": "lowercase_value"}]
        }]
    }));
    assert_eq!(
        counts.unknown_types,
        map(&[("FutureCdkExtractor", 1), ("OtherBodyWord", 1)])
    );
    assert_eq!(counts.components["InlineSchemaLoader"], 1);
}

#[test]
fn root_behaviors_are_recorded_by_presence() {
    let counts = count(json!({
        "streams": [],
        "dynamic_streams": [{
            "type": "DynamicDeclarativeStream",
            "components_resolver": {"type": "ConfigComponentsResolver"}
        }],
        "concurrency_level": {"type": "ConcurrencyLevel", "default_concurrency": 2},
        "api_budget": {
            "type": "HTTPAPIBudget",
            "policies": [{
                "type": "MovingWindowCallRatePolicy",
                "rates": [{"limit": 1, "interval": "PT1S"}],
                "matchers": [{"url_path_pattern": "x"}, {"method": "GET"}]
            }]
        },
        "stream_groups": {
            "g": {
                "streams": ["#/definitions/nowhere"],
                "action": {"type": "BlockSimultaneousSyncsAction"}
            }
        },
        "max_concurrent_async_job_count": null
    }));
    assert_eq!(
        counts.root_behaviors,
        [
            "api_budget",
            "concurrency_level",
            "dynamic_streams",
            "stream_groups"
        ]
        .into_iter()
        .map(str::to_owned)
        .collect()
    );
    assert_eq!(
        counts.components,
        map(&[
            ("BlockSimultaneousSyncsAction", 1),
            ("ConcurrencyLevel", 1),
            ("ConfigComponentsResolver", 1),
            ("DynamicDeclarativeStream", 1),
            ("HTTPAPIBudget", 1),
            ("HttpRequestRegexMatcher", 2),
            ("MovingWindowCallRatePolicy", 1),
            ("Rate", 1),
            ("StreamGroup", 1),
        ])
    );
    assert!(
        counts.warnings.is_empty(),
        "group stream lists are not walked"
    );
}

#[test]
fn oauth_is_counted_by_grant_type_and_refresh_token_updater() {
    let auth = |extra: Value| {
        let mut base = json!({"type": "OAuthAuthenticator", "client_id": "x"});
        base.as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        json!({"type": "HttpRequester", "authenticator": base})
    };
    let counts = count(json!({
        "streams": [
            {"type": "DeclarativeStream", "retriever": {"type": "SimpleRetriever", "requester": auth(json!({}))}},
            {"type": "DeclarativeStream", "retriever": {"type": "SimpleRetriever", "requester": auth(json!({"grant_type": "client_credentials"}))}},
            {"type": "DeclarativeStream", "retriever": {"type": "SimpleRetriever", "requester": auth(json!({
                "grant_type": "{{ config['grant'] }}",
                "refresh_token_updater": {"refresh_token_name": "x"}
            }))}},
            {"type": "DeclarativeStream", "retriever": {"type": "SimpleRetriever", "requester": auth(json!({"grant_type": "secret-canary-grant"}))}}
        ]
    }));
    assert_eq!(counts.components["OAuthAuthenticator"], 4);
    assert_eq!(
        counts.oauth_grant_types,
        map(&[
            (GRANT_DEFAULT, 1),
            ("client_credentials", 1),
            (GRANT_INTERPOLATED, 1),
            (GRANT_OTHER, 1),
        ])
    );
    assert_eq!(counts.oauth_refresh_token_updater, 1);
}

#[test]
fn untyped_definitions_and_cdk_default_types_are_counted_at_their_fields() {
    let counts = count(json!({
        "spec": {
            "connection_specification": {"type": "object"},
            "advanced_auth": {
                "auth_flow_type": "oauth2.0",
                "oauth_config_specification": {"complete_oauth_output_specification": {"type": "object"}}
            }
        },
        "schemas": {"a": {"type": "object"}},
        "streams": [{
            "primary_key": ["id"],
            "retriever": {
                "requester": {
                    "request_body": {"type": "RequestBodyGraphQL", "value": {"query": "{ x }"}}
                },
                "record_selector": {
                    "schema_normalization": "Default",
                    "record_filter": {"condition": "{{ true }}"}
                }
            },
            "transformations": [{
                "type": "AddFields",
                "fields": [{"path": ["a"], "value": "b", "value_type": "string"}]
            }]
        }, {
            "type": "DeclarativeStream",
            "primary_key": ""
        }]
    }));
    assert_eq!(
        counts.components,
        map(&[
            ("AddFields", 1),
            ("AddedFieldDefinition", 1),
            ("AuthFlow", 1),
            ("DeclarativeStream", 2),
            ("HttpRequester", 1),
            ("OAuthConfigSpecification", 1),
            ("PrimaryKey", 1),
            ("RecordFilter", 1),
            ("RecordSelector", 1),
            ("RequestBodyGraphQL", 1),
            ("RequestBodyGraphQlQuery", 1),
            ("SchemaNormalization", 1),
            ("Schemas", 1),
            ("SimpleRetriever", 1),
            ("Spec", 1),
            ("ValueType", 1),
        ])
    );
}

#[test]
fn expansion_is_bounded() {
    let mut definitions = serde_json::Map::new();
    definitions.insert("d0".into(), json!({"type": "NoAuth"}));
    for level in 1..24 {
        let previous = format!("#/definitions/d{}", level - 1);
        definitions.insert(format!("d{level}"), json!([previous, previous]));
    }
    let manifest = json!({"definitions": definitions, "streams": ["#/definitions/d23"]});
    assert_eq!(
        count_manifest(&manifest, &schema(), Limits::default()),
        Err(CountError::ExpansionBudget)
    );
    assert_eq!(
        count_manifest(
            &json!(["not", "a", "mapping"]),
            &schema(),
            Limits::default()
        ),
        Err(CountError::NotAMapping)
    );
}

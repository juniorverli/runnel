use super::*;
use serde_json::json;

#[cfg(feature = "airbyte-import")]
#[test]
fn pinned_schema_compiles_as_offline_validator() {
    let (_, validator) =
        schema_validator().expect("schema compiles without remote resolver features");
    let manifest: Value = serde_json::from_str(r#"{"type":"DeclarativeSource","check":{"type":"CheckStream","stream_names":["items"]},"streams":[],"version":"0.1.0"}"#).unwrap();
    assert!(validate_source_schema(&manifest, validator).is_empty());
}

/// A `ProtobufDecoder` is Runnel's own and the pinned schema does not list it: the schema check
/// reads a stand-in for it, at the stream's decoder and inside a `gzip` decoder, and leaves the
/// decoder it was given untouched.
#[cfg(feature = "airbyte-import")]
#[test]
fn a_protobuf_decoder_passes_the_pinned_schema_check_through_a_stand_in() {
    let protobuf = json!({"type":"ProtobufDecoder","descriptor":"AAAA","message":"feed.v1.Feed"});
    for decoder in [
        protobuf.clone(),
        json!({"type":"GzipDecoder","decoder":protobuf}),
    ] {
        let source = json!({
            "type":"DeclarativeSource",
            "version":"7.32.0",
            "check":{"type":"CheckStream","stream_names":["items"]},
            "streams":[{"type":"DeclarativeStream","name":"items","retriever":{
                "type":"SimpleRetriever",
                "requester":{"type":"HttpRequester","url":"https://example.invalid"},
                "decoder":decoder,
                "record_selector":{"type":"RecordSelector","extractor":{"type":"DpathExtractor","field_path":["entity"]}}
            }}]
        });
        let before = source.clone();
        assert!(validate_source_schema(&source, schema_validator().unwrap().1).is_empty());
        assert_eq!(source, before);
    }
}

#[test]
fn dpath_config_validation_checks_json_schema_and_skips_missing_paths() {
    let mut source = json!({
        "type":"DeclarativeSource",
        "spec":{
            "type":"Spec",
            "connection_specification":{"type":"object"},
            "config_normalization_rules":{
                "type":"ConfigNormalizationRules",
                "validations":[{
                    "type":"DpathValidator",
                    "field_path":["options","schema"],
                    "validation_strategy":{
                        "type":"ValidateAdheresToSchema",
                        "base_schema":{
                            "type":"object",
                            "required":["id"],
                            "properties":{"id":{"type":"integer"}}
                        }
                    }
                }]
            }
        }
    });
    let config = json!({"options":{"schema":{"id":7}}});
    let config = config.as_object().unwrap();
    let mut errors = Vec::new();
    inspect_components(&source, "", &mut errors);
    validate_component_semantics(&source, "", &BTreeSet::new(), config, &mut errors);
    crate::manifest::audit(&source, "", config, &BTreeSet::new()).unwrap();
    assert!(errors.is_empty(), "{errors:?}");

    let invalid = json!({"options":{"schema":{"name":"missing-id"}}});
    let mut errors = Vec::new();
    validate_component_semantics(
        &source,
        "",
        &BTreeSet::new(),
        invalid.as_object().unwrap(),
        &mut errors,
    );
    assert_eq!(errors.len(), 1);
    assert_eq!(errors[0].code, "RNL-SOURCE-CONFIG-INVALID");

    source["spec"]["config_normalization_rules"]["validations"][0]["validation_strategy"]["base_schema"] =
        json!(r#"{"type":"object","required":["id"],"properties":{"id":{"type":"integer"}}}"#);
    let schema_text = source["spec"]["config_normalization_rules"]["validations"][0]["validation_strategy"]["base_schema"]
        .as_str()
        .unwrap();
    let parsed_schema: Value = serde_json::from_str(schema_text).unwrap();
    assert!(jsonschema::validator_for(&parsed_schema).is_ok());
    let encoded = json!({"options":{"schema":"{\"id\":7}"}});
    let mut errors = Vec::new();
    validate_component_semantics(
        &source,
        "",
        &BTreeSet::new(),
        encoded.as_object().unwrap(),
        &mut errors,
    );
    assert!(
        errors.is_empty(),
        "JSON-encoded schemas and config values are supported: {errors:?}"
    );

    let missing = json!({"options":{}});
    let mut errors = Vec::new();
    validate_component_semantics(
        &source,
        "",
        &BTreeSet::new(),
        missing.as_object().unwrap(),
        &mut errors,
    );
    assert!(errors.is_empty(), "missing paths are skipped like the CDK");
}

#[test]
fn a_response_filter_message_and_failure_type_are_bounded_when_validated() {
    let check = |filter: Value| {
        let source = json!({"type":"DeclarativeSource","streams":[{
            "type":"DeclarativeStream","retriever":{"type":"SimpleRetriever",
                "requester":{"type":"HttpRequester","error_handler":{
                    "type":"DefaultErrorHandler","response_filters":[filter]}}}}]});
        let mut errors = Vec::new();
        validate_component_semantics(&source, "", &BTreeSet::new(), &Map::new(), &mut errors);
        errors
            .iter()
            .all(|e| !e.path.ends_with("/response_filters/0"))
    };
    let filter = |extra: Value| {
        let mut filter = json!({"type":"HttpResponseFilter","http_codes":[429],"action":"FAIL"});
        filter
            .as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        filter
    };
    assert!(check(filter(
        json!({"error_message":"{{ response.get('e') }}\nok","failure_type":"config_error"})
    )));
    assert!(!check(filter(json!({"error_message":"x".repeat(4097)}))));
    assert!(!check(filter(json!({"error_message":"bell\u{7}"}))));
    assert!(!check(filter(json!({"error_message":1}))));
    assert!(!check(filter(json!({"failure_type":"other_error"}))));
}

#[test]
fn dpath_config_validation_supports_wildcard_values_and_rejects_templates() {
    let mut source = json!({
        "type":"DeclarativeSource",
        "spec":{
            "type":"Spec",
            "connection_specification":{"type":"object"},
            "config_normalization_rules":{
                "type":"ConfigNormalizationRules",
                "validations":[{
                    "type":"DpathValidator",
                    "field_path":["schemas","*"],
                    "validation_strategy":{
                        "type":"ValidateAdheresToSchema",
                        "base_schema":{"type":"object","required":["id"]}
                    }
                }]
            }
        }
    });
    let invalid = json!({"schemas":[{"id":1},{}]});
    let mut errors = Vec::new();
    validate_component_semantics(
        &source,
        "",
        &BTreeSet::new(),
        invalid.as_object().unwrap(),
        &mut errors,
    );
    assert_eq!(errors[0].code, "RNL-SOURCE-CONFIG-INVALID");

    source["spec"]["config_normalization_rules"]["validations"][0]["field_path"] =
        json!(["{{ config['path'] }}"]);
    let mut errors = Vec::new();
    validate_component_semantics(
        &source,
        "",
        &BTreeSet::new(),
        invalid.as_object().unwrap(),
        &mut errors,
    );
    assert_eq!(errors[0].code, "RNL-MANIFEST-COMPONENT-UNSUPPORTED");

    source["spec"]["config_normalization_rules"]["validations"][0]["field_path"] =
        json!(["schemas", "*"]);
    source["spec"]["config_normalization_rules"]["validations"][0]["validation_strategy"]["base_schema"] =
        json!({"$ref":"https://example.invalid/schema.json"});
    let mut errors = Vec::new();
    validate_component_semantics(
        &source,
        "",
        &BTreeSet::new(),
        invalid.as_object().unwrap(),
        &mut errors,
    );
    assert_eq!(errors[0].code, "RNL-MANIFEST-COMPONENT-UNSUPPORTED");
}

#[cfg(feature = "airbyte-import")]
#[test]
fn source_manifest_schema_checksum_matches_pinned_artifact() {
    assert_eq!(
        sha256(SCHEMA_YAML.as_bytes()),
        "6c226d63180131ec7b543fa038a85e07a68b79aeeb64b39e50b652bfcedace35"
    );
}

#[cfg(feature = "airbyte-import")]
#[test]
fn public_schema_helpers_expose_the_pinned_typed_component_set() {
    let schema: Value = serde_saphyr::from_str(SCHEMA_YAML).unwrap();
    assert_eq!(pinned_schema(), schema);
    assert_eq!(PINNED_AIRBYTE_CDK_VERSION, "7.45.0");
    assert_eq!(schema["definitions"].as_object().unwrap().len(), 140);
    assert_eq!(pinned_schema_sha256(), sha256(SCHEMA_YAML.as_bytes()));
    assert_eq!(
        pinned_schema_sha256(),
        "6c226d63180131ec7b543fa038a85e07a68b79aeeb64b39e50b652bfcedace35"
    );
    assert_eq!(
        default_component_type("RecordSelector", "record_filter"),
        Some("RecordFilter")
    );
    assert_eq!(default_component_type("RecordSelector", "unknown"), None);
    let types = schema_component_types();
    assert_eq!(types, component_types(&schema));
    assert!(types.contains("CursorPagination") && types.contains("OAuthAuthenticator"));
    assert!(
        !types.contains("PrimaryKey"),
        "value definitions have no type"
    );
}

#[cfg(feature = "airbyte-import")]
#[test]
fn pinned_schema_inventory_and_runtime_allowlist_match_the_compatibility_matrix() {
    let schema: Value = serde_saphyr::from_str(SCHEMA_YAML).unwrap();
    let definitions = component_types(&schema);
    let all_definitions: BTreeSet<String> = schema["definitions"]
        .as_object()
        .unwrap()
        .keys()
        .cloned()
        .collect();
    assert_eq!(
        all_definitions.len(),
        140,
        "schema definition inventory changed"
    );
    let mut matrix_definitions = BTreeSet::new();
    let mut definition_ids = BTreeSet::new();
    for line in COMPATIBILITY_MATRIX
        .lines()
        .filter(|line| line.starts_with("| ABM-DEF-"))
    {
        let cells: Vec<_> = line.split('|').map(str::trim).collect();
        assert!(cells.len() >= 6, "malformed matrix row: {line}");
        assert!(
            definition_ids.insert(cells[1].to_owned()),
            "duplicate ID: {line}"
        );
        let name = cells[2].trim_matches('`').to_owned();
        assert!(
            matrix_definitions.insert(name),
            "duplicate component: {line}"
        );
        assert!(
            cells[3].contains("Approved") || cells[3].contains("Rejected"),
            "component has no explicit disposition: {line}"
        );
        assert!(
            cells[5].contains("ABM-DEF-")
                || cells[5].contains("pinned_airbyte_")
                || cells[5].contains('`'),
            "component has no conformance reference: {line}"
        );
    }
    assert_eq!(matrix_definitions, all_definitions);
    assert_eq!(definition_ids.len(), all_definitions.len());
    let approved: BTreeSet<String> = COMPATIBILITY_MATRIX
        .lines()
        .filter(|line| line.starts_with("| ABM-DEF-"))
        .filter_map(|line| {
            let cells: Vec<_> = line.split('|').map(str::trim).collect();
            (cells.len() > 3 && cells[2].contains('`') && cells[3].contains("Approved"))
                .then(|| cells[2].trim_matches('`').to_owned())
        })
        .collect();
    // Value definitions have no `type`, so the component allowlist never
    // gates them; their rows must cite conformance tests rather than a
    // planned component ID.
    let approved_values: BTreeSet<_> = approved
        .iter()
        .filter(|name| {
            schema["definitions"][name.as_str()]
                .pointer("/properties/type/enum")
                .is_none()
        })
        .cloned()
        .collect();
    assert_eq!(
        approved_values,
        BTreeSet::from(
            [
                "HttpRequestRegexMatcher",
                "PrimaryKey",
                "Rate",
                "RequestBodyGraphQlQuery",
                "SchemaNormalization",
                "Schemas",
                "AuthFlow",
                "OAuthConfigSpecification",
                "ComplexFieldType",
                "TypesMap",
                "ValueType",
                "StreamGroup",
                "CombineMode",
            ]
            .map(str::to_owned)
        )
    );
    let crate_root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
    let rust_sources = {
        fn visit(directory: &std::path::Path, sources: &mut String) {
            for entry in std::fs::read_dir(directory).unwrap() {
                let path = entry.unwrap().path();
                if path.is_dir() {
                    visit(&path, sources);
                } else if path.extension().is_some_and(|extension| extension == "rs") {
                    sources.push_str(&std::fs::read_to_string(path).unwrap());
                    sources.push('\n');
                }
            }
        }
        let mut sources = String::new();
        visit(&crate_root.join("src"), &mut sources);
        visit(&crate_root.join("tests"), &mut sources);
        // The compatibility contract also cites executable CLI/HTTPS tests.
        visit(&crate_root.join("../cli/tests"), &mut sources);
        sources
    };
    for line in COMPATIBILITY_MATRIX
        .lines()
        .filter(|line| line.starts_with("| ABM-DEF-"))
    {
        let cells: Vec<_> = line.split('|').map(str::trim).collect();
        if cells.len() <= 5 || !cells[3].contains("Approved") {
            continue;
        }
        let references = cells[5];
        assert!(
            !references.contains("Planned:"),
            "approved component cites a planned test: {line}"
        );
        let mut rest = references;
        while let Some(start) = rest.find('`') {
            rest = &rest[start + 1..];
            let Some(end) = rest.find('`') else {
                panic!("unclosed test reference code span: {line}");
            };
            let reference = &rest[..end];
            rest = &rest[end + 1..];
            if reference.starts_with("ABM-DEF-") {
                continue;
            }
            if reference.ends_with(".rs") {
                let path = if [
                    "runnel/",
                    "transform/",
                    "common/",
                    "sources/",
                    "destinations/",
                ]
                .iter()
                .any(|prefix| reference.starts_with(prefix))
                {
                    crate_root.join("../..").join(reference)
                } else {
                    crate_root.join("src").join(reference)
                };
                assert!(
                    path.is_file(),
                    "missing cited test source {reference}: {line}"
                );
                continue;
            }
            if reference
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'*')
                && reference.contains('_')
            {
                let pattern = reference.split('*').next().unwrap_or(reference);
                assert!(
                    rust_sources.lines().any(|source| {
                        source
                            .trim_start()
                            .strip_prefix("fn ")
                            .is_some_and(|name| name.starts_with(pattern))
                    }),
                    "cited test `{reference}` does not exist: {line}"
                );
            }
        }
        if references.contains(
            "in_repository_airbyte_format_corpus_validates_and_runs_against_offline_fixtures",
        ) {
            assert!(
                rust_sources.contains(
                    "fn in_repository_airbyte_format_corpus_validates_and_runs_against_offline_fixtures("
                ),
                "cited external corpus test does not exist: {line}"
            );
        }
    }
    // A component is allowlisted by its wire `type`, which can differ from
    // its definition name (`SessionTokenRequestBearerAuthenticator` is
    // `Bearer`).
    let approved: BTreeSet<String> = approved
        .iter()
        .filter_map(|name| schema["definitions"].get(name))
        .filter_map(|definition| definition.pointer("/properties/type/enum"))
        .filter_map(Value::as_array)
        .flatten()
        .filter_map(Value::as_str)
        .map(str::to_owned)
        .collect();
    let implementation: BTreeSet<_> = SUPPORTED_COMPONENTS
        .iter()
        .map(|name| (*name).to_owned())
        .collect();
    assert_eq!(implementation, approved);
    assert!(implementation.iter().all(|name| definitions.contains(name)));
}

#[test]
fn unsupported_component_is_found_recursively() {
    let source =
        json!({"streams":[{"type":"DeclarativeStream","retriever":{"type":"CustomRetriever"}}]});
    let mut errors = Vec::new();
    inspect_components(&source, "", &mut errors);
    assert_eq!(errors[0].code, "RNL-MANIFEST-COMPONENT-UNSUPPORTED");
    assert_eq!(errors[0].path, "/streams/0/retriever");
}

#[test]
fn stream_group_components_are_accepted_by_the_runtime_allowlist() {
    let source = json!({
        "type":"DeclarativeSource",
        "version":"7.32.0",
        "check":{"type":"CheckStream","stream_names":["items"]},
        "streams":[{"type":"DeclarativeStream","name":"items","retriever":{"type":"SimpleRetriever","requester":{"type":"HttpRequester","url":"https://example.invalid"},"record_selector":{"type":"RecordSelector","extractor":{"type":"DpathExtractor","field_path":[]}}}}],
        "stream_groups":{
            "shared_api":{
                "streams":[{"type":"DeclarativeStream","name":"items","retriever":{"type":"SimpleRetriever","requester":{"type":"HttpRequester","url":"https://example.invalid"},"record_selector":{"type":"RecordSelector","extractor":{"type":"DpathExtractor","field_path":[]}}}}],
                "action":{"type":"BlockSimultaneousSyncsAction"}
            }
        }
    });
    #[cfg(feature = "airbyte-import")]
    assert!(validate_source_schema(&source, schema_validator().unwrap().1).is_empty());

    let mut errors = Vec::new();
    inspect_components(&source, "", &mut errors);

    assert!(
        errors.is_empty(),
        "supported group was rejected: {errors:?}"
    );
}

#[cfg(feature = "airbyte-import")]
#[test]
fn pinned_airbyte_authentication_branches_are_exhaustively_classified() {
    let schema: Value = serde_saphyr::from_str(SCHEMA_YAML).unwrap();
    // Derive the inventory from the pinned upstream schema so an Airbyte
    // schema upgrade cannot silently add an unreviewed authenticator.
    let auth_types = [
        schema.pointer("/definitions/HttpRequester/properties/authenticator/anyOf"),
        schema.pointer(
            "/definitions/SelectiveAuthenticator/properties/authenticators/additionalProperties/anyOf",
        ),
    ]
    .into_iter()
    .flatten()
    .filter_map(Value::as_array)
    .flatten()
    .filter_map(|branch| branch.get("$ref").and_then(Value::as_str))
    .filter_map(|reference| reference.rsplit('/').next())
    .map(str::to_owned)
    .collect::<BTreeSet<_>>();
    assert!(!auth_types.is_empty());
    for auth_type in &auth_types {
        assert!(
            COMPATIBILITY_MATRIX.contains(&format!("`{auth_type}`")),
            "missing matrix disposition for {auth_type}"
        );
        let mut errors = Vec::new();
        inspect_components(&json!({"type":auth_type}), "/authenticator", &mut errors);
        let runtime_approved = SUPPORTED_COMPONENTS.contains(&auth_type.as_str());
        assert_eq!(
            errors.is_empty(),
            runtime_approved,
            "unexpected runtime disposition for {auth_type}: {errors:?}"
        );
    }
    // Session-token request authenticators are schema branches with their
    // own wire values (`ApiKey` and `Bearer`), nested under a
    // SessionTokenAuthenticator rather than standalone components.
    for reference in [
        "#/definitions/SessionTokenRequestApiKeyAuthenticator",
        "#/definitions/SessionTokenRequestBearerAuthenticator",
    ] {
        let branch = reference.rsplit('/').next().unwrap();
        assert!(
            schema
                .pointer(reference.strip_prefix('#').unwrap())
                .is_some(),
            "missing {branch}"
        );
        assert!(
            COMPATIBILITY_MATRIX.contains(&format!("`{branch}`")),
            "missing matrix disposition for {branch}"
        );
    }
    // NoAuth is the sole authentication component without the suffix.
    assert!(schema["definitions"].get("NoAuth").is_some());
    assert!(COMPATIBILITY_MATRIX.contains("`NoAuth`"));
    assert!(SUPPORTED_COMPONENTS.contains(&"NoAuth"));

    let inventory = [
        "NoAuth",
        "ApiKeyAuthenticator",
        "BasicHttpAuthenticator",
        "BearerAuthenticator",
        "SelectiveAuthenticator",
        "RateLimitedMultipleTokenAuthenticator",
        "CustomAuthenticator",
        "JwtAuthenticator",
        "OAuthAuthenticator",
        "SessionTokenAuthenticator",
        "SessionTokenRequestApiKeyAuthenticator",
        "SessionTokenRequestBearerAuthenticator",
        "LegacySessionTokenAuthenticator",
    ];
    for auth_type in inventory {
        assert!(
            schema["definitions"].get(auth_type).is_some(),
            "missing schema definition {auth_type}"
        );
        assert!(
            COMPATIBILITY_MATRIX.contains(&format!("`{auth_type}`")),
            "missing matrix disposition for {auth_type}"
        );
    }

    let classified = [
        ("ABM-AUTH-001", json!({"type":"NoAuth"}), true),
        (
            "ABM-AUTH-002",
            json!({"type":"ApiKeyAuthenticator","api_token":"{{ config['api_key'] }}","inject_into":{"type":"RequestOption","inject_into":"header","field_name":"Authorization"}}),
            true,
        ),
        (
            "ABM-AUTH-003",
            json!({"type":"BasicHttpAuthenticator","username":"{{ config['username'] }}","password":"{{ config['password'] }}"}),
            true,
        ),
        (
            "ABM-AUTH-004",
            json!({"type":"BearerAuthenticator","api_token":"{{ config['token'] }}"}),
            true,
        ),
        (
            "ABM-AUTH-005",
            json!({"type":"JwtAuthenticator","secret_key":"{{ config['secret_key'] }}","algorithm":"HS256"}),
            true,
        ),
        (
            "ABM-AUTH-006",
            json!({"type":"OAuthAuthenticator","refresh_token":"{{ config['refresh_token'] }}","token_refresh_endpoint":"https://auth.example.invalid/token"}),
            true,
        ),
        (
            "ABM-AUTH-007",
            json!({"type":"OAuthAuthenticator","client_id":"{{ config['client_id'] }}","client_secret":"{{ config['client_secret'] }}","token_refresh_endpoint":"https://auth.example.invalid/token","grant_type":"client_credentials"}),
            true,
        ),
        (
            "ABM-AUTH-008",
            json!({"type":"OAuthAuthenticator","access_token_value":"{{ config['access_token'] }}"}),
            true,
        ),
        (
            "ABM-AUTH-009",
            json!({"type":"OAuthAuthenticator","use_profile_assertion":true,"token_refresh_endpoint":"https://auth.example.invalid/token","profile_assertion":{"type":"JwtAuthenticator","secret_key":"{{ config['private_key'] }}","algorithm":"RS256"}}),
            true,
        ),
        (
            "ABM-AUTH-010",
            json!({"type":"OAuthAuthenticator","use_profile_assertion":true,"token_refresh_endpoint":"https://auth.example.invalid/token","profile_assertion":{"type":"JwtAuthenticator","secret_key":"{{ config['private_key'] }}","algorithm":"HS256"}}),
            true,
        ),
        (
            "ABM-AUTH-011",
            json!({"type":"SessionTokenAuthenticator","login_requester":{"type":"HttpRequester","url":"https://auth.example.invalid/login","authenticator":{"type":"NoAuth"}},"session_token_path":["token"],"request_authentication":{"type":"ApiKey","inject_into":{"type":"RequestOption","inject_into":"header","field_name":"Authorization"}}}),
            true,
        ),
        (
            "ABM-AUTH-012",
            json!({"type":"SessionTokenAuthenticator","login_requester":{"type":"HttpRequester","url":"https://auth.example.invalid/login","authenticator":{"type":"NoAuth"}},"session_token_path":["token"],"request_authentication":{"type":"Bearer"}}),
            true,
        ),
        (
            "ABM-AUTH-013",
            json!({"type":"LegacySessionTokenAuthenticator"}),
            true,
        ),
        (
            "ABM-AUTH-014",
            json!({"type":"SelectiveAuthenticator","authenticator_selection_path":["auth"],"authenticators":{"token":{"type":"BearerAuthenticator","api_token":"{{ config['token'] }}"}}}),
            true,
        ),
        (
            "ABM-AUTH-015",
            json!({"type":"RateLimitedMultipleTokenAuthenticator","tokens":["{{ config['token'] }}"],"quota_status_source":{"type":"QuotaStatusSource"},"quotas":[{"type":"TokenQuota"}]}),
            false,
        ),
        (
            "ABM-AUTH-016",
            json!({"type":"CustomAuthenticator","class_name":"source_custom.Auth"}),
            false,
        ),
    ];
    for (case_id, auth, approved) in classified {
        let mut errors = Vec::new();
        inspect_components(&auth, "/authenticator", &mut errors);
        if approved {
            assert!(errors.is_empty(), "{case_id}: {errors:?}");
        } else {
            // OAuth branch flags carry their own named diagnostic.
            validate_component_semantics(
                &auth,
                "/authenticator",
                &BTreeSet::new(),
                &Map::new(),
                &mut errors,
            );
            assert!(
                errors.iter().any(|error| matches!(
                    error.code,
                    "RNL-MANIFEST-COMPONENT-UNSUPPORTED" | "RNL-AUTH-OAUTH-PROFILE-ASSERTION"
                )),
                "{case_id}: {errors:?}"
            );
        }
        let matrix_row = COMPATIBILITY_MATRIX
            .lines()
            .find(|line| line.starts_with(&format!("| {case_id} |")))
            .unwrap_or_else(|| panic!("missing matrix case {case_id}"));
        assert_eq!(
            matrix_row.contains("| Approved"),
            approved,
            "{case_id}: {matrix_row}"
        );
    }

    // API-key injection is supported only at the two explicit request locations.
    for (case_id, location) in [
        ("ABM-AUTH-019", "header"),
        ("ABM-AUTH-020", "request_parameter"),
    ] {
        let auth = json!({"type":"ApiKeyAuthenticator","api_token":"{{ config['api_key'] }}","inject_into":{"type":"RequestOption","inject_into":location,"field_name":"credential"}});
        let mut errors = Vec::new();
        inspect_components(&auth, "/authenticator", &mut errors);
        assert!(errors.is_empty(), "{case_id}: {errors:?}");
        assert!(COMPATIBILITY_MATRIX.contains(&format!("| {case_id} |")));
    }
    // JSON-body and form-body injection are both Approved.
    for (case_id, location, approved) in [
        ("ABM-AUTH-021", "body_data", true),
        ("ABM-AUTH-022", "body_json", true),
    ] {
        let auth = json!({"type":"ApiKeyAuthenticator","api_token":"{{ config['api_key'] }}","inject_into":{"type":"RequestOption","inject_into":location,"field_name":"credential"}});
        let requester = json!({"type":"HttpRequester","url":"https://api.example.invalid/","http_method":"POST","authenticator":auth});
        let mut errors = Vec::new();
        validate_component_semantics(
            &requester,
            "",
            &BTreeSet::from(["api_key".to_owned()]),
            &Map::new(),
            &mut errors,
        );
        assert_eq!(errors.is_empty(), approved, "{case_id}: {errors:?}");
        let row = COMPATIBILITY_MATRIX
            .lines()
            .find(|line| line.starts_with(&format!("| {case_id} |")))
            .unwrap();
        assert_eq!(row.contains("| Approved"), approved, "{case_id}: {row}");
    }

    let selective_children = [
        (
            "ABM-AUTH-023",
            "ApiKeyAuthenticator",
            json!({"type":"ApiKeyAuthenticator"}),
        ),
        (
            "ABM-AUTH-024",
            "BasicHttpAuthenticator",
            json!({"type":"BasicHttpAuthenticator"}),
        ),
        (
            "ABM-AUTH-025",
            "BearerAuthenticator",
            json!({"type":"BearerAuthenticator"}),
        ),
        (
            "ABM-AUTH-026",
            "OAuthAuthenticator",
            json!({"type":"OAuthAuthenticator"}),
        ),
        (
            "ABM-AUTH-027",
            "JwtAuthenticator",
            json!({"type":"JwtAuthenticator"}),
        ),
        (
            "ABM-AUTH-028",
            "SessionTokenAuthenticator",
            json!({"type":"SessionTokenAuthenticator"}),
        ),
        (
            "ABM-AUTH-029",
            "LegacySessionTokenAuthenticator",
            json!({"type":"LegacySessionTokenAuthenticator"}),
        ),
        (
            "ABM-AUTH-030",
            "CustomAuthenticator",
            json!({"type":"CustomAuthenticator"}),
        ),
        ("ABM-AUTH-031", "NoAuth", json!({"type":"NoAuth"})),
        (
            "ABM-AUTH-032",
            "RateLimitedMultipleTokenAuthenticator",
            json!({"type":"RateLimitedMultipleTokenAuthenticator"}),
        ),
    ];
    for (case_id, child_name, child) in selective_children {
        let selective = json!({"type":"SelectiveAuthenticator","authenticator_selection_path":["auth"],"authenticators":{"selected":child}});
        let mut errors = Vec::new();
        inspect_components(&selective, "/authenticator", &mut errors);
        // Custom and rate-limited children are rejected wherever they appear.
        let approved = !matches!(
            child_name,
            "CustomAuthenticator" | "RateLimitedMultipleTokenAuthenticator"
        );
        assert_eq!(
            errors.is_empty(),
            approved,
            "selective child {child_name}: {errors:?}"
        );
        let row = COMPATIBILITY_MATRIX
            .lines()
            .find(|line| line.starts_with(&format!("| {case_id} |")))
            .unwrap_or_else(|| panic!("missing matrix case {case_id}"));
        assert_eq!(row.contains("| Approved"), approved, "{case_id}: {row}");
    }

    for (case_id, auth_flow_type) in [("ABM-AUTH-017", "oauth2.0"), ("ABM-AUTH-018", "oauth1.0")] {
        let row = COMPATIBILITY_MATRIX
            .lines()
            .find(|line| line.starts_with(&format!("| {case_id} |")))
            .unwrap_or_else(|| panic!("missing matrix case {case_id}"));
        assert!(
            row.contains("Approved as inert source-spec metadata"),
            "{case_id}: {row}"
        );
        assert!(
            schema["definitions"]["AuthFlow"]["properties"]["auth_flow_type"]["enum"]
                .as_array()
                .is_some_and(|values| values.iter().any(|value| value == auth_flow_type))
        );
    }
}

#[test]
fn api_key_reference_and_case_insensitive_header_collisions_are_checked() {
    let requester = json!({
        "type":"HttpRequester", "url":"https://example.invalid/items", "http_method":"GET",
        "request_headers":{"x-api-key":"duplicate"},
        "authenticator":{"type":"ApiKeyAuthenticator", "api_token":"{{ config['api_key'] }}",
            "inject_into":{"type":"RequestOption", "inject_into":"header", "field_name":"X-Api-Key"}}
    });
    let mut errors = Vec::new();
    validate_component_semantics(
        &requester,
        "",
        &BTreeSet::from(["api_key".to_owned()]),
        &Map::new(),
        &mut errors,
    );
    assert!(
        errors
            .iter()
            .any(|error| error.code == "RNL-AUTH-OPTION-COLLISION"),
        "{errors:?}"
    );
    assert!(
        !errors
            .iter()
            .any(|error| error.code == "RNL-SECRET-REFERENCE-REQUIRED"),
        "{errors:?}"
    );
}

#[test]
fn basic_and_bearer_require_secret_references_and_reserve_authorization() {
    for (auth, references) in [
        (
            json!({"type":"BasicHttpAuthenticator","username":"{{ config['username'] }}","password":"{{ config['password'] }}"}),
            BTreeSet::from(["username".to_owned(), "password".to_owned()]),
        ),
        (
            json!({"type":"BearerAuthenticator","api_token":"{{ config['token'] }}"}),
            BTreeSet::from(["token".to_owned()]),
        ),
    ] {
        let requester = json!({
            "type":"HttpRequester",
            "url":"https://example.invalid/items",
            "http_method":"GET",
            "authenticator":auth
        });
        let mut errors = Vec::new();
        validate_component_semantics(&requester, "", &references, &Map::new(), &mut errors);
        assert!(errors.is_empty(), "{errors:?}");

        let mut errors = Vec::new();
        validate_component_semantics(&requester, "", &BTreeSet::new(), &Map::new(), &mut errors);
        assert!(
            errors
                .iter()
                .any(|error| error.code == "RNL-SECRET-REFERENCE-REQUIRED"),
            "{errors:?}"
        );

        let mut colliding = requester.clone();
        colliding["request_headers"] = json!({"aUtHoRiZaTiOn":"spoof"});
        let mut errors = Vec::new();
        validate_component_semantics(&colliding, "", &references, &Map::new(), &mut errors);
        assert!(
            errors
                .iter()
                .any(|error| error.code == "RNL-AUTH-OPTION-COLLISION"),
            "{errors:?}"
        );
    }
}

fn oauth_requester(auth: Value) -> Value {
    json!({"type":"HttpRequester","url":"https://example.invalid/items","http_method":"GET","authenticator":auth})
}

fn oauth_codes(auth: Value, references: &[&str]) -> Vec<&'static str> {
    let references = references.iter().map(|r| (*r).to_owned()).collect();
    let mut errors = Vec::new();
    validate_component_semantics(
        &oauth_requester(auth),
        "",
        &references,
        &Map::new(),
        &mut errors,
    );
    errors.into_iter().map(|error| error.code).collect()
}

fn oauth_grant() -> Value {
    json!({
        "type":"OAuthAuthenticator",
        "client_id":"{{ config['client_id'] }}",
        "client_secret":"{{ config['client_secret'] }}",
        "refresh_token":"{{ config['refresh_token'] }}",
        "token_refresh_endpoint":"https://auth.example.invalid/token"
    })
}
const OAUTH_SECRETS: &[&str] = &[
    "client_id",
    "client_secret",
    "refresh_token",
    "access_token",
    "basic",
];

#[test]
fn oauth_validation_accepts_the_three_forms_with_secret_references() {
    let mut client_credentials = oauth_grant();
    client_credentials["grant_type"] = json!("client_credentials");
    client_credentials
        .as_object_mut()
        .unwrap()
        .remove("refresh_token");
    client_credentials["scopes"] = json!(["read"]);
    client_credentials["refresh_request_body"] = json!({"audience":"api","n":1});
    client_credentials["refresh_request_headers"] =
        json!({"content-type":"application/x-www-form-urlencoded"});
    client_credentials["token_expiry_date_format"] = json!("%Y-%m-%d %H:%M:%S");
    let header_credentials = json!({
        "type":"OAuthAuthenticator",
        "grant_type":"client_credentials",
        "token_refresh_endpoint":"https://auth.example.invalid/token",
        "refresh_request_headers":{"Authorization":"Basic {{ config['basic'] }}"}
    });
    for auth in [
        oauth_grant(),
        client_credentials,
        header_credentials,
        json!({"type":"OAuthAuthenticator","access_token_value":"{{ config['access_token'] }}"}),
    ] {
        assert!(
            oauth_codes(auth.clone(), OAUTH_SECRETS).is_empty(),
            "{auth}"
        );
    }
}

#[test]
fn a_refresh_token_updater_is_checked_by_the_rule_the_compiler_uses() {
    let with = |updater: Value| {
        let mut auth = oauth_grant();
        auth["refresh_token_updater"] = updater;
        let mut errors = Vec::new();
        validate_component_semantics(
            &oauth_requester(auth),
            "",
            &OAUTH_SECRETS.iter().map(|r| (*r).to_owned()).collect(),
            &Map::new(),
            &mut errors,
        );
        errors
    };
    assert!(with(json!({"refresh_token_config_path":["refresh_token"]})).is_empty());
    assert!(
        with(
            json!({"refresh_token_name":"new_token","refresh_token_config_path":["refresh_token"],
            "access_token_config_path":["access_token"],"token_expiry_date_config_path":["exp"]})
        )
        .is_empty()
    );
    assert!(
        with(json!({"refresh_token_config_path":["refresh_token"],
            "refresh_token_error_status_codes":[400],"refresh_token_error_key":"error",
            "refresh_token_error_values":["invalid_grant"]}))
        .is_empty()
    );
    // The same malformed updaters the compiler refuses (`rotation.rs` in the auth tests).
    for updater in [
        json!({"refresh_token_config_path":["tenant"]}),
        json!({"refresh_token_config_path":["missing"]}),
        json!({}),
        json!({"refresh_token_config_path":["client_secret"]}),
        json!({"refresh_token_config_path":[]}),
        json!({"refresh_token_config_path":"refresh_token"}),
        json!({"refresh_token_config_path":["refresh_token"],"client_secret":"x"}),
        json!({"refresh_token_config_path":["refresh_token"],"refresh_token_name":""}),
        json!({"refresh_token_config_path":["refresh_token"],"refresh_token_name":"{{ config['tenant'] }}"}),
        json!({"refresh_token_config_path":["refresh_token"],"access_token_config_path":[1]}),
        json!({"refresh_token_config_path":["refresh_token"],"refresh_token_error_status_codes":["400"]}),
        json!({"refresh_token_config_path":["refresh_token"],"refresh_token_error_key":1}),
        json!("refresh_token"),
    ] {
        let errors = with(updater.clone());
        assert_eq!(errors.len(), 1, "{updater}: {errors:?}");
        assert_eq!(errors[0].code, "RNL-AUTH-OAUTH-REFRESH-TOKEN-UPDATER");
        assert_eq!(errors[0].path, "/authenticator/refresh_token_updater");
        assert!(errors[0].message.contains("AD-7"));
    }
    // Only the refresh-token grant rotates.
    let mut credentials = oauth_grant();
    credentials["grant_type"] = json!("client_credentials");
    credentials["refresh_token_updater"] = json!({"refresh_token_config_path":["refresh_token"]});
    assert_eq!(
        oauth_codes(credentials, OAUTH_SECRETS),
        ["RNL-AUTH-OAUTH-REFRESH-TOKEN-UPDATER"]
    );
    // A secret reference that is only the parent of another is not a leaf.
    assert_eq!(
        oauth_codes(
            {
                let mut auth = oauth_grant();
                auth["refresh_token"] = json!("{{ config['credentials'] }}");
                auth["refresh_token_updater"] =
                    json!({"refresh_token_config_path":["credentials"]});
                auth
            },
            &[
                "client_id",
                "client_secret",
                "credentials.refresh_token",
                "credentials"
            ]
        )
        .iter()
        .filter(|code| **code == "RNL-AUTH-OAUTH-REFRESH-TOKEN-UPDATER")
        .count(),
        1
    );
}

#[test]
fn oauth_validation_rejects_profile_assertion_and_unsupported_forms() {
    let with = |field: &str, value: Value| {
        let mut auth = oauth_grant();
        auth[field] = value;
        auth
    };
    for (auth, code) in [
        (
            with("profile_assertion", json!({"type":"JwtAuthenticator"})),
            "RNL-AUTH-OAUTH-PROFILE-ASSERTION",
        ),
        (
            with("use_profile_assertion", json!(true)),
            "RNL-AUTH-OAUTH-UNSUPPORTED",
        ),
        (
            with("token_expiry_date", json!("2026-01-01")),
            "RNL-AUTH-OAUTH-UNSUPPORTED",
        ),
        (
            with("grant_type", json!("authorization_code")),
            "RNL-AUTH-OAUTH-UNSUPPORTED",
        ),
        (
            with("send_refresh_request_as_query_params", json!("yes")),
            "RNL-AUTH-OAUTH-UNSUPPORTED",
        ),
        (
            with("scopes", json!("read write")),
            "RNL-AUTH-OAUTH-UNSUPPORTED",
        ),
        (
            with("refresh_request_body", json!({"a":{"b":1}})),
            "RNL-AUTH-OAUTH-UNSUPPORTED",
        ),
        (
            with(
                "refresh_request_headers",
                json!({"Content-Type":"application/json"}),
            ),
            "RNL-AUTH-OAUTH-UNSUPPORTED",
        ),
        (
            with("refresh_token_error_status_codes", json!(["400"])),
            "RNL-AUTH-OAUTH-UNSUPPORTED",
        ),
        (
            with("access_token_value", json!("{{ config['access_token'] }}")),
            "RNL-AUTH-OAUTH-UNSUPPORTED",
        ),
        (with("custom_field", json!(1)), "RNL-AUTH-OAUTH-UNSUPPORTED"),
    ] {
        let codes = oauth_codes(auth.clone(), OAUTH_SECRETS);
        assert!(codes.contains(&code), "{auth}: {codes:?}");
    }
    assert!(oauth_codes(with("use_profile_assertion", json!(false)), OAUTH_SECRETS).is_empty());
    // The scheme is the pipeline's decision (`insecure_http_hosts`, checked by
    // `validate_configs` and again when the request is sent), not a structural rule.
    assert!(
        oauth_codes(
            with(
                "token_refresh_endpoint",
                json!("http://auth.example.invalid/token")
            ),
            OAUTH_SECRETS
        )
        .is_empty()
    );
    let mut colliding = oauth_requester(oauth_grant());
    colliding["request_headers"] = json!({"AUTHORIZATION":"spoof"});
    let mut errors = Vec::new();
    validate_component_semantics(
        &colliding,
        "",
        &OAUTH_SECRETS.iter().map(|r| (*r).to_owned()).collect(),
        &Map::new(),
        &mut errors,
    );
    assert!(
        errors.iter().any(|e| e.code == "RNL-AUTH-OPTION-COLLISION"),
        "{errors:?}"
    );
}

#[test]
fn oauth_validation_requires_secret_references_for_every_credential() {
    let required = "RNL-SECRET-REFERENCE-REQUIRED";
    for missing in ["client_id", "client_secret", "refresh_token"] {
        let references: Vec<&str> = OAUTH_SECRETS
            .iter()
            .copied()
            .filter(|r| *r != missing)
            .collect();
        assert!(
            oauth_codes(oauth_grant(), &references).contains(&required),
            "{missing}"
        );
    }
    let mut literal = oauth_grant();
    literal["client_id"] = json!("my-client");
    assert!(oauth_codes(literal, OAUTH_SECRETS).contains(&required));
    let mut client_credentials = oauth_grant();
    client_credentials["grant_type"] = json!("client_credentials");
    client_credentials
        .as_object_mut()
        .unwrap()
        .remove("refresh_token");
    assert!(oauth_codes(client_credentials.clone(), &["client_id", "client_secret"]).is_empty());
    client_credentials
        .as_object_mut()
        .unwrap()
        .remove("client_secret");
    assert!(oauth_codes(client_credentials, OAUTH_SECRETS).contains(&required));
    assert!(
        oauth_codes(
            json!({"type":"OAuthAuthenticator","access_token_value":"{{ config['access_token'] }}"}),
            &[]
        )
        .contains(&required)
    );
    let header = json!({
        "type":"OAuthAuthenticator",
        "grant_type":"client_credentials",
        "token_refresh_endpoint":"https://auth.example.invalid/token",
        "refresh_request_headers":{"Authorization":"Basic literal"}
    });
    assert!(oauth_codes(header, OAUTH_SECRETS).contains(&required));
}

#[test]
fn cursor_pagination_token_options_are_classified_by_strategy() {
    let paginator = |strategy: &str, token: Value| json!({"type":"DefaultPaginator","pagination_strategy":{"type":strategy,"cursor_value":"{{ response.next }}"},"page_token_option":token});
    let option =
        |inject: &str| json!({"type":"RequestOption","inject_into":inject,"field_name":"cursor"});
    for (strategy, token, approved) in [
        ("CursorPagination", json!({"type":"RequestPath"}), true),
        ("CursorPagination", option("request_parameter"), true),
        ("CursorPagination", option("header"), true),
        ("CursorPagination", option("body_json"), true),
        // A form field is a request option, like a JSON one.
        ("CursorPagination", option("body_data"), true),
        ("CursorPagination", Value::Null, false),
        ("PageIncrement", json!({"type":"RequestPath"}), false),
        // A page number is a number in the JSON body.
        ("PageIncrement", option("body_json"), true),
        ("PageIncrement", option("body_data"), true),
        ("PageIncrement", option("request_parameter"), true),
        ("PageIncrement", option("header"), true),
        ("OffsetIncrement", option("header"), true),
        (
            "CustomPaginationStrategy",
            option("request_parameter"),
            false,
        ),
    ] {
        let mut errors = Vec::new();
        validate_component_semantics(
            &paginator(strategy, token.clone()),
            "",
            &BTreeSet::new(),
            &Map::new(),
            &mut errors,
        );
        assert_eq!(
            errors.is_empty(),
            approved,
            "{strategy} {token}: {errors:?}"
        );
    }
}

#[test]
fn a_base_url_may_fall_back_with_or_when_its_config_key_is_absent() {
    let refused = |url: &str, config: Value| {
        let requester =
            json!({"type":"HttpRequester","url_base":url,"path":"/x","http_method":"GET"});
        let mut errors = Vec::new();
        validate_component_semantics(
            &requester,
            "",
            &BTreeSet::new(),
            config.as_object().unwrap(),
            &mut errors,
        );
        !errors.is_empty()
    };
    let url = "{{ config['api_url'] or 'https://plausible.io/api/v1/stats' }}";
    // Absent (using the fallback URL) and present both render to https.
    assert!(!refused(url, json!({})));
    assert!(!refused(
        url,
        json!({"api_url":"https://self.example.invalid"})
    ));
    // What the key or the fallback renders must still be a URL with a scheme. Plain `http` is
    // structurally fine: the pipeline's `insecure_http_hosts` decides whether a host may use it.
    assert!(!refused(
        url,
        json!({"api_url":"http://self.example.invalid"})
    ));
    assert!(!refused(
        "{{ config['api_url'] or 'http://plausible.io' }}",
        json!({})
    ));
    assert!(refused(
        "{{ config['api_url'] or 'ftp://plausible.io' }}",
        json!({})
    ));
}

#[test]
fn a_basic_password_read_from_an_undefined_key_needs_no_secret_reference() {
    let requester = |password: &str| {
        json!({"type":"HttpRequester","url_base":"https://api.example.invalid","path":"/x","http_method":"GET",
        "authenticator":{"type":"BasicHttpAuthenticator","username":"{{ config['api_key'] }}","password":password}})
    };
    let refused = |password: &str, config: Value| {
        let mut errors = Vec::new();
        validate_component_semantics(
            &requester(password),
            "",
            &BTreeSet::from(["api_key".to_owned()]),
            config.as_object().unwrap(),
            &mut errors,
        );
        !errors.is_empty()
    };
    // Undefined (absent from the config and from the secret references): an empty password.
    assert!(!refused("{{ config['nothing'] }}", json!({})));
    // Set in the config, it is a credential and must be a reference.
    assert!(refused("{{ config['nothing'] }}", json!({"nothing":"x1"})));
    // A mapped secret is the usual case.
    assert!(!refused("{{ config['api_key'] }}", json!({})));
}

#[test]
fn extension_nodes_pass_inspection_only_when_registered() {
    let extractor = |class_name: &str| {
        json!({"streams":[{"retriever":{"record_selector":{"extractor":{
            "type":"CustomRecordExtractor","class_name":class_name,"field_path":["items"]
        }}}}]})
    };
    let mut errors = Vec::new();
    inspect_components(&extractor("runnel.ext.object_values"), "", &mut errors);
    assert!(errors.is_empty(), "{errors:?}");
    for class_name in ["runnel.ext.unknown", "independent_fixture.Custom"] {
        let mut errors = Vec::new();
        inspect_components(&extractor(class_name), "", &mut errors);
        assert_eq!(errors.len(), 1, "{class_name}");
        assert_eq!(errors[0].code, "RNL-MANIFEST-COMPONENT-UNSUPPORTED");
    }
}

#[test]
fn config_templates_in_a_field_path_are_checked_against_the_config_and_secrets() {
    let config = json!({"interval":"5min"});
    let config = config.as_object().unwrap();
    let mut secrets = BTreeSet::new();
    secrets.insert("api_key".to_owned());
    let source = |part: &str| {
        json!({"streams":[{"retriever":{"record_selector":{"extractor":{
            "type":"DpathExtractor","field_path":[part]
        }}}}]})
    };
    let mut errors = Vec::new();
    validate_component_semantics(
        &source("Time Series ({{ config['interval'] }})"),
        "",
        &secrets,
        config,
        &mut errors,
    );
    assert!(errors.is_empty(), "{errors:?}");
    for refused in ["{{ config['api_key'] }}", "{{ config['missing'] }}"] {
        let mut errors = Vec::new();
        validate_component_semantics(&source(refused), "", &secrets, config, &mut errors);
        assert_eq!(errors.len(), 1, "{refused}");
        assert_eq!(errors[0].code, "RNL-MANIFEST-COMPONENT-UNSUPPORTED");
    }
}

/// The table of component types the graph recognises is Runnel's own. With the pinned schema
/// embedded, it must name exactly the types the schema declares: a type the table lacks would be
/// let through unchecked, and a type only the table has would be refused or accepted by a stale rule.
#[cfg(feature = "airbyte-import")]
#[test]
fn the_component_table_names_exactly_the_types_of_the_pinned_schema() {
    let schema = pinned_schema();
    let from_schema = component_types(&schema);
    let table: BTreeSet<String> = SUPPORTED_COMPONENTS
        .iter()
        .chain(REFUSED_COMPONENTS)
        .map(|name| (*name).to_owned())
        .collect();
    assert_eq!(
        table.difference(&from_schema).collect::<Vec<_>>(),
        Vec::<&String>::new(),
        "types the table has and the schema does not"
    );
    assert_eq!(
        from_schema.difference(&table).collect::<Vec<_>>(),
        Vec::<&String>::new(),
        "types the schema declares and the table lacks"
    );
    let overlap: Vec<_> = SUPPORTED_COMPONENTS
        .iter()
        .filter(|name| REFUSED_COMPONENTS.contains(name))
        .collect();
    assert!(
        overlap.is_empty(),
        "a type both run and refused: {overlap:?}"
    );
    assert!(
        SUPPORTED_COMPONENTS
            .iter()
            .chain(REFUSED_COMPONENTS)
            .all(|name| is_known_component(name))
    );
}

/// The child type the graph assigns to an object without `type` is the type the schema allows
/// there: for every (parent, field) the table answers for, the pinned schema's property of that
/// parent names the child's definition.
#[cfg(feature = "airbyte-import")]
#[test]
fn the_default_child_types_agree_with_the_pinned_schema() {
    let schema = pinned_schema();
    let definitions = schema["definitions"].as_object().unwrap();
    let mut checked = 0;
    for (name, definition) in definitions {
        let parent = definition
            .pointer("/properties/type/enum/0")
            .and_then(Value::as_str)
            .unwrap_or(name);
        let Some(properties) = definition.get("properties").and_then(Value::as_object) else {
            continue;
        };
        for (field, property) in properties {
            for parent in [parent, name.as_str()] {
                let Some(kind) = default_component_type(parent, field) else {
                    continue;
                };
                let text = property.to_string();
                assert!(
                    text.contains(&format!("#/definitions/{kind}"))
                        || text.contains(&format!("\"{kind}\"")),
                    "{parent}.{field} defaults to {kind}, which the schema does not allow there"
                );
                checked += 1;
            }
        }
    }
    assert!(
        checked >= 25,
        "only {checked} defaults were found in the schema"
    );
}

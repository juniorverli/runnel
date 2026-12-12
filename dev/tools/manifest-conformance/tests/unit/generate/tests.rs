use super::*;

fn manifest() -> Value {
    json!({
        "streams": [
            {"type": "DeclarativeStream", "name": "plain"},
            {"$ref": "#/definitions/streams/events"}
        ],
        "definitions": {"streams": {"events": {
            "type": "DeclarativeStream",
            "incremental_sync": {"type": "DatetimeBasedCursor"}
        }}},
        "spec": {"connection_specification": {
            "required": ["api_key", "start_date", "base_url", "site"],
            "properties": {
                "api_key": {"type": "string", "airbyte_secret": true},
                "start_date": {"type": "string", "format": "date-time"},
                "base_url": {"type": "string"},
                "site": {"type": "string"},
                "credentials": {"oneOf": [{"properties": {
                    "auth_type": {"const": "Client"},
                    "client_secret": {"type": "string", "airbyte_secret": true}
                }, "required": ["client_secret"]}]},
                "limit": {"type": "integer", "default": 50}
            }
        }}
    })
}

#[test]
fn a_stream_the_manifest_leaves_out_is_never_the_selected_one() {
    let manifest = json!({"streams": [
        {"type": "DeclarativeStream", "name": "custom_first",
         "incremental_sync": {"type": "DatetimeBasedCursor"}},
        {"type": "DeclarativeStream", "name": "plain"}
    ]});
    let all = documents("demo", &manifest, "");
    assert_eq!(all.connection["streams"][0]["name"], "custom_first");
    let allowed = std::collections::BTreeSet::from(["plain".to_owned()]);
    let some = documents_for("demo", &manifest, "", Some(&allowed));
    assert_eq!(some.connection["streams"][0]["name"], "plain");
    assert_eq!(some.connection["streams"][0]["sync_mode"], "full_refresh");
    let streams = named_streams(&manifest);
    assert_eq!(
        streams,
        [
            ("custom_first".to_owned(), true),
            ("plain".to_owned(), false)
        ]
    );
}

#[test]
fn an_optional_credential_leaf_the_manifest_reads_is_supplied() {
    let manifest = json!({
        "streams": [{"type": "DeclarativeStream", "name": "s"}],
        "spec": {"connection_specification": {"properties": {
            "credentials": {"oneOf": [{"properties": {
                "auth_type": {"const": "Client"},
                "client_id": {"type": "string"},
                "client_secret": {"type": "string", "airbyte_secret": true},
                "refresh_token": {"type": "string", "airbyte_secret": true},
                "unused": {"type": "string", "airbyte_secret": true}
            }, "required": ["refresh_token"]}]}
        }}}
    });
    let text = "config['credentials']['client_id'] config[\"credentials\"][\"client_secret\"]";
    let documents = documents("demo", &manifest, text);
    let secrets = documents.connection["secrets"].as_object().unwrap();
    // Required, or read by the manifest: a reference; neither: none.
    assert!(secrets.contains_key("credentials.refresh_token"));
    assert!(secrets.contains_key("credentials.client_secret"));
    assert!(!secrets.contains_key("credentials.unused"));
    // A plain leaf the manifest reads is a literal in the config.
    assert!(documents.connection["config"]["credentials"]["client_id"].is_string());
}

#[test]
fn an_option_named_like_a_date_is_written_in_the_manifests_format() {
    let manifest = json!({
        "streams": [{"type": "DeclarativeStream", "name": "s"}],
        "spec": {"connection_specification": {"properties": {
            "start_date": {"type": "string"},
            "note": {"type": "string"}
        }}}
    });
    let text = "datetime_format: \"%Y-%m-%d %H:%M:%S\"\n config['start_date'] config['note']";
    let config = &documents("demo", &manifest, text).connection["config"];
    assert_eq!(config["start_date"], json!("2026-01-01 00:00:00"));
    // A key that is not a date keeps the placeholder.
    assert_eq!(config["note"], json!("a,b"));
    // With no format declared, the ISO form.
    let config = &documents("demo", &manifest, "config['start_date']").connection["config"];
    assert_eq!(config["start_date"], json!("2026-01-01T00:00:00Z"));
}

#[test]
fn a_secret_a_jwt_authenticator_signs_with_resolves_to_a_private_key() {
    // app-store-connect signs an ES256 token with `config['secret_key']`. The smoke's stand-in
    // secret text is not a key, so the signing step failed before the first request.
    let manifest = json!({
        "streams": [{"type": "DeclarativeStream", "name": "s", "retriever": {"requester": {
            "authenticator": {
                "type": "JwtAuthenticator", "algorithm": "ES256",
                "secret_key": "{{ config['secret_key'] }}",
                "jwt_payload": {"iss": "{{ config['iss'] }}"}
            }
        }}}],
        "spec": {"connection_specification": {"properties": {
            "secret_key": {"type": "string", "airbyte_secret": true},
            "other": {"type": "string", "airbyte_secret": true}
        }}}
    });
    let connection = json!({"secrets": {
        "secret_key": "projects/p/secrets/key/versions/1",
        "other": "projects/p/secrets/other/versions/1"
    }});
    let values = secret_values(&manifest, &connection);
    let key = &values["projects/p/secrets/key/versions/1"];
    assert!(key.starts_with("-----BEGIN PRIVATE KEY-----"), "{key}");
    // A secret the authenticator does not sign with keeps its plain stand-in.
    assert!(!values["projects/p/secrets/other/versions/1"].contains("PRIVATE KEY"));
    // An RSA algorithm gets an RSA key, which is longer than the P-256 one.
    let mut rsa = manifest.clone();
    rsa["streams"][0]["retriever"]["requester"]["authenticator"]["algorithm"] = json!("RS256");
    let rsa_key = &secret_values(&rsa, &connection)["projects/p/secrets/key/versions/1"];
    assert!(
        rsa_key.len() > key.len() * 3,
        "{} {}",
        rsa_key.len(),
        key.len()
    );
}

#[test]
fn a_numeric_date_option_is_the_epoch_of_the_manifests_format_not_the_specs_old_example() {
    // mailersend's spec gives `123131321` (1973) as the example of a `%s` start date; with a
    // one-day step that is some 17,000 windows, past the run's request budget, so the smoke
    // never sent a request.
    let manifest = json!({
        "streams": [{"type": "DeclarativeStream", "name": "s"}],
        "spec": {"connection_specification": {
            "required": ["start_date"],
            "properties": {
                "start_date": {"type": "number", "examples": [123131321]}
            }
        }}
    });
    let text = "datetime_format: \"%s\"\n config['start_date']";
    let config = &documents("demo", &manifest, text).connection["config"];
    assert_eq!(config["start_date"], json!(1_767_225_600_i64));
    // A manifest that declares no epoch format keeps the spec's own example.
    let config = &documents("demo", &manifest, "config['start_date']").connection["config"];
    assert_eq!(config["start_date"], json!(123_131_321));
    // The same option when the spec does not require it, as mailersend's does not.
    let optional = json!({
        "streams": [{"type": "DeclarativeStream", "name": "s"}],
        "spec": {"connection_specification": {"properties": {
            "start_date": {"type": "number", "examples": [123131321]}
        }}}
    });
    let config = &documents("demo", &optional, text).connection["config"];
    assert_eq!(config["start_date"], json!(1_767_225_600_i64));
}

#[test]
fn an_option_read_only_with_a_fallback_is_left_absent() {
    let manifest = json!({
        "streams": [{"type": "DeclarativeStream", "name": "s"}],
        "spec": {"connection_specification": {"properties": {
            "end_date": {"type": "string"},
            "start_date": {"type": "string"}
        }}}
    });
    let text = "config['end_date'] or  (today) config.get('end_date') or x config['start_date']";
    let config = &documents("demo", &manifest, text).connection["config"];
    assert!(config.get("end_date").is_none(), "{config}");
    // A plain read of the same key still gets a value, and so does a key read both ways.
    assert!(config.get("start_date").is_some());
    let text = "config['end_date'] or x config['end_date']";
    let config = &documents("demo", &manifest, text).connection["config"];
    assert!(config.get("end_date").is_some(), "{config}");
}

#[test]
fn a_connection_carries_dummy_options_and_secret_references_from_the_spec() {
    let text = "config['limit'] config['site']";
    let documents = documents("demo", &manifest(), text);
    let connection = &documents.connection;
    // The first stream that has a cursor wins, and a followed reference names itself.
    assert_eq!(
        connection["streams"][0],
        json!({"name": "events", "sync_mode": "incremental"})
    );
    let config = &connection["config"];
    assert_eq!(config["start_date"], "2026-01-01T00:00:00Z");
    assert_eq!(config["base_url"], "https://example.invalid");
    assert_eq!(config["credentials"], json!({"auth_type": "Client"}));
    assert_eq!(
        config["limit"], 50,
        "an optional option the manifest reads takes its default"
    );
    let secrets = &connection["secrets"];
    assert_eq!(
        secrets["api_key"],
        "projects/runnel-corpus/secrets/demo-api_key/versions/1"
    );
    assert_eq!(
        secrets["credentials.client_secret"],
        "projects/runnel-corpus/secrets/demo-credentials-client_secret/versions/1"
    );
    assert_eq!(documents.destination["prefix"], "c/demo");
}

#[test]
fn a_secret_in_a_path_is_a_reference_and_one_in_a_host_is_an_identifier() {
    let secret_option = |reader: &str| {
        let mut manifest = manifest();
        manifest["spec"]["connection_specification"]["required"] = json!(["account_token"]);
        manifest["spec"]["connection_specification"]["properties"] =
            json!({"account_token": {"type": "string", "airbyte_secret": true}});
        manifest["definitions"]["requester"] = json!({reader: if reader == "path" {
            "accounts/{{ config['account_token'] }}".to_owned()
        } else {
            "https://{{ config['account_token'] }}.example.invalid/api".to_owned()
        }});
        documents("demo", &manifest, "")
    };
    // After a literal host, in `url` or `url_base`, it is a path too (feishu).
    let mut manifest = manifest();
    manifest["spec"]["connection_specification"]["required"] = json!(["account_token"]);
    manifest["spec"]["connection_specification"]["properties"] =
        json!({"account_token": {"type": "string", "airbyte_secret": true}});
    manifest["definitions"]["requester"] =
        json!({"url": "https://api.example.invalid/v1/{{ config['account_token'] }}/rows"});
    let after_host = documents("demo", &manifest, "");
    assert!(after_host.connection["secrets"]["account_token"].is_string());
    // In a path the spec's `airbyte_secret` is honored (the owner allowed it there).
    let in_path = secret_option("path");
    assert_eq!(
        in_path.connection["secrets"]["account_token"],
        "projects/runnel-corpus/secrets/demo-account_token/versions/1"
    );
    assert!(in_path.connection["config"].get("account_token").is_none());
    // In the host of `url` or `url_base` it stays an identifier: a secret cannot name the host.
    for host in ["url", "url_base"] {
        let documents = secret_option(host);
        assert!(documents.connection.get("secrets").is_none(), "{host}");
        assert_eq!(
            documents.connection["config"]["account_token"], "dummy",
            "{host}"
        );
    }
}

#[test]
fn an_optional_credential_read_as_an_attribute_is_a_secret_reference() {
    let mut manifest = manifest();
    manifest["spec"]["connection_specification"]["required"] = json!([]);
    manifest["spec"]["connection_specification"]["properties"] =
        json!({"api_key": {"type": "string"}});
    let documents = documents("demo", &manifest, "Token token={{ config.api_key }}");
    assert_eq!(
        documents.connection["secrets"]["api_key"],
        "projects/runnel-corpus/secrets/demo-api_key/versions/1"
    );
    assert!(documents.connection["config"].get("api_key").is_none());
}

#[test]
fn an_optional_number_the_manifest_indexes_is_supplied() {
    let mut manifest = manifest();
    manifest["spec"]["connection_specification"]["required"] = json!([]);
    manifest["spec"]["connection_specification"]["properties"] = json!({
        "start_date": {"type": "number"},
        "unused": {"type": "number"}
    });
    let documents = documents(
        "demo",
        &manifest,
        "datetime: \"{{ config['start_date'] }}\"",
    );
    assert_eq!(documents.connection["config"]["start_date"], 1);
    assert!(documents.connection["config"].get("unused").is_none());
}

#[test]
fn an_example_written_as_a_date_template_is_not_used_as_the_value() {
    let mut manifest = manifest();
    manifest["spec"]["connection_specification"]["required"] = json!(["a", "b", "c"]);
    manifest["spec"]["connection_specification"]["properties"] = json!({
        "a": {"type": "string", "examples": ["YYYY-MM-DD"]},
        "b": {"type": "string", "examples": ["YYYY-MM-DDTHH:mm:ssZ"]},
        "c": {"type": "string", "examples": ["2024-05-06"]}
    });
    let config = documents("demo", &manifest, "").connection["config"].clone();
    assert_eq!(config["a"], "2026-01-01");
    assert_eq!(config["b"], "2026-01-01T00:00:00Z");
    assert_eq!(config["c"], "2024-05-06", "a real example is kept");
}

#[test]
fn a_dummy_value_follows_the_format_and_the_pattern_of_its_option() {
    let mut manifest = manifest();
    manifest["spec"]["connection_specification"]["required"] = json!(["d", "t", "p", "n"]);
    manifest["spec"]["connection_specification"]["properties"] = json!({
        "d": {"type": "string", "format": "date", "pattern": "^[0-9]{4}-[0-9]{2}-[0-9]{2}$"},
        "t": {"type": "string", "format": "date-time"},
        "p": {"type": "string", "pattern": "^[0-9]+$"},
        "n": {"type": "string", "format": "date"}
    });
    let config = documents("demo", &manifest, "").connection["config"].clone();
    assert_eq!(config["d"], "2026-01-01");
    assert_eq!(config["t"], "2026-01-01T00:00:00Z");
    assert_eq!(config["p"], "1700000000");
    assert_eq!(
        config["n"], "2026-01-01",
        "a date is a date and not a date and time"
    );
}

#[test]
fn a_config_the_spec_refuses_is_reported_by_pointer_and_a_missing_secret_is_not() {
    let manifest = json!({"spec": {"connection_specification": {
        "type": "object",
        "required": ["token", "batch"],
        "properties": {
            "token": {"type": "string", "airbyte_secret": true},
            "batch": {"type": "integer", "maximum": 10}
        }
    }}});
    let connection = |batch: i64| {
        json!({
            "config": {"batch": batch},
            "secrets": {"token": "projects/p/secrets/s/versions/1"}
        })
    };
    assert_eq!(config_problem(&manifest, &connection(5)), None);
    assert_eq!(
        config_problem(&manifest, &connection(50)),
        Some("/batch".to_owned())
    );
}

#[test]
fn a_dummy_value_has_the_declared_type_and_pattern_whatever_the_example_says() {
    let mut manifest = manifest();
    manifest["spec"]["connection_specification"]["required"] =
        json!(["s", "i", "n", "l", "d", "p"]);
    manifest["spec"]["connection_specification"]["properties"] = json!({
        "s": {"type": "string", "examples": [550]},
        "i": {"type": "integer", "examples": ["17"]},
        "n": {"type": "number", "default": "1000"},
        "l": {"type": "array", "examples": ["a"]},
        "d": {"type": "string", "examples": ["dd/mm/YYYY HH:MM"],
              "pattern": "^[0-9]{2}/[0-9]{2}/[0-9]{4} [0-9]{2}:[0-9]{2}$"},
        "p": {"type": "string", "pattern": "^[0-9]{2}-[0-9]{2}-[0-9]{4}$"}
    });
    let config = documents("demo", &manifest, "").connection["config"].clone();
    assert_eq!(config["s"], "550");
    assert_eq!(config["i"], 17);
    assert_eq!(config["n"], 1000.0);
    assert_eq!(config["l"], json!(["a"]));
    assert_eq!(config["d"], "01/01/2026 00:00");
    assert_eq!(config["p"], "01-01-2026");
    assert_eq!(config_problem(&manifest, &json!({"config": config})), None);
}

#[test]
fn a_manifest_with_no_streams_selects_a_placeholder() {
    let documents = documents("demo", &json!({"spec": {}}), "");
    assert_eq!(documents.connection["streams"][0]["name"], "UNKNOWN");
    assert_eq!(
        documents.connection["streams"][0]["sync_mode"],
        "full_refresh"
    );
}

#[test]
fn the_connection_document_holds_each_field_once_in_its_blocks() {
    let documents = documents("demo", &manifest(), "config['site'] config['limit']");
    let connection = connection_document("demo", &documents);
    assert_eq!(connection["api_version"], "runnel/v1");
    assert_eq!(connection["kind"], "connection");
    assert_eq!(connection["id"], "demo");
    assert_eq!(connection["source"]["manifest"], "demo");
    assert_eq!(
        connection["source"]["config"],
        documents.connection["config"]
    );
    assert_eq!(
        connection["source"]["secrets"],
        documents.connection["secrets"]
    );
    assert_eq!(connection["streams"], documents.connection["streams"]);
    assert!(connection.get("config").is_none());
    assert!(connection.get("secrets").is_none());
    assert_eq!(
        connection["output"],
        json!({
            "write_mode": "append",
            "schema": documents.destination["schema"],
            "prefix": "c/demo"
        })
    );
    assert_eq!(connection["destination"]["manifest"], "gcs");
    assert_eq!(
        connection["destination"]["config"],
        json!({"bucket": "runnel-fixture", "format": "avro"})
    );
    assert!(connection["destination"].get("prefix").is_none());
    assert!(connection["destination"].get("write_mode").is_none());
    assert!(connection["destination"].get("schema").is_none());
}

use super::*;
use serde_json::json;

#[test]
fn owned_destination_fields_are_the_connection_side_of_the_split() {
    assert!(CONNECTION_OWNED_DESTINATION_FIELDS.contains(&"write_mode"));
    assert!(!CONNECTION_OWNED_DESTINATION_FIELDS.contains(&"bucket"));
    assert!(!CONNECTION_OWNED_DESTINATION_FIELDS.contains(&"field_mappings"));
}

/// A Connection with both blocks, with `extra` merged over its top-level fields.
fn connection_document(extra: serde_json::Value) -> serde_json::Value {
    let mut connection = json!({
        "api_version": "runnel/v1",
        "kind": "connection",
        "id": "one",
        "source": {"manifest": "items-api"},
        "destination": {"manifest": "gcs", "config": {"bucket": "example", "format": "parquet"}},
        "streams": [{"name": "items", "sync_mode": "full_refresh"}],
    });
    for (key, value) in extra.as_object().expect("an object") {
        connection[key] = value.clone();
    }
    connection
}

/// The code and path of every error the check of `connection` finds.
fn block_errors(connection: &serde_json::Value) -> Vec<(&'static str, String)> {
    check_connection_blocks(connection)
        .err()
        .unwrap_or_default()
        .into_iter()
        .map(|error| (error.code, error.path))
        .collect()
}

#[test]
fn events_is_connection_output_not_a_destination_field() {
    assert!(CONNECTION_OWNED_DESTINATION_FIELDS.contains(&"events"));
    let events = json!({
        "topic": "projects/example/topics/events",
        "source": "urn:runnel:example:connections:one",
        "key": "{{ record['id'] }}"
    });
    let mut misplaced = connection_document(json!({}));
    misplaced["destination"]["config"]["events"] = events.clone();
    assert_eq!(
        block_errors(&misplaced),
        [(
            "RNL-DOCUMENT-FIELD-MISPLACED",
            "/destination/config/events".to_owned()
        )]
    );

    let connection =
        connection_document(json!({"output": {"write_mode": "append", "events": events}}));
    assert_eq!(block_errors(&connection), []);
}

#[test]
fn kind_is_read_only_from_the_declared_value() {
    assert_eq!(
        document_kind(&json!({"kind":"connection"})),
        Some(DocumentKind::Connection)
    );
    assert_eq!(document_kind(&json!({"kind":"unknown"})), None);
    assert_eq!(document_kind(&json!({})), None);
}

/// The errors of a Connection whose `source` block holds `extra` beside its manifest id.
fn source_errors(extra: serde_json::Value) -> Vec<(&'static str, String)> {
    let mut connection = connection_document(json!({}));
    for (key, value) in extra.as_object().expect("an object") {
        connection["source"][key] = value.clone();
    }
    block_errors(&connection)
}

#[test]
fn a_source_block_takes_secrets_and_network_and_none_of_the_names_they_replaced() {
    assert!(
        source_errors(json!({
            "secrets": {"api_key": "env:API_KEY"},
            "network": {"allow_hosts": ["intranet.example.com"]},
        }))
        .is_empty()
    );
    for removed in [
        "adapter",
        "secret_references",
        "egress_allow_hosts",
        "insecure_http_hosts",
        "extra_ca_file",
        "client_certificate",
    ] {
        assert_eq!(
            source_errors(json!({ removed: "value" })),
            [("RNL-DOCUMENT-UNKNOWN-FIELD", format!("/source/{removed}"))],
            "{removed}"
        );
    }
}

/// The manifest's kind selects the source type; the block has no field for it.
#[test]
fn the_source_block_names_no_type() {
    assert!(source_errors(json!({})).is_empty());
    for written in [json!("api"), json!("airbyte_manifest"), json!(7)] {
        assert_eq!(
            source_errors(json!({"type": written})),
            [("RNL-DOCUMENT-UNKNOWN-FIELD", "/source/type".to_owned())]
        );
    }
}

#[test]
fn the_network_rules_exist_only_in_the_source_block() {
    let connection = |extra: serde_json::Value| block_errors(&connection_document(extra));
    for outside in [
        json!({"network": {"allow_hosts": ["intranet.example.com"]}}),
        json!({"secrets": {"api_key": "env:API_KEY"}}),
    ] {
        let name = outside.as_object().unwrap().keys().next().unwrap().clone();
        assert_eq!(
            connection(outside),
            [("RNL-DOCUMENT-UNKNOWN-FIELD", format!("/{name}"))]
        );
    }
    for removed in [
        "egress_allow_hosts",
        "insecure_http_hosts",
        "extra_ca_file",
        "client_certificate",
        "secret_references",
    ] {
        assert_eq!(
            connection(json!({ removed: ["value"] })),
            [("RNL-DOCUMENT-UNKNOWN-FIELD", format!("/{removed}"))],
            "{removed}"
        );
    }

    // The merged connection carries the source block's values unchanged.
    let network = json!({"allow_hosts": ["intranet.example.com"], "client_certificate": "pem"});
    let merged = merged_connection(
        &json!({"id": "one"}),
        &json!({"manifest": "items-api", "network": network.clone(), "secrets": {"pem": "env:PEM"}}),
    );
    assert_eq!(merged["network"], network);
    assert_eq!(merged["secrets"], json!({"pem": "env:PEM"}));
}

/// The blocks of a Connection merge into the two values the rest of the loader reads: a secret, a
/// network block, a budget group, per-stream output fields and the output block each land where
/// the three retired documents put them (the migration guarantee of the design, section E).
#[test]
fn blocks_merge_into_the_connection_and_destination_values() {
    let streams = json!([{
        "name": "tickets", "sync_mode": "incremental", "write_mode": "append_deduped",
        "schema": {"type": "object", "properties": {"id": {"type": "string"}}},
    }]);
    let output = json!({"table_prefix": "tickets", "write_mode": "append"});
    let new_connection = json!({
        "api_version": "runnel/v1", "kind": "connection", "id": "tickets-pg",
        "source": {
            "manifest": "tickets",
            "config": {"start_date": "2026-01-01"},
            "secrets": {"api_key": "env:TICKETS_API_KEY"},
            "network": {"allow_hosts": ["api.example.com"]},
            "budget_group": "tickets",
        },
        "destination": {
            "manifest": "postgres",
            "config": {"host": "db.example.internal", "port": 5432},
            "secrets": {"password_secret": "env:PG_PASSWORD"},
        },
        "streams": streams, "output": output, "schedule": "0 * * * *",
    });
    let ids = check_connection_blocks(&new_connection).unwrap();
    assert_eq!(
        (ids.source.as_str(), ids.destination.as_deref()),
        ("tickets", Some("postgres"))
    );
    let new = merge_connection_blocks(&new_connection, "postgres");
    assert_eq!(
        new.connection,
        json!({
            "id": "tickets-pg",
            "streams": [{"name": "tickets", "sync_mode": "incremental"}],
            "schedule": "0 * * * *",
            "config": {"start_date": "2026-01-01"},
            "secrets": {"api_key": "env:TICKETS_API_KEY"},
            "network": {"allow_hosts": ["api.example.com"]},
            "budget_group": "tickets",
        })
    );
    assert_eq!(
        new.destination,
        json!({
            "type": "postgres",
            "host": "db.example.internal", "port": 5432, "password_secret": "env:PG_PASSWORD",
            "table_prefix": "tickets", "write_mode": "append",
            "stream_schemas": {
                "tickets": {"type": "object", "properties": {"id": {"type": "string"}}}
            },
            "stream_overrides": {"tickets": {"write_mode": "append_deduped"}},
        })
    );
    assert_eq!(
        destination_secret_names(&new_connection),
        ["password_secret"]
    );
}

/// A file name where a block belongs is the link of the retired three-document form.
#[test]
fn a_linked_document_is_refused_as_the_retired_form() {
    for (links, paths) in [
        (json!({"destination": "d.yaml"}), vec!["/destination"]),
        (json!({"source": "s.yaml"}), vec!["/source"]),
        (
            json!({"source": "s.yaml", "destination": "d.yaml"}),
            vec!["/source", "/destination"],
        ),
    ] {
        let errors = check_connection_blocks(&connection_document(links)).unwrap_err();
        let found: Vec<(&str, &str)> = errors
            .iter()
            .map(|error| (error.code, error.path.as_str()))
            .collect();
        let expected: Vec<(&str, &str)> = paths
            .into_iter()
            .map(|path| ("RNL-DOCUMENT-KIND-RETIRED", path))
            .collect();
        assert_eq!(found, expected);
        assert!(errors[0].message.contains("runnel connection create"));
    }
}

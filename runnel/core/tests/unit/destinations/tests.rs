use super::*;

// Historical unit fixtures use this type spelling. Production starts with
// an empty registry and has no implicit provider adapter.
pub(super) fn registry() -> RwLock<Registry> {
    let mut registry = Registry::empty();
    registry.entries.push(Arc::new(DestinationRegistration {
        destination_type: "gcs",
        contract: Arc::new(ObjectDestinationContract::new("gcs").with_uri_prefix("gs://")),
        flags: DestinationFlags {
            retries_expired_runs: true,
            ..DestinationFlags::default()
        },
        terminal_records: None,
    }));
    refresh_unsupported_message(&mut registry);
    RwLock::new(registry)
}

struct Contract;
impl DestinationContract for Contract {
    fn allowed_fields(&self) -> &'static [&'static str] {
        &["type"]
    }
    fn validate(&self, _: &Value, _: &[StreamSelection]) -> Vec<Diagnostic> {
        Vec::new()
    }
    fn load(&self, _: &Value) -> Result<Arc<dyn LoadedDestination>, Diagnostic> {
        Err(Diagnostic {
            http_error: None,
            code: "RNL-TEST",
            document: "destination",
            path: "".into(),
            message: "test",
        })
    }
}

#[test]
fn built_in_destination_spec_reports_the_validated_configuration_contract() {
    let spec = specification("gcs").unwrap();
    let schema = &spec["connection_specification"];
    assert_eq!(schema["type"], "object");
    assert_eq!(schema["additionalProperties"], false);
    assert_eq!(
        schema["properties"]["format"]["enum"],
        serde_json::json!(["avro", "parquet", "csv", "orc", "jsonl"])
    );
    assert_eq!(schema["properties"]["prefix"]["default"], "");
    assert!(
        schema["required"]
            .as_array()
            .unwrap()
            .contains(&serde_json::json!("schema"))
    );
    let validator = jsonschema::validator_for(schema).unwrap();
    assert!(validator.is_valid(&serde_json::json!({
        "type":"gcs","bucket":"runnel-test-bucket","format":"avro",
        "write_mode":"append","schema":{"type":"object"}
    })));
    assert!(!validator.is_valid(&serde_json::json!({
        "type":"gcs","bucket":"runnel-test-bucket","format":"avro",
        "write_mode":"append"
    })));
    assert!(specification("not-compiled").is_none());
}

fn registration(kind: &'static str) -> DestinationRegistration {
    DestinationRegistration {
        destination_type: kind,
        contract: Arc::new(Contract),
        flags: DestinationFlags::default(),
        terminal_records: None,
    }
}

#[test]
fn registry_recognizes_a_registered_destination_adapter() {
    assert_eq!(register(registration("registry-test")), Ok(true));
    assert_eq!(
        register(registration("registry-test")),
        Ok(false),
        "registration is idempotent per destination type"
    );
    assert_eq!(
        register(registration("gcs")),
        Ok(false),
        "every destination uses first-registration-wins"
    );
    assert_eq!(
        register(registration("")),
        Err(RegistrationError::EmptyType)
    );
    let message = unsupported_message();
    assert!(message.contains("gcs"));
    assert!(message.contains("registry-test"));
    assert_eq!(flags("registry-test"), Some(DestinationFlags::default()));
    assert_eq!(flags("unregistered"), None);
}

#[test]
fn a_destination_declared_not_compiled_reports_its_feature() {
    assert_eq!(
        register_not_compiled("absent-test", "absent-feature", Some("absent-test-commits")),
        Ok(true)
    );
    assert_eq!(
        register_not_compiled("absent-test", "other-feature", None),
        Ok(false),
        "the first declaration wins"
    );
    assert_eq!(
        register_not_compiled("", "absent-feature", None),
        Err(RegistrationError::EmptyType)
    );
    assert_eq!(
        register_not_compiled(
            "absent-other",
            "absent-feature",
            Some("absent-test-commits")
        ),
        Err(RegistrationError::PrefixTaken)
    );
    assert_eq!(
        register_not_compiled("absent-other", "absent-feature", Some("commits")),
        Err(RegistrationError::ReservedPrefix)
    );
    assert_eq!(
        register(registration("absent-test")),
        Err(RegistrationError::NotCompiled),
        "a type declared not compiled cannot be registered afterwards"
    );
    assert!(registered("absent-test").is_none());
    assert_eq!(register(registration("compiled-test")), Ok(true));
    assert_eq!(
        register_not_compiled("compiled-test", "compiled-feature", None),
        Err(RegistrationError::Compiled)
    );

    let expected_message = "Destination type absent-test is not compiled into this build; rebuild with the Cargo feature `absent-feature`.";
    assert_eq!(not_compiled("absent-test"), Some(expected_message));
    assert_eq!(
        not_compiled_prefix("absent-test-commits"),
        Some(expected_message)
    );
    assert_eq!(not_compiled("compiled-test"), None);
    assert_eq!(not_compiled_prefix("commits"), None);
    assert!(!unsupported_message().contains("absent-test"));
}

#[test]
fn supported_type_messages_list_only_compiled_types() {
    assert_eq!(
        supported_types_message(&[]),
        "No destination type is compiled into this build."
    );
    assert_eq!(
        supported_types_message(&["gcs"]),
        "Destination type must be gcs."
    );
    assert_eq!(
        supported_types_message(&["gcs", "a"]),
        "Destination type must be gcs or a."
    );
    assert_eq!(
        supported_types_message(&["gcs", "a", "b"]),
        "Destination type must be gcs, a, or b."
    );
    assert_eq!(
        supported_types_message(&["a", "b"]),
        "Destination type must be a or b."
    );
}

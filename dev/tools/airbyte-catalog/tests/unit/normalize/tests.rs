use super::*;

#[test]
fn planned_declarative_source_points_to_current_compatibility_matrix() {
    let variant = normalize_variant(&json!({
        "name": "Fixture", "language": "manifest-only", "sourceType": "api"
    }))
    .unwrap();
    let variants = BTreeMap::from([("fixture".to_owned(), variant)]);
    let (_, reason, _, evidence) = disposition("source", &variants);
    assert_eq!(reason, "RNL-CATALOG-NO-CONNECTOR-SPECIFIC-CONFORMANCE");
    assert_eq!(evidence, ["docs/compatibility/airbyte-cdk-v7.45.0.md"]);
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../..")
        .join(&evidence[0]);
    assert!(path.is_file());
}

#[test]
fn schema_inventory_preserves_required_nested_and_secret_field_contracts() {
    let row = json!({
        "name": "Fixture",
        "language": "manifest-only",
        "spec": {
            "connectionSpecification": {
                "type": "object",
                "required": ["tenant_id"],
                "properties": {
                    "tenant_id": {"type": "string", "minLength": 1},
                    "options": {
                        "type": "object",
                        "properties": {"mode": {"type": "string", "enum": ["safe", "fast"]}}
                    },
                    "api_key": {
                        "type": "string", "airbyte_secret": true,
                        "default": "must-not-be-published"
                    }
                }
            }
        }
    });

    let variant = normalize_variant(&row).unwrap();
    let contract = variant.config;
    let required = contract
        .fields
        .iter()
        .find(|field| field.path == "tenant_id")
        .unwrap();
    let optional = contract
        .fields
        .iter()
        .find(|field| field.path == "options.mode")
        .unwrap();
    let secret = contract
        .fields
        .iter()
        .find(|field| field.path == "api_key")
        .unwrap();
    assert!(required.required);
    assert!(!optional.required);
    assert!(optional.enum_values.contains(&json!("safe")));
    assert!(secret.secret);
    assert!(!secret.constraints.contains_key("default"));
    assert_eq!(contract.secret_paths, vec!["api_key"]);
    assert!(
        !serde_json::to_string(&contract)
            .unwrap()
            .contains("must-not-be-published")
    );
}

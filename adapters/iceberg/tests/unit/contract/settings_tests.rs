use super::*;
use serde_json::json;

fn document() -> Value {
    json!({
        "bucket": "warehouse-bucket",
        "schema": {"type": "object"},
        "write_mode": "overwrite",
        "iceberg": {
            "catalog": {
                "type": "biglake",
                "uri": "https://biglake.googleapis.com/iceberg/v1/restcatalog",
                "warehouse": "bl://projects/p/catalogs/c"
            },
            "namespace": "raw",
            "table": "example_records"
        }
    })
}

#[test]
fn settings_read_the_declared_values() {
    let settings = TableSettings::from_destination(&document()).unwrap();
    assert_eq!(settings.bucket, "warehouse-bucket");
    assert_eq!(
        settings.catalog,
        CatalogSettings::BigLake {
            uri: "https://biglake.googleapis.com/iceberg/v1/restcatalog".to_owned(),
            warehouse: "bl://projects/p/catalogs/c".to_owned(),
        }
    );
    assert_eq!(settings.namespace, "raw");
    assert_eq!(settings.table, "example_records");
    assert_eq!(settings.table_location, None);
    assert_eq!(settings.schema, json!({"type": "object"}));
    assert_eq!(settings.write_mode, "overwrite");
}

#[test]
fn settings_read_a_rest_catalog_with_its_auth_and_optional_warehouse() {
    let mut doc = document();
    doc["iceberg"]["catalog"] = json!({
        "type": "rest",
        "uri": "https://catalog.example.com/api/catalog",
        "auth": {"type": "oauth2", "scope": "catalog:read", "token_uri": "https://auth.example.com/token"},
        "credentials_ref": "projects/p/secrets/s/versions/latest"
    });
    doc["iceberg"]["table_location"] = json!("gs://warehouse-bucket/tables/example_records");
    let settings = TableSettings::from_destination(&doc).unwrap();
    assert_eq!(
        settings.catalog,
        CatalogSettings::Rest {
            uri: "https://catalog.example.com/api/catalog".to_owned(),
            warehouse: None,
            auth: RestAuth::OAuth2 {
                credentials_ref: "projects/p/secrets/s/versions/latest".to_owned(),
                scope: Some("catalog:read".to_owned()),
                token_uri: Some("https://auth.example.com/token".to_owned()),
            },
        }
    );
    assert_eq!(
        settings.table_location.as_deref(),
        Some("gs://warehouse-bucket/tables/example_records")
    );
}

#[test]
fn settings_default_a_rest_catalog_to_no_auth() {
    let mut doc = document();
    doc["iceberg"]["catalog"] =
        json!({"type": "rest", "uri": "https://catalog.example.com/api/catalog"});
    let settings = TableSettings::from_destination(&doc).unwrap();
    assert!(matches!(
        settings.catalog,
        CatalogSettings::Rest {
            auth: RestAuth::None,
            ..
        }
    ));
}

#[test]
fn settings_default_the_write_mode_and_name_a_missing_pointer() {
    let mut doc = document();
    doc.as_object_mut().unwrap().remove("write_mode");
    let settings = TableSettings::from_destination(&doc).unwrap();
    assert_eq!(settings.write_mode, "append");
    let mut no_bucket = document();
    no_bucket.as_object_mut().unwrap().remove("bucket");
    let error = TableSettings::from_destination(&no_bucket).err();
    assert_eq!(error.as_deref(), Some("/bucket missing"));
    let mut no_schema = document();
    no_schema.as_object_mut().unwrap().remove("schema");
    let error = TableSettings::from_destination(&no_schema).err();
    assert_eq!(error.as_deref(), Some("schema missing"));
}

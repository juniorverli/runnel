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
                client_auth: ClientAuth::Body,
            },
            allow_insecure_loopback: false,
        }
    );
    assert_eq!(
        settings.table_location.as_deref(),
        Some("gs://warehouse-bucket/tables/example_records")
    );
}

#[test]
fn settings_read_basic_client_auth_for_oauth2() {
    let mut doc = document();
    doc["iceberg"]["catalog"] = json!({
        "type": "rest",
        "uri": "https://catalog.example.com/api/catalog",
        "auth": {"type": "oauth2", "client_auth": "basic"},
        "credentials_ref": "projects/p/secrets/s/versions/latest"
    });
    doc["iceberg"]["table_location"] = json!("gs://warehouse-bucket/tables/example_records");
    let settings = TableSettings::from_destination(&doc).unwrap();
    let CatalogSettings::Rest { auth, .. } = settings.catalog else {
        panic!("a rest catalog");
    };
    assert_eq!(
        auth,
        RestAuth::OAuth2 {
            credentials_ref: "projects/p/secrets/s/versions/latest".to_owned(),
            scope: None,
            token_uri: None,
            client_auth: ClientAuth::Basic,
        }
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

#[test]
fn settings_take_the_scheme_from_the_destination_type() {
    use crate::catalog::LocationScheme;
    let mut doc = document();
    doc["type"] = json!("gcs");
    assert_eq!(
        TableSettings::from_destination(&doc).unwrap().scheme,
        LocationScheme::Gs
    );
    doc["type"] = json!("s3");
    assert_eq!(
        TableSettings::from_destination(&doc).unwrap().scheme,
        LocationScheme::S3
    );
}

/// An `azure_blob` destination has a container and a storage account, and no bucket. Its table
/// lives in the authority `CONTAINER@ACCOUNT.dfs.core.windows.net` of an `abfss://` location.
#[test]
fn settings_name_the_container_and_account_of_an_azure_destination() {
    use crate::catalog::LocationScheme;
    let mut doc = document();
    doc.as_object_mut().unwrap().remove("bucket");
    doc["type"] = json!("azure_blob");
    doc["container"] = json!("warehouse");
    doc["account"] = json!("examplestorage");
    let settings = TableSettings::from_destination(&doc).unwrap();
    assert_eq!(settings.scheme, LocationScheme::Abfss);
    assert_eq!(
        settings.bucket,
        "warehouse@examplestorage.dfs.core.windows.net"
    );
    assert_eq!(
        store_namespace(&doc).as_deref(),
        Some("warehouse@examplestorage.dfs.core.windows.net")
    );
    // Neither a missing container nor a missing account leaves a half of the authority.
    for field in ["container", "account"] {
        let mut broken = doc.clone();
        broken.as_object_mut().unwrap().remove(field);
        assert_eq!(
            TableSettings::from_destination(&broken).err().as_deref(),
            Some("/bucket missing")
        );
    }
    // The scheme writes and accepts `abfss` only.
    assert_eq!(LocationScheme::Abfss.name(), "abfss");
    assert_eq!(LocationScheme::Abfss.prefix(), "abfss://");
    assert!(LocationScheme::Abfss.accepts("abfss"));
    for other in ["abfs", "wasbs", "s3", "gs"] {
        assert!(!LocationScheme::Abfss.accepts(other), "{other}");
    }
    assert!(!LocationScheme::S3.accepts("abfss"));
    assert_eq!(
        LocationScheme::for_destination_type("azure_blob"),
        Some(LocationScheme::Abfss)
    );
    // A bucket destination keeps its bucket.
    assert_eq!(
        store_namespace(&document()).as_deref(),
        Some("warehouse-bucket")
    );
}

#[test]
fn settings_read_the_loopback_switch_of_a_rest_catalog() {
    let mut doc = document();
    doc["iceberg"]["catalog"] = json!({
        "type": "rest",
        "uri": "http://127.0.0.1:8181/api/catalog",
        "allow_insecure_loopback": true
    });
    let settings = TableSettings::from_destination(&doc).unwrap();
    assert!(matches!(
        settings.catalog,
        CatalogSettings::Rest {
            allow_insecure_loopback: true,
            ..
        }
    ));
}

#[test]
fn settings_read_a_sigv4_catalog_with_and_without_a_credential_reference() {
    let mut doc = document();
    doc["iceberg"]["catalog"] = json!({
        "type": "rest",
        "uri": "https://glue.us-east-1.amazonaws.com/iceberg",
        "warehouse": "123456789012",
        "auth": {"type": "sigv4", "region": "us-east-1", "service": "glue"}
    });
    let read = |doc: &Value| match TableSettings::from_destination(doc).unwrap().catalog {
        CatalogSettings::Rest { auth, .. } => auth,
        other => panic!("{other:?}"),
    };
    assert_eq!(
        read(&doc),
        RestAuth::SigV4 {
            region: "us-east-1".to_owned(),
            service: "glue".to_owned(),
            credentials_ref: None,
        }
    );
    doc["iceberg"]["catalog"]["credentials_ref"] = json!("projects/p/secrets/s/versions/latest");
    assert_eq!(
        read(&doc),
        RestAuth::SigV4 {
            region: "us-east-1".to_owned(),
            service: "glue".to_owned(),
            credentials_ref: Some("projects/p/secrets/s/versions/latest".to_owned()),
        }
    );
}

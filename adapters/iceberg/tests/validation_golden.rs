//! Pins the diagnostics `table: iceberg` validation reports today, in order, so the rules can move
//! out of the core without one diagnostic changing. Every literal here came from the code before
//! the rules moved. Each check registers the Iceberg table format first, as the composition root does.
use runnel_core::Diagnostic;
use runnel_core::destinations::{DestinationContract, ObjectDestinationContract, StreamSelection};
use serde_json::{Value, json};

fn stream(index: usize) -> StreamSelection {
    StreamSelection {
        index,
        name: Some(format!("stream_{index}")),
        sync_mode: None,
        primary_key: Ok(None),
        cursor: None,
    }
}

/// A complete BigLake Iceberg destination with one selected stream and no diagnostics.
fn iceberg_document() -> Value {
    json!({
        "type": "test-object",
        "bucket": "warehouse-bucket",
        "format": "parquet",
        "write_mode": "append",
        "schema": {"type": "object"},
        "table": "iceberg",
        "iceberg": {
            "catalog": {
                "type": "biglake",
                "uri": "https://biglake.googleapis.com/iceberg/v1/restcatalog",
                "warehouse": "gs://warehouse-bucket/warehouse"
            },
            "namespace": "raw",
            "table": "example_records"
        }
    })
}

/// The `(code, path, message)` triples of the whole destination validation, in returned order.
fn triples(diagnostics: &[Diagnostic]) -> Vec<(&'static str, &str, &'static str)> {
    diagnostics
        .iter()
        .map(|diagnostic| {
            (
                diagnostic.code,
                diagnostic.path.as_str(),
                diagnostic.message,
            )
        })
        .collect()
}

fn assert_pinned(destination: &Value, selected: usize, expected: &[(&str, &str, &str)]) {
    runnel_iceberg::register();
    let streams: Vec<StreamSelection> = (0..selected).map(stream).collect();
    let diagnostics = ObjectDestinationContract::new("test-object").validate(destination, &streams);
    assert_eq!(triples(&diagnostics), expected);
}

#[test]
fn a_valid_iceberg_destination_with_one_stream_reports_nothing() {
    assert_pinned(&iceberg_document(), 1, &[]);
}

#[test]
fn two_selected_streams_refuse_the_iceberg_table() {
    assert_pinned(
        &iceberg_document(),
        2,
        &[(
            "RNL-DESTINATION-ICEBERG-STREAM-COUNT",
            "/streams",
            "An Iceberg table publishes exactly one selected stream in this release.",
        )],
    );
}

#[test]
fn a_stream_template_takes_several_selected_streams() {
    let mut doc = iceberg_document();
    doc["iceberg"]["table"] = json!("ice_{stream}");
    assert_pinned(&doc, 1, &[]);
    assert_pinned(&doc, 2, &[]);
    assert_pinned(&doc, 5, &[]);
}

#[test]
fn a_template_with_no_streams_or_a_wrong_placeholder_is_refused() {
    let mut doc = iceberg_document();
    doc["iceberg"]["table"] = json!("ice_{stream}");
    assert_pinned(
        &doc,
        0,
        &[(
            "RNL-DESTINATION-ICEBERG-STREAM-COUNT",
            "/streams",
            "An Iceberg table publishes exactly one selected stream in this release.",
        )],
    );
    for table in ["ice_{stream}_{stream}", "ice_{streams}", "ice_{stream"] {
        doc["iceberg"]["table"] = json!(table);
        assert_pinned(
            &doc,
            1,
            &[(
                "RNL-DESTINATION-ICEBERG-IDENTIFIER-INVALID",
                "/iceberg/table",
                "An Iceberg table template needs exactly one {stream} placeholder, with letters, digits, underscores or hyphens around it, and at most 128 characters after expansion.",
            )],
        );
    }
}

#[test]
fn avro_format_refuses_the_iceberg_table() {
    let mut doc = iceberg_document();
    doc["format"] = json!("avro");
    assert_pinned(
        &doc,
        1,
        &[(
            "RNL-DESTINATION-ICEBERG-FORMAT-INVALID",
            "/format",
            "An Iceberg table writes Parquet data files.",
        )],
    );
}

#[test]
fn an_unknown_write_mode_is_reported_by_both_rules_iceberg_first() {
    let mut doc = iceberg_document();
    doc["write_mode"] = json!("nope");
    assert_pinned(
        &doc,
        1,
        &[
            (
                "RNL-DESTINATION-ICEBERG-WRITE-MODE-INVALID",
                "/write_mode",
                "An Iceberg table supports append, append_deduped, overwrite and overwrite_deduped.",
            ),
            (
                "RNL-DESTINATION-WRITE-MODE-INVALID",
                "/write_mode",
                "Destination write_mode must be append, overwrite, append_deduped, or overwrite_deduped.",
            ),
        ],
    );
}

#[test]
fn append_deduped_with_deferred_compaction_is_refused_by_both_rules() {
    let mut doc = iceberg_document();
    doc["write_mode"] = json!("append_deduped");
    doc["compact_every_runs"] = json!(2);
    assert_pinned(
        &doc,
        1,
        &[
            (
                "RNL-DESTINATION-ICEBERG-COMPACTION-INVALID",
                "/compact_every_runs",
                "append_deduped on an Iceberg table needs compact_every_runs 1, so each snapshot is duplicate-free.",
            ),
            (
                "RNL-DESTINATION-COMPACTION-INVALID",
                "/compact_every_runs",
                "compact_every_runs must be a whole number from 1 to 1000, with write_mode append_deduped and an incremental stream selected.",
            ),
        ],
    );
}

#[test]
fn append_deduped_without_deferred_compaction_is_accepted() {
    let mut doc = iceberg_document();
    doc["write_mode"] = json!("append_deduped");
    assert_pinned(&doc, 1, &[]);
}

/// A valid top-level date partition is accepted. Each combination the shared rules or the Iceberg
/// rules refuse is pinned with its codes, in order.
#[test]
fn iceberg_date_partitioning_validation() {
    let mut partitioned = iceberg_document();
    partitioned["date_partitioning"] = json!({"source_path": ["x"], "source_type": "date"});
    assert_pinned(&partitioned, 1, &[]);

    // Deferred compaction: the Iceberg rule and the shared date rule both refuse it, after the
    // core's compaction rule.
    let mut deferred = partitioned.clone();
    deferred["write_mode"] = json!("append_deduped");
    deferred["compact_every_runs"] = json!(2);
    assert_pinned(
        &deferred,
        1,
        &[
            (
                "RNL-DESTINATION-ICEBERG-COMPACTION-INVALID",
                "/compact_every_runs",
                "append_deduped on an Iceberg table needs compact_every_runs 1, so each snapshot is duplicate-free.",
            ),
            (
                "RNL-DESTINATION-COMPACTION-INVALID",
                "/compact_every_runs",
                "compact_every_runs must be a whole number from 1 to 1000, with write_mode append_deduped and an incremental stream selected.",
            ),
            (
                "RNL-DESTINATION-DATE-PARTITIONING-INVALID",
                "/stream_overrides",
                "A stream date partition requires run-level publication and immediate compaction without continuation.",
            ),
        ],
    );

    let mut avro = partitioned.clone();
    avro["format"] = json!("avro");
    assert_pinned(
        &avro,
        1,
        &[(
            "RNL-DESTINATION-ICEBERG-FORMAT-INVALID",
            "/format",
            "An Iceberg table writes Parquet data files.",
        )],
    );

    let mut overridden = partitioned.clone();
    overridden["stream_overrides"] =
        json!({"stream_0": {"date_partitioning": {"source_path": ["x"], "source_type": "date"}}});
    assert_pinned(
        &overridden,
        1,
        &[(
            "RNL-DESTINATION-ICEBERG-PARTITIONING-INVALID",
            "/stream_overrides",
            "An Iceberg table takes date_partitioning in the output block only; remove it from the stream.",
        )],
    );
}

#[test]
fn a_missing_iceberg_object_is_refused_and_stops_the_iceberg_checks() {
    let mut doc = iceberg_document();
    doc.as_object_mut().unwrap().remove("iceberg");
    assert_pinned(
        &doc,
        1,
        &[(
            "RNL-DESTINATION-ICEBERG-INVALID",
            "/iceberg",
            "An Iceberg table requires iceberg.catalog, iceberg.namespace and iceberg.table.",
        )],
    );
}

#[test]
fn a_catalog_that_is_not_biglake_is_refused() {
    let mut doc = iceberg_document();
    doc["iceberg"]["catalog"]["type"] = json!("other");
    assert_pinned(
        &doc,
        1,
        &[(
            "RNL-DESTINATION-ICEBERG-CATALOG-INVALID",
            "/iceberg/catalog",
            "The catalog must be biglake with an https uri and a non-empty warehouse.",
        )],
    );
}

#[test]
fn a_catalog_uri_that_is_not_https_is_refused() {
    let mut doc = iceberg_document();
    doc["iceberg"]["catalog"]["uri"] = json!("http://catalog.example");
    assert_pinned(
        &doc,
        1,
        &[(
            "RNL-DESTINATION-ICEBERG-CATALOG-INVALID",
            "/iceberg/catalog",
            "The catalog must be biglake with an https uri and a non-empty warehouse.",
        )],
    );
}

#[test]
fn an_empty_catalog_warehouse_is_refused() {
    let mut doc = iceberg_document();
    doc["iceberg"]["catalog"]["warehouse"] = json!("");
    assert_pinned(
        &doc,
        1,
        &[(
            "RNL-DESTINATION-ICEBERG-CATALOG-INVALID",
            "/iceberg/catalog",
            "The catalog must be biglake with an https uri and a non-empty warehouse.",
        )],
    );
}

#[test]
fn an_empty_namespace_and_a_table_with_a_space_are_both_refused() {
    let mut doc = iceberg_document();
    doc["iceberg"]["namespace"] = json!("");
    doc["iceberg"]["table"] = json!("a b");
    assert_pinned(
        &doc,
        1,
        &[
            (
                "RNL-DESTINATION-ICEBERG-IDENTIFIER-INVALID",
                "/iceberg/namespace",
                "Iceberg namespace and table names must be 1-128 letters, digits, underscores or hyphens.",
            ),
            (
                "RNL-DESTINATION-ICEBERG-IDENTIFIER-INVALID",
                "/iceberg/table",
                "Iceberg namespace and table names must be 1-128 letters, digits, underscores or hyphens.",
            ),
        ],
    );
}

#[test]
fn an_unknown_table_format_is_refused_and_skips_the_iceberg_checks() {
    let mut doc = iceberg_document();
    doc["table"] = json!("delta");
    doc["format"] = json!("avro");
    assert_pinned(
        &doc,
        1,
        &[(
            "RNL-DESTINATION-TABLE-INVALID",
            "/table",
            "Destination table must be files or iceberg.",
        )],
    );
}

#[test]
fn table_files_needs_no_iceberg_settings() {
    let mut doc = iceberg_document();
    doc["table"] = json!("files");
    doc.as_object_mut().unwrap().remove("iceberg");
    assert_pinned(&doc, 1, &[]);
}

#[test]
fn an_absent_table_needs_no_iceberg_settings() {
    let mut doc = iceberg_document();
    doc.as_object_mut().unwrap().remove("table");
    doc.as_object_mut().unwrap().remove("iceberg");
    assert_pinned(&doc, 1, &[]);
}

#[test]
fn a_non_string_table_is_treated_as_absent() {
    let mut doc = iceberg_document();
    doc["table"] = json!(5);
    assert_pinned(&doc, 1, &[]);
}

const CATALOG: &str = "RNL-DESTINATION-ICEBERG-CATALOG-INVALID";
const REST_CATALOG: &str = "A rest catalog needs an https uri of at most 2048 bytes without userinfo, query or fragment, and a non-empty warehouse of at most 2048 bytes when given.";
const CATALOG_PATH: &str = "/iceberg/catalog";
const CREDENTIALS_PATH: &str = "/iceberg/catalog/credentials_ref";
const REFERENCE: &str = "projects/example-project/secrets/iceberg-rest/versions/latest";

/// A complete `rest` destination with no auth: the generic catalog, with an optional warehouse.
fn rest_document(auth: Value, credentials_ref: Option<&str>) -> Value {
    let mut doc = iceberg_document();
    let mut catalog = json!({
        "type": "rest",
        "uri": "https://catalog.example.com/api/catalog",
        "auth": auth,
    });
    if let Some(reference) = credentials_ref {
        catalog["credentials_ref"] = json!(reference);
    }
    doc["iceberg"]["catalog"] = catalog;
    doc
}

#[test]
fn a_catalog_credentials_ref_may_not_name_a_serve_token_variable() {
    for name in runnel_core::secrets::RESERVED_VARIABLES {
        assert_pinned(
            &rest_document(json!({"type": "bearer"}), Some(&format!("env:{name}"))),
            1,
            &[(
                "RNL-SECRET-ENV-RESERVED",
                CREDENTIALS_PATH,
                "A secret given as env: may not name a serve token variable.",
            )],
        );
    }
}

#[test]
fn iceberg_rest_catalog_validation() {
    assert_pinned(&rest_document(json!({"type": "none"}), None), 1, &[]);
    assert_pinned(&rest_document(json!({}), None), 1, &[]);
    assert_pinned(
        &rest_document(json!({"type": "bearer"}), Some(REFERENCE)),
        1,
        &[],
    );
    assert_pinned(
        &rest_document(
            json!({"type": "oauth2", "scope": "catalog:read api.write", "token_uri": "https://auth.example.com/token"}),
            Some(REFERENCE),
        ),
        1,
        &[],
    );
    assert_pinned(
        &rest_document(json!({"type": "none"}), Some(REFERENCE)),
        1,
        &[(
            CATALOG,
            CREDENTIALS_PATH,
            "Catalog auth none takes no credentials_ref.",
        )],
    );
    assert_pinned(
        &rest_document(json!({"type": "bearer"}), None),
        1,
        &[(
            CATALOG,
            CREDENTIALS_PATH,
            "Bearer and oauth2 auth need credentials_ref, a valid secret reference.",
        )],
    );
    let mut userinfo = rest_document(json!({"type": "none"}), None);
    userinfo["iceberg"]["catalog"]["uri"] = json!("https://user@catalog.example.com/api");
    assert_pinned(&userinfo, 1, &[(CATALOG, CATALOG_PATH, REST_CATALOG)]);
    let mut query = rest_document(json!({"type": "none"}), None);
    query["iceberg"]["catalog"]["uri"] = json!("https://catalog.example.com/api?x=1");
    assert_pinned(&query, 1, &[(CATALOG, CATALOG_PATH, REST_CATALOG)]);
    let mut empty_warehouse = rest_document(json!({"type": "none"}), None);
    empty_warehouse["iceberg"]["catalog"]["warehouse"] = json!("  ");
    assert_pinned(
        &empty_warehouse,
        1,
        &[(CATALOG, CATALOG_PATH, REST_CATALOG)],
    );
    assert_pinned(
        &rest_document(json!({"type": "basic"}), None),
        1,
        &[(
            CATALOG,
            CATALOG_PATH,
            "Catalog auth.type must be none, bearer or oauth2.",
        )],
    );
    assert_pinned(
        &rest_document(
            json!({"type": "bearer", "scope": "catalog:read"}),
            Some(REFERENCE),
        ),
        1,
        &[(
            CATALOG,
            CATALOG_PATH,
            "Catalog auth.scope needs oauth2 and 1 to 256 characters of letters, digits, colon, dot, underscore, space or hyphen.",
        )],
    );
    assert_pinned(
        &rest_document(json!({"type": "oauth2", "scope": "a/b"}), Some(REFERENCE)),
        1,
        &[(
            CATALOG,
            CATALOG_PATH,
            "Catalog auth.scope needs oauth2 and 1 to 256 characters of letters, digits, colon, dot, underscore, space or hyphen.",
        )],
    );
    assert_pinned(
        &rest_document(
            json!({"type": "bearer", "token_uri": "https://auth.example.com/token"}),
            Some(REFERENCE),
        ),
        1,
        &[(
            CATALOG,
            CATALOG_PATH,
            "Catalog auth.token_uri needs oauth2 and an https uri without userinfo, query or fragment.",
        )],
    );
    assert_pinned(
        &rest_document(
            json!({"type": "oauth2", "token_uri": "http://auth.example.com/token"}),
            Some(REFERENCE),
        ),
        1,
        &[(
            CATALOG,
            CATALOG_PATH,
            "Catalog auth.token_uri needs oauth2 and an https uri without userinfo, query or fragment.",
        )],
    );
    let mut other_bucket = rest_document(json!({"type": "none"}), None);
    other_bucket["type"] = json!("gcs");
    other_bucket["iceberg"]["table_location"] = json!("gs://other-bucket/tables/x");
    assert_pinned(
        &other_bucket,
        1,
        &[(
            CATALOG,
            "/iceberg/table_location",
            "iceberg.table_location must start with this destination's bucket as gs://<bucket>/, and contain no .. or ?.",
        )],
    );
    let mut traversal = rest_document(json!({"type": "none"}), None);
    traversal["type"] = json!("gcs");
    traversal["iceberg"]["table_location"] = json!("gs://warehouse-bucket/../escape");
    assert_pinned(
        &traversal,
        1,
        &[(
            CATALOG,
            "/iceberg/table_location",
            "iceberg.table_location must start with this destination's bucket as gs://<bucket>/, and contain no .. or ?.",
        )],
    );
    let mut located = rest_document(json!({"type": "bearer"}), Some(REFERENCE));
    located["type"] = json!("gcs");
    located["iceberg"]["table_location"] = json!("gs://warehouse-bucket/tables/example_records");
    assert_pinned(&located, 1, &[]);
}

#[test]
fn iceberg_biglake_validation_unchanged() {
    let mut other_host = iceberg_document();
    other_host["iceberg"]["catalog"]["uri"] = json!("https://catalog.example.com/api/catalog");
    assert_pinned(
        &other_host,
        1,
        &[(
            CATALOG,
            CATALOG_PATH,
            "A biglake catalog uri must be an https URL on biglake.googleapis.com, without userinfo, query or fragment.",
        )],
    );
    let mut userinfo_host = iceberg_document();
    userinfo_host["iceberg"]["catalog"]["uri"] =
        json!("https://biglake.googleapis.com@catalog.example.com/iceberg/v1/restcatalog");
    assert_pinned(
        &userinfo_host,
        1,
        &[(
            CATALOG,
            CATALOG_PATH,
            "A biglake catalog uri must be an https URL on biglake.googleapis.com, without userinfo, query or fragment.",
        )],
    );
    let mut with_auth = iceberg_document();
    with_auth["iceberg"]["catalog"]["auth"] = json!({"type": "bearer"});
    with_auth["iceberg"]["catalog"]["credentials_ref"] = json!(REFERENCE);
    assert_pinned(
        &with_auth,
        1,
        &[(
            CATALOG,
            CATALOG_PATH,
            "A biglake catalog takes no auth or credentials_ref; Google application default credentials authenticate it.",
        )],
    );
    let mut located = iceberg_document();
    located["type"] = json!("gcs");
    located["iceberg"]["table_location"] = json!("gs://warehouse-bucket/tables/example_records");
    assert_pinned(&located, 1, &[]);
}

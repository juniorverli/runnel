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
                "Iceberg namespace must be 1 to 8 levels separated by dots, each 1-128 letters, digits, underscores or hyphens.",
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
    for client_auth in ["body", "basic"] {
        assert_pinned(
            &rest_document(
                json!({"type": "oauth2", "client_auth": client_auth}),
                Some(REFERENCE),
            ),
            1,
            &[],
        );
    }
    let client_auth_message = "Catalog auth.client_auth needs oauth2 and must be body or basic; basic sends the client id and secret as HTTP Basic authentication, and the client id may not hold a colon.";
    for auth in [
        json!({"type": "oauth2", "client_auth": "header"}),
        json!({"type": "oauth2", "client_auth": true}),
        json!({"type": "bearer", "client_auth": "basic"}),
        json!({"type": "none", "client_auth": "body"}),
    ] {
        let credentials = (auth["type"] != "none").then_some(REFERENCE);
        assert_pinned(
            &rest_document(auth, credentials),
            1,
            &[(CATALOG, CATALOG_PATH, client_auth_message)],
        );
    }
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
            "Catalog auth.type must be none, bearer, oauth2 or sigv4.",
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

/// An `s3` destination names its table location with s3://, under its own bucket.
#[test]
fn iceberg_s3_table_location_takes_the_s3_scheme() {
    let s3_message = "iceberg.table_location must start with this destination's bucket as s3://<bucket>/, and contain no .. or ?.";
    let mut located = rest_document(json!({"type": "none"}), None);
    located["type"] = json!("s3");
    located["iceberg"]["table_location"] = json!("s3://warehouse-bucket/tables/example_records");
    assert_pinned(&located, 1, &[]);
    for refused in [
        "gs://warehouse-bucket/tables/example_records",
        "s3a://warehouse-bucket/tables/example_records",
        "s3://other-bucket/tables/example_records",
        "s3://warehouse-bucket/../escape",
    ] {
        located["iceberg"]["table_location"] = json!(refused);
        assert_pinned(
            &located,
            1,
            &[(CATALOG, "/iceberg/table_location", s3_message)],
        );
    }
    // A gcs destination still refuses an s3:// location with the gs:// message.
    located["type"] = json!("gcs");
    located["iceberg"]["table_location"] = json!("s3://warehouse-bucket/tables/example_records");
    assert_pinned(
        &located,
        1,
        &[(
            CATALOG,
            "/iceberg/table_location",
            "iceberg.table_location must start with this destination's bucket as gs://<bucket>/, and contain no .. or ?.",
        )],
    );
}

/// BigLake fronts Cloud Storage, so an `s3` destination refuses it; a `gcs` destination does not.
#[test]
fn iceberg_biglake_is_refused_for_an_s3_destination() {
    let mut s3 = iceberg_document();
    s3["type"] = json!("s3");
    assert_pinned(
        &s3,
        1,
        &[(
            CATALOG,
            CATALOG_PATH,
            "A biglake catalog fronts Cloud Storage; use a rest catalog with an s3 or azure_blob destination.",
        )],
    );
    let mut gcs = iceberg_document();
    gcs["type"] = json!("gcs");
    assert_pinned(&gcs, 1, &[]);
}

/// A rest catalog document takes `allow_insecure_loopback`: plain http on a loopback address only, for the
/// catalog uri and the token uri, and never for biglake.
#[test]
fn iceberg_rest_loopback_switch_rules() {
    let mut local = rest_document(json!({"type": "none"}), None);
    local["iceberg"]["catalog"]["uri"] = json!("http://127.0.0.1:8181/api/catalog");
    // Plain http is refused without the switch, with the message that pins every other uri refusal.
    assert_pinned(&local, 1, &[(CATALOG, CATALOG_PATH, REST_CATALOG)]);
    local["iceberg"]["catalog"]["allow_insecure_loopback"] = json!(true);
    assert_pinned(&local, 1, &[]);
    // A host that is not loopback stays refused with the switch on.
    local["iceberg"]["catalog"]["uri"] = json!("http://catalog.example.com:8181/api/catalog");
    assert_pinned(&local, 1, &[(CATALOG, CATALOG_PATH, REST_CATALOG)]);
    // The token uri follows the same rule.
    let mut oauth = rest_document(
        json!({"type": "oauth2", "token_uri": "http://127.0.0.1:8181/token"}),
        Some(REFERENCE),
    );
    oauth["iceberg"]["catalog"]["uri"] = json!("http://127.0.0.1:8181/api/catalog");
    oauth["iceberg"]["catalog"]["allow_insecure_loopback"] = json!(true);
    assert_pinned(&oauth, 1, &[]);
    oauth["iceberg"]["catalog"]["allow_insecure_loopback"] = json!(false);
    assert_pinned(
        &oauth,
        1,
        &[
            (CATALOG, CATALOG_PATH, REST_CATALOG),
            (
                CATALOG,
                CATALOG_PATH,
                "Catalog auth.token_uri needs oauth2 and an https uri without userinfo, query or fragment.",
            ),
        ],
    );
    // The switch is a boolean.
    let mut text = rest_document(json!({"type": "none"}), None);
    text["iceberg"]["catalog"]["allow_insecure_loopback"] = json!("yes");
    assert_pinned(
        &text,
        1,
        &[(
            CATALOG,
            CATALOG_PATH,
            "Catalog allow_insecure_loopback must be true or false, and true takes a rest catalog; it is for a catalog on this machine and allows plain http on 127.0.0.1, localhost or [::1] with a port other than 80.",
        )],
    );
    // BigLake takes no switch.
    let mut biglake = iceberg_document();
    biglake["iceberg"]["catalog"]["allow_insecure_loopback"] = json!(true);
    assert_pinned(
        &biglake,
        1,
        &[(
            CATALOG,
            CATALOG_PATH,
            "A biglake catalog takes no allow_insecure_loopback.",
        )],
    );
}

const SIGV4_MESSAGE: &str = "Catalog auth sigv4 needs a region such as us-east-1, service glue or s3tables, and an https uri on <service>.<region>.amazonaws.com; region and service belong to sigv4 only.";

/// A rest document that signs with AWS Signature Version 4 for Glue in `us-east-1`.
fn glue_document() -> Value {
    let mut doc = rest_document(
        json!({"type": "sigv4", "region": "us-east-1", "service": "glue"}),
        None,
    );
    doc["iceberg"]["catalog"]["uri"] = json!("https://glue.us-east-1.amazonaws.com/iceberg");
    doc["iceberg"]["catalog"]["warehouse"] = json!("123456789012");
    doc["type"] = json!("s3");
    doc["iceberg"]["table_location"] = json!("s3://warehouse-bucket/tables/example_records");
    doc
}

#[test]
fn iceberg_sigv4_catalog_rules() {
    assert_pinned(&glue_document(), 1, &[]);
    // The credential reference is optional, and when given it must be a valid reference.
    let mut with_reference = glue_document();
    with_reference["iceberg"]["catalog"]["credentials_ref"] = json!(REFERENCE);
    assert_pinned(&with_reference, 1, &[]);
    let mut bad_reference = glue_document();
    bad_reference["iceberg"]["catalog"]["credentials_ref"] = json!("");
    assert_pinned(
        &bad_reference,
        1,
        &[(
            CATALOG,
            CREDENTIALS_PATH,
            "Catalog auth sigv4 takes an optional credentials_ref, a valid secret reference; without it the AWS credential chain signs.",
        )],
    );
    // The host is pinned to the service and the region, so the signature goes nowhere else.
    for uri in [
        "https://glue.eu-west-1.amazonaws.com/iceberg",
        "https://catalog.example.com/iceberg",
        "https://glue.us-east-1.amazonaws.com.example.com/iceberg",
    ] {
        let mut other = glue_document();
        other["iceberg"]["catalog"]["uri"] = json!(uri);
        assert_pinned(&other, 1, &[(CATALOG, CATALOG_PATH, SIGV4_MESSAGE)]);
    }
    // Region and service are required, and the service is glue or s3tables.
    for auth in [
        json!({"type": "sigv4", "service": "glue"}),
        json!({"type": "sigv4", "region": "us-east-1"}),
        json!({"type": "sigv4", "region": "US-EAST-1", "service": "glue"}),
        json!({"type": "sigv4", "region": "us-east-1", "service": "s3"}),
    ] {
        let mut broken = glue_document();
        broken["iceberg"]["catalog"]["auth"] = auth;
        assert_pinned(&broken, 1, &[(CATALOG, CATALOG_PATH, SIGV4_MESSAGE)]);
    }
    // Region and service belong to sigv4 only.
    let mut bearer = rest_document(
        json!({"type": "bearer", "region": "us-east-1"}),
        Some(REFERENCE),
    );
    bearer["iceberg"]["catalog"]["auth"]["service"] = json!("glue");
    assert_pinned(&bearer, 1, &[(CATALOG, CATALOG_PATH, SIGV4_MESSAGE)]);
    // A sigv4 catalog takes no scope or token uri.
    let mut scoped = glue_document();
    scoped["iceberg"]["catalog"]["auth"]["scope"] = json!("catalog:read");
    assert_pinned(
        &scoped,
        1,
        &[(
            CATALOG,
            CATALOG_PATH,
            "Catalog auth.scope needs oauth2 and 1 to 256 characters of letters, digits, colon, dot, underscore, space or hyphen.",
        )],
    );
    // The auth type message lists sigv4.
    let mut unknown = glue_document();
    unknown["iceberg"]["catalog"]["auth"] = json!({"type": "sigv5"});
    assert_pinned(
        &unknown,
        1,
        &[(
            CATALOG,
            CATALOG_PATH,
            "Catalog auth.type must be none, bearer, oauth2 or sigv4.",
        )],
    );
}

const GLUE: &str = "RNL-DESTINATION-ICEBERG-GLUE-INVALID";

/// The Glue profile. Every rule is from memory of how Glue behaves and unverified on a live account.
#[test]
fn iceberg_glue_profile_rules() {
    assert_pinned(&glue_document(), 1, &[]);
    let mut other_warehouse = glue_document();
    for warehouse in ["12345678901", "1234567890123", "12345678901a", "my-catalog"] {
        other_warehouse["iceberg"]["catalog"]["warehouse"] = json!(warehouse);
        assert_pinned(
            &other_warehouse,
            1,
            &[(
                GLUE,
                "/iceberg/catalog/warehouse",
                "A glue catalog needs a warehouse that is the 12-digit AWS account ID.",
            )],
        );
    }
    let mut no_warehouse = glue_document();
    no_warehouse["iceberg"]["catalog"]
        .as_object_mut()
        .unwrap()
        .remove("warehouse");
    assert_pinned(
        &no_warehouse,
        1,
        &[(
            GLUE,
            "/iceberg/catalog/warehouse",
            "A glue catalog needs a warehouse that is the 12-digit AWS account ID.",
        )],
    );
    let mut no_location = glue_document();
    no_location["iceberg"]
        .as_object_mut()
        .unwrap()
        .remove("table_location");
    assert_pinned(
        &no_location,
        1,
        &[(
            GLUE,
            "/iceberg/table_location",
            "A glue catalog needs iceberg.table_location, an s3://<bucket>/ location, because a Glue database has no default table location.",
        )],
    );
    // A catalog in Amazon S3 needs an s3 destination; the table location rule names its own scheme.
    let mut gcs = glue_document();
    gcs["type"] = json!("gcs");
    let diagnostics: Vec<&str> = {
        runnel_iceberg::register();
        let streams = [stream(0)];
        let found = ObjectDestinationContract::new("test-object").validate(&gcs, &streams);
        found.iter().map(|diagnostic| diagnostic.code).collect()
    };
    assert!(diagnostics.contains(&GLUE), "{diagnostics:?}");
    for (name, value) in [
        ("namespace", "Raw"),
        ("namespace", "raw-data"),
        ("table", "Example_Records"),
        ("table", "example-records"),
        ("table", "Ice_{stream}"),
    ] {
        let mut named = glue_document();
        named["iceberg"][name] = json!(value);
        let expected_path = format!("/iceberg/{name}");
        runnel_iceberg::register();
        let found = ObjectDestinationContract::new("test-object").validate(&named, &[stream(0)]);
        assert!(
            found.iter().any(|diagnostic| diagnostic.code == GLUE
                && diagnostic.path == expected_path
                && diagnostic.message
                    == "A glue catalog takes namespace and table names of lowercase letters, digits and underscores only."),
            "{name}={value}: {:?}",
            triples(&found)
        );
    }
    // A lowercase template and underscores are fine.
    let mut template = glue_document();
    template["iceberg"]["table"] = json!("ice_{stream}");
    template["iceberg"]["namespace"] = json!("raw_data_1");
    assert_pinned(&template, 1, &[]);
    assert_pinned(&template, 3, &[]);
}

/// The validation of an `azure_blob` destination, whose namespace is the container and which has
/// no `bucket`. The contract names the container as its namespace field, as the destination does.
fn assert_pinned_azure(destination: &Value, expected: &[(&str, &str, &str)]) {
    runnel_iceberg::register();
    let diagnostics = ObjectDestinationContract::new("test-object")
        .with_namespace_field("container")
        .validate(destination, &[stream(0)]);
    assert_eq!(triples(&diagnostics), expected);
}

/// A complete Iceberg destination on Azure Blob Storage: a rest catalog, and no bucket.
fn azure_document() -> Value {
    let mut doc = rest_document(json!({"type": "none"}), None);
    let object = doc.as_object_mut().unwrap();
    object.remove("bucket");
    doc["type"] = json!("azure_blob");
    doc["container"] = json!("warehouse");
    doc["account"] = json!("examplestorage");
    doc
}

const ABFSS_MESSAGE: &str = "iceberg.table_location must start with this destination's container and storage account as abfss://<container>@<account>.dfs.core.windows.net/, and contain no .. or ?.";

/// An `azure_blob` destination names its table location with abfss://, under its own container and
/// storage account.
#[test]
fn iceberg_azure_table_location_takes_the_abfss_scheme() {
    let mut located = azure_document();
    assert_pinned_azure(&located, &[]);
    located["iceberg"]["table_location"] =
        json!("abfss://warehouse@examplestorage.dfs.core.windows.net/tables/example_records");
    assert_pinned_azure(&located, &[]);
    for refused in [
        "abfss://warehouse@examplestorage.dfs.core.windows.net",
        "abfss://other@examplestorage.dfs.core.windows.net/tables/example_records",
        "abfss://warehouse@otheraccount.dfs.core.windows.net/tables/example_records",
        "abfss://warehouse/tables/example_records",
        "abfss://warehouse@examplestorage.blob.core.windows.net/tables/example_records",
        "wasbs://warehouse@examplestorage.blob.core.windows.net/tables/example_records",
        "s3://warehouse/tables/example_records",
        "abfss://warehouse@examplestorage.dfs.core.windows.net/../escape",
    ] {
        located["iceberg"]["table_location"] = json!(refused);
        assert_pinned_azure(
            &located,
            &[(CATALOG, "/iceberg/table_location", ABFSS_MESSAGE)],
        );
    }
}

/// BigLake fronts Cloud Storage, so an `azure_blob` destination refuses it as an `s3` one does.
#[test]
fn iceberg_biglake_is_refused_for_an_azure_destination() {
    let mut azure = iceberg_document();
    let object = azure.as_object_mut().unwrap();
    object.remove("bucket");
    azure["type"] = json!("azure_blob");
    azure["container"] = json!("warehouse");
    azure["account"] = json!("examplestorage");
    assert_pinned_azure(
        &azure,
        &[(
            CATALOG,
            CATALOG_PATH,
            "A biglake catalog fronts Cloud Storage; use a rest catalog with an s3 or azure_blob destination.",
        )],
    );
}

const NAMESPACE_MESSAGE: &str = "Iceberg namespace must be 1 to 8 levels separated by dots, each 1-128 letters, digits, underscores or hyphens.";
const IDENTIFIER: &str = "RNL-DESTINATION-ICEBERG-IDENTIFIER-INVALID";

/// A rest catalog takes a namespace of up to eight levels separated by dots; every level is an
/// identifier. A table name stays one identifier.
#[test]
fn iceberg_nested_namespaces_take_up_to_eight_levels() {
    let mut nested = rest_document(json!({"type": "none"}), None);
    for namespace in ["raw", "area.sales", "a-b.c_d.e1", "l.l.l.l.l.l.l.l"] {
        nested["iceberg"]["namespace"] = json!(namespace);
        assert_pinned(&nested, 1, &[]);
    }
    for refused in [
        "",
        ".",
        "a.",
        ".a",
        "a..b",
        "a b.c",
        "a/b",
        "l.l.l.l.l.l.l.l.l",
    ] {
        nested["iceberg"]["namespace"] = json!(refused);
        assert_pinned(
            &nested,
            1,
            &[(IDENTIFIER, "/iceberg/namespace", NAMESPACE_MESSAGE)],
        );
    }
    // A level over 128 characters is refused, and 128 is accepted.
    nested["iceberg"]["namespace"] = json!(format!("a.{}", "b".repeat(129)));
    assert_pinned(
        &nested,
        1,
        &[(IDENTIFIER, "/iceberg/namespace", NAMESPACE_MESSAGE)],
    );
    nested["iceberg"]["namespace"] = json!(format!("a.{}", "b".repeat(128)));
    assert_pinned(&nested, 1, &[]);
}

/// BigLake and Amazon S3 Tables are one level: a nested namespace is refused before any request.
#[test]
fn iceberg_one_level_catalogs_refuse_a_nested_namespace() {
    let one_level = "An s3tables or biglake catalog takes a namespace of one level, with no dot.";
    let mut biglake = iceberg_document();
    biglake["iceberg"]["namespace"] = json!("area.sales");
    assert_pinned(
        &biglake,
        1,
        &[(IDENTIFIER, "/iceberg/namespace", one_level)],
    );
    let mut s3tables = s3tables_document();
    s3tables["iceberg"]["namespace"] = json!("area.sales");
    assert_pinned(
        &s3tables,
        1,
        &[(IDENTIFIER, "/iceberg/namespace", one_level)],
    );
}

const S3TABLES_ARN: &str = "arn:aws:s3tables:us-east-1:123456789012:bucket/example-table-bucket";
const S3TABLES_WAREHOUSE: &str = "An s3tables catalog needs a warehouse that is a table bucket ARN, arn:aws:s3tables:<region>:<12-digit account>:bucket/<name>, in the region of the signature.";

/// A rest document that signs with AWS Signature Version 4 for Amazon S3 Tables in `us-east-1`.
fn s3tables_document() -> Value {
    let mut doc = rest_document(
        json!({"type": "sigv4", "region": "us-east-1", "service": "s3tables"}),
        None,
    );
    doc["iceberg"]["catalog"]["uri"] = json!("https://s3tables.us-east-1.amazonaws.com/iceberg");
    doc["iceberg"]["catalog"]["warehouse"] = json!(S3TABLES_ARN);
    doc["type"] = json!("s3");
    doc
}

/// The S3 Tables profile. Every rule is from memory of the service and unverified on a live account.
#[test]
fn iceberg_s3tables_profile_rules() {
    assert_pinned(&s3tables_document(), 1, &[]);
    // The host is pinned to the service and the region, and `glue` hosts do not take `s3tables`.
    for uri in [
        "https://s3tables.eu-west-1.amazonaws.com/iceberg",
        "https://glue.us-east-1.amazonaws.com/iceberg",
        "https://s3tables.us-east-1.amazonaws.com.example.com/iceberg",
    ] {
        let mut other = s3tables_document();
        other["iceberg"]["catalog"]["uri"] = json!(uri);
        assert_pinned(&other, 1, &[(CATALOG, CATALOG_PATH, SIGV4_MESSAGE)]);
    }
    // The warehouse is a table bucket ARN of the signing region.
    for warehouse in [
        "123456789012",
        "arn:aws:s3tables:eu-west-1:123456789012:bucket/example-table-bucket",
        "arn:aws:s3tables:us-east-1:12345678901:bucket/example-table-bucket",
        "arn:aws:s3tables:us-east-1:123456789012:bucket/Example",
        "arn:aws:s3tables:us-east-1:123456789012:bucket/-example",
        "arn:aws:s3tables:us-east-1:123456789012:bucket/ab",
        "arn:aws:s3tables:us-east-1:123456789012:table/example-table-bucket",
        "arn:aws:s3:::example-table-bucket",
    ] {
        let mut other = s3tables_document();
        other["iceberg"]["catalog"]["warehouse"] = json!(warehouse);
        assert_pinned(
            &other,
            1,
            &[(CATALOG, "/iceberg/catalog/warehouse", S3TABLES_WAREHOUSE)],
        );
    }
    let mut no_warehouse = s3tables_document();
    no_warehouse["iceberg"]["catalog"]
        .as_object_mut()
        .unwrap()
        .remove("warehouse");
    assert_pinned(
        &no_warehouse,
        1,
        &[(CATALOG, "/iceberg/catalog/warehouse", S3TABLES_WAREHOUSE)],
    );
    // The tables are Amazon S3 tables, so the destination is an s3 one.
    let mut gcs = s3tables_document();
    gcs["type"] = json!("gcs");
    gcs["bucket"] = json!("warehouse-bucket");
    assert_pinned(
        &gcs,
        1,
        &[(
            CATALOG,
            CATALOG_PATH,
            "An s3tables catalog needs an s3 destination: Amazon S3 Tables are tables of Amazon S3.",
        )],
    );
}

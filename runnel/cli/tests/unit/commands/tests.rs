#![cfg_attr(not(feature = "airbyte-import"), allow(dead_code, unused_imports))]
use super::*;
use crate::tests::FixtureDir;
#[cfg(all(feature = "http", feature = "gcs"))]
use crate::tests::fixture_connection;

/// Load a bundle of `pokeapi` whose Connection holds `destination` (the lines of its destination
/// block) and `output`, returning the diagnostics of the destination that is not compiled.
#[cfg(all(feature = "http", any(not(feature = "gcs"), not(feature = "bigquery"))))]
fn destination_failures(destination: &str, output: &str) -> Vec<runnel_core::Diagnostic> {
    let fixture = FixtureDir::new();
    let repo = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    fixture.write(
        "manifests/pokeapi/manifest.yaml",
        &std::fs::read_to_string(repo.join("sources/pokeapi/manifest.yaml")).unwrap(),
    );
    let connection = fixture.write(
        "connections/connection.yaml",
        &format!(
            "api_version: runnel/v1\nkind: connection\nid: pokeapi-example\nsource:\n  manifest: pokeapi\n  config:\n    page_size: 200\ndestination:\n{destination}streams:\n  - name: pokemon\n    sync_mode: full_refresh\noutput:\n{output}"
        ),
    );
    load_connection(Some(&connection))
        .err()
        .expect("a destination left out of the build fails validation")
        .0
        .into_iter()
        .filter(|error| error.code == "RNL-TYPE-NOT-COMPILED")
        .collect()
}

#[cfg(all(not(feature = "bigquery"), feature = "http"))]
#[test]
fn bigquery_destination_without_its_feature_fails_validation_naming_the_feature() {
    let message = "Destination type bigquery is not compiled into this build; rebuild with the Cargo feature `bigquery`.";
    // Fields only the BigQuery contract allows are not reported as unknown:
    // the missing feature is the one diagnostic.
    let direct = destination_failures(
        "  manifest: bigquery\n  config:\n    project_id: demo-project\n    dataset_id: analytics\n    location: US\n",
        "  table_prefix: runnel\n  write_mode: append\n  schema: {type: object}\n",
    );
    assert_eq!(direct.len(), 1, "{direct:?}");
    assert_eq!(direct[0].code, "RNL-TYPE-NOT-COMPILED");
    assert_eq!(direct[0].message, message);
    assert!(runnel_core::destinations::registered("bigquery").is_none());
}

#[cfg(all(not(feature = "gcs"), feature = "http"))]
#[test]
fn gcs_destination_without_its_feature_fails_validation_naming_the_feature() {
    let message = "Destination type gcs is not compiled into this build; rebuild with the Cargo feature `gcs`.";
    let direct = destination_failures(
        "  manifest: gcs\n  config:\n    bucket: example-bucket\n    format: avro\n",
        "  write_mode: append_deduped\n  schema: {type: object}\n",
    );
    assert_eq!(direct.len(), 1, "{direct:?}");
    assert_eq!(direct[0].code, "RNL-TYPE-NOT-COMPILED");
    assert_eq!(direct[0].message, message);
}

#[cfg(not(feature = "http"))]
#[test]
fn declarative_source_without_http_fails_validation_naming_the_feature() {
    let repo = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let connection =
        repo.join("runnel/core/tests/fixtures/pokeapi/connections/pokeapi-example/connection.yaml");
    let failure = load_connection(Some(&connection))
        .err()
        .expect("a build without http rejects every declarative source");
    let source = failure
        .0
        .iter()
        .filter(|error| error.path == "/source/manifest")
        .collect::<Vec<_>>();
    assert_eq!(source.len(), 1, "{:?}", failure.0);
    assert_eq!(source[0].document, "connection");
    assert_eq!(source[0].code, "RNL-TYPE-NOT-COMPILED");
    assert_eq!(
        source[0].message,
        "The api source type is not compiled into this build; rebuild with the Cargo feature `http`."
    );
    assert!(
        runnel_runtime::load::require_compiled_adapters("gcs")
            .unwrap_err()
            .0
            .iter()
            .any(|error| error.document == "source")
    );
    let mut http = https_client().expect("offline validation runs before transport use");
    assert!(matches!(
        runnel_core::execution::HttpPort::send(
            &mut http,
            &runnel_core::execution::HttpRequest {
                url: "https://example.invalid/".into(),
                method: runnel_core::execution::HttpMethod::Get,
                headers: Default::default(),
                body: None,
                json_rpc_id: None,
                transport: Default::default(),
            },
            1024,
            std::time::Duration::from_secs(1),
        ),
        Err(ExecutionError::Http)
    ));
}

#[cfg(all(feature = "http", feature = "gcs", feature = "bigquery"))]
#[test]
fn every_adapter_is_compiled_in_the_default_build() {
    crate::register_destinations().unwrap();
    for destination_type in ["gcs", "bigquery"] {
        assert!(runnel_runtime::load::require_compiled_adapters(destination_type).is_ok());
    }
}

#[cfg(feature = "gcs")]
#[test]
fn the_gcs_runtime_keeps_a_runs_state_in_the_destination_bucket() {
    crate::register_destinations().unwrap();
    assert_eq!(destination_control_bucket("gcs", None), Ok(None));
}

#[test]
fn control_bucket_fails_closed_for_destinations_not_compiled_in() {
    crate::register_destinations().unwrap();
    for (destination_type, compiled) in [
        ("gcs", cfg!(feature = "gcs")),
        ("bigquery", cfg!(feature = "bigquery")),
    ] {
        if !compiled {
            assert_eq!(
                destination_control_bucket(destination_type, Some("valid-bucket".into())),
                Err(ControlBucketInvalid),
                "{destination_type}"
            );
        }
    }
}

/// The one diagnostic a rejected input selection reports, as its code, document,
/// path and message.
fn rejected_selection(
    result: Result<runnel_core::ValidatedConfiguration, runnel_core::ValidationFailure>,
) -> (&'static str, &'static str, String, &'static str) {
    let mut diagnostics = result.err().expect("the input selection is rejected").0;
    assert_eq!(diagnostics.len(), 1, "{diagnostics:?}");
    let diagnostic = diagnostics.remove(0);
    assert!(diagnostic.http_error.is_none(), "{diagnostic:?}");
    (
        diagnostic.code,
        diagnostic.document,
        diagnostic.path,
        diagnostic.message,
    )
}

#[test]
fn input_selection_diagnostics_are_pinned() {
    let fixture = FixtureDir::new();
    let repo = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    // A settings file of the form before documents had a `kind` is refused as a wrong-kind document.
    let connection = fixture.write(
        "connection.yaml",
        &std::fs::read_to_string(
            repo.join("runnel/core/tests/fixtures/legacy-project/pokeapi/connection.yaml"),
        )
        .unwrap(),
    );
    assert_eq!(
        rejected_selection(load_connection(Some(&connection))),
        (
            "RNL-DOCUMENT-KIND-INVALID",
            "connection",
            "/kind".to_owned(),
            "Document kind is missing, unknown, or not the expected kind.",
        )
    );
    assert_eq!(
        rejected_selection(load_connection(None)),
        (
            "RNL-CLI-CONNECTION-REQUIRED",
            "connection",
            "".to_owned(),
            "Provide --connection.",
        )
    );
}

#[cfg(feature = "http")]
#[test]
fn a_debug_build_without_the_strict_hook_checks_nothing() {
    let policy = egress_policy(Vec::new(), true, false);
    assert!(policy.check_host("127.0.0.1").is_ok());
    assert!(policy.check_host("169.254.169.254").is_ok());
}

#[cfg(feature = "http")]
#[test]
fn the_strict_hook_refuses_loopback_in_a_debug_build() {
    let policy = egress_policy(Vec::new(), true, true);
    assert_eq!(
        policy.check_host("127.0.0.1"),
        Err(runnel_http::EgressRefused(
            runnel_http::RefusalReason::Loopback
        ))
    );
}

#[cfg(feature = "http")]
#[test]
fn a_release_build_is_strict_whatever_the_hook() {
    for force_strict in [false, true] {
        let policy = egress_policy(Vec::new(), false, force_strict);
        assert!(policy.check_host("127.0.0.1").is_err(), "{force_strict}");
        assert!(
            policy.check_host("169.254.169.254").is_err(),
            "{force_strict}"
        );
    }
}

#[cfg(feature = "http")]
#[test]
fn an_allow_list_admits_exactly_its_hosts() {
    for force_strict in [false, true] {
        let policy = egress_policy(vec!["10.0.0.5".to_owned()], false, force_strict);
        assert!(policy.check_host("10.0.0.5").is_ok(), "{force_strict}");
        assert!(policy.check_host("10.0.0.6").is_err(), "{force_strict}");
        assert!(policy.check_host("127.0.0.1").is_err(), "{force_strict}");
    }
}

#[cfg(feature = "airbyte-import")]
#[cfg(all(feature = "http", feature = "gcs"))]
#[test]
fn applying_the_options_changes_nothing_when_they_are_refused() {
    use clap::Parser;
    use runnel_runtime::resources::ResourceArgs;

    #[derive(Parser)]
    struct Probe {
        #[command(flatten)]
        resources: ResourceArgs,
    }

    let parse = |arguments: &[&str]| {
        Probe::try_parse_from(std::iter::once("probe").chain(arguments.iter().copied()))
            .unwrap()
            .resources
    };
    crate::register_destinations().unwrap();
    let dir = std::env::temp_dir().join(format!("runnel-resources-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(
        dir.join("source.json"),
        r#"{"type":"DeclarativeSource","version":"7.28.0",
            "check":{"type":"CheckStream","stream_names":["items"]},
            "streams":[{"type":"DeclarativeStream","name":"items","primary_key":"id",
              "retriever":{"type":"SimpleRetriever",
                "requester":{"type":"HttpRequester","url":"https://example.invalid/items"},
                "record_selector":{"type":"RecordSelector","extractor":{"type":"DpathExtractor","field_path":["items"]}}},
              "schema_loader":{"type":"InlineSchemaLoader","schema":{"type":"object","properties":{"id":{"type":"integer"}}}}}]}"#,
    )
    .unwrap();
    std::fs::write(
        dir.join("connection.yaml"),
        "id: resources-test\nstreams:\n  - name: items\n    sync_mode: full_refresh\n",
    )
    .unwrap();
    std::fs::write(
        dir.join("destination.yaml"),
        "type: gcs\nbucket: example-bucket\nformat: avro\nwrite_mode: append\nschema: {\"type\":\"object\",\"properties\":{\"id\":{\"type\":\"integer\"}}}\n",
    )
    .unwrap();
    let mut plan = fixture_connection::load(
        &dir.join("source.json"),
        &dir.join("connection.yaml"),
        &dir.join("destination.yaml"),
    )
    .unwrap()
    .plan;
    let _ = std::fs::remove_dir_all(&dir);
    let before = plan.resources();
    assert!(
        parse(&["--memory-limit-bytes", "1048576"])
            .apply(&mut plan, 1)
            .is_err()
    );
    assert_eq!(plan.resources(), before);
    parse(&[])
        .with_connection_defaults(&serde_json::json!({"resources": {"batch_records": 10}}))
        .apply(&mut plan, 1)
        .unwrap();
    assert_eq!(plan.resources().batch_records, 10);
}

#[test]
fn retry_delay_flag_is_refused_for_all_four_commands() {
    use crate::commands::{
        discover::DiscoverArgs, execute::ExecutionArgs, read::ReadArgs, run::RunArgs,
    };

    #[derive(clap::Parser)]
    struct Discover {
        #[command(flatten)]
        args: DiscoverArgs,
    }
    #[derive(clap::Parser)]
    struct Execution {
        #[command(flatten)]
        args: ExecutionArgs,
    }
    #[derive(clap::Parser)]
    struct Read {
        #[command(flatten)]
        args: ReadArgs,
    }
    #[derive(clap::Parser)]
    struct Run {
        #[command(flatten)]
        args: RunArgs,
    }
    let flags = ["runnel", "--max-retry-delay-seconds", "5"];
    assert!(<Discover as clap::Parser>::try_parse_from(flags).is_err());
    assert!(<Execution as clap::Parser>::try_parse_from(flags).is_err());
    assert!(<Read as clap::Parser>::try_parse_from(flags).is_err());
    assert!(<Run as clap::Parser>::try_parse_from(flags).is_err());
}

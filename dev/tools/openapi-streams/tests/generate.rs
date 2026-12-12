//! The generator over the synthetic Orbital Herbarium document: which endpoints become
//! streams, why the others are skipped, the exact manifest text it writes, and the curation errors
//! that keep the allow and deny lists honest. Offline: every input is a committed fixture.
use openapi_streams::select::{Paging, Shape, Skip};
use openapi_streams::{emit, generate};
use serde_json::{Value, json};
use std::path::{Path, PathBuf};

fn fixtures() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures")
}

fn read(name: &str) -> String {
    std::fs::read_to_string(fixtures().join(name)).unwrap()
}

fn spec() -> Vec<u8> {
    read("orbital-herbarium.json").into_bytes()
}

/// The fixture curation with `(from, to)` text edits; each edit must find its text.
fn curation_with(edits: &[(&str, &str)]) -> String {
    let mut text = read("curation.yaml");
    for (from, to) in edits {
        assert!(text.contains(from), "the curation has no `{from}`");
        text = text.replacen(from, to, 1);
    }
    text
}

#[test]
fn the_synthetic_document_gives_the_expected_streams() {
    let generated = generate(&spec(), &read("curation.yaml"), &read("manifest.yaml")).unwrap();
    let streams: Vec<(&str, &str, Shape, Paging, Option<u64>)> = generated
        .selection
        .streams
        .iter()
        .map(|s| {
            (
                s.path.as_str(),
                s.name.as_str(),
                s.shape,
                s.paging,
                s.page_size_override,
            )
        })
        .collect();
    assert_eq!(
        streams,
        vec![
            (
                "/garden/v1/archive/cards",
                "archive_cards",
                Shape::Entities,
                Paging::NextUri,
                None
            ),
            (
                "/garden/v1/batches/scan/specimens",
                "batches_scan_specimens",
                Shape::Entities,
                Paging::NextUri,
                None
            ),
            (
                "/garden/v1/cultivation/plots",
                "cultivation_plots",
                Shape::Entities,
                Paging::PageCount,
                Some(20)
            ),
            (
                "/garden/v1/gardens/me",
                "garden",
                Shape::Single,
                Paging::None,
                None
            ),
            (
                "/garden/v1/labels/styles",
                "labels_styles",
                Shape::Entities,
                Paging::None,
                None
            ),
            (
                "/garden/v1/plots/beds",
                "beds",
                Shape::Entities,
                Paging::PageCount,
                None
            ),
            (
                "/garden/v1/plots/trays",
                "plots_trays",
                Shape::Entities,
                Paging::PageCount,
                None
            ),
            (
                "/garden/v1/soil-types",
                "soil_types",
                Shape::Array,
                Paging::None,
                None
            ),
            (
                "/garden/v1/specimen-groups",
                "specimen_groups",
                Shape::Entities,
                Paging::NextUri,
                Some(50)
            ),
            (
                "/garden/v1/specimens",
                "specimens",
                Shape::Entities,
                Paging::PageCount,
                None
            ),
        ]
    );
    let scan = &generated.selection.streams[1];
    assert_eq!(scan.page_size_parameter.as_deref(), Some("limit"));
    assert_eq!(generated.selection.streams[8].primary_key, ["id", "name"]);
}

#[test]
fn every_other_get_is_skipped_with_its_reason() {
    let generated = generate(&spec(), &read("curation.yaml"), &read("manifest.yaml")).unwrap();
    let skipped: Vec<(&str, &str)> = generated
        .selection
        .skipped
        .iter()
        .map(|(path, skip)| (path.as_str(), skip.label()))
        .collect();
    assert_eq!(
        skipped,
        vec![
            ("/garden/v1/archive/overview", Skip::SingleObject.label()),
            ("/garden/v1/collections/retired", Skip::Deprecated.label()),
            ("/garden/v1/field/notes", Skip::PerUser.label()),
            (
                "/garden/v1/field/notes/recent",
                Skip::Denied(String::new()).label()
            ),
            (
                "/garden/v1/growth/trials",
                Skip::ConditionallyRequired.label()
            ),
            ("/garden/v1/markers/colors", Skip::ScalarItems.label()),
            (
                "/garden/v1/observations/search",
                Skip::RequiredParameter(String::new()).label()
            ),
            (
                "/garden/v1/plots/beds/summary",
                Skip::Denied(String::new()).label()
            ),
            (
                "/garden/v1/plots/beds/{bedKey}",
                Skip::PathParameter.label()
            ),
            ("/garden/v1/specimens/me", Skip::PerUser.label()),
        ]
    );
    // The POST-only report export is not read at all.
    assert!(
        !generated
            .selection
            .skipped
            .contains_key("/garden/v1/reports/export")
    );
}

/// Set `OPENAPI_STREAMS_BLESS=1` to rewrite the expected manifest after a deliberate change.
#[test]
fn the_written_manifest_matches_the_committed_expectation() {
    let generated = generate(&spec(), &read("curation.yaml"), &read("manifest.yaml")).unwrap();
    let expected_path = fixtures().join("expected-manifest.yaml");
    if std::env::var_os("OPENAPI_STREAMS_BLESS").is_some() {
        std::fs::write(&expected_path, &generated.manifest).unwrap();
    }
    let expected = std::fs::read_to_string(expected_path).unwrap();
    assert_eq!(generated.manifest, expected);
    // Generating again over the written manifest changes nothing.
    let again = generate(&spec(), &read("curation.yaml"), &generated.manifest).unwrap();
    assert_eq!(again.manifest, generated.manifest);
    // The written text is YAML, and every listed stream has its definition.
    let manifest: Value = serde_saphyr::from_str(&generated.manifest).unwrap();
    for entry in manifest["streams"].as_array().unwrap() {
        let name = entry.as_str().unwrap().trim_start_matches("#/definitions/");
        assert!(manifest["definitions"].get(name).is_some(), "{name}");
    }
}

#[test]
fn curation_entries_that_do_nothing_or_cannot_apply_are_refused() {
    let cases: Vec<(Vec<(&str, &str)>, &str)> = vec![
        (
            vec![("suffix: /summary", "suffix: /nothing-ends-so")],
            "deny: suffix /nothing-ends-so leaves out no generated stream",
        ),
        (
            vec![(
                "path: /garden/v1/specimen-groups",
                "path: /garden/v1/no-such-path",
            )],
            "allow: /garden/v1/no-such-path names no GET operation",
        ),
        (
            vec![(
                "path: /garden/v1/specimen-groups",
                "path: /garden/v1/plots/beds/{bedKey}",
            )],
            "allow: /garden/v1/plots/beds/{bedKey} cannot be admitted",
        ),
        (
            vec![(
                "path: /garden/v1/specimen-groups",
                "path: /garden/v1/collections/retired",
            )],
            "allow: /garden/v1/collections/retired cannot be admitted (deprecated)",
        ),
        (
            vec![("name: beds", "name: specimens")],
            "/garden/v1/plots/beds and /garden/v1/specimens both make the stream name specimens",
        ),
    ];
    for (edits, message) in cases {
        let errors = generate(&spec(), &curation_with(&edits), &read("manifest.yaml")).unwrap_err();
        assert!(
            errors.iter().any(|error| error.starts_with(message)),
            "{message}: {errors:?}"
        );
    }
    let errors = generate(&spec(), &read("curation.yaml"), "definitions: {}\n").unwrap_err();
    assert!(
        errors[0].contains(emit::DEFINITIONS_BEGIN.trim()),
        "{errors:?}"
    );
}

#[test]
fn a_page_number_listing_without_a_page_count_ends_on_a_short_page() {
    let document = json!({
        "paths": {"/garden/v1/members": {"get": {
            "parameters": [
                {"name": "pageNumber", "in": "query", "type": "integer"},
                {"name": "pageSize", "in": "query", "type": "integer", "maximum": 25}
            ],
            "responses": {"200": {"schema": {"$ref": "#/definitions/Listing"}}}
        }}},
        "definitions": {"Listing": {"type": "object", "properties": {
            "entities": {"type": "array", "items": {"type": "object", "properties": {"key": {"type": "string"}}}},
            "nextUri": {"type": "string"}
        }}}
    });
    let generated = generate(
        &serde_json::to_vec(&document).unwrap(),
        "path_prefix: /garden/v1/\n",
        &read("manifest.yaml"),
    )
    .unwrap();
    let stream = &generated.selection.streams[0];
    assert_eq!(stream.paging, Paging::PageIncrement);
    assert_eq!(stream.page_size_override, Some(25));
    assert!(stream.primary_key.is_empty(), "no id, no key");
    assert_eq!(emit::retriever(stream), "page_increment_retriever");
    assert!(
        generated
            .manifest
            .contains("$ref: \"#/definitions/page_increment_strategy\"\n          page_size: 25\n")
    );
    assert!(
        generated
            .manifest
            .contains("$ref: \"#/definitions/open_schema_loader\"")
    );
}

/// Page numbers take precedence over a next URI when the response exposes a page count.
#[test]
fn page_count_wins_over_next_uri_without_overriding_the_page_size() {
    let mut document: Value = serde_json::from_slice(&spec()).unwrap();
    document["paths"]["/garden/v1/seed-bank/accessions"] = json!({"get": {
        "parameters": [
            {"name": "pageSize", "in": "query", "type": "integer"},
            {"name": "pageNumber", "in": "query", "type": "integer"},
            {"name": "family", "in": "query", "type": "string"}
        ],
        "responses": {"200": {
            "description": "Accessions in the seed bank",
            "schema": {"$ref": "#/definitions/Page"}
        }}
    }});
    let generated = generate(
        &serde_json::to_vec(&document).unwrap(),
        &read("curation.yaml"),
        &read("manifest.yaml"),
    )
    .unwrap();
    let stream = generated
        .selection
        .streams
        .iter()
        .find(|stream| stream.name == "seed_bank_accessions")
        .expect("the accession listing is a stream");
    assert_eq!(stream.path, "/garden/v1/seed-bank/accessions");
    assert_eq!(stream.paging, Paging::PageCount);
    assert_eq!(stream.page_size_parameter.as_deref(), Some("pageSize"));
    assert_eq!(stream.page_size_override, None);
    assert_eq!(stream.primary_key, ["id"]);
    assert!(stream.request_parameters.is_empty());
    assert!(stream.incremental.is_none());
    assert!(
        generated.manifest.contains(
            "  seed_bank_accessions_stream:\n    type: DeclarativeStream\n    name: seed_bank_accessions\n    primary_key: [id]\n    retriever:\n      $ref: \"#/definitions/page_count_retriever\"\n"
        ),
        "the stream reads a page-count retriever"
    );
}

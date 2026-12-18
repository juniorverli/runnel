//! The repository's own manifests parse with the native grammar alone. Each test names the template
//! sources a manifest may hand to the engine, and fails with the distinct sources it did hand.
use super::Template;
use super::engine_part::ENGINE_SOURCES;
use serde_json::Value;
use std::collections::BTreeSet;
use std::path::PathBuf;

/// The template sources the PokeAPI manifest may parse with the engine: none.
const POKEAPI_ENGINE_SOURCES: &[&str] = &[];
/// The template sources the PostgreSQL manifest may parse with the engine: none. It is not a
/// `ManifestSource`, so it is checked by `load_manifest_config_schema`, which rejects it before any template.
const POSTGRES_ENGINE_SOURCES: &[&str] = &[];

fn repo_path(relative: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../")
        .join(relative)
}

fn pipeline(relative: &str) -> Value {
    let text = std::fs::read_to_string(repo_path(relative)).unwrap();
    serde_saphyr::from_str(&text).unwrap()
}

fn reset() {
    ENGINE_SOURCES.with(|sources| sources.borrow_mut().clear());
}

fn assert_engine_sources(manifest: &str, expected: &[&str]) {
    let parsed = ENGINE_SOURCES.with(|sources| sources.borrow().clone());
    let expected: BTreeSet<String> = expected.iter().map(|source| (*source).to_owned()).collect();
    assert_eq!(
        parsed, expected,
        "{manifest} parsed these template sources with the engine"
    );
}

#[test]
fn repository_manifests_need_no_engine() {
    reset();
    crate::load_source_execution(
        &repo_path("sources/pokeapi/0.1.0/manifest.yaml"),
        pipeline("runnel/core/tests/fixtures/kindless-pokeapi/pokeapi/pipeline.yaml"),
    )
    .unwrap_or_else(|error| panic!("the checked-in PokeAPI example must load: {error}"));
    assert_engine_sources(
        "sources/pokeapi/0.1.0/manifest.yaml",
        POKEAPI_ENGINE_SOURCES,
    );

    reset();
    assert!(
        crate::load_manifest_config_schema(&repo_path("sources/postgres/manifest.yaml")).is_err(),
        "sources/postgres/manifest.yaml is not a ManifestSource"
    );
    assert_engine_sources("sources/postgres/manifest.yaml", POSTGRES_ENGINE_SOURCES);
}

#[test]
fn engine_counter_sees_an_engine_only_template() {
    reset();
    Template::parse("{{ 'a'.zfill(5) }}").unwrap();
    assert_engine_sources("the negative control", &["{{ 'a'.zfill(5) }}"]);
}

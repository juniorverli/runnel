//! The cloud-free DuckDB example validates with the local feature set.
#![cfg(all(feature = "duckdb", feature = "http"))]

use std::{fs, process::Command};

#[test]
fn the_pokeapi_duckdb_connection_validates() {
    let dir = std::env::temp_dir().join(format!("runnel-duckdb-validate-{}", uuid::Uuid::new_v4()));
    fs::create_dir_all(dir.join("manifests/pokeapi")).unwrap();
    fs::create_dir_all(dir.join("connections")).unwrap();
    fs::write(
        dir.join("manifests/pokeapi/manifest.yaml"),
        include_str!("../../../sources/pokeapi/manifest.yaml"),
    )
    .unwrap();
    let connection = dir.join("connections/connection.yaml");
    let document = include_str!(
        "../../core/tests/fixtures/pokeapi/connections/pokeapi-example/connection.yaml"
    )
    .replace("id: pokeapi-example", "id: pokeapi-duckdb")
    .replace(
        "  manifest: gcs\n  config:\n    bucket: replace-with-your-bucket\n    format: parquet\n",
        "  manifest: duckdb\n  config:\n    path: pokeapi.duckdb\n",
    )
    .replace("  prefix: pokeapi/", "  table_prefix: runnel");
    assert!(document.contains("  manifest: duckdb"));
    assert!(document.contains("  table_prefix: runnel"));
    assert!(
        !document.contains("schema:"),
        "the quickstart connection declares no schema"
    );
    fs::write(&connection, document).unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_runnel"))
        .args(["validate", "--connection"])
        .arg(connection)
        .output();
    fs::remove_dir_all(&dir).unwrap();
    let output = output.expect("run the Runnel CLI");
    assert!(
        output.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

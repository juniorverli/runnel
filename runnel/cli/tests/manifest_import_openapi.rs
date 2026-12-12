// Its helper serves the tests that write a Connection to the local destination.
#![cfg_attr(not(all(feature = "http", feature = "localfs")), allow(dead_code))]
//! `runnel manifest import --from openapi` derives a draft manifest offline, and `runnel connection
//! create` then writes a Connection over it that validates.
use std::path::PathBuf;
use std::process::Command;

fn runnel() -> Command {
    Command::new(env!("CARGO_BIN_EXE_runnel"))
}

/// Import `spec` into `repo` as manifest `id`, then create a Connection named `id` over it.
fn import_and_create(
    spec: &std::path::Path,
    repo: &std::path::Path,
    id: &str,
) -> std::process::Output {
    let imported = runnel()
        .args(["manifest", "import", "--from", "openapi"])
        .arg(spec)
        .arg("-o")
        .arg(repo.join(format!("manifests/{id}/manifest.yaml")))
        .output()
        .unwrap();
    assert!(
        imported.status.success(),
        "import stderr: {}",
        String::from_utf8_lossy(&imported.stderr)
    );
    // The draft asks for whatever secret its security scheme needs; the person gives a reference.
    let described = runnel()
        .args(["source", "describe", id, "--json", "--dir"])
        .arg(repo)
        .output()
        .unwrap();
    let described: serde_json::Value = serde_json::from_slice(&described.stdout).unwrap();
    let mut command = runnel();
    command
        .args(["connection", "create", "--connection", id, "--source", id])
        .args([
            "--destination",
            "local",
            "--destination-value",
            "path=/tmp/runnel-local-out",
            "--destination-value",
            "format=parquet",
        ]);
    for value in described["values"].as_array().unwrap() {
        if value["secret"] == true && value["required"] == true {
            command.arg("--source-secret");
            command.arg(format!(
                "{}=env:EXAMPLE_SECRET",
                value["name"].as_str().unwrap()
            ));
        }
    }
    command.arg("--dir").arg(repo).arg("--yes");
    command.output().unwrap()
}

fn temp_dir(label: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "runnel-import-openapi-{label}-{}",
        uuid::Uuid::new_v4()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

#[cfg(all(feature = "http", feature = "localfs"))]
#[test]
fn openapi_json_with_bearer_auth_and_wrapper_array_validates_and_is_deterministic() {
    let dir = temp_dir("bearer-json");
    let spec_path = dir.join("acme-billing.json");
    std::fs::write(
        &spec_path,
        serde_json::json!({
            "openapi": "3.0.3",
            "info": { "title": "Acme Billing", "version": "1.0.0" },
            "servers": [{ "url": "https://api.example.com/v1" }],
            "components": {
                "securitySchemes": {
                    "bearerAuth": { "type": "http", "scheme": "bearer" }
                },
                "schemas": {
                    "Invoice": {
                        "type": "object",
                        "required": ["id"],
                        "properties": {
                            "id": { "type": "string" },
                            "amount": { "type": "number", "nullable": true },
                            "created_at": { "type": "string", "format": "date-time" }
                        }
                    }
                }
            },
            "paths": {
                "/invoices": {
                    "get": {
                        "operationId": "listInvoices",
                        "responses": {
                            "200": {
                                "description": "ok",
                                "content": {
                                    "application/json": {
                                        "schema": {
                                            "type": "object",
                                            "properties": {
                                                "data": {
                                                    "type": "array",
                                                    "items": { "$ref": "#/components/schemas/Invoice" }
                                                },
                                                "next_cursor": { "type": "string" }
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    },
                    "post": {
                        "responses": { "201": { "description": "created" } }
                    }
                },
                "/invoices/{id}": {
                    "get": {
                        "responses": { "200": { "description": "detail" } }
                    }
                },
                "/legacy": {
                    "get": {
                        "deprecated": true,
                        "responses": { "200": { "description": "old" } }
                    }
                },
                "/search": {
                    "get": {
                        "parameters": [{ "name": "q", "in": "query", "required": true }],
                        "responses": { "200": { "description": "search" } }
                    }
                }
            }
        })
        .to_string(),
    )
    .unwrap();

    let out_a = dir.join("repo-a");
    let out_b = dir.join("repo-b");
    for out in [&out_a, &out_b] {
        let status = import_and_create(&spec_path, out, "acme-billing");
        assert!(
            status.status.success(),
            "stderr: {}",
            String::from_utf8_lossy(&status.stderr)
        );
    }

    let manifest_a = std::fs::read(out_a.join("manifests/acme-billing/manifest.yaml")).unwrap();
    let manifest_b = std::fs::read(out_b.join("manifests/acme-billing/manifest.yaml")).unwrap();
    assert_eq!(
        manifest_a, manifest_b,
        "manifest output must be deterministic"
    );

    let conn_a = std::fs::read(out_a.join("connections/acme-billing/connection.yaml")).unwrap();
    let conn_b = std::fs::read(out_b.join("connections/acme-billing/connection.yaml")).unwrap();
    assert_eq!(conn_a, conn_b, "connection output must be deterministic");

    let manifest_text = String::from_utf8(manifest_a).unwrap();
    assert!(manifest_text.contains("# GAP: skipped GET /invoices/{id}: path parameter"));
    assert!(manifest_text.contains("# GAP: skipped GET /legacy: deprecated"));
    assert!(manifest_text.contains("# GAP: skipped GET /search: required parameter 'q'"));
    assert!(manifest_text.contains("# GAP: pagination:"));
    assert!(manifest_text.contains("# GAP: incremental_sync:"));
    assert!(manifest_text.contains("api_version: runnel/v1"));
    assert!(manifest_text.contains("kind: manifest"));
    assert!(manifest_text.contains("type: bearer"));
    assert!(!manifest_text.contains("DeclarativeSource"));

    let validate = runnel()
        .args([
            "validate",
            "--connection",
            out_a
                .join("connections/acme-billing/connection.yaml")
                .to_str()
                .unwrap(),
        ])
        .output()
        .unwrap();
    assert!(
        validate.status.success(),
        "validate failed: {}",
        String::from_utf8_lossy(&validate.stderr)
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(all(feature = "http", feature = "localfs"))]
#[test]
fn openapi_yaml_with_apikey_header_and_root_array_validates() {
    let dir = temp_dir("apikey-yaml");
    let spec_path = dir.join("catalog.yaml");
    std::fs::write(
        &spec_path,
        r#"openapi: "3.1.0"
info:
  title: Catalog
  version: "1.0"
servers:
  - url: https://catalog.example.com
components:
  securitySchemes:
    apiKeyHeader:
      type: apiKey
      in: header
      name: X-Api-Key
paths:
  /items:
    get:
      responses:
        "200":
          description: list
          content:
            application/json:
              schema:
                type: array
                items:
                  type: object
                  properties:
                    sku:
                      type: string
                    qty:
                      type: integer
"#,
    )
    .unwrap();

    let out = dir.join("repo");
    let output = import_and_create(&spec_path, &out, "catalog");
    assert!(
        output.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );

    let manifest = std::fs::read_to_string(out.join("manifests/catalog/manifest.yaml")).unwrap();
    assert!(manifest.contains("api_version: runnel/v1"));
    assert!(manifest.contains("kind: manifest"));
    assert!(manifest.contains("type: api_key"));
    assert!(!manifest.contains("DeclarativeSource"));
    assert!(manifest.contains("X-Api-Key"));

    let validate = runnel()
        .args([
            "validate",
            "--connection",
            out.join("connections/catalog/connection.yaml")
                .to_str()
                .unwrap(),
        ])
        .output()
        .unwrap();
    assert!(
        validate.status.success(),
        "validate failed: {}",
        String::from_utf8_lossy(&validate.stderr)
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn openapi_ref_cycle_and_swagger2_fail_cleanly() {
    let dir = temp_dir("errors");

    let cycle_path = dir.join("cycle.json");
    std::fs::write(
        &cycle_path,
        serde_json::json!({
            "openapi": "3.0.0",
            "components": {
                "schemas": {
                    "Node": { "$ref": "#/components/schemas/Node" }
                }
            },
            "paths": {
                "/nodes": {
                    "get": {
                        "responses": {
                            "200": {
                                "description": "ok",
                                "content": {
                                    "application/json": {
                                        "schema": { "$ref": "#/components/schemas/Node" }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        })
        .to_string(),
    )
    .unwrap();
    let cycle_out = runnel()
        .args(["manifest", "import", "--from", "openapi"])
        .arg(&cycle_path)
        .output()
        .unwrap();
    assert!(!cycle_out.status.success());
    assert!(String::from_utf8_lossy(&cycle_out.stderr).contains("cycle"));

    let swagger2_path = dir.join("legacy.json");
    std::fs::write(
        &swagger2_path,
        serde_json::json!({
            "swagger": "2.0",
            "paths": {}
        })
        .to_string(),
    )
    .unwrap();
    let swagger_out = runnel()
        .args(["manifest", "import", "--from", "openapi"])
        .arg(&swagger2_path)
        .output()
        .unwrap();
    assert!(!swagger_out.status.success());

    let _ = std::fs::remove_dir_all(&dir);
}

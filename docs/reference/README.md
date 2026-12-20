# Runnel Reference

- [Glossary](glossary.md): one term for each concept; a review rule.
- **Documents**: a Pipeline document (`kind: pipeline`) holds its `source` and `destination` blocks inline, and `source.manifest` names a manifest of the bundle (`manifests/<id>/manifest.yaml`). See [JSON Schemas](../../schemas/README.md).
- [Manifest reference](runnel-manifest.md): `kind: manifest` (`api_version: runnel/v1`), a first manifest from flags with `runnel manifest create` ([guide](../operations/connector-from-documentation.md)), and a draft from an OpenAPI 3 document with `runnel manifest import --from openapi`.
- [Native manifest coverage](native-manifest-coverage.md): what a `kind: manifest` document can express today, in part, only through a raw component, or not yet.
- [Schema drift](schema-drift.md): experimental. How a change in a stream's schema is classified (additive, removal, widening, breaking), the `schema_drift` policy (including `undeclared`, for fields the schema does not declare), typed columns and the support of each destination.
- [Change capture](change-capture.md): experimental. What PostgreSQL, MySQL, SQL Server and BigQuery need before `replication_method: cdc` runs, and the limits of each.
- [CLI reference](cli.md) and [diagnostic codes](diagnostics.md).
- [Evidence per destination](evidence.md): which tests exist for a killed writer, a lost acknowledgement and a schema change on a later run, per destination type, checked against the code by a test.
- [Source conformance](source-conformance.md): generated. For each shipped source, whether a recording of its HTTP exchanges exists and replays (`dry-run --replay`). Experimental.
- [Data-quality checks](quality-checks.md): `quality` on a stream, with `min_records`, `not_null`, `freshness` and `valid_records`, evaluated before a commit for every destination. Experimental.
- [Webhook streams](streaming-webhooks.md): `streaming.form: webhook`, experimental. Records arrive as signed requests to a listener under `runnel run` or `runnel serve`, and are answered after the micro-batch commits; delivery is at least once.
- [Repair a stream's history](repair.md) and its [state contract](repair-state.md): `runnel repair`, stable on the object-store destinations (`gcs`, `local`, `s3`, `azure_blob`) and the table destinations `duckdb`, `postgres`, `mysql` and `mssql`, each with an end-to-end proof the Gate runs on every pull request ([evidence per destination](repair.md#evidence-per-destination)); experimental on `snowflake` and `redshift`; refused on the other destinations ([support by destination and operation](repair.md#support-by-destination-and-operation)).
- [gRPC streaming source](streaming-grpc.md): `form: grpc`, built with the `grpc` feature. Experimental, at-least-once; tested against a local test server only.
- [Source types](sources/README.md) and [destination types](destinations/README.md): one page per type, each opening with the same fact table (status, Cargo feature, modes, change capture or deduplication, formats, commit, repair, live evidence), and a comparison table per directory.
- **CLI Contract**: Unified exit codes (`0`, `2`, `3`, `4`, `64`), global `--json`, `--quiet`/`-q`, `--log-level`, and `completions <shell>`.
- **Security**: Fail-closed non-loopback `serve` bind guard, rotatable bearer tokens, OIDC JWT/JWKS policy, env allow-list, and egress URI validation.
- [Windows operator commands](windows-ops.md) for native PowerShell.
- [Compute Engine VM runbook](gce-vm-runbook.md) for scheduled runs with systemd.

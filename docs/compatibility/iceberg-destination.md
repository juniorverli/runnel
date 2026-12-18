# Iceberg destination (BigLake and generic REST catalogs)

Status: implemented for BigLake catalogs over GCS, and proven end to end on 2026-11-20: a PokeAPI pipeline in
`append` mode wrote a real BigLake Iceberg table, and BigQuery read it (see "End-to-end proof against BigLake and
BigQuery" below). Generic REST catalogs, on a `gcs`, an `s3` or an `azure_blob` destination, are tested with fake
transports only, and so are the AWS Glue profile, the Amazon S3 Tables profile, nested namespaces and the SigV4 signing:
they are Experimental. Iceberg on an `azure_blob` destination has run against no storage account, not even an emulator
of the Azure service that serves `abfss://`: it is Experimental. A live proof is written and has not been run (see
"Evidence for REST catalogs"). What is not implemented is listed at the end. Nothing here changes the commit pointer: the
snapshot is published after the commit.

Configuration. The `destination` and `output` blocks of the Pipeline, for a GCS destination:

```yaml
destination:
  manifest: gcs
  config:
    bucket: example-bucket
    table: iceberg
    format: parquet
    iceberg:
      catalog:
        type: biglake
        uri: https://biglake.googleapis.com/iceberg/v1/restcatalog
        warehouse: "bl://projects/PROJECT/catalogs/CATALOG"
      namespace: name
      table: name
output:
  write_mode: append             # or overwrite, overwrite_deduped, append_deduped
  schema: {type: object, properties: {id: {type: string}}}
```

Implemented:

- Configuration validation (`runnel-iceberg`, `contract.rs`, which owns the rules; the core runs them
  through its table-format hook in every build): Parquet only, the write modes
  above, one selected stream for a plain table name or several for a `{stream}` template (see
  "Several streams" below), date partitioning only as described below, identifiers of 1 to 128 letters,
  digits, underscores or hyphens, and a non-empty catalog warehouse. For `biglake`, the GCS adapter also
  requires the `bl://projects/PROJECT/catalogs/CATALOG` form, since a `gs://` warehouse is a
  single-bucket catalog, which the BigLake catalog endpoint answers with 404. A `rest` catalog's
  warehouse is optional and is not checked as a BigLake URI.
- Iceberg v2 encoding (`runnel-formats`, `iceberg.rs`): table schema with field IDs, the manifest,
  the manifest list, and the snapshot object. Summary values are strings, as the REST spec requires.
- Parquet data files with Iceberg field IDs (`encode_iceberg_parquet`). The data files of the table are the
  Parquet objects the destination commits; the publication writes only metadata (one manifest and one manifest
  list per snapshot) and never copies or rewrites a data file. The readers of committed records ignore field-ID
  metadata, so Parquet written with IDs still decodes.
- REST catalog client (`runnel-iceberg`, `rest.rs`, behind the `rest` feature; `biglake.rs`, behind the `biglake` feature): configuration prefix, namespace, load,
  create (the catalog chooses the table location), and commit guarded by
  `assert-ref-snapshot-id`.
- Snapshot publication (`runnel-iceberg`, `publish.rs`): publishes a view so the table equals the Runnel
  pointer's view. An `overwrite` lists every live data file; an `append` lists only the files that are new
  since the table's current snapshot (see "Appends and the snapshot summary" below). A retry writes nothing.
  A lost commit reply is resolved by reading the catalog back. A catalog ahead of the pointer is refused as stale.
- Run lineage on every snapshot: the summary properties `runnel.pipeline-id`, `runnel.run-id` and
  `runnel.origin-generation` (the Iceberg spec allows any string property in a snapshot summary), and the standard
  `parent-snapshot-id`, which names the snapshot the commit replaced as `main`. The pipeline ID and the run ID
  locate the run's manifest (`manifests/PIPELINE/RUN.json` in the destination bucket).
- A failed publication is caught up by the next run (see "A publication that fails" below).

Evidence:

- Unit tests with fake catalog and object stores in `destinations/iceberg/src/publish.rs` (38 publication and
  expiry tests), the REST client (`destinations/iceberg/tests/rest_catalog.rs`) and validation
  (`destinations/iceberg/tests/validation_golden.rs`). CLI-level tests against a fake REST catalog in
  `runnel/cli/tests/iceberg_rest.rs`.
- Live, against a development BigLake catalog (`RUNNEL_LIVE_ICEBERG=1`, ignored by default): two
  snapshots committed, a retry wrote nothing, and `pyiceberg` read the table back with the expected
  rows, field IDs and a single data file. Three contract details were found only by this run:
  the catalog's warehouse form, its location rule for tables, and the schema and summary forms.
  The test has no default catalog, namespace or bucket prefix. It needs `RUNNEL_LIVE_ICEBERG=1` and
  `RUNNEL_LIVE_ICEBERG_CATALOG`, `RUNNEL_LIVE_ICEBERG_NAMESPACE` (both starting with `runnel-e2e-`) and
  `RUNNEL_LIVE_ICEBERG_BUCKET_PREFIX`, and it is skipped when any is unset. Its table is named
  `runnel-e2e-live-<unix time>`, and it stops before it writes a data file when the catalog placed the table
  outside the prefix. See `destinations/iceberg/tests/iceberg_live.rs`.
- Live, with the `runnel` binary and BigQuery: see "End-to-end proof against BigLake and BigQuery" below.

Generic REST catalogs (`catalog.type: rest`), on a `gcs` or an `s3` destination:

    iceberg:
      catalog:
        type: rest
        uri: https://catalog.example.com/api/catalog   # https; no userinfo, query or fragment; 2048 bytes at most
        warehouse: optional string                     # 1 to 2048 bytes when given
        allow_insecure_loopback: false                 # optional, test aid: plain http on a loopback address
        auth:
          type: none | bearer | oauth2 | sigv4
          scope: optional                              # oauth2 only
          token_uri: optional https                    # oauth2 only
          client_auth: body | basic                    # oauth2 only; default body
          region: us-east-1                            # sigv4 only
          service: glue | s3tables                     # sigv4 only
        credentials_ref: secret reference              # required for bearer and oauth2; optional for sigv4; forbidden for none
      namespace: name                                  # a rest catalog: up to 8 levels separated by dots, area.sales
      table: name
      table_location: gs://BUCKET/PREFIX               # s3://BUCKET/PREFIX under an s3 destination, abfss://CONTAINER@ACCOUNT.dfs.core.windows.net/PREFIX under azure_blob; optional

- `none` sends no `Authorization` header. `bearer` sends the secret's token on every request.
  `oauth2` posts a client-credentials form to `token_uri`, or to `{uri}/v1/oauth/tokens` when
  `token_uri` is omitted. The token is cached until 60 seconds before it expires. One run reuses the
  same catalog, and so the same token, for its table read before the run and its publication after the
  commit.
- `client_auth` says how the client proves itself at the token endpoint. `body` (the default) puts
  `client_id` and `client_secret` in the form. `basic` sends them as HTTP Basic authentication and leaves
  them out of the form; the client id may not hold a colon. The Basic credentials are sent as given, not
  form-encoded first. `client_auth` needs `oauth2`.
- `sigv4` signs every request with AWS Signature Version 4, using the signer and the credential chain of the
  Amazon S3 client, and sends no bearer. `region` is a region such as `us-east-1`, `service` is `glue` or `s3tables` (the
  two services this release signs for), and the uri must be on the service's host, `https://glue.REGION.amazonaws.com/iceberg`
  or `https://s3tables.REGION.amazonaws.com/iceberg`, so the signature and the credentials never go to another host.
  `region` and `service` belong to `sigv4` only.
- Secret JSON, read from the secret named by `credentials_ref`: bearer `{"token": "..."}`; oauth2
  `{"client_id": "...", "client_secret": "..."}`; sigv4 `{"access_key_id": "...", "secret_access_key": "...",
  "session_token": "..."}` with `session_token` only for a temporary key. The JSON must hold exactly these fields. An
  unknown field, a missing one, a non-string value or a duplicate key fails the run before any request is
  sent. The failure message names no value. A `sigv4` catalog without `credentials_ref` is signed with the AWS credential chain
  (environment, shared config, web identity, instance metadata), as the `s3` destination is.
- `scope` is 1 to 256 characters of letters, digits, `:`, `.`, `_`, space or `-`, and needs `oauth2`.
  `token_uri` needs `oauth2`. `auth.type` defaults to `none`.
- `allow_insecure_loopback: true` allows plain `http://` for the catalog uri and the `token_uri` when the host is
  `127.0.0.1`, `localhost` or `[::1]` and the port is not 80. Any other `http://` uri is refused before a connection,
  as the S3 destination refuses it. It is for a catalog on the same machine, such as a container used to test a pipeline;
  never set it for a remote catalog. It takes a `rest` catalog, and a `biglake` catalog refuses it.
- `table_location` starts with `gs://<bucket>/` under a `gcs` destination, `s3://<bucket>/` under an `s3`
  destination and `abfss://<container>@<account>.dfs.core.windows.net/` under an `azure_blob` destination, where the
  bucket, or the container and the storage account, are the destination's own. It needs a path after the bucket, and no `..`
  or `?`. The catalog gets it when it creates the table; an existing table keeps its location. An existing table
  whose location is `s3a://<bucket>/...` is accepted under an `s3` destination. Data file paths in a snapshot are written with the destination's scheme.
- Under an `s3` destination the data files are the Parquet objects the destination committed, in its own bucket, and the
  publication writes the manifests and the manifest lists there through the destination's own object store, with the
  destination's own credentials. The catalog writes `metadata.json` with its own. The two never share a credential.
- The BigLake rules stay as they were, with two refusals added. The uri must name
  `biglake.googleapis.com`, since the Google token is sent to it. `auth` and `credentials_ref` are refused,
  since Google's application default credentials authenticate BigLake.
- The credential is read once, before the run, through the run's secret port, with no version pin. It
  is not written to the commit pointer or to any run state. Both catalog reads of the run use that one
  credential. A rotation after that read does not affect the run: the publication is idempotent and
  never changes the commit pointer.

Evidence for REST catalogs, all with fake transports and no network:

- Validation golden: `iceberg_rest_catalog_validation` and `iceberg_biglake_validation_unchanged` (the
  17 pinned cases are unchanged).
- CLI tests (`runnel/cli/tests/iceberg_rest.rs`): the document's uri and bearer reach every
  request, and the table is read before the commit (`iceberg_rest_run_uses_the_document_uri_and_auth`);
  an oauth2 form is posted once and its token reused (`iceberg_rest_oauth2_posts_the_form_once_and_reuses_the_token`);
  `none` sends no authorization (`iceberg_rest_none_sends_no_authorization`); a malformed secret is refused
  without a request or a value in the message (`iceberg_rest_secret_json_is_strict`); the BigLake path
  uses the document's uri and the ADC token (`iceberg_biglake_uses_the_document_uri_and_the_adc_token`).
- Fake transports also cover: the `s3` destination's snapshot publication and its location rules (`adapters/iceberg/tests/unit/publish/tests.rs`,
  `runnel/cli/tests/iceberg_rest.rs`), loopback http and its refusals (`adapters/iceberg/tests/rest_catalog.rs`,
  `bearer_hardening.rs`), the SigV4 signer (`adapters/iceberg/tests/unit/sigv4/tests.rs`, one vector copied from memory
  of the AWS test suite, which a reviewer must check against the published suite), Basic client authentication
  (`rest_catalog.rs`), and the Glue profile rules (`validation_golden.rs`).
- Not proven: a live run against any REST catalog (Polaris, Nessie, Lakekeeper, Glue or another). A gated proof is written and
  has not been run: `adapters/iceberg/tests/rest_live.rs` (ignored; opt in with `RUNNEL_LIVE_REST_ICEBERG=1` and the
  `RUNNEL_LIVE_REST_ICEBERG_*` variables, which it names and for which it has no default) creates a table in the namespace and bucket the operator names, publishes
  two snapshots, retries the second and checks the catalog reports both. `dev/scripts/live-proofs/prove-rest-iceberg.sh` runs it, then counts the rows through Trino,
  and through a second Trino catalog with vended credentials when one is named. Until a maintainer runs it and records the result here, every `rest` catalog
  below is Experimental.

### Catalog recipes

One configuration block for each catalog. The evidence label is Experimental for every `rest` catalog, because no run against
a real server is recorded. Facts about an outside product, marked **unverified**, come from memory of its documentation, were
not checked against the product and are claims to check before relying on them. Facts about this code are tested with fake transports only.

| Catalog | Auth | Evidence | Unverified claims to check |
|---|---|---|---|
| Apache Polaris | `oauth2` | Experimental | Base `https://HOST/api/catalog`; `warehouse` is the catalog name; the token endpoint is the default `{uri}/v1/oauth/tokens`; scope `PRINCIPAL_ROLE:ALL`; the catalog's storage configuration must allow the table location. |
| Snowflake Open Catalog | `oauth2` | Experimental | The managed Polaris; base `https://ORG-ACCOUNT.snowflakecomputing.com/polaris/api/catalog`; same settings as Polaris. |
| Lakekeeper | `oauth2` or `bearer` | Experimental | Base `https://HOST/catalog`; the OIDC provider's token endpoint goes in `token_uri` with its scope. |
| Nessie | `none` or `bearer` | Experimental | Base `https://HOST/iceberg`; the prefix is a branch name such as `main`. |
| AWS Glue | `sigv4` | Experimental | Endpoint `https://glue.REGION.amazonaws.com/iceberg`; `warehouse` is the 12-digit account ID; the IAM actions needed (`glue:GetCatalog`, `GetDatabase`, `GetDatabases`, `CreateDatabase`, `GetTable`, `GetTables`, `CreateTable`, `UpdateTable`); a Glue database has no default table location; Glue lower-cases names. |
| Amazon S3 Tables | `sigv4` with `service: s3tables` | Experimental, likely unfit (see below) | Endpoint `https://s3tables.REGION.amazonaws.com/iceberg`; signing name `s3tables`; `warehouse` is the table bucket ARN; the config prefix is the URL-encoded ARN, with `%3A` and `%2F`; whether the service takes a table location outside its own bucket. |
| BigLake | Google application default credentials | Live run 2026-11-20 (see below) | None for the BigLake path. |
| Databricks Unity Catalog | `bearer`, or `oauth2` with `client_auth: basic` | Unproven; do not rely on it | Base `https://WORKSPACE/api/2.1/unity-catalog/iceberg-rest`; token endpoint `https://WORKSPACE/oidc/v1/token` with scope `all-apis` and Basic client authentication; whether an external engine may create an Iceberg table and commit snapshots, and under which grants (external data access enabled, an `EXTERNAL USE SCHEMA` grant); `warehouse` is the Unity Catalog catalog name. |

A catalog that owns the table's storage, such as a Unity Catalog managed table, does not fit: the publication writes
manifests into the destination's own bucket with the destination's own credentials. Amazon S3 Tables is in the same case and is
described below. A Hive metastore speaks Thrift, not the REST protocol,
and is not supported.

Polaris, Lakekeeper or Nessie on an `s3` destination (**unverified** as to the catalog's side; the Runnel side is tested with fake transports):

```yaml
destination:
  manifest: s3
  config:
    bucket: example-bucket
    region: us-east-1
    table: iceberg
    format: parquet
    iceberg:
      catalog:
        type: rest
        uri: https://catalog.example.com/api/catalog
        warehouse: example-catalog
        auth: {type: oauth2, scope: "PRINCIPAL_ROLE:ALL"}
        credentials_ref: env:CATALOG_CLIENT
      namespace: raw
      table: records
      table_location: s3://example-bucket/records
```

A catalog on this machine, over plain http, for a test:

```yaml
      catalog:
        type: rest
        uri: http://127.0.0.1:8181/api/catalog
        allow_insecure_loopback: true
        auth: {type: oauth2}
        credentials_ref: env:CATALOG_CLIENT
```

AWS Glue (**unverified** as to Glue's side; the signing and the validation rules are tested with fake transports, and the signer's published vector is copied from memory):

```yaml
destination:
  manifest: s3
  config:
    bucket: example-bucket
    region: us-east-1
    table: iceberg
    format: parquet
    iceberg:
      catalog:
        type: rest
        uri: https://glue.us-east-1.amazonaws.com/iceberg
        warehouse: "123456789012"
        auth: {type: sigv4, region: us-east-1, service: glue}
      namespace: raw
      table: records
      table_location: s3://example-bucket/raw/records
```

The Glue profile is a set of validation rules, with the code `RNL-DESTINATION-ICEBERG-GLUE-INVALID`: the `warehouse` is a 12-digit
account ID, the destination is `s3`, `table_location` is given, and the namespace and table names are lowercase letters, digits and underscores. They apply when
`auth.type` is `sigv4` with `service: glue`. Each rule restates a Glue constraint from memory, **unverified**, and none was checked on an account.

Amazon S3 Tables (**unverified** and probably unfit; the signing, the host pin and the warehouse rule are tested with fake transports):

```yaml
destination:
  manifest: s3
  config:
    bucket: example-bucket
    region: us-east-1
    table: iceberg
    format: parquet
    iceberg:
      catalog:
        type: rest
        uri: https://s3tables.us-east-1.amazonaws.com/iceberg
        warehouse: arn:aws:s3tables:us-east-1:123456789012:bucket/example-table-bucket
        auth: {type: sigv4, region: us-east-1, service: s3tables}
      namespace: raw
      table: records
```

The S3 Tables profile is a set of validation rules, reported as `RNL-DESTINATION-ICEBERG-CATALOG-INVALID`: `warehouse` is a table bucket ARN,
`arn:aws:s3tables:REGION:ACCOUNT:bucket/NAME`, in the region of the signature; the destination is `s3`; the namespace has one name. They apply when
`auth.type` is `sigv4` with `service: s3tables`. The client takes the percent escapes and the colons of the prefix the service returns (the ARN
URL-encoded), and refuses an escape that hides a dot or a control byte. Every statement about the service is from memory and **unverified**: the signing name,
the endpoint, the prefix form, whether the service needs the `x-amz-content-sha256` header, and whether it double-encodes a path as the signer
does for a service other than Amazon S3.

**Why it is probably unfit.** A table of S3 Tables lives in a bucket the service owns. The publication writes its metadata into the destination's own
bucket and refuses a table whose location is in another bucket (`RNL-ICEBERG-PUBLICATION-LOCATION-BUCKET`), so a table the service created in its
own bucket is refused at the first run unless the service accepts a table location in the destination's bucket, which is not known. The Runnel control
records and staging objects cannot be put in a table bucket either. The profile keeps the door open for an operator with an account to
check this; it is not a supported way to publish.

Iceberg on Azure Blob Storage (**experimental**; no storage account has run it, and no emulator serves the `abfss://` endpoint):

```yaml
destination:
  manifest: azure_blob
  config:
    container: warehouse
    account: examplestorage
    auth: managed_identity
    table: iceberg
    format: parquet
    iceberg:
      catalog:
        type: rest
        uri: https://catalog.example.com/api/catalog
        warehouse: example-catalog
        auth: {type: oauth2, scope: "PRINCIPAL_ROLE:ALL"}
        credentials_ref: env:CATALOG_CLIENT
      namespace: raw
      table: records
      table_location: abfss://warehouse@examplestorage.dfs.core.windows.net/records
```

- The table's location is `abfss://CONTAINER@ACCOUNT.dfs.core.windows.net/PATH`: the container and the storage account of the destination
  document, with the Data Lake Storage domain `dfs.core.windows.net`. The publication writes its metadata through the destination's own Blob client,
  to the container, at the path after the authority, and compares the table's location with that authority as it does a bucket. A table in another
  container, another account or another store is refused before the run writes a data file. A storage account of a sovereign cloud (another domain), and
  an `endpoint` other than the public one, are not formed into an `abfss://` location: **unverified**.
- A `biglake` catalog is refused for this destination, as for `s3`. The `rest` catalogs above need the catalog's own side to accept an `abfss://` location,
  which each of them does with its own storage configuration: **unverified**.
- A storage account with a hierarchical namespace (Azure Data Lake Storage Gen2) is the one an engine reads through `abfss://`. Runnel writes through the Blob
  endpoint, the same objects. Whether a reader sees the same paths on an account without a hierarchical namespace is not checked.
- The build needs `azure` and `iceberg-rest` (or `iceberg`).

Databricks Unity Catalog (**unproven**; whether a workspace accepts the writes is not known):

```yaml
      catalog:
        type: rest
        uri: https://WORKSPACE.example.com/api/2.1/unity-catalog/iceberg-rest
        warehouse: example_catalog
        auth: {type: oauth2, token_uri: "https://WORKSPACE.example.com/oidc/v1/token", scope: all-apis, client_auth: basic}
        credentials_ref: env:CATALOG_CLIENT
```

A reader that uses vended credentials (Trino or Spark against Polaris, **unverified**) gets credentials scoped to the table location, and
the data files lie under the destination's staging folders, which may be outside a table location the catalog chose. Set `table_location` to the destination prefix
root, as in the first block, and expect the catalog to limit one table to one prefix if it forbids overlapping locations. The gated proof above is what
settles this; until it runs, it is a risk, not a result.

Date partitioning (one identity partition):

- A top-level `date_partitioning` on an Iceberg destination writes the Runnel date partitions, as an
  object destination does, and the table gets one partition field: `identity` on
  `_runnel_partition_date` (field ID 1000, spec ID 0). The computed date column is part of the table
  schema, typed `date`. The shared date rules apply unchanged: direct layout, run-level publication,
  immediate compaction and no full-refresh continuation. Parquet is required.
- The table keeps one spec. A new table is created with it. An existing table must already have exactly
  this spec, or the publication fails as `SchemaChange` and commits nothing. A partitioned table refuses
  an unpartitioned publication, and an unpartitioned table refuses a partitioned one.
- Each live object's partition day comes from its own path segment `partition_date=YYYY-MM-DD`. An object
  without exactly one such segment fails the publication as `Invalid`; it is never placed by a guess.
- `date_partitioning` inside `stream_overrides` is refused with `RNL-DESTINATION-ICEBERG-PARTITIONING-INVALID`.
- Not supported: other transforms (`day` or `hour` on a source column, `bucket`, `truncate`), several
  partition fields, and changing the spec of a table that exists.
- Data location: the CLI builds each data file's path as `gs://BUCKET/...` under a `gcs` destination, `s3://BUCKET/...` under an `s3` destination and `abfss://CONTAINER@ACCOUNT.dfs.core.windows.net/...` under an `azure_blob` destination.

Nested namespaces (a `rest` catalog; **unverified** against any catalog):

- `iceberg.namespace` is one name or up to 8 names separated by dots, such as `area.sales.eu`; each name is 1 to 128
  letters, digits, underscores or hyphens. A namespace of one name behaves as it always did. Anything else is refused with
  `RNL-DESTINATION-ICEBERG-IDENTIFIER-INVALID` at `/iceberg/namespace`, before any request. A `biglake` catalog and a
  `sigv4` catalog for `s3tables` take one name, and a Glue catalog takes lowercase names without a dot.
- The client creates each level, the outermost first, because a catalog refuses a child whose parent does not exist; a level
  that exists is not an error. Every request path carries the levels joined by the unit separator (0x1F), written `%1F`, and every body
  carries the levels as an array, as the Iceberg REST specification describes. Whether Polaris, Lakekeeper or Nessie accept this form for
  each of their versions, and how deep each lets a namespace go, is not checked. The limit of 8 levels is this release's own.
- A dotted name is the only way to write a nested namespace. The catalog's `namespace-separator` configuration
  property, which a newer REST specification lets a catalog return, is not read: the client always sends `%1F`.

Several streams (one table per stream):

- `iceberg.table` is a plain identifier or a template with exactly one `{stream}` placeholder, with
  letters, digits, underscores or hyphens around it. A plain identifier is the table of the one selected
  stream, exactly as before; more than one selected stream with a plain identifier is refused with
  `RNL-DESTINATION-ICEBERG-STREAM-COUNT`. A template gives each selected stream a table of its own in the
  one namespace, with the one catalog.
- A stream's table name is the template with `{stream}` replaced by the stream's name, each character
  outside `[A-Za-z0-9_]` turned into `_` (`ice_{stream}` and `a-b/c d` give `ice_a_b_c_d`). The result is
  at most 128 characters. A name that sanitizes to nothing, a result over 128 characters, or two selected
  streams that map to one table name is refused with `RNL-DESTINATION-ICEBERG-IDENTIFIER-INVALID` at
  `/iceberg/table`, before the run asks anything of the source, the catalog or a bucket. A template with
  no or two `{stream}`, or other characters around it, is refused by validation with the same code.
- Each table has its own schema: the destination's `stream_schemas` entry for the stream's name when it
  has one, else `schema`. Each table has its own field IDs, read from that table before the run and
  written into that stream's Parquet only; the publication refuses a stream's snapshot if that table's
  field IDs moved during the run.
- `table_location`, when given, is the parent of the template's tables: each table is created under
  `<table_location>/<table name>`. A plain table keeps `table_location` as written.
- After the commit, each selected stream publishes in declaration order, from its own view in the commit
  pointer, with the pointer's generation as its snapshot ID. One stream's failure is printed and does not
  stop the others; publication never changes the commit pointer. One line per stream, naming the table and
  no value: `iceberg table NAME: snapshot published`, `snapshot already published`, or
  `publication pending (REASON); the next successful run publishes the full view`.
- The catalog is opened once for the table reads before the run and once for the publication, and serves
  every stream, so a REST catalog's OAuth token is fetched once.
- Not supported: several namespaces, a different catalog per stream, `date_partitioning` per stream, and
  parallel publication.

Schema evolution (by column name):

- A column the table already has keeps its field ID. A changed type is refused as `SchemaChange`. A required
  column may not become optional; the same refusal applies. An optional column may become required in the desired
  schema, and the table keeps its own optional definition. Nothing is committed for a refused change.
- A new column gets the next ID that was never used, and is optional in the new schema version. The
  version becomes current in the same commit, guarded by `assert-current-schema-id`.
- A column the table has that the desired schema no longer names is a removal. It is refused as `SchemaChange`,
  and nothing is committed. The table keeps the column and its data files, so the column stays in the table's
  schema; a later column never reuses an ID the table has held.
- The field IDs the run's Parquet uses are loaded from the table before the run, and the publication
  refuses to commit if the table's IDs moved during the run.
- A table that does not exist yet is created before the run writes anything, from the same schema the
  publication uses. The run's Parquet then takes the field IDs the catalog returned for the table, so a catalog
  that numbers a new table's fields itself cannot leave the run's files with IDs the table does not declare. A run
  that fails after the creation leaves an empty table; the next run loads it, creates nothing and appends to it.
Verification of the write modes against the development catalog:

- `overwrite` and `overwrite_deduped` ran live. `overwrite_deduped` on the PokeAPI stream published
  1351 rows with 1351 distinct names, so the merged view contained no duplicates.
- `append_deduped` ran live from a local PostgreSQL 16 source (incremental cursor `updated_id`,
  primary key `id`) into `runnel_live.pg_orders`. Run 1 read 5 rows and published 5. Run 2, after
  two source updates and two inserts, read only the 4 changed rows (cursor 5 to 9) and published
  a merged view of 7 rows with 7 distinct ids and the updated values. Run 3, with no source change,
  read 0 rows and republished the same 7. A pyiceberg reader saw the same 7 rows.
- `append_deduped` is accepted only for an incremental stream. `compact_every_runs` defaults to 1,
  which is the only value Iceberg accepts for it; the native PostgreSQL source refuses the field.
- A PostgreSQL source password resolved through Secret Manager failed when the project was named
  by ID: Secret Manager answers with the project number. `validate_pin` now accepts that alias for
  the same secret and version.

The control columns:

- The table takes the four `_runnel_*` control columns every pipeline's output carries, which the
  sink writes into every data file: `_runnel_raw_id` (string, required), `_runnel_generation_id` (long,
  optional), `_runnel_extracted_at` (timestamp with zone, required) and `_runnel_metadata_json` (string, required).
- Reserved field IDs. Each `_runnel_*` column has a fixed Iceberg field ID, not a number counted from the
  table's other columns: `_runnel_raw_id` 1000000000, `_runnel_generation_id` 1000000001,
  `_runnel_extracted_at` 1000000002 and `_runnel_metadata_json` 1000000003. The whole block is 1000000000 to 1000000099.
- Why this block: user columns count up from 1 and skip the block, and the partition field IDs (1000 and up) are a
  separate numbering. A user column reaches the block only after about a billion columns; if the counter gets
  there, it jumps over the block. The IDs sit far below Iceberg's metadata-column IDs near 2147483647.
- BigLake numbers a new table's fields itself and ignores the requested IDs: on the real catalog the columns of the
  PokeAPI table got 1 to 7 (`_runnel_extracted_at` 1, `_runnel_generation_id` 2, `_runnel_metadata_json` 3, `_runnel_raw_id` 4,
  `name` 5, `url` 6, `_runnel_record_json` 7), observed on 2026-11-17 and again on 2026-11-20. The run creates the table
  before it writes and takes the IDs the catalog returned, so its Parquet and the table agree. The reserved block holds
  only on a catalog that keeps the requested IDs.
- The control columns are plain Iceberg types (`string`, `long`, `timestamptz`), so the table spec holds every one of
  them, and they need no partition or sort spec. BigQuery reads all four from the BigLake table (see the end-to-end
  proof): no null in any of them over 8,106 rows, and `_runnel_metadata_json` parses with `JSON_VALUE`.
- A stream column named after one of the four control columns is refused with
  `RNL-DESTINATION-METADATA-COLLISION`: the names are reserved.

- `_runnel_record_json` carries the whole canonical record, so a declared column
  such as `name` also appears inside it. The cost is extra storage. `_runnel_record_json` is not a record of undeclared
  fields only.

Appends and the snapshot summary:

- An `overwrite` writes one new manifest that lists every live file, and the manifest list carries nothing forward.
- An `append` writes one new manifest for the files that are new since the table's current snapshot, and its manifest
  list keeps the current snapshot's manifests by reference. The earlier manifest files are not rewritten, and the list
  names them again with each entry unchanged, so the counts stay those the manifest file holds: its files are still
  counted as added, by the snapshot that wrote the manifest. The totals in the summary count those files once. A commit
  therefore grows the list by one entry (its path and counts, about 250 bytes; 1,191 bytes at one manifest and 64,495 bytes at 256, measured on the real catalog) and writes no data-file entries for
  files already in the table. An append carries at most 256 manifests. The append that would carry more lists every
  live file in one manifest instead, an `overwrite`, and the list returns to one entry; the next append reuses it.
  The list therefore stays far below the 1 MiB read cap.
- Per-commit size bound. Until the regroup, the list grows by one entry per commit, and only the commit count sets
  its length: after n commits (n below 256) it names n manifests, and its bytes depend on the commit count and not on
  how many files each commit adds. A test publishes 50 commits of one file and 50 commits of twenty files, and checks
  that the lists are equal entry for entry and byte for byte; only the new manifests differ. So a commit writes at
  most a list of 256 entries, about 64 KB (measured live), plus its own new manifest. That manifest's size depends on the files that
  commit adds, and not on the files already in the table. An existing list over that cap cannot be read, so the next
  append takes the same full listing and resets the list.
- An append uses the current snapshot as its base only when that snapshot's summary holds `runnel.view-files` and
  `runnel.view-sha256`, and the first `runnel.view-files` files of this view hash to `runnel.view-sha256`. The digest
  covers each file's path, record count, size and partition day, in view order. A rewritten view (compaction or
  replacement at the origin), a snapshot without the digest, a manifest list that cannot be read, or a list whose
  files do not add up to the digest's count, sends the publication to the full listing, recorded as `overwrite`.
  A table's first snapshot is an append that lists every file. A publication that lists every file also writes a
  `runnel_iceberg_full_listing` event with `table` and `reason`, which `runnel serve` forwards; see
  [run status and logs](../operations/run-status-and-logs.md).
- A snapshot whose view gained no files still publishes: its new manifest is empty, and the earlier manifests stay.
- Snapshot summary keys, beside the standard `operation`, `added-data-files`, `added-records`, `total-data-files`
  and `total-records` (the totals cover the carried manifests too):
  - `runnel.origin-generation`: the origin pointer generation. It equals the snapshot ID.
  - `runnel.run-id`: the ID of the run that committed that generation, 1 to 256 printable ASCII characters without spaces.
  - `runnel.pipeline-id`: the pipeline whose commit pointer holds the view, with the same character rule. A
    pipeline ID the summary cannot hold is refused before anything is written
    (`a_pipeline_id_that_is_not_printable_ascii_is_refused_before_any_effect`).
  - `runnel.view-files` and `runnel.view-sha256`: the base for the next append, described above.
- Every snapshot after the first names its parent (`parent-snapshot-id`): the snapshot `main` named when the commit
  was planned, which `assert-ref-snapshot-id` asserts in the same commit. The manifest list's Avro metadata carries the
  same `parent-snapshot-id`. Readers follow it for the table's history and for incremental reads between two snapshots.
- Idempotency: the snapshot ID is the origin pointer generation, so a catalog whose `main` already holds this
  generation already holds this origin commit. The publication reports `AlreadyPublished` and writes nothing, and the
  catalog keeps one snapshot per generation. The run ID is recorded beside the generation in the summary, for audit.
  A call that names the same generation with another run also writes nothing, because the generation already
  fixes the view; the outcome is the same as before run IDs were recorded. A call that names a generation the catalog
  holds with a different view, by its file count and digest, is refused with `RNL-ICEBERG-PUBLICATION-VIEW-MISMATCH`
  and writes nothing. A table whose metadata is not format version 2 is refused with
  `RNL-ICEBERG-PUBLICATION-FORMAT-VERSION` before anything is written. The read-back after a lost commit reply
  applies the same rule.

## End-to-end proof against BigLake and BigQuery

Proof date: 2026-11-20.

- Setup. A multi-bucket BigLake catalog (`gcloud beta biglake iceberg catalogs create runnel_e2e_iceberg
  --catalog-type=biglake --default-location=gs://example-bucket/warehouse`) and a namespace of the same name, in a
  development project (`example-project` here) and a regional bucket in `us-central1`. The pipeline is
  the PokeAPI pipeline that `runnel pipeline create --source pokeapi` generates, with `write_mode: append`, and the destination
  of the configuration above with `warehouse: bl://projects/example-project/catalogs/runnel_e2e_iceberg` and table
  `pokemon_append`. The binary is `runnel` built with `--features iceberg`. Underscores, not hyphens, in the catalog,
  namespace and table names keep the BigQuery name valid.
- BigQuery reads the table through the catalog with no external table to create: `SELECT ... FROM
  \`example-project.runnel_e2e_iceberg.runnel_e2e_iceberg.pokemon_append\`` (project, catalog, namespace, table), with
  the query location set to the catalog's region (`bq --location=us-central1`). The table the run creates has
  `gcp.biglake.bigquery-dml.enabled=false`: BigQuery reads it, and only Runnel writes it.
- Three appends. Each run read the 1351 PokeAPI pokemon (two pages) and published one snapshot. BigQuery counted 1351,
  2702 and 4053 rows after runs 1, 2 and 3, and `FOR SYSTEM_TIME AS OF` each snapshot's time gives the same three
  counts. Grouped by `_runnel_generation_id` and by the run ID in `_runnel_metadata_json`, each run holds exactly 1351 rows.
- The third run lists only its own file. Its manifest list names three manifests: the two that snapshots 1 and 2
  wrote, carried by reference, and one new manifest whose only entry is the third run's data file (`added_files 1`,
  summary `added-data-files 1`, `total-data-files 3`). No manifest was rewritten: the table holds one manifest and one
  manifest list per snapshot.
- Lineage, read from the table metadata: every snapshot's summary holds `runnel.pipeline-id`
  (`runnel-e2e-iceberg-append`), `runnel.run-id`, `runnel.origin-generation`, `runnel.view-files` and
  `runnel.view-sha256`, and snapshots 2 to 4 name their parent.
- A failed publication. Run 4 was killed with SIGKILL as soon as its commit appeared in the commit pointer (12.4 s
  after it started), before its catalog commit. The table stayed at snapshot 3, and BigQuery still counted 4053 while the
  pointer's view held 5404 rows. Run 5 then published one `append` snapshot whose new manifest lists two data files, run
  4's and run 5's, with snapshot 3 as its parent; nothing was relisted. BigQuery counted 6755, 1351 for each of the five
  generations, with 6755 distinct `_runnel_raw_id` and no null in any column.
- Control columns: the four `_runnel_*` columns are in the table (BigLake numbered the fields 1 to 7) and BigQuery
  reads them; `JSON_VALUE(_runnel_metadata_json, '$.runnel.run_id')` gives each row's run.
- Visibility in BigQuery. The time from the catalog commit (the `snapshot published` line, printed when the commit
  returns) to BigQuery seeing the new snapshot was below what the probe can resolve: in all 11 samples (runs 1, 2, 3 and 5
  of this table, and runs 1, 2, 3, 5, 7, 8 and 9 of a first table with the same pipeline shape, made before
  `parent-snapshot-id` was added) the first query, started 0.00 to 0.09 s after the commit, already returned the new count.
  The query itself took 4.6 to 16.0 s from start to result (median 10.6 s), so a reader sees a new snapshot about one
  query time after the commit.
- Run time: 14.4 to 22.0 s per append from start to `snapshot published` (PokeAPI fetch, Parquet, commit, publication),
  on a development laptop with a concurrent build running for the slower ones; 23.4 and 27.3 s for the two runs that
  followed a killed run.
- Cost: the 149 BigQuery queries of the whole proof (both tables, polls included) billed 52,428,800 bytes in total, about
  USD 0.0003 at the on-demand rate of USD 6.25 per TiB.

A publication that fails:

- The publication runs after the commit. When it fails (the catalog refuses or cannot be reached), the run stays
  succeeded, logs `runnel_iceberg_publication_pending` and prints `iceberg table NAME: publication pending (REASON); the
  next successful run publishes the full view`. When the process dies between the commit and the catalog commit, it
  logs nothing. Either way the table stays at the snapshot it had.
- The next run, or an idle run, publishes the pointer's whole view as one snapshot. Its base is the snapshot the table
  holds, not the one that failed, so its new manifest lists every file the table does not list yet: the missed run's and
  its own, and no file the table already lists. Its parent is the snapshot the table held, and its summary names the
  run that committed the newest generation. The missed generation never becomes a snapshot of its own.
- Offline evidence: `iceberg_the_run_after_a_failed_publication_appends_the_missing_files_and_only_those` in
  `runnel/cli/tests/iceberg_rest.rs` (fake REST catalog: generation 3 refused, generation 4's snapshot adds files 3
  and 4 and carries the two earlier manifests), and
  `an_idle_run_publishes_a_pending_snapshot_once_and_then_asks_the_catalog_nothing_more`.
- Live evidence: see the end-to-end proof above. A run was killed right after its commit, before its catalog commit,
  and the next run's snapshot added both runs' files.

BigLake table location (found 2026-11-21, with a Runnel Transform derived table):

- BigLake keeps a table under the catalog's default location, in the namespace path. It refuses a `table_location` outside
  that path: `400 INVALID_ARGUMENT, "Setting table location outside of namespace path is not allowed for BigLake catalogs in
  this project."`
- The publication writes the manifest and the manifest list in the destination bucket, and reads them back from there. Before
  the check below, a destination bucket other than the table's let the run commit and print `iceberg table NAME: snapshot
  published`, while the catalog's snapshot named manifest lists that sat in the destination bucket, not the table's. BigQuery
  then failed with `matched no files`. Now the table is checked after it is loaded or created, before the run writes its
  Parquet, and a table in another bucket is refused with `RNL-ICEBERG-PUBLICATION-LOCATION-BUCKET`. Nothing is written or
  committed for it.
- So a BigLake destination's `bucket` is the bucket of the catalog's default location, for example `example-bucket`, and its
  `prefix` names a new folder in that bucket. The data files and the staging objects go under that prefix.

Herbarium derived as an Iceberg table (2026-11-21):

- A Runnel Transform transform reads the committed view of the Herbarium raw pipeline through a `view` source. Its one output,
  `survey_readings`, is an `append_deduped` Iceberg table keyed by survey, reading, segment type and segment start,
  ordered by extraction time. The serve project runs it after each committed raw run (see
  [Runnel Transform in a serve project](../operations/transform.md#runnel-transform-in-a-serve-project)).
- Measured on a development BigLake catalog, in a new folder of the catalog's bucket, with the raw view at 3,075 reads over 281
  surveys: the table held 1,714 rows, 1,714 distinct leg keys and 281 surveys, and BigQuery read them through the
  four-part name. The leg keys equal the raw view's leg keys in both directions. Counts and keys only are recorded here.
- By default (`incremental_merge` omitted or `false`), a run with new raw rewrites the whole merged view as an `overwrite`
  that lists every live file. With `incremental_merge: true` in `destination.config` (enabled in that project), `append_deduped` keeps untouched committed objects by reference and merges only
  objects whose keys appear in the new batch: a run with only new keys publishes an `append` snapshot listing only the new
  files, a run that replaces keys publishes an `overwrite` carrying untouched manifests by reference and rewriting only
  affected manifests with surviving entries marked `EXISTING`, and an unchanged run publishes nothing.
- An idle run (no new raw) commits nothing, publishes nothing and reports `idle: true`.

Cargo features: `iceberg-rest` builds the REST catalog client, the snapshot publication and the SigV4 signer, with no Google Cloud crate, so
`--features s3,iceberg-rest` and `--features azure,iceberg-rest` publish to a catalog of Amazon or Azure without compiling Google's code. `biglake` adds the
BigLake client, Google's application default credentials and Cloud Storage (and enables `gcs`). `iceberg` is both, as it was before the split.
See [Build features](../operations/build-features.md).

Maintenance:

- `runnel iceberg maintain` (feature `iceberg-rest`, or `iceberg`) expires old snapshot references. It keeps the newest 20
  snapshots by sequence number (`--retain-snapshots`, at least 1) and every snapshot a ref names: `main`, other
  branches and tags. The count is the number of newest snapshots, so `main` counts among them when it is one of the
  newest, and it is kept in addition to them when a rollback moved it back. A snapshot a ref names counts once. The
  command opens the catalog and reads the credential the way a run does. Expiry is a metadata commit: it asserts the
  snapshot every ref names (`assert-ref-snapshot-id`, `main` first), deletes no object, and commits nothing when no
  snapshot is old enough, so a rerun changes nothing. A publication that moved `main`, or a writer that moved another
  ref, makes the expiry commit refuse, and the next run retries.
  The command goes through every table of the destination and prints one line per table: `expired N snapshot
  references`, `no snapshot to expire`, `warning: not published yet, nothing to expire` for a table the catalog does
  not have yet (exit 0, so a scheduled job on a fresh destination passes), or `refused (CODE)`. A refused table does not
  stop the tables after it. The command exits 1 at the end when any table was refused, and an unreachable catalog is a
  refusal (`RNL-ICEBERG-PUBLICATION-CATALOG`), not a missing table.
  A refused expiry commit (409) reads the table again and reports only what the table says. When no snapshot is left
  to expire, the outcome is `no snapshot to expire` and exit 0; when references remain, the outcome is a refusal
  (`RNL-ICEBERG-PUBLICATION-STALE`), and the next run retries. A process never reports removals another writer made.
  A commit whose reply was lost is decided from the table's state: its references gone means it applied.
  Fencing: the command does not take the origin's fencing epoch, and `assert-ref-snapshot-id` alone is enough. The
  origin fence orders origin commits, and expiry changes no origin object and no data. The only state it changes is
  which non-current snapshots the catalog still names, and both writers of the table, publication and expiry, assert
  `main` in the same commit. Regrouping is part of the append (see above), not a separate pass, because a regrouped
  snapshot takes the origin generation's snapshot ID, which only the next publication can own. Rewriting small data
  files is not implemented: the data files are the origin view's, so rewriting them would change what the table
  holds. It moves to a later change.

Not implemented yet:

- Rewriting small data files (see "Maintenance").
- Partition transforms other than `identity` on `_runnel_partition_date`, several partition fields, and
  spec evolution. REST catalogs: pinning the catalog credential, vended storage
  credentials (`X-Iceberg-Access-Delegation`), and the `namespace-separator` configuration property of a
  catalog (the client always sends `%1F`).
- A SigV4 service other than `glue` and `s3tables`; an `abfss://` location on a sovereign cloud; a prefix with an escape
  that decodes to a dot or a control byte (refused on purpose).

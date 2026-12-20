# Run locally without a cloud account

A `type: local` destination keeps everything a run writes in one directory on your machine: the
output objects, the commit pointer, the lease, the run records and the history. The commit protocol
above it is the one a GCS destination uses, so a laptop or a CI job gets the same guarantees with no
bucket, no credentials and no network beyond the source API. A Runnel Transform stage of the same Pipeline reads
that directory and writes its own output tables to the same destination ([Derived](#derived-runnel-transform-reads-that-directory-and-writes-more-tables)).

The default `runnel` build includes the `localfs` feature, and `runnel-transform` always has it. A build made
with `--no-default-features` adds it with `--features localfs` (the `local` profile includes it), see
[build features](build-features.md).

## The destination block

A Pipeline holds its destination as a block: `manifest` names the destination type and `config` holds its settings. There is no separate destination document. `runnel pipeline create` writes the block from flags, so the commands below produce the document shown after them. Run them from the repository root with `runnel` on the `PATH`: the `runnel` of a release archive, or the default build (`cargo build --release --locked -p runnel`, which leaves it in `target/release`). The bundle is a directory that holds `manifests/` and `pipelines/`. The Export and Derived sections below need `runnel-ops` and `runnel-transform` from the same release, beside `runnel`: `runnel` finds a companion only beside itself or through `RUNNEL_OPS_BIN`, `RUNNEL_TRANSFORM_BIN` and the like, and never on `PATH`.

```sh
# 1. A bundle for this guide, and one Pipeline that reads the PokeAPI manifest shipped inside the binary.
mkdir -p target/local-guide && cd target/local-guide
runnel pipeline create --pipeline pokeapi-raw --source pokeapi \
  --destination local --destination-value path=data/raw --destination-value format=parquet \
  --write-mode append --yes

# 2. Validate offline: no network, nothing written.
runnel validate --pipeline pipelines/pokeapi-raw/pipeline.yaml
```

Step 2 prints `Pipeline is valid (1 selected stream(s)).` The file the first command wrote is `pipelines/pokeapi-raw/pipeline.yaml`:

```yaml
# yaml-language-server: $schema=../../schemas/runnel-pipeline.schema.json
api_version: runnel/v1
kind: pipeline
destination: {"config":{"format":"parquet","path":"data/raw"},"manifest":"local"}
id: "pokeapi-raw"
output: {"write_mode":"append"}
source: {"manifest":"pokeapi"}
streams: [{"name":"pokemon","sync_mode":"full_refresh"}]
```

The command also copied the manifest to `manifests/pokeapi/manifest.yaml` and pinned it in `product.lock`. The write mode and an optional `prefix` below the directory belong to the Pipeline's `output` block, as for every destination.

`path` takes the place of `bucket`. It may be absolute or relative to the directory of the Pipeline file (here `pipelines/pokeapi-raw/data/raw`), whatever the working directory is. A leading `./` is allowed; `..` is refused. `runnel validate` checks it offline without creating the store:

| Code | When |
|---|---|
| `RNL-VALUE-REQUIRED` | `path` is missing, at `/destination/config/path` |
| `RNL-DESTINATION-PATH-INVALID` | a path with a parent, empty or dot segment, a trailing slash, a backslash or a control character; a leading `./` is allowed |

A local destination has no `bucket` and no `table: iceberg`, and its Pipeline has no `output.events` block; each is refused as an unknown field. The control state lives in the same directory, so `RUNNEL_CONTROL_BUCKET` does not apply. A run record URI is a `file://` URI, for example `file:///srv/lake/raw/runs/<pipeline>/<run>.json`.

## Raw: Runnel writes a directory

The Pipeline above is the whole configuration of the raw run. Any manifest works in its place, and a stream with a cursor can select `incremental` with `--stream NAME:incremental` when it is created. The stream is written with the schema its manifest declares. This command contacts `pokeapi.co`:

```sh
# 3. Read the list of Pokémon and commit it to pipelines/pokeapi-raw/data/raw.
runnel run --pipeline pipelines/pokeapi-raw/pipeline.yaml --idempotency-key pokeapi-raw-1
```

A rerun with the same `--idempotency-key` returns the stored outcome (`"reused": true` with `--json`) and reads nothing. A run with a new key reads again, and from the cursor the previous run committed when the stream is incremental. Here the stream is `full_refresh` with `append`, so each new key adds the records again.

## Export committed data

Because a local store keeps objects under hashed names with a 20-byte header, use `runnel-ops export` to inspect or extract committed rows without modifying the store. It is a separate executable (`cargo build --release --locked -p runnel-ops`), run from the same bundle:

```sh
# Decode and print up to 5 committed rows as JSON Lines (default limit: 100)
runnel-ops export --pipeline pipelines/pokeapi-raw/pipeline.yaml --jsonl --max-records 5

# Copy each committed part as a plain Parquet, Avro, CSV, ORC or JSON Lines file, one folder per stream
runnel-ops export --pipeline pipelines/pokeapi-raw/pipeline.yaml --out ./exported
```

`--stream <name>` limits either mode to one committed stream (an unknown stream exits 64 and lists the streams that exist). `--out` verifies each part's generation, size, and SHA-256 digest, strips the store header, refuses to overwrite an existing file, and prints a summary of streams, parts, bytes, and committed records. Use an output directory outside the store. `--jsonl` writes only JSON Lines to standard output in a stable order. A pipeline with no commit yet exits 1 (`pipeline_not_found`), which is what both commands print before step 3 has run.

## Derived: Runnel Transform reads that directory and writes more tables

A Runnel Transform stage is held by the same Pipeline, under its `transform` key. `runnel run` ignores it; `runnel-transform run` reads what `runnel run` committed to the directory and writes its output tables through the same commit protocol to the same destination. `runnel pipeline add` writes the stage and one starter SQL file for each table; the check it runs on the new stage is skipped, with a warning that says so, when no `runnel-transform` executable is found beside `runnel` (or at `RUNNEL_TRANSFORM_BIN`).

```sh
# 4. Add a Runnel Transform stage to the Pipeline. The default is one output table for the one selected stream.
runnel pipeline add --pipeline pipelines/pokeapi-raw/pipeline.yaml --with transform
```

The lines it adds to `pipeline.yaml` are:

```yaml
transform:
  pokeapi-raw-transform:
    inputs: [{"stream":"pokemon"}]
    outputs: {"pokemon":{"primary_key":["name","url"],"schema":{"properties":{"name":{"type":"string"},"url":{"format":"uri","type":"string"}},"required":["name","url"],"type":"object"},"sql":"sql/pokemon.sql"}}
```

and `pipelines/pokeapi-raw/sql/pokemon.sql` holds a query to edit: rename, cast and filter the columns of the relation `pokemon`, which is the raw rows.

```sql
-- Runnel Transform starter for stream `pokemon`. Edit freely: rename, cast and filter columns.
-- `pokemon` is the raw relation: the rows the raw pipeline committed.
SELECT
  "name",
  "url"
FROM pokemon
```

```sh
# 5. After step 3 has committed, transform what it committed.
runnel-transform run --pipeline pipelines/pokeapi-raw/pipeline.yaml --idempotency-key pokeapi-raw-transform-1
```

`runnel-transform run` needs the `runnel-transform` executable ([Runnel Transform](transform.md#stages-in-the-pipeline) describes stages, `--stage` for a Pipeline with several, and the stage's output pipeline). Each run of Runnel Transform reads only the committed objects its cursor has not consumed, deduplicates by the output's `primary_key` and commits. A rerun with nothing new in raw is idle: it releases the lease and leaves the output's commit pointer as it was, except for its fencing epoch. A raw rewrite is read again in full, and the deduplication absorbs it, as for GCS.

## Quickstart with the cloud-free CLI

This section is the test that holds the cloud-free profile, with the toolchain it needs. To run Runnel yourself without a cloud account, start at [The destination block](#the-destination-block) above, or at [the DuckDB quickstart](#quickstart-into-a-duckdb-file) below.

Install the [pinned native DuckDB library](build-features.md#features) for your
platform. Set `DUCKDB_LIB_DIR` to its directory and make the library available to
the runtime loader through `LD_LIBRARY_PATH` on Linux, `DYLD_LIBRARY_PATH` on
macOS, or `PATH` on Windows. Once the toolchain, dependencies and library are
available locally, run this from the repository root on any of the three
systems:

```text
cargo test --offline --locked -p runnel --no-default-features --features local --test http_error_conformance -- local_composition::local_cli_persists_output_reuses_run_and_inspects_control_without_cloud --exact
```

The fixture runs the real CLI against a loopback HTTPS API, writes a DuckDB
file, retries with the same idempotency key and reads the stored run status.
To use this profile with your own pipeline, build it with
`cargo build --locked -p runnel --no-default-features --features local` and run
`runnel validate --pipeline pipeline.yaml` followed by
`runnel run --pipeline pipeline.yaml`. The pipeline can target a DuckDB
file or a local directory. Use `runnel status --pipeline pipeline.yaml
--run-id RUN_ID` to inspect a completed DuckDB run.

Configuration validation, local output and DuckDB status work without internet
access. Extraction still needs access to the configured source, which can be
on loopback. Credentials can come from environment variables or an explicit
[local secrets file](build-features.md#local-secret-policy). GCS, BigQuery,
bucket-backed status and state, and managed secret retrieval and rotation require
cloud features.

## Quickstart into a DuckDB file

The DuckDB destination keeps the rows in one file that the DuckDB command-line client can query. It needs a build with the `duckdb` feature and the pinned DuckDB library 1.5.6. On macOS, `brew install duckdb` installs it when Homebrew's version is 1.5.6. Otherwise, and on Linux, `dev/scripts/install-libduckdb.sh` installs the library under `target/libduckdb` and prints the exports to run.

From the repository root:

```sh
# macOS with Homebrew (uncomment on macOS). On Linux, run the exports that install-libduckdb.sh printed instead.
# export DUCKDB_LIB_DIR="$(brew --prefix)/lib"   # directory that holds libduckdb

# 1. Build the cloud-free binary (features: http, duckdb, localfs).
cargo build --release --locked -p runnel --no-default-features --features local

# 2. Copy the PokeAPI manifest into a bundle and write the Pipeline document.
mkdir -p target/quickstart/manifests/pokeapi target/quickstart/pipelines/pokeapi-duckdb
cp sources/pokeapi/0.1.0/manifest.yaml target/quickstart/manifests/pokeapi/manifest.yaml

cat > target/quickstart/pipelines/pokeapi-duckdb/pipeline.yaml <<'EOF'
api_version: runnel/v1
kind: pipeline
id: pokeapi-duckdb
source:
  manifest: pokeapi
destination:
  manifest: duckdb
  config:
    path: target/pokeapi.duckdb
streams:
  - name: pokemon
    sync_mode: full_refresh
output:
  write_mode: overwrite
  table_prefix: runnel
EOF

# 3. Validate the Pipeline and the manifest offline.
./target/release/runnel validate --pipeline target/quickstart/pipelines/pokeapi-duckdb/pipeline.yaml

# 4. Read one sample page and discard it. Writes nothing.
./target/release/runnel dry-run --pipeline target/quickstart/pipelines/pokeapi-duckdb/pipeline.yaml

# 5. Extract the list of Pokémon into target/pokeapi.duckdb.
./target/release/runnel run --pipeline target/quickstart/pipelines/pokeapi-duckdb/pipeline.yaml
```

Step 5 prints `Run <id>: succeeded` and `Committed DuckDB table: runnel.runnel_pokemon`. A second run replaces the rows. The table `runnel_pokemon` has the typed columns `name` and `url`, the whole record as JSON in `_runnel_record_json`, and the control columns of the [output contract](../reference/output-contract.md). Count the rows with `duckdb -readonly target/pokeapi.duckdb "SELECT count(*) FROM runnel_pokemon"`.

The `source.manifest` id resolves to `manifests/<id>/manifest.yaml` inside the bundle (the parent of `pipelines/`). The DuckDB `path` is used as written, so it is relative to the directory you run `runnel` from.

### The manifest this quickstart runs

The PokeAPI manifest, written for Runnel from the [public documentation of the API](https://pokeapi.co/docs/v2), without its leading comment:

```yaml
api_version: runnel/v1
kind: manifest
id: pokeapi
version: 0.1.0
config_schema:
  type: object
  additionalProperties: false
  properties:
    page_size:
      description: Resources requested per page (the `limit` query parameter).
      type: integer
      minimum: 1
      maximum: 1000
      default: 200
base_url: https://pokeapi.co/api/v2/
auth:
  type: none
streams:
  - name: pokemon
    path: pokemon
    method: GET
    records_path: [results]
    pagination:
      type: offset
      page_size: "{{ config.page_size }}"
      offset_param: offset
      limit_param: limit
    schema:
      type: object
      properties:
        name: {type: string}
        url: {type: string, format: uri}
      required: [name, url]
```

## Guarantees

The directory store gives the commit protocol what it needs from Cloud Storage, and the same
[store contract suite](../../runnel/core/src/commit/store_contract.rs) holds it and an in-memory store to it:

- **One winner.** A create-only write and a compare-and-swap are made under an exclusive lock on the store's
  lock file, so of any number of writers, in any number of processes, that expect the same generation, one wins and
  the others see a conflict. Two runs racing for a pipeline's lease have one winner, and a run whose lease
  expired is fenced out by the epoch, as on GCS.
- **No lost update, no reused generation.** Each write takes a new generation number from a counter that only
  grows and is made durable before the number is used. A stale generation never matches a later incarnation, even one
  with identical bytes, and not after a delete and a re-create.
- **Whole objects only.** An object is installed by renaming a fully written and synced temporary file over the old
  one, so a reader sees the old object or the new one and never a part of it. Reads take no lock.
- **Durable before acknowledged.** The file, the counter and the directory entries (including directories the store
  created) are synced before a write returns. On macOS this uses a full flush of the drive cache.
- **Crashes.** The operating system drops the lock when its holder dies, so a crashed run never leaves a stale
  lock. A temporary file a crash left behind is never read and is removed by the next write or the next open. A
  crash can skip a generation number but never reuse one.
- **Exact reads.** A committed output is read and verified by its exact generation, size and SHA-256, as on GCS.
  An object whose size disagrees with its header is refused as damaged.

The argument is written out in the [crate documentation](../../adapters/local/src/lib.rs).

## Limits

- **One machine, a local file system.** The lock is an advisory `flock`. Do not put the directory on NFS, SMB, a
  FUSE mount, or a folder a sync client shares (Dropbox, iCloud Drive, a network home): the lock may not exclude
  writers there, and a sync client can copy a store in a state no writer left. Unix only.
- **Cooperating processes.** The lock protects against other Runnel and Runnel Transform processes. A process, or a person,
  that edits or deletes files in the directory is outside the guarantee. The store refuses a counter file that is
  missing or behind its objects, and a damaged object file, instead of guessing.
- **A store, not a tree.** Objects are kept under hashed file names so that any object name is a safe file name on
  every file system. The `file://` URIs name objects; they are not paths to open in other tools. Read the data with
  `runnel-ops export` or with Runnel Transform.
- **Throughput.** Each write syncs the file and the directory, so a local run is bound by the speed of `fsync`, not
  of the network.
- **Not supported for a local destination:** Iceberg tables, domain events and `runnel-ops repartition`. `runnel status`,
  `runnel state reset` and `runnel-ops gc` work on it; the [destination page](../reference/destinations/local.md) lists
  the operations. Staged objects of an interrupted run stay in the directory until `runnel-ops gc --delete` removes them.

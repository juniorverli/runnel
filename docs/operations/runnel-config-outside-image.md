# Supplying Runnel configuration outside the image

The release image contains the binaries and the official manifests. A Connection names its
manifest by id, and `runnel connection create --source pokeapi` copies the shipped manifest into
`manifests/pokeapi/` of the bundle and pins it in `product.lock`. A Connection that still links a
Source document selects a shipped manifest with `manifest: official:pokeapi`; the image digest pins it. Publish a Connection
outside the image and deploy a service with this command (all names are placeholders):

```sh
runnel serve --connection gs://<bucket>/_runnel/config/connections/<name>.yaml --port 8080
```

The runtime service account needs permission to read the configuration objects. Each service
reads its configuration at startup and keeps a private temporary snapshot for its run children;
a bucket change takes effect when a new instance starts. A Connection may embed its Source and
Destination, or link them; a linked document must resolve below the matching folder of the same
`_runnel/config/` bundle (`sources/`, `destinations/`). An unofficial Source manifest link must
resolve below `_runnel/config/manifests/`, with a versioned YAML filename such as
`../manifests/<name>@<version-or-sha256>.yaml`. Links cannot select another bucket or escape
the expected prefix. Each fetched object is limited to 16 MiB.

Official sources ship in the image: a linked Source document selects one with `manifest: official:<name>`, and the
image digest pins `/usr/share/runnel/manifests/<name>.yaml`. Official destination types are compiled
contracts in the image. A **new** source manifest goes under
`_runnel/config/manifests/<source>/manifest.yaml` (or
`<root>/config/manifests/<source>/manifest.yaml` locally), linked from its Source with a
relative path such as `../../manifests/<source>/manifest.yaml`; a new Destination document
goes under `_runnel/config/destinations/`.

The same bundle can live outside a bucket. `RUNNEL_CONFIG_DIR` names the local root, the analog of
`_runnel/`; without it the CLI uses `$XDG_CONFIG_HOME/runnel`, then `~/.config/runnel`. The root
mirrors the bucket's hidden area: `config/` holds the bundle (`connections/`, `sources/`,
`destinations/`, `manifests/`) and `control/` holds the runtime control area, so a bare
selector resolves there:

```sh
runnel run --connection pokeapi        # ~/.config/runnel/config/connections/pokeapi.yaml
```

A `runnel connection create` repository is the `config/` bundle: place it at `<root>/config/` locally, or
upload its contents to `_runnel/config/` in a bucket.

A Connection document links its Source and Destination documents and holds the stream selection,
limits, and output settings:

```sh
runnel run --connection <connection-document>
```

A selector with a path (an absolute or relative path, or a `gs://` URI) is used as written.

Set `RUNNEL_CONNECTION_CONFIG_SHA256` to the hexadecimal SHA-256 of the exact Connection bytes.
For an unofficial manifest, set `RUNNEL_MANIFEST_SHA256` to the hexadecimal SHA-256 of its
exact bytes. Either pin may be omitted; an invalid or mismatching pin stops startup. An official
manifest is pinned by the image digest, and does not use the manifest environment pin. A multi-connection `--serve-project` refuses this single global manifest pin; it does not support per-entry manifest pins yet. The
connection pin does not cover separately linked Source or Destination documents; embed those
documents when the connection pin must cover their content as well. Pin a Secret Manager version
in the Source rather than putting secret values in a Connection.

To publish without a build, create a self-contained Connection document locally, upload it under
`_runnel/config/connections/`, compute its SHA-256, and deploy a new Cloud Run revision with its URI and
pin. Keep each prior connection object under a distinct name
and rollback by deploying a revision that points to that previous URI and its matching pin. Use a
new versioned manifest object and pin for changes to an unofficial manifest. Do not overwrite a
published object that another revision may need to fetch during a restart.

The Connection `limits` block selects execution limits, and its `resources` block can set
`batch_records`, `batch_bytes`, `record_bytes` and `parent_cache_bytes` (process memory is set with `--memory-limit-bytes`);
explicit run or serve flags take precedence. When a destination supports window commits, a
connection with one eligible incremental stream in `append` defaults to
`commit_granularity: window`. It commits the output and cursor after each completed datetime
window. Set `commit_granularity: run` to publish once after a successful run. Full refresh,
overwrite, deduplicating writes, and connections with multiple streams default to run-level
commits. `files.reuse_existing` is also a Connection setting. Log level remains a process setting via `--log-level` or
`RUNNEL_LOG_LEVEL`, and structured logs are JSON lines. Independent backfill `--from` and `--to`
arguments are not implemented yet; use only supported, validated window configuration.

For the Herbarium example, upload your reviewed manifest under `_runnel/config/manifests/` and set the embedded Source’s manifest link to that object’s relative path.

Current command-only operational settings include `--max-active-runs`,
`--max-runs`, `--bind`, `--port`, `--idempotency-key` and `--json`. They are not yet Connection
fields. These include process, listener and per-invocation settings as well as the run-chain cap;
there is no selectable text log format in the current CLI.

## GCS control objects

The hidden area of a destination has three reserved directories and nothing else at its root.
The configured destination prefix, when present, precedes `_runnel/`:

| Folder under `_runnel/` | Content |
|---|---|
| `config/` | The operator-published bundle: `connections/`, `sources/`, `destinations/` and `manifests/` |
| `control/` | Mutable run state: `connections/` (commit pointers, cursors), `runs/`, `commits/`, `outcomes/`, `maintenance/`, `owners/` (raw-folder ownership) and `ouzel/` |
| `staging/` | Staged output, `staging/<connection>/<run>/<attempt>/...` |

One layout applies to every process that shares a control root: Runnel, Sluice, Ouzel and
Runnel Ops. Grant those processes object access on `_runnel/control/`, read access on
`_runnel/config/` where they read configuration from the bucket, and the staging grants the run
needs. Staged and published data keep their paths; only control records moved under `control/`.

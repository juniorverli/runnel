# Runnel CLI reference

Runnel Transform and Runnel Enrich are their own commands, `runnel-transform` and `runnel-enrich`, shipped in the same release.
When `runnel` needs one (serve checks Runnel Transform at startup when the project includes a transform
pipeline), it probes the executable with `--version --json`: its product must be `runnel-transform` or
`runnel-enrich`, respectively, and its version must exactly match Runnel's. A failed check exits 2 with
`RNL-COMPANION-INCOMPATIBLE`.

## Exit codes

`runnel`, `runnel-transform`, `runnel-enrich`, and `runnel-ops` use the same process exit codes.

| Code | Meaning |
|---|---|
| 0 | Command succeeded. |
| 1 | A non-run operation was unsuccessful or returned a negative result, such as an operator lookup that found nothing or a failed `runnel-transform develop` command. |
| 2 | Invalid configuration or a command refused before it could start. |
| 3 | A run or run-like operation started and failed. It also covers a run whose outcome is unknown (`commit_outcome_unknown`): the exit code does not tell the two apart, so read `status` in the `--json` result. A failed run needs a new idempotency key; an unknown outcome needs the same key again, after `runnel status` shows what the commit did. A failed `runnel run --json` says in `retryable` and `retry_class` whether running it again can end differently ([Can this failure be retried](../operations/run-status-and-logs.md#can-this-failure-be-retried)); the code is the same either way. |
| 4 | A run was cancelled. |
| 64 | The argument parser rejected the command line. |
| 75 | A run was refused because another run holds the pipeline (`pipeline_active`): nothing started, so retry later with the same idempotency key. |
| 101 | An uncaught panic on the main thread. It writes `runnel_panic` on standard error and stores no outcome; the run's lease expires and a later run recovers it. |

## Commands by noun

Reading and creating are separate commands, grouped by the noun they act on. Each operation has one
path. Every command below takes the global `--json`.

| Command | What it does | Writes |
|---|---|---|
| `runnel source list [--dir DIR]` | Every source manifest: the ones this binary ships and the ones under `manifests/` of the bundle. Columns `id`, `version`, `kind`, `origin` (`shipped` or `local`), `path` for a local one and `available`, the published versions of the id that `source pull` can download (`-` for a manifest the index does not list). With `--json` each source has `versions`: a list of `version`, `min_runnel`, `date` and `supported` (whether this binary meets `min_runnel`). The versions come from the index this binary embeds; the command sends no request. A local manifest under a shipped id with other bytes is marked as shadowing the shipped one. | nothing |
| `runnel source describe <id> [--dir DIR]` | The manifest's streams (name, namespace, sync modes, primary key, cursor field, whether it declares a schema) and every value its `config_schema` asks for, each with the `pipeline create` flag that gives it. Offline. | nothing |
| `runnel source pull <id>[@<version>] [--dir DIR] [--replace]` | Download one published version of an official manifest into `manifests/<id>/manifest.yaml` of the bundle. See [`runnel source pull`](#runnel-source-pull). | `manifests/<id>/manifest.yaml` |
| `runnel destination list` | Every destination of the compiled catalog: `id`, `destination_type`, `available`, `stability` (`stable` or `experimental`), and the Cargo feature that provides one this build leaves out. | nothing |
| `runnel destination describe <id>` | The destination's write modes, formats, `dual_source`, `cdc_supported`, the `schema_drift` support (with `--json`), whether it is available, and every value its `config_schema` asks for. | nothing |
| `runnel destination check --pipeline <file> [--timeout-seconds N]` | Loads the Pipeline as `validate` does, then checks access to the destination it names without publishing records. | nothing |
| `runnel pipeline list [--dir DIR]` | The Pipeline files under `pipelines/` of the bundle: `id`, `source`, `destination`, the selected streams and `path`. It reads files only; a file that does not parse is listed with its diagnostic. | nothing |
| `runnel pipeline create` | Writes one Pipeline (below). | `pipelines/<id>/pipeline.yaml`, the source manifest copy, `product.lock` |

The bundle is the directory `--dir` names, default the current directory, with `manifests/` and
`pipelines/` as its children.

## runnel explain

`runnel explain <code>` prints what a diagnostic code means and what to do about it: the code, its
meaning, and `Action:` with the next step. It works offline and takes every code that
[diagnostics](diagnostics.md) lists, whichever of the four binaries (`runnel`, `runnel-transform`,
`runnel-enrich` and `runnel-ops`) prints it. It has no `--json`. A code that is not registered exits 2
with `Unknown diagnostic code`.

A text error on standard error names the command. Under each code it shows `Action:` with the same next
step, and its last line is ``Run `runnel explain <code>` for what this code means.`` (with a placeholder
when the error holds more than one code). A code that is not registered gets neither line. The JSON forms
do not carry these lines: a JSON error keeps its fields, and its `hint` is the same next step.

`runnel inspect --file <path>` prints what a manifest, a Pipeline or a run record holds, offline. For a
Pipeline it prints the number of selected streams, the config as the source manifest's
`config_normalization` leaves it (the normalized form that the checks and the run read, with every
value that the manifest's `config_schema` marks secret shown as `[redacted]`) and the names of the
Pipeline's secret references; with `--json` these are the `config` and `secrets` fields. A secret
reference itself is never printed.

With an OpenTelemetry endpoint set, every command above except `help`, `completions` and `explain` is one span
`runnel.<command path>` (`runnel.dry_run`, `runnel.state.show`), one `runnel.commands` count with its `operation`,
`outcome` and, for a failure, `code`, and one `runnel_command_finished` event; `run`, `serve` and `source pull`
keep their own. `read`, `dry-run`, `check` and `discover` also export the `runnel.http.*` request metrics of the requests they send to a source. See [observability](../operations/observability.md#runnel-commands). Without an endpoint nothing starts.

A command that earlier versions had under another path leaves a hidden stub: it exits 2 with
`RNL-COMMAND-MOVED` and names the path above that replaces it.

## runnel pipeline create

Write one Pipeline from a source manifest and a destination manifest, entirely offline:

```sh
runnel source describe pokeapi
runnel destination describe local
runnel pipeline create --pipeline pokemon --source pokeapi \
  --destination local --destination-value path=/var/lib/runnel/pokemon \
  --destination-value format=parquet --dir ./pipelines-repo --yes
runnel pipeline create --pipeline pokemon --source pokeapi \
  --destination gcs --destination-value bucket=example-bucket \
  --destination-value format=parquet --dir ./pipelines-repo --yes
```

| Flag | Contract |
|---|---|
| `--pipeline <id>` | Required. The Pipeline's `id` and folder name. It names the state, so it is chosen, never derived. |
| `--source <id>` | Required. An id `source list` shows. A shipped manifest is copied into `manifests/<id>/` and pinned in `product.lock`. |
| `--destination <id>` | Required. An id `destination list` shows as available. |
| `--source-value NAME=VALUE`, `--destination-value NAME=VALUE` | A non-secret value. `NAME` is the property name, dotted for a nested property. The text is read as the schema's `type` says, so numbers and booleans keep their type. Repeatable. |
| `--source-secret NAME=REFERENCE`, `--destination-secret NAME=REFERENCE` | A secret, given only as a reference: `env:NAME` or `projects/<p>/secrets/<s>/versions/<v>`. Repeatable. |
| `--stream NAME[:MODE]` | Select a stream; repeat for several. Use `NAMESPACE/NAME` to tell apart streams of one name. Excludes `--all`. |
| `--all` | Select every static stream. This is also the default when no `--stream` is given. |
| `--mode full_refresh\|incremental` | The sync mode of a selected stream that names none. Default `full_refresh`. |
| `--write-mode append\|overwrite\|append_deduped\|overwrite_deduped` | `output.write_mode`, checked against the destination manifest's `write_modes`. Default `append`. |
| `--dir PATH` | The bundle directory; defaults to the current directory. No git command is run. |
| `--force` | Replace generated files that already exist. A path that holds a link is always refused. |
| `--interactive` | Ask for every value the flags did not give, optional ones too. Needs a terminal on stdin. Excludes `--yes`. |
| `--yes` | Never ask. A missing required value is an error. |

What the command checks, before any file is written:

- **Values come from the manifests.** `source describe <id>` and `destination describe <id>` list every
  value with its flag. A value the schema does not declare, one of the wrong type, one outside its bounds
  or one that breaks its `format` exits 2 with the diagnostic of that rule, and a value given twice exits 2
  with `RNL-VALUE-INVALID`.
- **Every missing required value is named.** Without a terminal, or with `--yes`, each one is reported as
  `RNL-VALUE-REQUIRED` with the flag that gives it. With `--json` each diagnostic carries a `value` object
  in the shape of the `values` of `source describe --json`.
- **A secret is never raw on the command line.** `--source-value` or `--destination-value` naming a
  property the schema marks `secret: true` exits 2 with `RNL-INLINE-SECRET` and names the `--...-secret`
  flag to use. A `--...-secret` whose text is not a reference exits 2 with `RNL-SECRET-REFERENCE-INVALID`. Neither message repeats the
  text that was given, and the command reads no secret value.
- **Ids resolve.** An unknown source or destination id exits 2 with `RNL-MANIFEST-NOT-FOUND`. A local
  manifest that has the id of a shipped one and other bytes exits 2 with `RNL-MANIFEST-ID-AMBIGUOUS`. A
  destination this build does not compile is refused with the Cargo feature that provides it.
- **Streams resolve.** A `--stream` that names no stream, a sync mode the stream does not offer, or the
  same stream twice exits 2 with `RNL-PIPELINE-STREAM-INVALID`. A manifest that declares
  `dynamic_streams` is refused, because its streams are known only by reading the API.
- **The result loads.** The files are staged in a scratch directory and the Pipeline is loaded there
  with the same offline loader as `runnel validate`. Only then are the files installed.

The generated tree contains `product.lock`, `.gitattributes`, `.gitignore`, a short `README.md`,
`schemas/*.schema.json`, `manifests/<source>/manifest.yaml` and
`pipelines/<id>/pipeline.yaml`. The Pipeline starts with an editor schema modeline,
`api_version: runnel/v1` and `kind: pipeline`, and holds a `source` block and a `destination` block:
each names its manifest by id and repeats only the values the flags gave, so a default of the schema is
not written. Schemas and the manifest are exact byte copies from the binary or from the bundle. The
Pipeline of an HTTP manifest declares no output schema: each stream is written with the schema its manifest declares (a
stream the manifest gives none is written as an open object, which its item of `streams` says). The streams of a built-in source kind are the ones named with `--stream`, and the Pipeline says once, in `output.schema`, that they are open objects.

`product.lock` is JSON. It records the binary version, API version, schema digest and a map from each
vendored manifest path to its SHA-256. The schema digest hashes the sorted schema file names, each
followed by a NUL byte and that file's bytes. The same flags with the same binary produce the same file
bytes.

An existing Pipeline requires `--force`, even when its files would be identical; without it the
command exits 2 with `RNL-PIPELINE-WRITE-REFUSED` and changes nothing. A new Pipeline reuses
identical shared files and adds its manifest pin to the lock without changing other Pipelines.

With `--json`, a successful run prints one object: `schema_version`, `pipeline` (the path of the
Pipeline, relative to the bundle), `files` (the files this run wrote or changed) and
`equivalent_command` (see below, `null` when nothing was asked). A refusal prints its diagnostics as one
JSON array on standard error.

### Questions on a terminal

With a terminal on stdin and without `--yes`, the command asks for each required value no flag gave.
With `--interactive` it also asks for the optional values that have no default. A secret is asked as a
reference, never as the secret itself. An invalid answer is explained and asked again, at most three
times; then the command exits 2. Questions go to standard error and the answers are read from standard
input. After a run that asked, the command prints the equivalent flags command, which ends in `--yes`, so
the run can be repeated without a terminal.

Without a terminal the command never asks. `--interactive` without a terminal exits 2 with
`RNL-PIPELINE-INTERACTIVE-REFUSED`.

Validate the result and commit the generated files:

```sh
runnel validate --pipeline ./pipelines-repo/pipelines/pokemon/pipeline.yaml
```

## runnel source pull

Every official source manifest is published in versions that never change, and the version of a manifest
moves independently of the version of Runnel. `source pull` downloads one of them into the bundle:

```sh
runnel source pull pokeapi                 # the newest version this binary supports
runnel source pull pokeapi@0.1.0 --dir .   # one version
runnel source pull pokeapi --replace       # replace the manifest the bundle already has
```

- **Where it reads.** The index `sources/index.json` and the files come from the `main` branch of the public
  repository over HTTPS (`raw.githubusercontent.com/juniorverli/runnel/main/sources`), not from the tag of the
  running binary: a manifest version is published on its own, with no Runnel release. That is safe because an
  entry of the index never changes once published and every file is checked against its SHA-256.
  `RUNNEL_SOURCES_URL` points the command at a mirror of the `sources` folder instead: a base URL under
  which `index.json` and `<id>/<version>/<file>` are served. Plain `http://` is accepted only for
  a mirror on this machine (`localhost`, `127.0.0.1`, `[::1]`), for tests. Redirects and proxies are never
  followed, and an answer is read up to 1 MiB (the index) or 4 MiB (a file).
- **What it checks.** For each version the index lists `version`, `min_runnel` (the oldest Runnel that
  supports it), `date` and `files`: every file of the version as `path` and its own `sha256`
  (`manifest.yaml`, and for `gtfs-realtime` its `gtfs-realtime.pb` descriptor). The SHA-256 of each
  downloaded file must equal the index's. All files are downloaded and verified before any is written, so
  one that does not verify writes none. The manifest must then load in this binary, the step every
  pipeline takes first: a version this Runnel cannot read is refused with `RNL-SOURCE-PULL-MANIFEST-INVALID`,
  which names the code and the location of the first finding, and the manifest already in the bundle is left
  as it was (with or without `--replace`). The files are written to temporary names and renamed at the end,
  the manifest last, so an interrupted pull leaves no truncated file and a complete manifest means a
  complete pull.
- **Which version.** `<id>` alone takes the newest version whose `min_runnel` this binary meets.
  `<id>@<version>` takes that version, and refuses one this binary does not support
  (`RNL-SOURCE-PULL-VERSION-UNSUPPORTED`, which names the Runnel it needs).
- **A manifest already there.** The command writes over the files of `manifests/<id>/` only with
  `--replace`; without it, it exits 2 with `RNL-SOURCE-PULL-REPLACE-REQUIRED` and names the version
  of the manifest in the bundle and the one it would write. A file the version adds is written without it;
  when every file has the same bytes, nothing is written and it is not an error. Replacing a manifest keeps the stored cursors: they are part of the Pipeline's state,
  and a manifest edit continues from them (only a change of `source_identity` is refused).
- **Output.** `pulled <id> <version> into <path>` or `replaced <id> <old> with <new> in <path>`, followed by
  ` with <name>, ...` when the version has more files than the manifest. With `--json`: `schema_version`,
  `id`, `version`, `files` (`path` and `sha256` of each, the manifest first), `replaced`,
  `previous_version` and `unchanged`.
- **Telemetry.** The command starts the OpenTelemetry providers like `run`, `check`, `read` and `serve`: one
  span `runnel.source.pull` per call, one `runnel.commands` count with the outcome, and on a failure
  `runnel.start_failures` with the class of the refusal (see
  [observability](../operations/observability.md#source-pull-events)).
- **Failures** exit 2 with one diagnostic line and its hint, and write nothing:
  `RNL-SOURCE-PULL-ARGUMENT-INVALID`, `-OFFLINE`, `-HTTP-STATUS`, `-RESPONSE-TOO-LARGE`, `-INDEX-INVALID`,
  `-ID-UNKNOWN`, `-VERSION-UNKNOWN`, `-VERSION-UNSUPPORTED`, `-HASH-MISMATCH`, `-MANIFEST-INVALID`,
  `-REPLACE-REQUIRED` and `-WRITE-FAILED` (see [diagnostics](diagnostics.md#source)). Each also writes one `runnel_source_pull_failed`
  event to the log, with the code, the id and the version asked for, and no address.
- **Build.** The command is part of the `http` feature. A build without it refuses with
  `RNL-COMMAND-NOT-COMPILED`.

## Manifest helpers

- `runnel manifest create --id <id> --base-url https://<host>/ --stream NAME=PATH` writes a minimal
  native manifest, offline: it contacts nothing and opens nothing. `--stream` is repeatable and at
  least one is required; `--records-path NAME=FIELD.FIELD` and `--primary-key NAME=FIELD[,FIELD]`
  (repeatable) set what each named stream holds. `--auth` is `none` (the default), `bearer`,
  `api_key` or `basic`; `api_key` takes `--auth-header HEADER` or `--auth-param PARAMETER`. Every
  credential becomes a `config_schema` entry with `secret: true`, which `runnel pipeline create`
  takes as a reference: no flag takes a credential value. `--documentation <reference>` (an
  `https://` URL without user information, query or fragment, or a relative path, repeatable; a signed link
  carries its credential in the query, so it is refused) is recorded in the manifest's `description` as a
  `Documentation:` line and never opened or fetched. The manifest has no pagination and a schema of
  `{type: object}`: `manifest detect-pagination` and `manifest infer-schema` replace them. The base
  URL must be `https://`, without user information, query or fragment. The YAML goes to stdout; `-o`
  or `--out` writes a file, and an existing file is replaced only with `--force` (otherwise
  `RNL-MANIFEST-CREATE-FILE-EXISTS`, also when another process creates the file while the manifest is
  being written: the file appears complete or not at all). `--report-json` prints a JSON report on stderr; a refusal is a
  JSON array of diagnostics there, each with `code`, `document`, `path` (a JSON Pointer into the
  manifest) and `message`, and `hint` when the registry has an action for the code, and the command exits 2 without writing. The codes are
  `RNL-MANIFEST-CREATE-ID-INVALID`, `-BASE-URL-INVALID`, `-STREAM-INVALID`, `-AUTH-INVALID` and
  `-DOCUMENTATION-INVALID`. To start a connector from documentation, see
  [Create a connector from documentation](../operations/connector-from-documentation.md).
- `runnel manifest import --from openapi openapi.yaml` derives a draft manifest from the GET
  operations of an OpenAPI 3 document, offline. What the draft could not carry over goes to stderr,
  one `openapi gap:` line each. Write it into a bundle with `-o manifests/<id>/manifest.yaml`.
- `runnel manifest infer-schema --pipeline <file>` reads a bounded sample from the source of the
  Pipeline and infers each stream's JSON Schema. The manifest is the one the Pipeline names; `--write` updates it in place
  and `--output` writes a copy. A stream is keyed by namespace and name: `--stream` takes `NAME` or
  `NAMESPACE/NAME`, and streams of one name in different namespaces each get the schema of their own
  records.
- `runnel manifest detect-pagination --pipeline <file> --stream <name>` uses bounded HTTP GET probes
  to infer a stream's pagination on the manifest the Pipeline names. When streams of several namespaces share the name, `--stream`
  must be `NAMESPACE/NAME`; a bare name exits 2 with `RNL-MANIFEST-STREAM-AMBIGUOUS` before any
  request.

## runnel read

Sample records from the source of a Pipeline without writing to any destination, taking any lease,
or storing any state:

```sh
runnel read --pipeline <file> [--state <file>]
```

| Flag | Contract |
|---|---|
| `--pipeline <file>` | Pipeline document (`kind: pipeline`). |
| `--state <file>` | State JSON from an earlier `read` of this Pipeline. |

The output is JSON Lines on stdout (`{"record":{"stream":...,"namespace":...,"data":...}}` followed by
`{"state":{"streams":...}}`); schema observations, warnings and diagnostics go to stderr. Outbound
requests use the same egress allow-list and hardened HTTP client as `runnel run`.

## Run output

`runnel run` prints `Run <id>: <status>`, then `Idempotency key: <key>` when one was given. For a
`gcs` or `local` destination it then prints `Run record: <URI>` and one `Committed output: <URI>`
line per object; with `--json` the same URI is the `run_record` field. The run record is the JSON
record of the run, written in the destination's control area at
`[<prefix>/]_runnel/control/runs/<pipeline>/<run>.json`.

A stream that sets [`conditional_get`](runnel-manifest.md#conditional-requests) and whose server
answered `304 Not Modified` is named in the result: `--json` adds `not_modified`, a list of stream
names, and the text output prints `Not modified at the source: <stream>` after the result. Only a
succeeded run reports it, and a run that read nothing else is idle (`idle: true`).

A run that succeeded but wrote no record and advanced the cursor of none of its incremental streams
says so, and stays a success (exit code 0). `--json` adds `progress: false` and `progress_streams`, one
line for each incremental stream with `stream`, `progress: false`, `cursor_advanced: false`, `reason` and
a `hint`. The `reason` is `caught_up` (the source had nothing new: the ordinary idle run, which is not a
warning), `stepped_window` (the stream's `incremental.step` leaves a window to read, yet the run read
none to its end: shorten the `step` or raise `--deadline-seconds`) or `parent_window` (the stream reads a
parent with a stepped cursor whose window did not close: do the same for the parent). For the last two the
result also carries `warning` with the code `RNL-RUN-NO-PROGRESS`, its `hint` and the `streams`; the text
output prints the warning on stderr; the run writes the WARNING event `runnel_run_no_progress` for each
such stream, counts them in `runnel.run.no_progress` and marks its span `runnel.run.progress=false`
(see [observability](../operations/observability.md#a-run-that-moved-nothing)). A run with progress adds
nothing. A full-refresh stream that read no row is not a run without progress: when the run wrote no record
at all, `--json` lists such streams in `empty_streams` and the text output prints
`Empty at the source: <stream>`. A run that commits also stores the assessment in its run record as
`run_progress` (`progress`, `streams` and `empty_streams`, the same fields). `runnel inspect --file <run
record>` shows it, `runnel status --run` adds the same `progress` fields to its result, and a stored
outcome returned for the same idempotency key reports it. A record without `run_progress` was written
before the field existed, or by a destination whose record does not keep it, and its progress is
unknown: nothing is reported, never `progress: false`. A run that stores no record (an idle run, by
design: see [the idle run](../architecture/idle-run-note.md)) leaves nothing to read later, so the
result, the event and the counter of the run itself are the only places its signal appears. Only the
object-store destinations store it so far: a destination that keeps a record of its own (a table, a
topic or a sheet) does not, and `runnel run` still reports it for the run itself. A merge or compaction rewrite
of an `append_deduped` view reads no new row, so it is not progress either.

A run that has used `limits.soft_stop` of its deadline (0.8 unless the Pipeline sets it, from 0.1 to 1;
1 turns it off) opens no new request window of a stream that reads datetime windows. It keeps the
windows it read in full, ends that stream at the end of the last of them and succeeds with
`windows_remaining: true` (exit code 0), instead of failing at its deadline with nothing committed.
`--max-runs` on `runnel run` then runs again from there. A stream always reads at least one window, and
the window being read when the soft stop is passed is read to its end. A child stream of an incremental
parent stops between two partitions of a parent window, commits the ones it read and reads the rest on the
next run. See [delivery guarantees](delivery-guarantees.md#exit-codes-and-windows_remaining).

With `--max-runs` above 1 and `--json`, one object is printed for the whole chain: the result of the
last run, with `runs` (how many ran) and `run_ids` (the id of each, in order). A chain that fails
prints the error object of the failing run with the same `run_ids`, so the runs before it are named.

`--idempotency-key <key>` names a run: a run started again with the same key returns the outcome of
the first instead of running twice. The key has 1 to 128 ASCII letters, digits, `.`, `_`, `:` or `-`.

`runnel validate` prints `Pipeline is valid (<n> selected stream(s)).`, then `Source type: <type>`
and the digests of the Pipeline, its source and its destination. When the destination type is
declared `experimental` in its manifest, it then prints one line that starts with `Notice:` and names
the destination page, and `--json` adds an `experimental_destination` block with the same sentence.
The notice does not change the exit status: a Pipeline that is valid stays valid.

Text output and command arguments name a stream by its name, or by `namespace/name` when it has a
namespace. JSON output and the control records keep the stream key as it is stored.

## Status and state, read-only

Two commands read what a pipeline has committed, for every control store `runnel status` supports
(`local`, `gcs`, `bigquery`, `duckdb`). Neither takes the pipeline's lease, neither writes, and
neither reads the pipeline's data.

- `runnel status --pipeline <file> [--json]` without `--run-id` lists the newest runs of the
  pipeline, newest first. `--limit <n>` sets how many (1 to 100, default 10; `--limit` with
  `--run-id` is refused with `RNL-STATUS-LIMIT-INVALID`, exit 2). Each run carries its `run_id`,
  `attempt_id`, `state` (`succeeded`, `failed` or `cancelled`), `started_at`, `finished_at`, `rows`
  (the records the run committed), `error_code` for a run that did not succeed, and `exit_code`
  (the exit code `runnel run` returned for that outcome: 0, 3 or 4). `more` is true when older runs
  exist, and `active_run` names a run that holds the lease now. `streams` lists each stream with `last_progress_run_id` and `last_progress_at`: the newest run
  whose commit wrote the stream (records, a cursor that moved, or its first view) and when it finished. A run that
  found nothing new commits nothing, so it never moves this time; a time that stays old while runs succeed is a
  stream that moves nothing. `last_progress_at` is null when that run's record is no longer readable, and both are
  null for a stream no run has committed. The text output prints one `Last progress:` line for each stream. A run that found nothing new
  stores no record and is not listed. With `--run-id` the command is unchanged: one run.
- `runnel state show --pipeline <file> [--redact-cursors] [--json]` prints the committed state of
  each stream: the last committed run (`run_id`, `attempt_id`, write and source mode), the output
  schema and format digests (the schema version of what the stream wrote), and the cursor (kind,
  sync mode, the manifest version it was saved under, its definition digest prefix, and its value),
  and, after a change of the cursor made the stream continue or restart, the previous cursor the
  change replaced (kind, manifest version, definition, value). `--redact-cursors` removes the
  cursor values, the previous one included, which can be business data; the MCP tool
  `state_show` always does.

Both exit 0 on success, 2 when the pipeline has no commit pointer under its destination
(`pipeline_not_found`) or the control store cannot be read (`RNL-STATUS-UNAVAILABLE`), and 64 for
arguments the parser refuses.

## State

- `runnel state reset --pipeline <pipeline.yaml> --stream-key <stream> --confirm <stream>`
  clears the state of one stream. `<stream>` is the stream's name, or `namespace/name`.

## runnel repair

`runnel repair` extracts a missing period of one stream again and adds it to the place the stream already writes
to. The [repair reference](repair.md) describes the model, the arguments and the output. Each operation has one
command, and a missing subcommand is an error (exit 64):

| Command | What it does |
| --- | --- |
| `runnel repair plan --pipeline <file> --stream <name> [--from] [--to] [--dedup] [--step] [--client-side-range] [--count] [--low-ratio] [--json]` | Resolves the defaults, prints the repair and its `run` arguments, and writes nothing. The only command that resolves a default. |
| `runnel repair run --pipeline <file> --stream <name> --from <instant> --to <instant> --dedup <value> --step <duration> [--client-side-range] [--max-runs <n>] [--json]` | Reads the range one window at a time (for a stream with partitions, one partition after the other), commits each window with its progress, and leaves the live cursor alone. Every argument is required. |
| `runnel repair list --pipeline <file> [--json]` | Lists the repairs of the pipeline with their progress. |
| `runnel repair abandon --pipeline <file> <id> [--json]` | Ends a repair and keeps the windows it committed. |

`plan` and `run` take the limit and resource flags of `runnel run`. A refusal exits 2 and names a
`RNL-REPAIR-*` code; `run` exits 3 when its run failed and 4 when it was cancelled.

`runnel repair` works for every incremental stream with a datetime cursor: a child, a stream with a partition router, a stream whose partitions share one cursor and an asynchronous job stream included (see [Streams with partitions](repair.md#streams-with-partitions)). `--client-side-range` is for an API that takes no window start or end: each partition is read to the present in one window and only the rows of the range are kept. Incrementing and sync-token cursors, full refresh, `files` blocks and sources that are not APIs are refused with `RNL-REPAIR-CURSOR-UNSUPPORTED` or `RNL-REPAIR-STREAM-UNSUPPORTED`.

`--dedup` takes `replace`, `skip_existing` or `when_changed` on a stream with `write_mode: append`, and defaults to `skip_existing` with a primary key and `replace` without. On a stream with `write_mode: append_deduped` it takes no value: the stream's own rule decides which rows win, `plan` reports `merge` and leaves `--dedup` out of `run_arguments`, and any value is refused with `RNL-REPAIR-DEDUP-NOT-APPLICABLE`. See [Replacing the period](repair.md#replacing-the-period).

## Record and replay a source's HTTP exchanges

`runnel dry-run` and `runnel check` take two flags that keep a source's HTTP exchanges as files, so a manifest can be tested again with no network and no credential. They are experimental and their tests have not been run (unverified).

- `--record <folder>` runs the command against the live source as usual and, when it succeeds, writes the folder: `index.json`, one `NNNN.request.json` and `NNNN.response.json` per exchange, and a copy of the pipeline document as `pipeline.yaml`. The folder must not exist. The index holds the SHA-256 digest of every file, and a replay refuses a file that does not match. `--record` writes files, so it is an effect of the command, and `runnel-mcp` does not pass it.
- `--replay <folder>` runs the same command against the recording: nothing leaves the machine, and secrets are answered with a placeholder. The run fails with `RNL-RECORDING-UNMATCHED` when it sends a request the recording does not hold, and with `RNL-RECORDING-UNUSED` when it leaves an exchange unasked for. A request matches on method, URL and body; the order of the query parameters and a fragment decide nothing, and headers are not compared. Each exchange answers once.
- The two flags cannot be used together.

A recording is made to be committed, so the credentials are removed by construction, not by review. Only the `accept` and `content-type` request headers are kept, response headers that set cookies or carry credentials are dropped, and every value of every secret the run read is replaced by `redacted` in URLs and bodies, in its raw, percent-encoded, JSON-escaped and Base64 spellings. A secret shorter than 8 bytes cannot be removed safely, and the recording is refused. So is a recording of a source whose answer echoes a credential, a run that sends more than 64 requests, a body over 256 KiB or a recording over 2 MiB. Nothing is written when a recording is refused. The codes are `RNL-RECORDING-REFUSED`, `RNL-RECORDING-INVALID`, `RNL-RECORDING-IO`, `RNL-RECORDING-UNMATCHED` and `RNL-RECORDING-UNUSED`; see the [diagnostic codes](diagnostics.md).

Limits. Only HTTP sources can be recorded: a source that reads over gRPC, a WebSocket or a client identity, or a database, a file or a Google API, is refused or out of scope. A request URL or body that depends on the clock (a date range that ends today, a timestamp) never matches a later replay. A credential in a URL that no secret reference covers cannot be detected: read the files before committing them. A recording written by hand is marked with a `note` in its index and is unverified until a live run has recorded it.

The [source conformance page](source-conformance.md) lists, for each source shipped in `sources/`, whether a recording exists and whether a test replays it.

## Companion commands

Runnel Transform and Runnel Enrich are separate executables with their own commands; `runnel` does not launch
them. Run `runnel-transform help` and `runnel-enrich help` for their command trees, and `runnel-transform help --json` or
`runnel-enrich help --json` for the same tree as JSON. For example, `runnel-enrich taxonomy propose --help`
shows the flags of `runnel-enrich taxonomy propose`.

## Operator commands

The `runnel-ops` binary provides `export`, `history`, `gc`, `repartition`, `migrate`, `attachments`,
and `flat-parts`.

With an OpenTelemetry endpoint set, every command of `runnel-ops`, `runnel-transform` and `runnel-enrich` except `help` and
`completions` is one span, one count and one `runnel_command_finished` event, once: a command that failed carries its exit code by
name as `code`. See [observability](../operations/observability.md#companion-commands) for each span name.

### runnel-ops export

Read-only export of the committed parts or decoded records that a pipeline's commit pointer
references. It takes no lease, lists no staging prefixes, and writes nothing to the destination store.
Supported destination types are `local` and `gcs` (when compiled with their features).

```sh
# Print at most five committed rows as JSON Lines on standard output
runnel-ops export --pipeline pipeline.yaml --jsonl --max-records 5

# Export committed Parquet, Avro, CSV, ORC or JSON Lines parts as plain files, grouped in one folder per stream
runnel-ops export --pipeline pipeline.yaml --out ./exported
```

| Flag | Contract |
|---|---|
| `--pipeline PATH` | Required. Path to the Pipeline document. |
| `--stream STREAM` | Limit export to one committed stream: its name, `namespace/name`, or raw stream key. An unknown stream exits 64 and lists the streams that exist. |
| `--out DIR` | Write each committed part as a plain `.parquet`, `.avro`, `.csv`, `.orc` or `.jsonl` file under `<DIR>/<stream>/part-NNNNNNNN.<ext>` and print a summary (streams, parts, bytes, and committed records; add `--json` for JSON summary output). Refuses to overwrite an existing file (exits 2). Mutually exclusive with `--jsonl`. |
| `--jsonl` | Decode committed records and print them as JSON Lines on standard output in a stable order (streams sorted by label, parts in committed view order, rows in file order). Nothing else is written to standard output in this mode. Mutually exclusive with `--out`. |
| `--max-records N` | With `--jsonl`, stop after printing at most `N` records (default: `100`; `0` exits 64). |

A pipeline with no commit yet exits 1 (`pipeline_not_found`). Both modes verify each
part they read against its committed generation, byte size, and SHA-256 digest before
writing its contents. A failed integrity check exits 1 (`export_object_corrupt`).
For `--jsonl`, any rows already printed belong to earlier verified parts. Keep the
output directory outside the local store.

### runnel-ops migrate

Moves the data of a destination to the current [output contract](output-contract.md) version, in
place. Version 3 renamed the control column `_runnel_data_json` to `_runnel_record_json`, and a
destination recorded as version 2 is refused by runs, repairs and the companions with
`RNL-CONTRACT-MIGRATION-REQUIRED` until this command has run.

```sh
# Report what would change; writes nothing
runnel-ops migrate --pipeline pipeline.yaml --dry-run

# Migrate, and print the report as one JSON object
runnel-ops migrate --pipeline pipeline.yaml --json
```

| Flag | Contract |
|---|---|
| `--pipeline PATH` | Required. Path to the Pipeline document. A stage the document declares (`transform` for Runnel Transform, `enrich` for Runnel Enrich) is migrated with it: the stage's own pipeline `<stage>` and the output pipeline `<stage>--<table>` of each of its output tables. Give the file that declares the stage; there is no flag for a stage. |
| `--dry-run` | Open the destination for reading, report what each stream would get, and write nothing: no part, no pointer, no version record, no rename. |
| `--timeout-seconds N` | Deadline of each storage call, from `1` to `604800` (default: `3600`). |
| `--json` | Print the report as one JSON object: `status`, `from_version`, `to_version`, `mode`, `steps` (one entry per version step with its streams, and `parts_settled`, the number of superseded parts of an earlier attempt that the step deleted, only when it is more than zero) and `steps_remaining` for the Pipeline's own destination, and `stages`, a list with one object of the same fields for each pipeline of each stage, with `tool` (`transform` or `enrich`), `stage`, `table` (`null` for the stage's own pipeline) and `pipeline_id`. A stage whose destination type no stage writes to has `status` `skipped` and its `code`. The list is empty when the document declares no stage. |

Object stores (local, GCS, S3, Azure Blob) are migrated by rewriting each committed part with the
column renamed under a new commit, publishing the pointer atomically, recording the version, and
deleting the old parts last. Tables (DuckDB, PostgreSQL, MySQL, SQL Server, BigQuery, Snowflake,
Redshift, ClickHouse, Databricks) are migrated with `ALTER TABLE … RENAME COLUMN`, and a Google Sheets
tab by renaming its header cell. The command is idempotent and resumable:
run it again after a crash and it finishes what is left. `status` is `migrated`, `planned` (dry run),
`current` (nothing to do) or `new` (the destination holds nothing and is created as the current
version). See [Existing data](output-contract.md#existing-data) for each destination type and for
the destinations that are refused with `RNL-CONTRACT-MIGRATION-UNSUPPORTED`.

A stage keeps its state in the pipeline `<stage>` and writes each output table through the pipeline
`<stage>--<table>`; the command reaches each of them from the document that declares the stage,
migrates it as it migrates the Pipeline's own destination (an output holds the renamed column, so
its parts are rewritten or its table renamed; the stage's own pipeline holds no rows, so only its
version is recorded), lists each in the output, and takes the same lease. A stage that never ran, or
an output it never wrote, is reported with `status` `new` and nothing is created. The command stops
at the first pipeline it cannot migrate and names it (`pipeline_id` in the failure); what it moved
before stays moved and the next run finds it current.

| Exit code | Meaning |
|---|---|
| `0` | The destination is at the current version, or the dry run reported the plan. |
| `1` | The migration stopped part-way (`migrate_failed`). Run it again to resume. |
| `2` | Refused before any write: the pipeline is active (`pipeline_active`), the destination holds nothing (`pipeline_not_found`), the type is not migrated in place, or an identity record is missing. A stage or an output that is active or lacks an identity record stops the command at that pipeline, after the ones before it. |

A migration records the span `runnel-ops.migrate` with the child `runnel.migrate`; see
[observability](../operations/observability.md).

## Serve authentication variables

`runnel serve` and `runnel-transform serve` read these variables. They are read at start-up and never from a document.

| Variable | Meaning |
| --- | --- |
| `RUNNEL_SERVE_AUTH_TOKEN`, `RUNNEL_SERVE_AUTH_PREVIOUS_TOKEN` | The current and the previous token of `runnel serve`, each at least 32 bytes. |
| `RUNNEL_SERVE_AUTH_TOKEN_SHA256`, `RUNNEL_SERVE_AUTH_PREVIOUS_TOKEN_SHA256` | The current and the previous token of `runnel serve` as `sha256:` and 64 lowercase hex digits, from `runnel serve-token-digest`, in place of the token of the same slot. |
| `RUNNEL_SERVE_AUTH_HEADER` | The header that carries the raw token. Default `X-Runnel-Token`. |
| `RUNNEL_TRANSFORM_SERVE_TOKEN`, `RUNNEL_TRANSFORM_SERVE_PREVIOUS_TOKEN` | The current and the previous token of `runnel-transform serve`, each at least 32 bytes. |
| `RUNNEL_TRANSFORM_SERVE_TOKEN_SHA256`, `RUNNEL_TRANSFORM_SERVE_PREVIOUS_TOKEN_SHA256` | The current and the previous token of `runnel-transform serve` as a digest, in place of the token of the same slot. |
| `RUNNEL_TRANSFORM_SERVE_TOKEN_HEADER` | The header that carries the raw token. Default `X-Runnel-Transform-Token`. |

A request passes when `Authorization: Bearer <token>` or the token header holds a current or previous token. A slot takes the token or its digest, not both (`RNL-SERVE-AUTH-TOKEN-AND-DIGEST`), and a digest that is not `sha256:` and 64 lowercase hex digits stops the start with `RNL-SERVE-AUTH-DIGEST-MALFORMED` (exit code 2). With a digest the service never holds the plaintext token: it hashes the presented token and compares digests in constant time, and the digest string itself is not accepted as a token. The digest is SHA-256 of a high-entropy token (32 or more random bytes); it is not a password hash and is not meant for human-chosen passwords. A token under 32 bytes stops the start with `RNL-SERVE-AUTH-TOKEN-TOO-SHORT`, and one with a space, newline or control byte with `RNL-SERVE-AUTH-TOKEN-MALFORMED` (both exit code 2); generate it with `openssl rand -base64 32 | tr -d '\n'`. The header name may not be `Authorization`, `Host`, `Content-Length`, `Transfer-Encoding`, `Pipeline`, `Cookie`, `Proxy-Authorization` or `X-Serverless-Authorization`. A refused request logs at most 5 warnings per second, with a `suppressed` count on the next line. A document cannot read the eight token and digest variables through a secret given as `env:`: a Pipeline's `secrets` map and an Iceberg catalog `credentials_ref` are refused with `RNL-SECRET-ENV-RESERVED`, and any other place that resolves a reference fails as a secret error. `runnel serve` and the companion launchers start their children without the serve token and header variables. See [Cloud Run scheduling](../operations/cloud-run-scheduling.md#who-sends-what).

### `runnel serve-token-digest`

```sh
runnel serve-token-digest < token-file    # prints sha256:<64 lowercase hex digits>
```

Prints the digest of a serve token for `RUNNEL_SERVE_AUTH_TOKEN_SHA256` and its three siblings. It works offline, reads the token on standard input only, and drops one trailing newline. It refuses a token under 32 bytes (`RNL-SERVE-AUTH-TOKEN-TOO-SHORT`) or with a space, control byte or non-ASCII character (`RNL-SERVE-AUTH-TOKEN-MALFORMED`) with exit code 2, and a token given as an argument or typed at a terminal with exit code 64. It never prints the token. The digest is the SHA-256 of a high-entropy token, not a password hash.

## MCP server

The `runnel-mcp` binary serves `validate`, `explain`, `discover`, `dry-run`, `check`, `read`, the
`manifest` helpers and `status` to an AI agent as Model Context Protocol tools over stdio, and
`run` and `state reset` only when started with `--allow-effects`. It runs `runnel` for each
command. See [MCP server](../operations/mcp.md).

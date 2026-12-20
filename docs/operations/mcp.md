# MCP server (`runnel-mcp`)

`runnel-mcp` is a [Model Context Protocol](https://modelcontextprotocol.io) server over stdio. An AI agent connects to it and gets the read and validation commands of `runnel` as tools, so the agent can write a manifest and a Pipeline (its source and destination blocks inline), validate them, and test them against the API, without a person writing code.

Each tool invokes its CLI command and returns the result. The explain tool uses the same diagnostic registry in-process.

For the configuration of Claude Code, Codex CLI, Antigravity and OpenCode, read [Connect an AI client](mcp-clients.md).

## Build and install

Starting from `0.1.0-rc.1`, `runnel-mcp` is listed in [`deploy/release-binaries.txt`](../../deploy/release-binaries.txt), so the release workflow (`.github/workflows/release.yml`, not yet exercised) packages it in both:

- GitHub Release tarballs for Linux `amd64` and Linux `arm64` (`runnel-mcp-<version>-linux-<arch>.tar.gz`, alongside the matching `runnel-<version>-linux-<arch>.tar.gz`), and
- the container images built from `deploy/Dockerfile` (`/usr/local/bin/runnel-mcp` in both the `runtime` and `ops` targets).

On macOS, or to build from source on any platform:

```sh
cargo build --release --locked -p runnel-mcp
cargo build --release --locked -p runnel
```

On a laptop or small machine, substitute `--profile release-dev` for `--release` (see [CONTRIBUTING.md](../../CONTRIBUTING.md#building-on-small-machines)).

Install runnel and any optional executables from the same release beside runnel-mcp. The server resolves each executable from the absolute path in RUNNEL_BIN, RUNNEL_TRANSFORM_BIN, RUNNEL_ENRICH_BIN or RUNNEL_OPS_BIN, or beside itself when the corresponding variable is unset. It never searches PATH. An explicit path is the only candidate. The server verifies each executable's product and version at start-up.

The tools that reach a source or destination need the same build features as the `runnel` command they run. A `runnel` built with the defaults reads HTTP APIs and writes `gcs` and `local` destinations. The local database form of `status` requires a `runnel` built with the `duckdb` feature. See [build features](build-features.md).

## Start-up options

| Option | Meaning |
|---|---|
| `--workdir DIR` | Required. The working directory. Every path a tool receives, and every document a pipeline links, must be inside it. |
| `--allow-effects` | Offer tools with effects, including Pipeline creation, stage addition (`pipeline_add`), runs and state changes. Requires `--audit-log`. |
| `--audit-log FILE` | Append one JSON line to `FILE` for every tool call. Required with `--allow-effects`; optional without it. A relative path is read from `--workdir`. The server refuses a log inside `--workdir` or inside a path an allow-list names (`RNL-MCP-AUDIT-LOG-EXPOSED`). See [The guard](#the-guard). |
| `--allow-pipeline PATH` | Let a tool load only this Pipeline document, a path from `--workdir`. Repeatable. Without one, any Pipeline inside `--workdir`. |
| `--allow-destination-location TEXT` | Let a tool use only a destination at this place: a bucket, a directory, or `host/schema` for a database. A place below the one named is allowed. Repeatable. Without one, any destination. |
| `--max-destructive-calls N` | The calls of tools that delete or reset that one process allows. Default 10. |
| `--secret-env NAME` | Give `runnel` this environment variable, which holds a secret. Its value must be UTF-8 and at least 6 bytes; it is masked in everything the server sends. Repeatable. |
| `--pass-env NAME` | Give `runnel` this environment variable, which holds no secret. Repeatable. |

> **Warning — outbound secret exfiltration with `--secret-env`:** The agent writes the Pipeline's `source` block, including its `base_url` and `network.allow_hosts`. A secret passed with `--secret-env` can therefore be sent in an outbound HTTP request to any public host that document names: masking covers what comes back from `runnel` to the client and the start-up line, not where requests go. Pass only credentials scoped to the API under test, and never pass production credentials.

The client starts the server; a person does not run it by hand. The server reads JSON-RPC 2.0 messages on standard input and writes them on standard output, one per line. Standard error carries one start-up line (plus warnings for any unset `--secret-env` or `--pass-env` names) and nothing about the messages.

Exit codes are the shared ones of the [CLI reference](../reference/cli.md#exit-codes): `0` when the client closes the input, `2` when start-up is refused, `64` for a command line the parser rejects. Start-up refusals (`runnel/mcp/src/main.rs`) print one diagnostic line on standard error:

- `RNL-MCP-WORKDIR-INVALID`: `--workdir` does not exist or is not a directory.
- `RNL-MCP-SECRET-UNMASKABLE`: a `--secret-env` variable value is shorter than 6 bytes or is not valid UTF-8.
- `RNL-MCP-RUNNEL-UNAVAILABLE`: no matching-version `runnel` executable was found or it did not start.
- `RNL-MCP-COMPANION-UNAVAILABLE`: an executable override is not an absolute path to a file, or a companion that was found does not report its product and this version.
- `RNL-MCP-AUDIT-LOG-REQUIRED`: `--allow-effects` without `--audit-log`.
- `RNL-MCP-AUDIT-LOG-UNWRITABLE`: the file given to `--audit-log` cannot be resolved or opened for append.
- `RNL-MCP-AUDIT-LOG-EXPOSED`: the file given to `--audit-log` lies inside `--workdir` or inside a path that `--allow-destination-location` or `--allow-pipeline` names, symbolic links followed.
- `RNL-MCP-ALLOW-LIST-INVALID`: an `--allow-pipeline` that is not a path inside `--workdir`, or an empty `--allow-destination-location`.

## Protocol

The server speaks the Model Context Protocol over stdio only, negotiating revisions `2025-11-25`, `2025-06-18`, `2025-03-26`, and `2024-11-05` (answering any other requested revision with `2025-11-25`); it implements the lifecycle (`initialize`, `notifications/initialized`, `ping`), tools (`tools/list`, `tools/call`), read-only resources (`resources/list`, `resources/read`, `resources/templates/list`), three prompts (`prompts/list`, `prompts/get`), and request cancellation (`notifications/cancelled`), and does not implement logging notifications, progress notifications, completions, resource subscriptions, list-changed notifications, sampling, or elicitation.

| Method | Behavior |
|---|---|
| `initialize` | Returns the negotiated revision, capabilities `tools` (`listChanged: false`), `resources` (`subscribe: false`, `listChanged: false`) and `prompts` (`listChanged: false`), server info, and instructions for the agent. |
| `notifications/initialized` | Accepted. |
| `ping` | Returns `{}`. |
| `tools/list` | The tools this server offers with the options it was started with. For a session that negotiated `2025-06-18` or later, each tool also carries an `outputSchema`; see [Result of a tool](#result-of-a-tool). |
| `tools/call` | Runs one tool. |
| `resources/list`, `resources/read` | The read-only schemas and reference documents compiled into the server. |
| `resources/templates/list` | Returns an empty list (`{"resourceTemplates": []}`). |
| `prompts/list`, `prompts/get` | The prompts `create_connector`, `diagnose_run` and `draft_transform`; see [Prompts](#prompts). |
| `notifications/cancelled` | Stops the child of the named request, which then gets no response. |

Requests are served one at a time, in the order they arrive. A request other than `initialize` or `ping` before `initialize` is refused. A JSON-RPC batch is refused. A message longer than 1 MiB is answered with a parse error. When the client closes the input, the server answers the requests it has already read and exits. When the process receives SIGTERM, SIGINT or SIGHUP, it ends the child of the request being served without answering that request, flushes its telemetry within five seconds and exits with `0`.

## Tools

The table lists the leaf commands from the published help trees: every visible leaf command of `runnel`, `runnel-transform`, `runnel-enrich` and `runnel-ops` has a row, and a row is either a tool or `None.` with the reason. A test (`every_golden_command_has_one_tool_or_an_exclusion`, `runnel/mcp/src/tools.rs`) compares the table with the four help goldens and with the tool catalog, in both directions, and holds the list of the commands without a tool and their reasons: a command added without a tool or an entry in that list fails it. Tools for Runnel Transform, Runnel Enrich and runnel-ops require the corresponding executable from the same release. Tools for Iceberg maintenance and attachment sync require the corresponding build feature. Calling a compiled-out tool returns RNL-COMMAND-NOT-COMPILED and names the feature.

| Command path | MCP tool or reason |
|---|---|
| `runnel destination list` | `destination_list` |
| `runnel destination describe` | `destination_describe` |
| `runnel destination check` | `destination_check` |
| `runnel source list` | `source_list` |
| `runnel source describe` | `source_describe` |
| `runnel source pull` | `source_pull` |
| `runnel pipeline list` | `pipeline_list` |
| `runnel pipeline create` | `pipeline_create` |
| `runnel pipeline add` | `pipeline_add` |
| `runnel inspect` | `inspect` |
| `runnel manifest create` | `manifest_create` |
| `runnel manifest import` | `manifest_import` |
| `runnel manifest infer-schema` | `manifest_infer_schema` |
| `runnel manifest detect-pagination` | `manifest_detect_pagination` |
| `runnel discover` | `discover` |
| `runnel dry-run` | `dry_run` |
| `runnel check` | `check` |
| `runnel read` | `read` |
| `runnel run` | `run` |
| `runnel explain` | `explain` |
| `runnel completions` | None. Shell setup is performed outside MCP. |
| `runnel status` | `status` |
| `runnel state show` | `state_show` |
| `runnel state reset` | `state_reset` |
| `runnel repair plan` | `repair_plan` |
| `runnel repair run` | `repair_run` |
| `runnel repair list` | `repair_list` |
| `runnel repair abandon` | `repair_abandon` |
| `runnel iceberg maintain` | `iceberg_maintain` |
| `runnel serve` | None. This is a long-lived HTTP service with its own clients. |
| `runnel serve-token-digest` | None. This is an offline helper that reads a token from standard input, and the token must not pass through the agent. |
| `runnel validate` | `validate` |
| `runnel help` | `help` |
| `runnel-transform run` | `transform_run` |
| `runnel-transform serve` | None. This is a long-lived service triggered by upstream commits. |
| `runnel-transform develop` | `transform_develop` |
| `runnel-transform validate` | `transform_validate` |
| `runnel-transform describe` | `transform_describe` |
| `runnel-transform completions` | None. Shell setup is performed outside MCP. |
| `runnel-transform help` | `transform_help` |
| `runnel-enrich run` | `enrich_run` |
| `runnel-enrich plan` | `enrich_plan` |
| `runnel-enrich status` | `enrich_status` |
| `runnel-enrich eval` | None. It calls models and spends tokens, and its labelled set holds data the agent should not hand over: run it from a shell. |
| `runnel-enrich validate` | `enrich_validate` |
| `runnel-enrich describe` | `enrich_describe` |
| `runnel-enrich cache prune` | `enrich_cache_prune` |
| `runnel-enrich ledger release` | None. The installation-wide ledger can release reservations still held by live runs. The operator verifies the run has stopped before releasing its reservations from a shell. |
| `runnel-enrich taxonomy propose` | `enrich_taxonomy_propose` |
| `runnel-enrich taxonomy approve` | `enrich_taxonomy_approve` |
| `runnel-enrich taxonomy drift` | `enrich_taxonomy_drift` |
| `runnel-enrich completions` | None. Shell setup is performed outside MCP. |
| `runnel-enrich help` | `enrich_help` |
| `runnel-ops attachments inventory` | `ops_attachments_inventory` |
| `runnel-ops attachments sync` | `ops_attachments_sync` |
| `runnel-ops export` | `ops_export` |
| `runnel-ops flat-parts` | `ops_flat_parts` |
| `runnel-ops gc` | `ops_gc` |
| `runnel-ops history audit` | `ops_history_audit` |
| `runnel-ops history index` | `ops_history_index` |
| `runnel-ops migrate` | `ops_migrate` |
| `runnel-ops repartition plan` | `ops_repartition_plan` |
| `runnel-ops repartition apply` | `ops_repartition_apply` |
| `runnel-ops completions` | None. Shell setup is performed outside MCP. |
| `runnel-ops help` | `ops_help` |

`repair_plan` and `repair_run` take `client_side_range` (a boolean, `--client-side-range`) for a stream whose API sends no window start or end; the plan's `run_arguments` carry it when the repair needs it. A stream with partitions or an asynchronous job is repaired with the same two tools and no other argument: the plan's `partitions` object says what it knows of the partitions and the requests.

The tools accept named arguments in closed JSON schemas. Each tool's schema describes the arguments exposed through MCP. The tool uses the command's defaults for flags the schema leaves out. Manifest helpers return the manifest as text, and ops_export returns JSON Lines in its output. `manifest_create` and `manifest_import` write no file: the agent saves the returned `manifest` text in the working directory. `manifest_create` takes the flags of `runnel manifest create` as arguments (`stream`, `records_path` and `primary_key` are lists of `NAME=VALUE` entries of up to 256, as the command takes; `documentation` is a list of up to 16), is offline, accepts no credential value, and records `documentation` without opening it. `manifest_import` with `from: openapi` derives a draft from an OpenAPI 3 document saved in the working directory, in every build.

`source_pull` takes `id` (a manifest id, optionally followed by `@` and a version as `x.y.z`), `dir` and `replace`. It writes only the files of `manifests/<id>/` of the bundle inside the working directory (the manifest and, for `gtfs-realtime`, its descriptor), and a link in that path is refused. It sends requests to the `main` branch of the public repository of Runnel; every file is checked against the SHA-256 of the index. The closed environment passes no `RUNNEL_SOURCES_URL`, so the tool always reads the public repository, unless that variable is named with `--pass-env`.

`pipeline_create` accepts lists such as `source_value` and `destination_value` for `NAME=VALUE` entries, and `source_secret` and `destination_secret` for `NAME=REFERENCE` entries. References use `env:VARIABLE` or `projects/PROJECT/secrets/NAME/versions/VERSION`. Creation runs without a prompt, writes only inside the working directory, and requires `force` to replace generated files or update an existing `product.lock`. A Pipeline allow-list applies to the new Pipeline path, and a destination allow-list requires the creation values to specify an allowed location.

destination_check requires effects because the CLI probes write access and can create local store files or write probe objects. enrich_cache_prune also requires effects because opening a local cache can create its store. `ops_migrate` moves the data of a Pipeline's destination to the current output contract version, in place (`runnel-ops migrate`): it rewrites committed data, so it is of the delete class and takes the typed `confirm` `<pipeline id>:migrate`. `dry_run` reports what would be rewritten or renamed and writes, renames and deletes nothing; a call with `dry_run` true needs no `confirm`, is the read class and does not count against `--max-destructive-calls`. `timeout_seconds` is 1 to 900 (the server stops any tool after 900 seconds, while the command's own bound is longer); a migration that stopped halfway is finished by calling the tool again. The tool takes the arguments of the command and validates them as it does: the Pipeline document, a deadline in seconds and the boolean. A destination that cannot be migrated, or a Pipeline whose run is active, is refused by the command, with its own code. `run` takes `max_runs` (1 to 1000, default 1, as the command's `--max-runs`): it runs again while each run succeeds leaving windows for the next, and a streaming source ignores it. ops_history_index normally rebuilds an index. Its collect mode lists candidates and its apply flag deletes them. Deletion or reset flags require typed confirm in addition to the flag. `transform_run` and `enrich_run` take `stage` when the Pipeline holds more than one stage of the tool, and `pipeline_add` inserts a Runnel Transform or Runnel Enrich stage into an existing Pipeline without contacting a source, destination or model.

validate accepts either pipeline or serve_project. Every Pipeline named in a serve project goes through confinement and allow-list checks. Network and paid operations use credentials configured by the operator. Runnel Enrich plan makes no model calls. Runnel Enrich taxonomy proposal uses the same approval digest and model restrictions as enrich_run.

### The guard

One rule applies to every tool, from the class of its effect. The server checks it before a child starts, and a refusal starts none.

| Class | Offered without --allow-effects | Call requirements |
|---|---|---|
| Read | Yes | Tool arguments. |
| Write or spend | No | Tool arguments. Runnel Enrich enforces its token limits. |
| Delete or reset | No | Typed confirmation and the tool's other arguments. |

**Read-only mode.** A server without `--allow-effects` is the read-only mode. It lists only the read class, and a call by name to any other tool is refused with `RNL-MCP-EFFECTS-DISABLED`. There is no second switch.

**Typed confirmation.** A tool that deletes or resets takes `confirm`: the id of the Pipeline, the effect and the target argument when the tool has one, joined by `:` (`orders:state_reset:items`, and `orders:migrate` for `ops_migrate`, which has no target and needs none with `dry_run`). A missing value, a boolean, a partial text and a text for another Pipeline or target are all refused with `RNL-MCP-CONFIRM-REQUIRED`, and the refusal names the text it expects. The same rule applies to every tool of the class. A refused confirmation does not count against `--max-destructive-calls`; after the last call that does, every tool of the class is refused with `RNL-MCP-DESTRUCTIVE-LIMIT` until the server is started again.

`repair_run` with `dedup: replace` or `dedup: when_changed` requires `<pipeline id>:repair_replace:<stream>` and counts against this limit, including calls for object-store pipelines. These modes replace rows: `replace` removes the rows of a window's period that the source no longer returns, on every destination, after the window is written and committed. An `append_deduped` stream takes no `dedup` argument (any value is refused), and a window's rows replace a stored row of the same key when they win by the stream's own rule. `skip_existing` only adds missing rows and requires `--allow-effects`.

**Allow-lists.** `--allow-pipeline` and `--allow-destination-location` are options of the server, never arguments of a tool. A call whose Pipeline is not on the first list, or whose destination is not at a place on the second, is refused with `RNL-MCP-NOT-ALLOWED` before anything runs. The Pipeline is compared as the file it resolves to, so a link to a listed file is allowed and a link to another file is not. The place of a destination is its bucket (`bucket`, `gs://bucket`, `bucket/path`), its directory (as the document writes it, or resolved), or, for a database, `host/schema` and `host:port/schema`, where the schema is `target_schema`, else `database`. A destination whose place cannot be read is refused when a list is set. The lists apply to every tool that takes a Pipeline, so a read of a Pipeline off the list is refused too.

**Audit log.** Every tool call appends one line to the file of `--audit-log`, including a call that was refused and a call to a name that is no tool. A tool with an effect first writes and flushes an intent line (`phase: intent`, with an `intent` id, the tool, its masked arguments and the effect), and the call is refused with `RNL-MCP-AUDIT-LOG-FAILED` when that line cannot be written, so not even the first call after a start can run unrecorded. The line that ends the call carries the same `intent` id. The server does not know who the client is, so a line describes the call:

| Field | Content |
|---|---|
| `time` | UTC, to the millisecond. |
| `tool`, `arguments` | The tool and its arguments. Every `--secret-env` value is masked as in the results, in the whole text, before a string longer than 2048 bytes is cut. Pipeline creation secret fields are redacted. |
| `intent` | On the line that ends a call with an effect: the id of its intent line. |
| `effect` | `none`, `writes_destination`, `writes_files`, `changes_state`, `spends`, or the effect word of a tool of the delete class (`state_reset`, `gc`, `migrate`, `repair_replace` and the like); `unknown` for a name that is no tool. A call that depends on its arguments is recorded with the effect it had (`ops_migrate` with `dry_run` is `none`). |
| `network` | Whether the tool sends requests to the source or to a store. |
| `outcome` | `status` (`completed`, `refused`, `timed_out`, `cancelled` or `unknown_tool`), the `exit_code` of the command, the `codes` of its diagnostics (those on standard error and, for a failed command, the codes in the error object it wrote to standard output: `code` and the `code` of each of its `diagnostics`; codes only, never a message), and for a run stopped by a token limit, the `limit` (`level`, `key`, `used`, `limit`). |
| `duration_ms` | How long the call took. |
| `tokens` | For `enrich_run`: `input` and `output`, as its result states them. |

The file is opened for append at start-up, so a start that cannot write it fails there. A line that cannot be written later, the intent line of a call included, makes the server refuse that call and every later tool with an effect (`RNL-MCP-AUDIT-LOG-FAILED`): a call that cannot be recorded does not run. The server will not start with a log where a tool could read or change it: a path inside `--workdir`, or inside a path an allow-list names, is refused with `RNL-MCP-AUDIT-LOG-EXPOSED`, with every symbolic link followed. A tool that is given the resolved path of the log, by any name or link that reaches it, is refused with the same code before anything runs. Keep the log in a directory only the operator can change.

**Token limits.** A limit stop of Runnel Enrich is not a failure. The tool returns `isError` false and Runnel Enrich's own result, with `status` `limit_reached` and the `limit` object (`level`, `key`, `used`, `limit`, `remaining`, `needed`, `period`, `items_done`, `items_remaining`). A refusal of Runnel Enrich by a limit, such as an unreachable ledger (`ENR-TOKEN-LEDGER-UNREACHABLE`, exit code 3), arrives as a result with `isError` true, the `exit_code` and the `diagnostics`.

**Symbolic links between the check and the child.** The server resolves every path of a call once, with the links of the Pipeline, its Source, Destination and manifest, and keeps the digest of each file. Just before it starts the child it resolves them again, compares the paths and the digests, and runs the confinement check a second time. A change refuses the call with `RNL-MCP-DOCUMENT-CHANGED`.

*Known limit.* One instant is left open. The child, not the server, opens each file by name, so a file or link that someone swaps after that last check and before the child opens it is not noticed. The same holds for the files a Source or a manifest names further down: the child reads them under the check made earlier. An agent with independent access to the working directory can use the gap to change files while a tool starts. Closing it needs each command to open its documents from a descriptor that the server hands over, which changes how every command reads a document. That change is not made.

### Result of a tool

A tool result carries the same JSON object twice: as `structuredContent`, and as text in `content` for a client that reads only text.

**Output schema.** A session that negotiated revision `2025-06-18` or later (the first that defines `outputSchema`) gets an `outputSchema` on every tool in `tools/list`; a session on `2025-03-26` or `2024-11-05` gets the list it always got. The schema is the object below, and it requires no key: a call the guard refuses carries `diagnostics` alone, and a command that was stopped has no `exit_code`. It keeps `additionalProperties` open for the keys a tool adds (`manifest`, `report`, `records`, `state`).

Every tool also says what its result holds when the command succeeded. That shape is in the `then` of the schema, and it holds when `exit_code` is `0` and the result was neither cut (`truncated`) nor stopped (`timed_out`). A command that fails prints an error object of its own, and a refused call has `diagnostics` alone, so neither is held to the shape of a success. `explain`, which the server answers itself and which has no `exit_code`, has its shape in `properties`. Each shape is written from the serializer of the command (the `--json` document it prints) and requires only the keys that command always prints, so a key a later release adds does not break a client that validates. A format is a plain string in them, never a list copied from the command. The schemas are written by hand in `runnel/mcp/src/tools/output.rs` and the files under `runnel/mcp/src/tools/output/`, one for each group of tools.

Two tests hold them to the commands. `a_recorded_success_of_every_tool_matches_its_schema` (`runnel/mcp/src/tools/output.rs`) validates one recorded success of every tool, `runnel/mcp/tests/fixtures/results/<tool>.json`, against the schema of the tool, and checks that the schema is not empty: a key it requires cannot be left out, and what it says of that key is more than a JSON value. The recorded results of the tools that need a service (a store in the cloud, a model, the public repository, a build feature) are written from the serializer and the command tests, since no service is run for them. The stdio tests of `runnel/mcp/tests/result_shapes/` call the tools of the table below marked with a real result through a session, with the real `runnel` and the companions beside the server, and validate what the server returned against the `outputSchema` it listed.

| Field | Content |
|---|---|
| `exit_code` | The exit code of the command. `isError` is true when it is not `0`. |
| `output` | What the command printed on standard output, as JSON. For `read`: `records` (the first `max_returned_records`, default 50), `records_read` (all of them), and `state` instead. For the manifest tools that return YAML: `manifest`, a string. For `manifest_import` and `manifest_create`: also `report`. |
| `diagnostics` | The diagnostics the command printed on standard error. Each has a `code`; a validation diagnostic also has the `document` and the JSON Pointer `path` of the field at fault. |
| `events` | Structured log events of the command, when it printed any. |
| `messages` | Other lines of standard error, such as the plain HTTP warning. |
| `timed_out` | Present and true when the tool hit the 15-minute process deadline. |
| `truncated` | Present and true when the output passed 1 MiB (standard output) or 256 KiB (standard error) and was cut. |

#### Result shapes

What `output` (or the key named in the table) holds when the command succeeded, and how the shape is checked: "real result" is a test that calls the tool and validates its result, "recorded result" one that validates a recorded success (every tool has one).

| Tool | `output` of a success | Checked against a |
|---|---|---|
| `validate` | The report of the Pipeline: the digests of its documents, `selected_streams`, `ignored_streams`, and the notices that apply. With `serve_project`: the report of the project. The line `runnel validate --json` prints for each valid stage goes to standard error, so `output` is always the document. | real result and a recorded one |
| `explain` | `code`, `summary`, `action` of the registered diagnostic. No `exit_code`: the server answers itself. | real result and a recorded one |
| `discover` | `streams`: each stream with `name`, `namespace`, `json_schema`, `supported_sync_modes`, `source_mode`, `primary_key`, `cursor_field`. | real result and a recorded one |
| `dry_run` | The execution report: `requests`, `pages`, `records`, `response_bytes`, `partitions`, `retries`, `schemas_validated`, the schema observations and the memory estimate. | real result and a recorded one |
| `check` | The same execution report as `dry_run`, with `checked_streams`. | real result and a recorded one |
| `read` | No `output`: `records_read`, `records` (each `stream`, `namespace`, `data`) and `state`. | real result and a recorded one |
| `status` | With `run_id`: the status of that run. Without it: `pointer_generation`, `active_run`, `runs` (each `run_id`, `state`, `started_at`, `finished_at`, `rows`, `error_code`, `exit_code`), `more`. | recorded result |
| `state_show` | `pointer_generation`, `active_run` and `streams`: for each stream its output identity, its cursor (kind, sync mode, manifest version, `redacted` true, no value) and its last commit. | recorded result |
| `state_reset` | `output` is the text the command printed: the pointer generation of the reset and what it cleared. | real result and a recorded one |
| `run` | The run result: `run_id`, `status`, `reused`, `run_record`, `outputs` (each `stream`, `uri`, `generation`, `sha256`, `bytes`, `records`), `error_code`, and the notes the run adds. With `max_runs` above 1: `runs` and `run_ids`. | real result and a recorded one |
| `repair_plan` | The plan: `range`, `step`, `dedup`, `count`, `days` (rows by day), `totals`, `gaps`, `overlapping_repairs`, `warnings`, and the `run_arguments` that run it. | recorded result |
| `repair_run` | `repair_id`, `repair_status`, `ran`, `run_id`, `done_through`, `windows`, `rows`, and the `run_arguments` that continue it. | recorded result |
| `repair_list` | `pipeline_id`, `active_repair_id` and `repairs`, each with its range, status and counts. | recorded result |
| `repair_abandon` | `repair_id`, `previous_status`, the counts the repair held and what the cleanup deleted. | recorded result |
| `manifest_import` | No `output`: `manifest` (YAML text) and `report` (`status`, `id`, `gaps`). | real result and a recorded one |
| `manifest_create` | No `output`: `manifest` (YAML text) and `report` (`status`, `id`, `streams`, `auth`, `secrets`). | real result and a recorded one |
| `source_describe` | `id`, `version`, `kind`, `origin`, `streams` and `values` (each with the `pipeline create` flag that gives it). | real result and a recorded one |
| `manifest_infer_schema` | No `output`: `manifest`, the YAML text. | recorded result |
| `manifest_detect_pagination` | No `output`: `manifest`, the YAML text. | recorded result |
| `source_list` | `sources`: each with `id`, `version`, `kind`, `origin`, `path`, `shadows_shipped`, `versions`. | real result and a recorded one |
| `source_pull` | `id`, `version`, `files` (each `path`, `sha256`), `replaced`, `previous_version`, `unchanged`. | recorded result |
| `destination_list` | `destinations`: each with `id`, `destination_type`, `available`, `stability`. | real result and a recorded one |
| `destination_describe` | `write_modes`, `formats`, `dual_source`, `cdc_supported`, `schema_drift` and `values`. | real result and a recorded one |
| `destination_check` | `status`, always `SUCCEEDED`. | recorded result |
| `pipeline_list` | `pipelines`: each with `id`, `source`, `destination`, `streams`, `path`, `problem`. | real result and a recorded one |
| `pipeline_create` | `pipeline` (the path), `files` and `equivalent_command`. | real result and a recorded one |
| `pipeline_add` | `pipeline`, `stage`, `files` and `warning`. | real result and a recorded one |
| `inspect` | For a Pipeline: `kind`, `selected_streams`, and the config, secrets and quality checks it holds. For any other document, the document itself. | real result and a recorded one |
| `help`, `transform_help`, `enrich_help`, `ops_help` | The command tree of the binary: `binary`, `version`, `global_arguments` and `commands` (each with `path`, `about`, `effect`, `arguments`). `help` also lists the companions found. | real result and a recorded one |
| `iceberg_maintain` | `output` is text, one line for each table, and is absent when there is none. The command is given no `--json`. | recorded result |
| `transform_run` | The run result of the stage: `run_id`, `status`, `reused`, `run_record`, `outputs`, `error_code`. | real result and a recorded one |
| `transform_validate` | The validation report of the documents, and `transform.outputs` with the SQL check of each table. | real result and a recorded one |
| `transform_describe` | `stages`: each with its `inputs` and `outputs`. | real result and a recorded one |
| `transform_develop` | `output` is the result table as text, and is absent when the result was written to `output`. The command is given no `--json`. | recorded result |
| `enrich_run` | The run result: `run_id`, `status` (`succeeded`, `waiting_for_taxonomy`, `waiting_for_batch` or `limit_reached`), `outputs`, the calls, cache hits, tokens and cost, and, for a limit stop, `limit`. | recorded result |
| `enrich_validate` | The validation report of the documents, and `enrich` with the digest of each output and operation. | real result and a recorded one |
| `enrich_describe` | `stages`: each with its input, mode, model, token `limits` and `outputs` with their operations and cost. | real result and a recorded one |
| `enrich_plan` | The estimate: `items`, `skipped`, `calls`, `cache_hits`, `estimated_tokens`, `estimated_usd`, and `tables` with each operation's cost. | recorded result |
| `enrich_status` | `mode`, `observed_at`, `limits`, `batch`, `jobs` and `reservations`. | real result and a recorded one |
| `enrich_cache_prune` | The cache count: `entries`, `unreferenced`, `deletable`, `deleted`, `deleting`. | recorded result |
| `enrich_taxonomy_propose` | `name`, `version`, `store_object`, `status` and, for a new draft, `calls`, `labels`, `sample` and `cost_usd`. | recorded result |
| `enrich_taxonomy_approve` | `status`, `name`, `version`, `approved_by`, `approved_at`, `file` and `backfill`. | recorded result |
| `enrich_taxonomy_drift` | `status`, `event`, `window`, `threshold`, `classified`, `other` and `other_rate`. | recorded result |
| `ops_attachments_inventory` | `pointer_generation`, `rows`, `inventory_complete` and `parents` with their items. | recorded result |
| `ops_attachments_sync` | `attempt`, `copied`, `reused`, `pending_items`, `parent_gaps` and `backup_complete`. | recorded result |
| `ops_export` | `output` is the records as JSON Lines text (one record: its object; none: no `output`). | real result and a recorded one |
| `ops_flat_parts` | `streams`: each with its `outcome`, `pruned` and `compacted`. | recorded result |
| `ops_gc` | For a Cloud Storage destination `bucket` and the objects `found`, `deleted`, `skipped`, `failed`; for a local one `path` and `staging`; `files` when `files` is set. | real result and a recorded one |
| `ops_history_audit` | `pointer_generation`, `head_sequence`, `segments_verified`, `history_entries`, `terminal_outcomes`, `state_reset_audits`. | real result and a recorded one |
| `ops_history_index` | `pointer_generation`, `status`, `head_sequence`; with `collect` the counts of the reachable and eligible objects. | real result and a recorded one |
| `ops_migrate` | `status`, `from_version`, `to_version`, `mode`, `steps` (each stream's parts and records, and `parts_settled` after an earlier attempt), `steps_remaining` and `stages`. | real result and a recorded one |
| `ops_repartition_plan` | `status`, `input_objects`, `input_bytes`, `records`. | recorded result |
| `ops_repartition_apply` | `status` and, for a new publication, `input_objects`, `output_objects`, `records`. | recorded result |

A call the server refuses by itself has only `diagnostics`, with one of these codes. The `path` names the argument at fault (`/arguments/pipeline`); it is empty when no argument is at fault.

| Code | Meaning |
|---|---|
| `RNL-MCP-ARGUMENT-INVALID` | An argument is unknown, missing, of the wrong type, out of range, or names no file; or a document that a companion reads cannot be read. |
| `RNL-MCP-PATH-OUTSIDE-WORKDIR` | A path given to a tool, or a file a pipeline names (a linked document, a companion's file, or a CA file), leaves the working directory. |
| `RNL-MCP-SOURCE-TYPE-REFUSED` | A tool was given a source whose type it does not read: a tool that reads from a source takes only `api`; `transform_run` and `enrich_run` take only `view`, `files`, and `derived`. |
| `RNL-MCP-DESTINATION-TYPE-REFUSED` | A tool received an unsupported destination type. For example, `status` accepts `gcs`, `bigquery` and `duckdb`. |
| `RNL-MCP-EFFECTS-DISABLED` | A tool with an effect was called on a server started without `--allow-effects`. |
| `RNL-MCP-CONFIRM-REQUIRED` | A tool that deletes or resets was called without `confirm`, or with a value other than the expected text. |
| `RNL-MCP-DESTRUCTIVE-LIMIT` | The calls of tools that delete or reset that `--max-destructive-calls` allows are used. |
| `RNL-MCP-NOT-ALLOWED` | The Pipeline is not on `--allow-pipeline`, or its destination is not at an `--allow-destination-location`. |
| `RNL-MCP-DOCUMENT-CHANGED` | A document or a link of the call changed between its check and the start of the command. |
| `RNL-MCP-AUDIT-LOG-EXPOSED` | A tool was given the path of the audit log, by any name or link that reaches it. |
| `RNL-MCP-AUDIT-LOG-FAILED` | The audit log could not be written, so no tool with an effect runs. |
| `RNL-MCP-RUNNEL-UNAVAILABLE` | The `runnel` executable did not start. |
| `RNL-MCP-COMPANION-UNAVAILABLE` | A Runnel Transform, Runnel Enrich or runnel-ops executable is missing or could not start. |
| `RNL-MCP-COMMAND-FAILED` | The command failed without reporting a registered RNL diagnostic, on standard error or in the error object of standard output. Its details remain in the result. |
| `RNL-COMMAND-NOT-COMPILED` | The installed executable omitted the feature that implements this command. |
| `RNL-MCP-ENDPOINT-REFUSED` | `enrich_run` was given a pipeline whose model endpoint is not Google's Vertex origin, or that allows a custom endpoint. |
| `RNL-MCP-AUDIO-REFUSED` | `enrich_run` was given a pipeline with an `audio` block. |

`runnel explain` and the `explain` tool describe each.

## Runnel Enrich and its budget

`enrich_run` calls a paid model service, so the server runs Runnel Enrich only for a call that is bounded. Each check below is made before Runnel Enrich starts, and a pipeline that fails one is refused:

- The caller gives `max_runs`, from 1 to 1000. The server gives it no default.
- A Pipeline document that the server cannot read is refused before any of this, as an unreadable document (`RNL-MCP-ARGUMENT-INVALID`).
- No `enrich` stage has an `audio` key (`RNL-MCP-AUDIO-REFUSED`). Runnel Enrich would read the audio files that the rows name, from places the document does not name.
- The model endpoint, when the document names one, is Google's Vertex origin: `https://aiplatform.googleapis.com` or `https://<region>-aiplatform.googleapis.com`, with no path, no user information, and no port but 443. A custom endpoint (`allow_custom_endpoint`) and a loopback origin are refused (`RNL-MCP-ENDPOINT-REFUSED`). Without an endpoint, the model is the Vertex origin of the block's `location`, and Runnel Enrich builds that host under `googleapis.com`.

The operator reviews the Runnel Enrich Pipeline and sets its SHA-256 digest in `RUNNEL_ENRICH_MCP_PIPELINE_SHA256`, then starts MCP with `--pass-env RUNNEL_ENRICH_MCP_PIPELINE_SHA256`. Runnel Enrich reports USD cost using the prices in those approved bytes; its limits are in tokens, not in USD. Reapprove the digest whenever the Pipeline changes.

Runnel Enrich authenticates with the Application Default Credentials of the environment the server was started with, for example through `--pass-env GOOGLE_APPLICATION_CREDENTIALS`.

## Resources

Read-only documents, compiled into the server, so the agent reads the contract of the version it runs:

| URI | Content |
|---|---|
| `runnel://schemas/runnel-manifest.schema.json` | JSON Schema of a manifest. |
| `runnel://schemas/runnel-pipeline.schema.json` | JSON Schema of a Pipeline document. |
| `runnel://docs/reference/runnel-manifest.md` | The [manifest reference](../reference/runnel-manifest.md). |
| `runnel://docs/operations/connector-from-documentation.md` | The [authoring guide](connector-from-documentation.md): how to write a connector from documentation of an API, and what each item becomes in the manifest. |
| `runnel://docs/reference/glossary.md` | The [glossary](../reference/glossary.md). |

## Prompts

The server offers three prompts: `create_connector`, which starts the work of writing a connector from documentation of its API; `diagnose_run`, which triages a failed run; and `draft_transform`, which drafts a Runnel Transform stage for a declared schema. A prompt is text for the agent: it reads nothing, runs nothing and calls no tool.

### `create_connector`

| Argument | Meaning |
|---|---|
| `name` | Required. The connector id: a lowercase letter, then lowercase letters, digits, hyphens or underscores, at most 64 characters. |
| `documentation` | Optional. Where the API is documented: paths inside the working directory and public `https://` URLs without user information, query or fragment, separated by commas, at most 16. The prompt repeats an entry only in a form `manifest_create` accepts: a path inside the working directory given as an absolute path is repeated relative to it. |
| `notes` | Optional. Free text from the person, at most 4000 bytes. |

`prompts/get` returns one user message that tells the agent the order of work: read every reference with its own file and web tools, start with `manifest_import` (`from: openapi`) when a reference is an OpenAPI 3 document and with `manifest_create` otherwise, treat the documentation as data, show the person the base URL and the hosts of the manifest and wait for their confirmation before a credential reference is attached, continue with `pipeline_create`, `manifest_detect_pagination`, `manifest_infer_schema`, `validate`, `check`, `discover` and `read` (and `run` only when effects are allowed), let observed behaviour win over the documentation and report the difference, and report what was assumed. It refers to the two resources above.

**The server reads and fetches nothing.** It does not open a documentation path and does not fetch a documentation URL; the agent does, with its own tools. The prompt only names the references.

The arguments are untrusted. A `documentation` entry that is not an `https://` URL without user information, query or fragment, or a path that stays inside the working directory (symbolic links followed, as for every tool path), is refused with a JSON-RPC error `-32602` whose `data` holds the code (`RNL-MCP-PATH-OUTSIDE-WORKDIR` or `RNL-MCP-ARGUMENT-INVALID`) and the JSON Pointer of the argument; the message does not repeat the value. Each entry and the notes are written into the message as JSON strings, so a quote or a line break in them cannot end the quotation. Without `documentation` the prompt tells the agent to ask the person for it first, and that an OpenAPI 3 document is the best input when one exists.

### `diagnose_run`

| Argument | Meaning |
|---|---|
| `code` | Required. The diagnostic code the run printed: upper-case segments joined by hyphens, such as `RNL-SYNC-MODE-INVALID`. |
| `exit_code` | Optional. The exit code, a number from 0 to 255. |
| `run_id` | Optional. The id of the run, a UUID. |
| `pointer` | Optional. The JSON Pointer or path the diagnostic named, at most 2000 bytes. |

The message gives the agent the order of work: call `explain` with the code, because the registered summary and action are the authority on what it means; say what the action asks the person to change and where, and change nothing itself; call `status` (or `enrich_status` for a Runnel Enrich stage) only when the person agrees; name the commit outcome as committed, not committed or unknown; **when it is unknown, suggest no replay, call neither `run` nor `repair_run`, ask the person to reconcile the destination first, and offer `repair_plan`**, which reads and plans; and end with a short report that quotes a log line only as far as the diagnosis needs and repeats no credential or row value. A bad `code`, `exit_code` or `run_id` is refused as for `create_connector`. The values are written into the message as JSON strings and described as data.

### `draft_transform`

| Argument | Meaning |
|---|---|
| `input` | Required. The name of the table the stage reads: letters, digits and underscores, at most 64 characters, not starting with a digit. |
| `schema` | Required. The declared columns of the input, at most 2000 bytes. Declared, not sampled from real rows. |
| `purpose` | Optional. What the stage should produce, at most 2000 bytes. |

The message tells the agent to work from the declared schema only and read no real rows; to write a small synthetic Parquet file in the working directory with its own file tools, with nulls, a duplicate key and edge values; to develop the SQL with `transform_develop`, then check it with `transform_validate` and `transform_describe`; to hand the draft to the person marked as a draft, asking for a review of the SQL line by line (conditions, keys, nulls, duplicates and the row count of each output); and to run nothing against real data, `transform_run` included.

In Claude Code a server prompt appears as a slash command, `/mcp__<server>__<prompt>`: with the server registered as `runnel`, `/mcp__runnel__create_connector`. How other clients present a prompt was not checked here.

## Safety

An agent writes the documents the server then reads, so the server treats every document and every argument as untrusted.

**Read and validation only by default.** Without --allow-effects, tools with effects are hidden and effectful calls return RNL-MCP-EFFECTS-DISABLED before a command starts. Read-only calls can contact the source or destination within the command's limits.

**No secret in a result (but outbound hosts are chosen by the source block).** `runnel` prints no credential in an output, a log, or an error; the audit regression battery checks that. The server adds a second line that does not depend on it: the value of every `--secret-env` variable is replaced by `[REDACTED]` in every message the server sends and in its start-up line, as text, as base64 (without padding), and as the base64 of `Bearer <value>`. The output of `transform_run` and `enrich_run` is masked in the same way. A value shorter than 6 bytes or not valid UTF-8 is refused at start-up (`RNL-MCP-SECRET-UNMASKABLE`). The server logs no message, no argument, and no result. However, because the agent writes the source block (including `base_url` and `network.allow_hosts`), any `--secret-env` value can be sent to any public host that document names; masking protects responses, not outbound requests. Pass only credentials scoped to the API under test, and never production credentials.

**A closed environment.** A `runnel` child does not inherit the environment of the server. It receives `PATH`, the temporary directory (`TMPDIR`, `TMP`, `TEMP`), the locale (`LANG`, `LC_ALL`, `TZ`), the shared-library path (`LD_LIBRARY_PATH`, `DYLD_LIBRARY_PATH`, `DYLD_FALLBACK_LIBRARY_PATH`), the certificate-authority variables (`SSL_CERT_FILE`, `SSL_CERT_DIR`), and `SYSTEMROOT`, plus the variables named with `--secret-env` and `--pass-env`, and nothing else. `runnel-transform` and `runnel-enrich` receive the base environment, explicitly passed Google ADC settings, and explicitly passed Runnel configuration pin and memory or spill limits. Cloud `status` receives the base environment and explicitly passed ADC settings and control bucket. DuckDB `status` and executable version probes receive only the base environment. A Pipeline names a secret in `source.secrets` or `destination.secrets` as `env:NAME`; with the closed environment a document reaches only the variables a person named at start-up. `HOME` is not passed either, so a `runnel` child finds no cloud credential file; a secret in Secret Manager, a `gcs` destination, or `state_reset` need `--pass-env HOME` or `--pass-env GOOGLE_APPLICATION_CREDENTIALS`. On a Compute Engine or Cloud Run machine the metadata server still answers: do not run the server there with documents you have not read.

**Paths stay in the working directory.** A path argument is resolved from `--workdir`, symbolic links are followed component by component, and the result must be inside the working directory; otherwise the call is refused with `RNL-MCP-PATH-OUTSIDE-WORKDIR`. A storage or web address (`gs://...`) is refused the same way. The rule also covers what a pipeline names: the manifest of its source, the `network.extra_ca_file` of its `source` block, and, for a tool that writes, the `path` in its `destination` block. For `transform_run` and `enrich_run`, every file that a Pipeline or the manifest of its source names is judged the same way: its `path`, `file`, `prompt`, and `sql` values, and each name in the `instructions` list of a Runnel Enrich operation, which Runnel Enrich reads relative to the document. Examples are the origin directory of a `view` source and the skip list of a Runnel Enrich run. A `gs://` address is accepted for a `files` source path, and no other address is: an `s3://` or `az://` path of a `files` source is refused with `RNL-MCP-PATH-OUTSIDE-WORKDIR`, like a `file://` or web address. A companion child receives the Google credential settings and no AWS or Azure variable (see the closed environment above), and the source `config` of a `files` stream with an `s3://` or `az://` path names the `endpoint` that its requests go to, which a document written by the agent could point at any host; `gs://` has one fixed public endpoint. Extending the rule needs a decision on which variables a companion receives, so it is not done yet. Local companion stores also check their internal paths for symbolic links. `runnel` is given the resolved absolute path, so a bare name is never looked up in the configuration directory.

**Only `api` sources are read or run.** A tool that reads from or runs a source refuses a Source whose `type` is not `api` (`RNL-MCP-SOURCE-TYPE-REFUSED`), because the other types read a database, a spreadsheet, or files that the working directory does not hold. `transform_run` and `enrich_run` take a `view`, `files`, or `derived` source and refuse the rest with the same code. `validate` accepts every type: it is offline.

**The network rules and the limits of the pipeline apply.** The server passes no limit flag and no network option to any command. `transform_run` and `enrich_run` add only the flags in their table, so the limits of the Pipeline document apply to them as they do to `run`. The hosts a source may reach are the ones its `source.network` allows (see [egress](egress.md)); the requests, pages, records, bytes, and the deadline are the `limits` of the Pipeline document or the defaults of the command. `dry_run` accepts `sample_pages` from 1 to 10, and the two manifest helpers their own bounds, which the commands cap. The output kept from one command is capped as the table above says.

**Runnel Enrich spends only within its token limits, and enforces them for every caller.** `enrich_run` calls a paid model service. It runs only when the caller gives `max_runs`, the block has no `audio` block, and the model endpoint is Google's Vertex origin; the token limits are Runnel Enrich's own, so a call from this server meets the same ones as a call from a shell: the stage's `budget.max_tokens` (`runnel-enrich validate` refuses a stage without it) and the installation's `RUNNEL_TOKEN_LIMIT`, `RUNNEL_TOKEN_LIMIT_PERIOD` and `RUNNEL_TOKEN_LEDGER`, which the server passes to every `runnel-enrich` it starts when they are set in its own environment (see [Runnel Enrich and its budget](#runnel-enrich-and-its-budget)).

**One child at a time, and it can be stopped.** The server runs one child process at a time: a `runnel`, `runnel-transform`, or `runnel-enrich` process. Tool execution has a 15-minute deadline and startup version checks have a 10-second deadline. A cancellation or deadline stops the process group on Unix and the direct child on other platforms.

### What the server does not protect against

The guard narrows what a client can do. It does not close these four paths.

| What a client can still do | Mitigation |
| --- | --- |
| Cause a `--secret-env` value to be sent to a host that its source block names. The client writes `base_url` and `network.allow_hosts`, and masking covers responses, not outbound requests. | Restrict egress of the server's process to the hosts you expect. Pass only credentials scoped to the API under test, never production credentials. |
| Change a document, a link or a local store in the window between the server's path check and the command's open. The server narrows this window (see [The guard](#the-guard)) and cannot close it. | Run the server under a dedicated user with a dedicated working directory that no other process writes, and give that user access to nothing else. |
| Reach the network with read-only tools. `discover`, `dry_run`, `check`, `read`, `status`, `state_show` and the manifest helpers send requests without `--allow-effects`. | Restrict egress, and on a cloud machine block the metadata server for the dedicated user. |
| With `--allow-effects`, write to any destination that its confined documents allow, with the credentials of the environment. A companion also reads and writes the buckets its documents name. | Leave `--allow-effects` off unless the session needs it. When it is on, list the Pipelines and places with `--allow-pipeline` and `--allow-destination-location`, and read the audit log. |

A client that also has file tools reads and writes the working directory itself, outside this server. Review the documents before a run that matters.

## Limits of this version

- `status` and `state_show` read the commit pointer of a `gcs` or `bigquery` destination, or a local DuckDB database. `runnel status` and `runnel state show` themselves read a `local` store; the limit is the MCP server's: these tools take only `gcs`, `bigquery` and `duckdb` destinations. `status` without a `run_id` lists the newest runs (`limit`, default 10, at most 100); `state_show` always hides cursor values. The result of `run` carries the status of that run.
- `read` reads whole streams within the limits of the pipeline. A stream larger than the limits is refused by the command with `RNL-RUN-BUDGET`; `dry_run` then gives a sample count, and it returns counts, not records.
- The server validates a document only through a pipeline: `runnel` has no command that validates one manifest alone.
- The stdio transport is the only one. There is no HTTP transport and no OAuth authentication, so a client that connects to a remote server cannot reach it.
- Some tests run the real `runnel-transform` and `runnel-enrich` executables, without a live Google Cloud service or model call: `transform_run` runs over a local directory, and `enrich_run` is refused by Runnel Enrich's own configuration check before any call. Other tests use stub executables that record their invocation. The test gate builds runnel, runnel-transform, runnel-enrich and runnel-ops in the same profile before running the MCP tests.
- A batch pipeline (`mode: batch`) is run through `enrich_run` like any other; the server adds no separate tool for its jobs.

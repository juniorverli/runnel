//! The catalog: the table of tools, one per mirrored command, with the argument descriptions and
//! the small helpers the table shares.
use std::ffi::OsString;
use std::path::Path;

use super::*;
use runnel_core::authoring::{MAX_DOCUMENTATION, MAX_STREAMS};

const CONNECTION: &str = "Path of the Connection document (`kind: connection`), inside the working directory. The Source, Destination and manifest it links must be inside it too.";
const RUNNEL_ENRICH_CONNECTION: &str = "Path of the Connection document (`kind: connection`) with an `enrich` block, inside the working directory. Its model endpoint must be Google's Vertex origin, and it has no `audio` block. An operator must approve its pricing and budget by passing its SHA-256 digest in RUNNEL_ENRICH_MCP_CONNECTION_SHA256. The Source, Destination and manifest it links must be inside it too.";
/// What `confirm` is, for every tool that deletes or resets.
const CONFIRM: &str = "Confirms the call: the id of the Connection, the effect and the stream, joined by `:`, such as `orders:state_reset:items`. A boolean, or any other text, is refused.";

// Small commands use the same path handling and argument encoding as the hand-written wrappers.
macro_rules! command_tool {
    ($name:literal, $description:literal, $class:expr, $network:expr, $companion:expr,
        [$($word:literal),+], [$($property:expr),* $(,)?], [$($positional:literal),* $(,)?],
        [$($fixed:literal),* $(,)?]) => {
        Tool {
            name: $name,
            title: $description,
            description: $description,
            class: $class,
            network: $network,
            companion: $companion,
            one_of: &[],
            properties: &[$($property),*],
            call: |server, arguments, id, admitted| {
                let mut argv = words(&[$($word),+, $($fixed,)*]);
                let positional: &[&str] = &[$($positional),*];
                for property in &[$($property),*] as &[Property] {
                    let name = property.name;
                    if matches!(property.kind, Kind::Confirm) || positional.contains(&name) {
                        continue;
                    }
                    let flag = format!("--{}", name.replace('_', "-"));
                    if matches!(property.kind, Kind::Path | Kind::OutputPath | Kind::Bundle | Kind::ServeProject | Kind::Connection(_)) {
                        if !admitted.path(name).as_os_str().is_empty() {
                            argv.push(path_flag(&flag, admitted.path(name)));
                        }
                    } else {
                        arguments.flag(name, &flag, &mut argv);
                    }
                }
                if !positional.is_empty() {
                    argv.push("--".into());
                    argv.extend(positional.iter().filter_map(|name| arguments.text(name)).map(OsString::from));
                }
                let captured = match $companion {
                    Some(companion) => {
                        let pin = ($class == Class::Spends)
                            .then(|| approved_enrich(server, admitted.connection()))
                            .transpose()?;
                        companion_run(server, id, admitted, companion, argv, pin.as_deref())?
                    },
                    None => runnel(server, id, admitted, argv)?,
                };
                Ok(command_report(captured))
            },
        }
    };
}

const DIR: Property = optional(
    "dir",
    Kind::Bundle,
    "Bundle directory inside the working directory. Defaults to the working directory.",
);
const DESTINATION_CONNECTION: Property =
    required("connection", Kind::Connection(Use::Destination), CONNECTION);
const COMPANION_CONNECTION: Property =
    required("connection", Kind::Connection(Use::Companion), CONNECTION);
const STAGE: Property = optional("stage", Kind::Text, "Stage id.");
const STREAM: Property = optional("stream", Kind::Text, "Stream name.");
const TIMEOUT: Property = optional(
    "timeout_seconds",
    Kind::Integer { min: 1, max: 900 },
    "Deadline in seconds.",
);
const BACKFILL: Property = optional("backfill", Kind::Text, "Comma-separated analysis fields.");
const TYPED_CONFIRM: Property = required("confirm", Kind::Confirm, CONFIRM);

const OPTIONAL_CONFIRM: Property = optional("confirm", Kind::Confirm, CONFIRM);
const OPERATION: Property = optional("operation", Kind::Text, "Classification operation name.");

mod repair;
use repair::{REPAIR_ABANDON, REPAIR_LIST, REPAIR_PLAN, REPAIR_RUN};
pub(crate) use repair::{REPAIR_REPLACE, replaces_rows};

pub(super) fn path_flag(flag: &str, path: &Path) -> OsString {
    let mut value = OsString::from(flag);
    value.push("=");
    value.push(path);
    value
}

pub(crate) const TOOLS: &[Tool] = &[
    Tool {
        name: "validate",
        title: "Validate a connection",
        description: "Run `runnel validate --connection <path> --json`: check a Connection document with the Source, Destination and manifest it links, offline. A refusal lists diagnostics, each with a `code`, the `document` and the JSON Pointer `path` of the field at fault.",
        class: Class::Read,
        network: false,
        companion: None,
        one_of: &["connection", "serve_project"],
        properties: &[
            optional("connection", Kind::Connection(Use::Validate), CONNECTION),
            optional(
                "serve_project",
                Kind::ServeProject,
                "Serve project file inside the working directory.",
            ),
        ],
        call: validate,
    },
    Tool {
        name: "explain",
        title: "Explain a diagnostic code",
        description: "What `runnel explain <code>` prints: the summary of a registered diagnostic code and the action that resolves it.",
        class: Class::Read,
        network: false,
        companion: None,
        one_of: &[],
        properties: &[required(
            "code",
            Kind::Text,
            "A diagnostic code, such as RNL-SYNC-MODE-INVALID.",
        )],
        call: explain,
    },
    Tool {
        name: "discover",
        title: "List streams and schemas",
        description: "Run `runnel discover --connection <path> --json`: the streams the source of a connection offers, each with its JSON Schema and sync modes. It may send requests to the source, under the network rules and the limits of the connection.",
        class: Class::Read,
        network: true,
        companion: None,
        one_of: &[],
        properties: &[required(
            "connection",
            Kind::Connection(Use::Read),
            CONNECTION,
        )],
        call: discover,
    },
    Tool {
        name: "dry_run",
        title: "Read a bounded sample",
        description: "Run `runnel dry-run --connection <path> --json`: read a bounded sample from the source and discard the records. Nothing is written to the destination and no state is saved. The result counts requests, pages and records, and how many records matched the declared schema.",
        class: Class::Read,
        network: true,
        companion: None,
        one_of: &[],
        properties: &[
            required("connection", Kind::Connection(Use::Read), CONNECTION),
            optional(
                "sample_pages",
                Kind::Integer { min: 1, max: 10 },
                "Pages to read per stream. Default 1.",
            ),
        ],
        call: dry_run,
    },
    Tool {
        name: "check",
        title: "Run the check of a manifest",
        description: "Run `runnel check --connection <path> --json`: the check the manifest declares, with its records discarded. Nothing is written.",
        class: Class::Read,
        network: true,
        companion: None,
        one_of: &[],
        properties: &[required(
            "connection",
            Kind::Connection(Use::Read),
            CONNECTION,
        )],
        call: check,
    },
    Tool {
        name: "read",
        title: "Read records without writing",
        description: "Run `runnel read --connection <path>`: read the selected streams and return their records and the state the read reached. Nothing is written to the destination and no state is saved. The read is whole: a stream larger than the limits of the connection is refused with RNL-RUN-BUDGET, and `dry_run` then gives a sample count.",
        class: Class::Read,
        network: true,
        companion: None,
        one_of: &[],
        properties: &[
            required("connection", Kind::Connection(Use::Read), CONNECTION),
            optional(
                "max_returned_records",
                Kind::Integer { min: 1, max: 1000 },
                "Records to return, from the first one read. Default 50. `records_read` counts all of them.",
            ),
        ],
        call: read,
    },
    Tool {
        name: "manifest_import",
        title: "Import a manifest",
        description: "Run `runnel manifest import --from <format> <input> --report-json`: convert a manifest written in another format, or derive a draft from an OpenAPI 3 document, and return the manifest YAML with the report. No file is written: save the `manifest` text yourself.",
        class: Class::Read,
        network: false,
        companion: None,
        one_of: &[],
        properties: &[
            required(
                "from",
                Kind::Choice(&["airbyte", "openapi"]),
                "Format of the input (`--from`): `airbyte`, or `openapi` for an OpenAPI 3 document saved in the working directory.",
            ),
            required(
                "input",
                Kind::Path,
                "Path of the file to convert, inside the working directory.",
            ),
            optional(
                "id",
                Kind::Text,
                "The `id` of the manifest written. Default: the name of the input file, or of its directory when the file is named `manifest`.",
            ),
        ],
        call: manifest_import,
    },
    Tool {
        name: "manifest_create",
        title: "Create a manifest",
        description: "Run `runnel manifest create --report-json`: write a minimal manifest from the base URL, the streams and the authentication, offline, and return the manifest YAML with the report. No file is written: save the `manifest` text yourself, then call `connection_create`. A credential becomes a `config_schema` entry marked secret, which `connection_create` takes as a reference; no credential value is accepted here. Nothing named in `documentation` is opened or fetched: it is recorded in the manifest `description`.",
        class: Class::Read,
        network: false,
        companion: None,
        one_of: &[],
        properties: &[
            required(
                "id",
                Kind::Text,
                "The `id` of the manifest: a lowercase letter, then lowercase letters, digits, hyphens or underscores, at most 64 characters.",
            ),
            required(
                "base_url",
                Kind::Text,
                "The base URL of the API, `https://` only, without user information, query or fragment.",
            ),
            required(
                "stream",
                Kind::Texts { max: MAX_STREAMS },
                "One entry for each stream, `NAME=PATH`: its name and its request path relative to the base URL.",
            ),
            optional(
                "records_path",
                Kind::Texts { max: MAX_STREAMS },
                "Where the records are inside a stream's response, `NAME=FIELD[.FIELD...]`. Without it the response is read as the records.",
            ),
            optional(
                "primary_key",
                Kind::Texts { max: MAX_STREAMS },
                "The primary key of a stream, `NAME=FIELD[,FIELD...]`; several fields make a composite key.",
            ),
            optional(
                "auth",
                Kind::Choice(&["none", "bearer", "api_key", "basic"]),
                "How the API authenticates a request. Default `none`.",
            ),
            optional(
                "auth_header",
                Kind::Text,
                "With `auth` `api_key`: the header that carries the key.",
            ),
            optional(
                "auth_param",
                Kind::Text,
                "With `auth` `api_key`: the query parameter that carries the key.",
            ),
            optional(
                "documentation",
                Kind::Texts {
                    max: MAX_DOCUMENTATION,
                },
                "Documentation the manifest is written from: an `https://` URL without user information, query or fragment, or a relative path. It is recorded in the `description` and never opened or fetched.",
            ),
        ],
        call: manifest_create,
    },
    Tool {
        name: "source_describe",
        title: "Describe a manifest",
        description: "Run `runnel source describe <id> --json`: the streams of one manifest and every value its `config_schema` asks for, each with the `connection create` flag that gives it. The id is one `runnel source list` shows: a manifest this binary ships, or one under `manifests/` of the working directory. It reads files and sends no request.",
        class: Class::Read,
        network: false,
        companion: None,
        one_of: &[],
        properties: &[required("id", Kind::Text, "Manifest id."), DIR],
        call: source_describe,
    },
    Tool {
        name: "manifest_infer_schema",
        title: "Infer stream schemas",
        description: "Run `runnel manifest infer-schema --connection <path>`: read a bounded sample of the source the Connection names and return its manifest YAML with the inferred JSON Schema of each stream. No file is written.",
        class: Class::Read,
        network: true,
        companion: None,
        one_of: &[],
        properties: &[
            required("connection", Kind::Connection(Use::Read), CONNECTION),
            optional(
                "stream",
                Kind::Text,
                "Infer only this stream. Default: every selected stream.",
            ),
            optional(
                "max_pages",
                Kind::Integer { min: 1, max: 10 },
                "Pages to read per stream. Default 3.",
            ),
            optional(
                "max_records",
                Kind::Integer { min: 1, max: 5000 },
                "Records to sample in all. Default 500.",
            ),
        ],
        call: manifest_infer_schema,
    },
    Tool {
        name: "manifest_detect_pagination",
        title: "Detect pagination",
        description: "Run `runnel manifest detect-pagination --connection <path> --stream <name>`: probe one stream of the source the Connection names with at most three GET requests and return its manifest YAML with the pagination found. No file is written.",
        class: Class::Read,
        network: true,
        companion: None,
        one_of: &[],
        properties: &[
            required("connection", Kind::Connection(Use::Read), CONNECTION),
            required("stream", Kind::Text, "The stream to probe."),
            optional(
                "max_requests",
                Kind::Integer { min: 1, max: 3 },
                "GET requests allowed. Default 2.",
            ),
        ],
        call: manifest_detect_pagination,
    },
    Tool {
        name: "status",
        title: "Status of a run",
        description: "Run `runnel status --connection <path> --run-id <id> --json`: the status of one run. It reads the commit pointer of the Connection's destination (`gcs`, `bigquery`, or `duckdb`) and writes nothing. Cloud credentials come from the environment the server was started with, never from an argument. This tool does not take a `local` directory destination; the result of `run` carries the status of that run.",
        class: Class::Read,
        network: true,
        companion: None,
        one_of: &[],
        properties: &[
            required("connection", Kind::Connection(Use::Status), CONNECTION),
            required("run_id", Kind::Text, "The id of the run, a UUID."),
        ],
        call: status,
    },
    Tool {
        name: "run",
        title: "Run a connection",
        description: "Run `runnel run --connection <path> --json`: read the selected streams and commit them to the destination, with the state. This writes. A destination `path` must be inside the working directory.",
        class: Class::Writes("writes_destination"),
        network: true,
        companion: None,
        one_of: &[],
        properties: &[
            required("connection", Kind::Connection(Use::Write), CONNECTION),
            optional(
                "idempotency_key",
                Kind::Text,
                "Names this run: a run started again with the same key returns the outcome of the first.",
            ),
        ],
        call: run,
    },
    Tool {
        name: "state_reset",
        title: "Reset the state of one stream",
        description: "Run `runnel state reset --connection <path> --stream-key <stream> --confirm <stream>`: clear the saved state of exactly one stream of a connection whose destination is `gcs` or `bigquery`. This deletes state, and the next incremental run of the stream reads from its start. `confirm` is required: the id of the Connection, `state_reset` and the stream, joined by `:`.",
        class: Class::Deletes {
            effect: "state_reset",
            scope: Some("stream"),
        },
        network: true,
        companion: None,
        one_of: &[],
        properties: &[
            required("connection", Kind::Connection(Use::Destination), CONNECTION),
            required(
                "stream",
                Kind::Text,
                "The stream to reset: its name, or `namespace/name`.",
            ),
            required("confirm", Kind::Confirm, CONFIRM),
        ],
        call: state_reset,
    },
    REPAIR_PLAN,
    REPAIR_RUN,
    REPAIR_LIST,
    REPAIR_ABANDON,
    Tool {
        name: "transform_run",
        title: "Run Runnel Transform on a connection",
        description: "Run `runnel-transform run --json --quiet --connection <path>`: run the `transform` block of a Connection document. It reads the input, a `view` or `files` source, runs one SQL file per output and commits the outputs to a destination of type `gcs` or `local`. This writes. The limits of the Connection document apply: the command's limit and resource flags are not offered. `max_runs` defaults to 1. The `runnel-transform` executable must be beside runnel-mcp or given with `RUNNEL_TRANSFORM_BIN`; without it the tool is not offered.",
        class: Class::Writes("writes_destination"),
        network: true,
        companion: Some(Companion::Transform),
        one_of: &[],
        properties: &[
            required("connection", Kind::Connection(Use::Companion), CONNECTION),
            optional(
                "max_runs",
                Kind::Integer { min: 1, max: 1000 },
                "Runs in all, up to 1000, while each succeeds leaving windows for the next. Default 1.",
            ),
            optional(
                "idempotency_key",
                Kind::Text,
                "Names this run: a run started again with the same key returns the outcome of the first.",
            ),
            optional(
                "stage",
                Kind::Text,
                "The stage to run: its key under the tool's key of the Connection (`--stage`). Needed only when the Connection holds more than one stage of the tool.",
            ),
        ],
        call: transform_run,
    },
    Tool {
        name: "enrich_run",
        title: "Run Runnel Enrich on a connection",
        description: "Run `runnel-enrich run --json --quiet --connection <path> --max-runs <n>`: run the `enrich` block of a Connection document. The rows of its input go to a model, and the model's answers are committed to a destination of type `gcs` or `local`. This calls a paid model service and writes. No argument has a default that spends: `max_runs` must be given, and the Connection document must set `enrich.budget.max_tokens` (`runnel-enrich` refuses the run without it) and the installation's `RUNNEL_TOKEN_LIMIT`, when set in the server's environment, is passed on. Calls go only to Google's Vertex origin, and a connection with an `audio` block is refused. The `runnel-enrich` executable must be beside runnel-mcp or given with `RUNNEL_ENRICH_BIN`; without it the tool is not offered.",
        class: Class::Spends,
        network: true,
        companion: Some(Companion::Enrich),
        one_of: &[],
        properties: &[
            required(
                "connection",
                Kind::Connection(Use::Companion),
                RUNNEL_ENRICH_CONNECTION,
            ),
            required(
                "max_runs",
                Kind::Integer { min: 1, max: 1000 },
                "Runs in all, up to 1000, while each succeeds leaving windows for the next. Required: the number of runs that may spend is given, never assumed.",
            ),
            optional(
                "idempotency_key",
                Kind::Text,
                "Names this run: a run started again with the same key returns the outcome of the first.",
            ),
            optional(
                "backfill",
                Kind::Text,
                "Analysis fields to backfill, comma-separated. The input is read from its start, and the model is asked only for the missing fields; rows that need nothing make no call.",
            ),
            optional(
                "stage",
                Kind::Text,
                "The stage to run: its key under the tool's key of the Connection (`--stage`). Needed only when the Connection holds more than one stage of the tool.",
            ),
        ],
        call: enrich_run,
    },
    command_tool!(
        "source_list",
        "List the manifests shipped with Runnel and those in the bundle.",
        Class::Read,
        false,
        None,
        ["source", "list"],
        [DIR],
        [],
        ["--json"]
    ),
    command_tool!(
        "destination_list",
        "List destinations and their availability.",
        Class::Read,
        false,
        None,
        ["destination", "list"],
        [],
        [],
        ["--json"]
    ),
    command_tool!(
        "destination_describe",
        "Describe the destination's formats, write modes and values.",
        Class::Read,
        false,
        None,
        ["destination", "describe"],
        [required("id", Kind::Text, "Destination id.")],
        ["id"],
        ["--json"]
    ),
    command_tool!(
        "destination_check",
        "Check write access to the destination of a connection.",
        Class::Writes("writes_destination"),
        true,
        None,
        ["destination", "check"],
        [DESTINATION_CONNECTION, TIMEOUT],
        [],
        ["--json"]
    ),
    command_tool!(
        "connection_list",
        "List the Connections of a bundle.",
        Class::Read,
        false,
        None,
        ["connection", "list"],
        [DIR],
        [],
        ["--json"]
    ),
    Tool {
        name: "connection_create",
        title: "Create a Connection",
        description: "Generate a Connection and its bundle files. Existing files are replaced only with force. Secrets are references.",
        class: Class::Writes("writes_files"),
        network: false,
        companion: None,
        one_of: &[],
        properties: &[
            required("connection", Kind::Text, "New Connection id."),
            required("source", Kind::Text, "Manifest id."),
            optional("destination", Kind::Text, "Destination id."),
            DIR,
            optional(
                "source_value",
                Kind::TextList { secrets: false },
                "Non-secret source NAME=VALUE entries.",
            ),
            optional(
                "source_secret",
                Kind::TextList { secrets: true },
                "Source NAME=REFERENCE entries.",
            ),
            optional(
                "destination_value",
                Kind::TextList { secrets: false },
                "Non-secret destination NAME=VALUE entries.",
            ),
            optional(
                "destination_secret",
                Kind::TextList { secrets: true },
                "Destination NAME=REFERENCE entries.",
            ),
            optional(
                "stream",
                Kind::TextList { secrets: false },
                "Streams to select. Defaults to all static streams.",
            ),
            optional(
                "mode",
                Kind::Choice(&["full_refresh", "incremental"]),
                "Default sync mode.",
            ),
            optional(
                "write_mode",
                Kind::Choice(&["append", "overwrite", "append_deduped", "overwrite_deduped"]),
                "Output write mode.",
            ),
            optional("force", Kind::Boolean, "Replace existing generated files."),
        ],
        call: connection_create,
    },
    Tool {
        name: "connection_add",
        title: "Add a stage to a Connection",
        description: "Run `runnel connection add --connection <path> --with <tool>`: add one Runnel Transform or Runnel Enrich stage to a Connection document that exists. This writes files in the working directory: the stage's lines are inserted into the Connection document, which is otherwise kept byte for byte, and a Runnel Transform stage also writes one starter SQL file for each table beside it. Nothing is written when a check fails. It contacts no source, destination or model. With `with: runnel-transform` give the `transform_*` arguments, with `with: runnel-enrich` the `enrich_*` ones; `enrich_input`, `enrich_model` and `enrich_max_tokens` are required for a Runnel Enrich stage.",
        class: Class::Writes("writes_files"),
        network: false,
        companion: None,
        one_of: &[],
        properties: &[
            required("connection", Kind::Connection(Use::Validate), CONNECTION),
            required(
                "with",
                Kind::Choice(&["transform", "enrich"]),
                "The tool of the stage (`--with`).",
            ),
            optional(
                "transform_stage",
                Kind::Text,
                "The stage id. Default `<connection id>-transform`.",
            ),
            optional(
                "transform_input",
                Kind::Texts { max: 16 },
                "The streams the stage reads, each `STREAM`, or `CONNECTION:STREAM` for another Connection of the bundle, with `=AS` to name the relation. Default every selected stream.",
            ),
            optional(
                "transform_table",
                Kind::Texts { max: 16 },
                "The output tables, each `TABLE=RELATION`. Default one table named after each input.",
            ),
            optional(
                "transform_key",
                Kind::Texts { max: 16 },
                "The deduplication keys, each `TABLE=COLUMN[,COLUMN]`. Default the stream's primary key.",
            ),
            optional(
                "enrich_stage",
                Kind::Text,
                "The stage id. Default `<connection id>-enrich`.",
            ),
            optional(
                "enrich_stream",
                Kind::Text,
                "The stream the stage reads. Needed when the Connection selects several streams.",
            ),
            optional(
                "enrich_input",
                Kind::Text,
                "What the model reads: `text:COLUMN`, `file`, or `files:CONTENT_TYPE_PREFIX`.",
            ),
            optional(
                "enrich_taxonomy",
                Kind::Text,
                "An approved taxonomy file, relative to the Connection document and inside the working directory. Default: a taxonomy to propose and approve.",
            ),
            optional(
                "enrich_operation",
                Kind::Text,
                "The classification operation's name. Default `classification`.",
            ),
            optional(
                "enrich_table",
                Kind::Text,
                "The output table. Default `<stream>_enriched`.",
            ),
            optional(
                "enrich_key",
                Kind::Text,
                "The output table's key, `COLUMN[,COLUMN]`. Default the stream's primary key.",
            ),
            optional(
                "enrich_model",
                Kind::Text,
                "The Vertex model, `PROJECT/LOCATION/NAME`.",
            ),
            optional(
                "enrich_max_tokens",
                Kind::Integer {
                    min: 1,
                    max: 1_000_000_000_000_000,
                },
                "The most tokens, input plus output, the stage may use.",
            ),
            optional(
                "enrich_period",
                Kind::Choice(&["day", "month"]),
                "The period of that limit. Default: the total never restarts.",
            ),
            optional(
                "enrich_max_input_tokens_per_item",
                Kind::Integer {
                    min: 1,
                    max: 1_000_000_000_000,
                },
                "The most input tokens one call may use.",
            ),
            optional(
                "enrich_max_output_tokens_per_item",
                Kind::Integer {
                    min: 1,
                    max: 1_000_000_000_000,
                },
                "The most output tokens one call may use.",
            ),
            optional(
                "enrich_pricing",
                Kind::Text,
                "Model prices for reporting, `INPUT_TEXT,INPUT_AUDIO,OUTPUT`, USD per million tokens.",
            ),
        ],
        call: connection_add,
    },
    command_tool!(
        "inspect",
        "Inspect a local document or run record.",
        Class::Read,
        false,
        None,
        ["inspect"],
        [required("file", Kind::Path, "File to inspect.")],
        [],
        ["--json"]
    ),
    command_tool!(
        "help",
        "Return the Runnel command tree.",
        Class::Read,
        false,
        None,
        ["help"],
        [],
        [],
        ["--json"]
    ),
    command_tool!(
        "transform_help",
        "Return the Runnel Transform command tree.",
        Class::Read,
        false,
        Some(Companion::Transform),
        ["help"],
        [],
        [],
        ["--json"]
    ),
    command_tool!(
        "enrich_help",
        "Return the Runnel Enrich command tree.",
        Class::Read,
        false,
        Some(Companion::Enrich),
        ["help"],
        [],
        [],
        ["--json"]
    ),
    command_tool!(
        "ops_help",
        "Return the runnel-ops command tree.",
        Class::Read,
        false,
        Some(Companion::Ops),
        ["help"],
        [],
        [],
        ["--json"]
    ),
    command_tool!(
        "transform_validate",
        "Validate the Runnel Transform block of a Connection offline.",
        Class::Read,
        false,
        Some(Companion::Transform),
        ["validate"],
        [COMPANION_CONNECTION],
        [],
        ["--json"]
    ),
    command_tool!(
        "transform_describe",
        "Describe the outputs of a Runnel Transform stage.",
        Class::Read,
        false,
        Some(Companion::Transform),
        ["describe"],
        [COMPANION_CONNECTION, STAGE],
        [],
        ["--json"]
    ),
    command_tool!(
        "enrich_validate",
        "Validate the Runnel Enrich block of a Connection offline.",
        Class::Read,
        false,
        Some(Companion::Enrich),
        ["validate"],
        [COMPANION_CONNECTION],
        [],
        ["--json"]
    ),
    command_tool!(
        "enrich_describe",
        "Describe the outputs and token limits of a Runnel Enrich stage.",
        Class::Read,
        false,
        Some(Companion::Enrich),
        ["describe"],
        [
            COMPANION_CONNECTION,
            STAGE,
            optional("table", Kind::Text, "Table to describe.")
        ],
        [],
        ["--json"]
    ),
    command_tool!(
        "enrich_plan",
        "Estimate a Runnel Enrich run without making model calls.",
        Class::Read,
        true,
        Some(Companion::Enrich),
        ["plan"],
        [COMPANION_CONNECTION, BACKFILL],
        [],
        ["--json"]
    ),
    command_tool!(
        "state_import",
        "Import exported state into a Connection.",
        Class::Deletes {
            effect: "state_import",
            scope: None
        },
        true,
        None,
        ["state", "import"],
        [
            DESTINATION_CONNECTION,
            required("from", Kind::Choice(&["airbyte"]), "Export format."),
            required("state_file", Kind::Path, "Exported state file."),
            optional("replace", Kind::Boolean, "Replace state already present."),
            optional(
                "dry_run",
                Kind::Boolean,
                "Validate locally without changing state."
            ),
            OPTIONAL_CONFIRM,
        ],
        [],
        ["--json"]
    ),
    command_tool!(
        "iceberg_maintain",
        "Expire Iceberg snapshots.",
        Class::Deletes {
            effect: "iceberg_maintain",
            scope: None
        },
        true,
        None,
        ["iceberg", "maintain"],
        [
            DESTINATION_CONNECTION,
            TYPED_CONFIRM,
            optional(
                "retain_snapshots",
                Kind::Integer {
                    min: 1,
                    max: u32::MAX as u64
                },
                "Minimum retained snapshots."
            )
        ],
        [],
        []
    ),
    command_tool!(
        "ops_attachments_inventory",
        "Inventory committed attachment metadata.",
        Class::Read,
        true,
        Some(Companion::Ops),
        ["attachments", "inventory"],
        [
            DESTINATION_CONNECTION,
            required("stream", Kind::Text, "Stream name."),
            required(
                "pointer_generation",
                Kind::Integer {
                    min: 1,
                    max: u64::MAX
                },
                "Commit pointer generation."
            ),
            required("descriptor", Kind::Path, "Attachment descriptor file."),
            required(
                "format",
                Kind::Choice(&["parquet", "avro", "csv", "orc"]),
                "Committed part format."
            )
        ],
        [],
        []
    ),
    command_tool!(
        "ops_export",
        "Export committed rows as JSON Lines.",
        Class::Read,
        true,
        Some(Companion::Ops),
        ["export"],
        [
            DESTINATION_CONNECTION,
            STREAM,
            optional(
                "max_records",
                Kind::Integer { min: 1, max: 10000 },
                "Maximum records to return."
            )
        ],
        [],
        ["--jsonl"]
    ),
    command_tool!(
        "ops_flat_parts",
        "Finish publishing flat parts.",
        Class::Writes("writes_destination"),
        true,
        Some(Companion::Ops),
        ["flat-parts"],
        [
            DESTINATION_CONNECTION,
            optional("prune", Kind::Boolean, "Delete stray flat part names."),
            OPTIONAL_CONFIRM,
        ],
        [],
        ["--json"]
    ),
    command_tool!(
        "ops_gc",
        "Collect staged objects not referenced by committed state.",
        Class::Read,
        true,
        Some(Companion::Ops),
        ["gc"],
        [
            DESTINATION_CONNECTION,
            optional("files", Kind::Boolean, "List file staging objects."),
            TIMEOUT,
            optional("delete", Kind::Boolean, "Delete eligible objects."),
            OPTIONAL_CONFIRM,
        ],
        [],
        ["--json"]
    ),
    command_tool!(
        "ops_history_audit",
        "Verify a committed archive chain.",
        Class::Read,
        true,
        Some(Companion::Ops),
        ["history", "audit"],
        [DESTINATION_CONNECTION, TIMEOUT],
        [],
        ["--json"]
    ),
    command_tool!(
        "ops_history_index",
        "Rebuild, remove or collect the committed run index.",
        Class::Writes("changes_state"),
        true,
        Some(Companion::Ops),
        ["history", "index"],
        [
            DESTINATION_CONNECTION,
            TIMEOUT,
            optional(
                "collect",
                Kind::Boolean,
                "List index objects eligible for collection."
            ),
            optional(
                "apply",
                Kind::Boolean,
                "Delete listed objects. Requires collect."
            ),
            optional(
                "remove",
                Kind::Boolean,
                "Remove the index from the commit pointer."
            ),
            OPTIONAL_CONFIRM,
        ],
        [],
        ["--json"]
    ),
    command_tool!(
        "ops_repartition_plan",
        "Write a plan for reorganizing committed parts.",
        Class::Writes("writes_files"),
        true,
        Some(Companion::Ops),
        ["repartition", "plan"],
        [
            DESTINATION_CONNECTION,
            required("plan", Kind::OutputPath, "Plan file to create."),
            STREAM,
            TIMEOUT
        ],
        [],
        ["--json"]
    ),
    command_tool!(
        "ops_repartition_apply",
        "Apply an existing repartition plan.",
        Class::Deletes {
            effect: "repartition_apply",
            scope: None
        },
        true,
        Some(Companion::Ops),
        ["repartition", "apply"],
        [
            DESTINATION_CONNECTION,
            required("plan", Kind::Path, "Plan file to apply."),
            TYPED_CONFIRM
        ],
        [],
        ["--json"]
    ),
    command_tool!(
        "enrich_cache_prune",
        "List or delete expired and unreferenced Runnel Enrich cache entries.",
        Class::Writes("writes_destination"),
        true,
        Some(Companion::Enrich),
        ["cache", "prune"],
        [
            COMPANION_CONNECTION,
            optional("delete", Kind::Boolean, "Delete expired entries."),
            OPTIONAL_CONFIRM,
            optional(
                "retention_days",
                Kind::Integer {
                    min: 30,
                    max: u32::MAX as u64
                },
                "Minimum age in days."
            )
        ],
        [],
        ["--json"]
    ),
    command_tool!(
        "transform_develop",
        "Run one local SQL file against one Parquet input.",
        Class::Read,
        false,
        Some(Companion::Transform),
        ["develop"],
        [
            required("input", Kind::Path, "Parquet input file."),
            required("sql", Kind::Path, "SQL file containing one SELECT."),
            optional(
                "output",
                Kind::OutputPath,
                "New Parquet file for the result."
            ),
            optional(
                "relation",
                Kind::Text,
                "Name of the input relation. Default raw."
            ),
        ],
        [],
        []
    ),
    command_tool!(
        "enrich_taxonomy_propose",
        "Draft a taxonomy with the approved Connection and token limits.",
        Class::Spends,
        true,
        Some(Companion::Enrich),
        ["taxonomy", "propose"],
        [
            COMPANION_CONNECTION,
            OPERATION,
            optional("name", Kind::Text, "Taxonomy name."),
            optional(
                "version",
                Kind::Integer {
                    min: 1,
                    max: u32::MAX as u64
                },
                "Draft version."
            ),
            optional(
                "sample_size",
                Kind::Integer {
                    min: 1,
                    max: 100000
                },
                "Maximum number of texts sampled."
            ),
        ],
        [],
        ["--json"]
    ),
    command_tool!(
        "enrich_taxonomy_approve",
        "Approve an edited taxonomy draft.",
        Class::Deletes {
            effect: "taxonomy_approve",
            scope: Some("out")
        },
        false,
        Some(Companion::Enrich),
        ["taxonomy", "approve"],
        [
            COMPANION_CONNECTION,
            OPERATION,
            required("draft", Kind::Path, "Edited taxonomy draft."),
            required("out", Kind::OutputPath, "Approved taxonomy output file."),
            required("by", Kind::Text, "Approver name."),
            TYPED_CONFIRM,
        ],
        [],
        ["--json"]
    ),
    command_tool!(
        "enrich_taxonomy_drift",
        "Check recorded classification statistics and draft a revision if needed.",
        Class::Writes("writes_destination"),
        true,
        Some(Companion::Enrich),
        ["taxonomy", "drift"],
        [
            COMPANION_CONNECTION,
            OPERATION,
            optional("name", Kind::Text, "Taxonomy name."),
            optional(
                "window_days",
                Kind::Integer { min: 1, max: 365 },
                "Days of statistics to examine."
            ),
        ],
        [],
        ["--json"]
    ),
    command_tool!(
        "ops_attachments_sync",
        "Copy attachments from a pinned committed stream.",
        Class::Writes("writes_destination"),
        true,
        Some(Companion::Ops),
        ["attachments", "sync"],
        [
            DESTINATION_CONNECTION,
            required("stream", Kind::Text, "Stream name."),
            required(
                "pointer_generation",
                Kind::Integer {
                    min: 1,
                    max: u64::MAX
                },
                "Commit pointer generation."
            ),
            required("descriptor", Kind::Path, "Attachment descriptor file."),
            required(
                "format",
                Kind::Choice(&["parquet", "avro", "csv", "orc"]),
                "Committed part format."
            ),
            required("target_bucket", Kind::Text, "Target Cloud Storage bucket."),
            required("target_prefix", Kind::Text, "Target object prefix."),
            required(
                "allowed_origin",
                Kind::Text,
                "An origin permitted for attachment downloads."
            ),
        ],
        [],
        []
    ),
];

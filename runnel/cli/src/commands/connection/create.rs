//! `runnel connection create`: write one Connection from flags and from what each manifest's
//! `config_schema` says must be filled.
//!
//! Every refusal happens before a file is written: the files are staged in a scratch directory, the
//! Connection is loaded from there as `validate` loads it, and only then are they installed.
use super::install::{self, Stage};
use super::interactive::{Prompter, Terminal, ask_with_attempts};
use super::selection::{Chosen, Offered, choose_all, choose_named};
use super::{Files, Problem, print_problems};
use crate::commands::{
    assets,
    source::{self, SourceManifest},
    values::{Role, ValueDescription, values_of},
};
use runnel_core::{
    ValueRole,
    digest::{BodyDigest, sha256_hex},
    execution::valid_secret_reference,
    valid_document_id,
};
use runnel_runtime::exit::{EXIT_NOT_STARTED, EXIT_SUCCESS};
use serde_json::{Map, Value, json};
use std::{
    io::IsTerminal,
    path::{Path, PathBuf},
    process::ExitCode,
};

const WRITE_MODES: [&str; 4] = ["append", "overwrite", "append_deduped", "overwrite_deduped"];

#[derive(clap::Args, Debug)]
pub(super) struct CreateArgs {
    /// The Connection's id and folder name. It names the state, so it is chosen, never derived.
    #[arg(long)]
    connection: String,
    /// A manifest id `source list` shows. A shipped one is copied into `manifests/` and pinned in `product.lock`.
    #[arg(long)]
    source: String,
    /// A destination id `destination list` shows as available. Optional for a Connection used only
    /// with `validate`, `read`, `discover`, `check` and `dry-run`.
    #[arg(long)]
    destination: Option<String>,
    /// A non-secret value of the source, NAME=VALUE; NAME is dotted for a nested property. Repeatable.
    #[arg(long = "source-value", value_name = "NAME=VALUE")]
    source_value: Vec<String>,
    /// A secret of the source, given as a reference: NAME=env:VARIABLE or NAME=projects/P/secrets/S/versions/V. Repeatable.
    #[arg(long = "source-secret", value_name = "NAME=REFERENCE")]
    source_secret: Vec<String>,
    /// A non-secret value of the destination, NAME=VALUE; NAME is dotted for a nested property. Repeatable.
    #[arg(long = "destination-value", value_name = "NAME=VALUE")]
    destination_value: Vec<String>,
    /// A secret of the destination, given as a reference, NAME=REFERENCE. Repeatable.
    #[arg(long = "destination-secret", value_name = "NAME=REFERENCE")]
    destination_secret: Vec<String>,
    /// Select NAME[:MODE] or NAMESPACE/NAME[:MODE]. Repeatable.
    #[arg(long = "stream", value_name = "NAME[:MODE]")]
    stream: Vec<String>,
    /// Select every static stream (also the default).
    #[arg(long, conflicts_with = "stream")]
    all: bool,
    /// The sync mode of a selected stream that names none.
    #[arg(long, default_value = "full_refresh", value_parser = ["full_refresh", "incremental"])]
    mode: String,
    /// How the destination takes the records; one of the destination's `write_modes`. Default append.
    #[arg(long, value_parser = WRITE_MODES)]
    write_mode: Option<String>,
    /// The bundle: the directory that holds `manifests/` and `connections/`. No git command is run.
    #[arg(long, default_value = ".")]
    dir: PathBuf,
    /// Replace existing generated files.
    #[arg(long)]
    force: bool,
    /// Ask for every value the flags do not give, optional ones too. Needs a terminal on stdin.
    #[arg(long, conflicts_with = "yes")]
    interactive: bool,
    /// Never ask: a missing required value is an error.
    #[arg(long)]
    yes: bool,
}

/// What a successful run reports.
struct Done {
    connection: String,
    files: Vec<String>,
    equivalent: Option<String>,
}

pub(super) fn run(args: CreateArgs, json: bool) -> ExitCode {
    let terminal = std::io::stdin().is_terminal();
    match create(args, &mut Terminal, terminal) {
        Ok(done) => {
            if json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&serde_json::json!({
                        "schema_version": 1,
                        "connection": done.connection,
                        "files": done.files,
                        "equivalent_command": done.equivalent,
                    }))
                    .expect("a creation result serializes")
                );
            } else {
                if let Some(command) = &done.equivalent {
                    println!("{command}");
                }
                println!(
                    "Created {0}. Next: review the values and secret references, run `runnel validate --connection {0}`, then commit.",
                    done.connection
                );
            }
            ExitCode::from(EXIT_SUCCESS)
        }
        Err(problems) => {
            print_problems(&problems, json);
            ExitCode::from(EXIT_NOT_STARTED)
        }
    }
}

const README: &str = "# Connections\n\nNext steps:\n\n1. Review the values and secret references in `connections/`.\n2. Run `runnel validate --connection connections/<id>/connection.yaml`.\n3. Commit this repository, including `product.lock`, schemas and `manifests/`.\n\nSet referenced secrets outside this repository before running a connection.\n";

fn refused(message: impl Into<String>) -> Vec<Problem> {
    vec![Problem::new(
        "RNL-CONNECTION-WRITE-REFUSED",
        "connection",
        "",
        message,
    )]
}

/// The values one block holds: non-secret values by name, secrets as references by name.
#[derive(Default)]
struct Block {
    config: Map<String, Value>,
    secrets: Map<String, Value>,
}

impl Block {
    fn holds(&self, value: &ValueDescription) -> bool {
        if value.secret {
            return self.secrets.contains_key(&value.name);
        }
        let mut node = Some(&self.config);
        let mut parts = value.name.split('.').peekable();
        while let Some(part) = parts.next() {
            match node.and_then(|map| map.get(part)) {
                Some(next) if parts.peek().is_none() => return !next.is_null(),
                Some(Value::Object(map)) => node = Some(map),
                _ => return false,
            }
        }
        false
    }

    fn put(&mut self, value: &ValueDescription, given: Value) {
        if value.secret {
            self.secrets.insert(value.name.clone(), given);
        } else {
            insert_dotted(&mut self.config, &value.name, given).ok();
        }
    }
}

/// Put `value` at a dotted name, making the nested objects; `Err` when a parent holds a plain value.
fn insert_dotted(map: &mut Map<String, Value>, name: &str, value: Value) -> Result<(), ()> {
    match name.split_once('.') {
        None => {
            if map.contains_key(name) {
                return Err(());
            }
            map.insert(name.to_owned(), value);
            Ok(())
        }
        Some((head, rest)) => match map
            .entry(head.to_owned())
            .or_insert_with(|| Value::Object(Map::new()))
        {
            Value::Object(inner) => insert_dotted(inner, rest, value),
            _ => Err(()),
        },
    }
}

/// The text of a flag as the schema's `type` says; numbers and booleans keep their type.
fn typed(kind: &str, text: &str) -> Result<Value, String> {
    match kind {
        "string" => Ok(Value::String(text.to_owned())),
        "integer" => text
            .parse::<i64>()
            .map(Value::from)
            .map_err(|_| "an integer".to_owned()),
        "number" => text
            .parse::<f64>()
            .ok()
            .and_then(serde_json::Number::from_f64)
            .map(Value::Number)
            .ok_or_else(|| "a number".to_owned()),
        "boolean" => match text {
            "true" => Ok(Value::Bool(true)),
            "false" => Ok(Value::Bool(false)),
            _ => Err("true or false".to_owned()),
        },
        "array" | "object" => serde_json::from_str::<Value>(text)
            .ok()
            .filter(|parsed| {
                if kind == "array" {
                    parsed.is_array()
                } else {
                    parsed.is_object()
                }
            })
            .ok_or_else(|| format!("a JSON {kind}")),
        // A property the schema does not describe keeps a number or boolean only when it reads back unchanged.
        _ => Ok(match serde_json::from_str::<Value>(text) {
            Ok(parsed @ (Value::Number(_) | Value::Bool(_))) if *text == *parsed.to_string() => {
                parsed
            }
            _ => Value::String(text.to_owned()),
        }),
    }
}

/// Read the `--*-value` and `--*-secret` flags of one block, as the manifest's schema types them.
fn read_flags(
    role: Role,
    manifest_id: &str,
    descriptions: &[ValueDescription],
    values: &[String],
    secrets: &[String],
    problems: &mut Vec<Problem>,
) -> Block {
    let mut block = Block::default();
    let role_name = role.as_str();
    for (flag, texts, secret_flag) in [
        (role.value_flag(), values, false),
        (role.secret_flag(), secrets, true),
    ] {
        for text in texts {
            let Some((name, given)) = text.split_once('=').filter(|(name, _)| !name.is_empty())
            else {
                problems.push(Problem::new(
                    "RNL-VALUE-INVALID",
                    "connection",
                    format!("/{role_name}"),
                    format!("{flag} expects NAME=VALUE, and the text given has no name before an equals sign."),
                ));
                continue;
            };
            let known = descriptions.iter().find(|value| value.name == name);
            let pointer = format!(
                "/{role_name}/{}/{}",
                if secret_flag { "secrets" } else { "config" },
                name.replace('.', "/")
            );
            if secret_flag {
                if block.secrets.contains_key(name) {
                    problems.push(Problem::new(
                        "RNL-VALUE-INVALID",
                        "connection",
                        pointer,
                        format!("{name} was given twice with {flag}."),
                    ));
                } else {
                    block
                        .secrets
                        .insert(name.to_owned(), Value::String(given.to_owned()));
                }
                continue;
            }
            if known.is_some_and(|value| value.secret) {
                // Neither the text given nor a value of the same name goes anywhere.
                problems.push(Problem::new(
                    "RNL-INLINE-SECRET",
                    "connection",
                    pointer,
                    format!(
                        "{name} is a secret in the manifest {manifest_id}: give it as a reference with {} {name}=REFERENCE, never as a value.",
                        role.secret_flag()
                    ),
                ));
                continue;
            }
            let kind = known.map_or("", |value| value.kind.as_str());
            match typed(kind, given) {
                Ok(parsed) => {
                    if insert_dotted(&mut block.config, name, parsed).is_err() {
                        problems.push(Problem::new(
                            "RNL-VALUE-INVALID",
                            "connection",
                            pointer,
                            format!("{name} was given twice, or a value that holds other values was also given as a plain value."),
                        ));
                    }
                }
                Err(expected) => problems.push(Problem::new(
                    "RNL-VALUE-INVALID",
                    "connection",
                    pointer,
                    format!("{name} expects {expected}; the manifest {manifest_id} declares type {kind}."),
                )),
            }
        }
    }
    block
}

/// The refusals of the manifest's schema for one block, and the values it still asks for.
fn check_block(
    role: Role,
    manifest_id: &str,
    schema: &Value,
    descriptions: &[ValueDescription],
    block: &Block,
) -> (Vec<Problem>, Vec<ValueDescription>) {
    let role_of = match role {
        Role::Source => ValueRole::Source,
        Role::Destination => ValueRole::Destination,
    };
    let mut problems = Vec::new();
    let mut missing = Vec::new();
    for diagnostic in
        runnel_core::check_values(manifest_id, schema, role_of, &block.config, &block.secrets)
    {
        match diagnostic.code {
            "RNL-VALUE-REQUIRED" => {
                if let Some(value) = descriptions
                    .iter()
                    .find(|value| value.path == diagnostic.path)
                {
                    missing.push(value.clone());
                } else {
                    problems.push(Problem::of(&diagnostic));
                }
            }
            // The flags never put a secret under `config`: the refusal was given above.
            "RNL-INLINE-SECRET" => {}
            _ => problems.push(Problem::of(&diagnostic)),
        }
    }
    (problems, missing)
}

fn missing_problem(manifest_id: &str, value: &ValueDescription) -> Problem {
    let mut problem = Problem::new(
        "RNL-VALUE-REQUIRED",
        "connection",
        value.path.clone(),
        format!(
            "{} is required by the manifest {manifest_id}: give {}.",
            value.name, value.flag
        ),
    );
    problem.value = Some(value.to_json());
    problem
}

/// Ask for one value; a secret is asked as a reference.
fn ask_value(
    prompter: &mut dyn Prompter,
    role: Role,
    value: &ValueDescription,
) -> Result<Option<Value>, String> {
    let what = if value.secret {
        "reference to the secret (env:NAME or projects/P/secrets/S/versions/V)"
    } else {
        value.kind.as_str()
    };
    let need = if value.required {
        "required"
    } else {
        "optional, empty skips"
    };
    let question = format!("{} {} ({what}; {need}):", role.as_str(), value.name);
    let eof = format!(
        "input ended before {} was answered; give {}",
        value.name, value.flag
    );
    ask_with_attempts(prompter, &question, &eof, |answer| {
        if answer.is_empty() {
            return if value.required {
                Err(format!("{} is required", value.name))
            } else {
                Ok(None)
            };
        }
        if value.secret {
            return if valid_secret_reference(answer) {
                Ok(Some(Value::String(answer.to_owned())))
            } else {
                Err("a secret is a reference, never the secret itself".to_owned())
            };
        }
        typed(&value.kind, answer)
            .map(Some)
            .map_err(|expected| format!("expected {expected}"))
    })
}

struct Resolved {
    id: String,
    schema: Value,
    descriptions: Vec<ValueDescription>,
}

fn create(
    mut args: CreateArgs,
    prompter: &mut dyn Prompter,
    terminal: bool,
) -> Result<Done, Vec<Problem>> {
    if !valid_document_id(&args.connection) {
        return Err(vec![Problem::new(
            "RNL-CONNECTION-ID-INVALID",
            "connection",
            "/id",
            "A Connection id starts with a lowercase letter, uses lowercase letters, digits, '-' or '_', and has at most 64 characters.",
        )]);
    }
    if args.interactive && !terminal {
        return Err(vec![Problem::new(
            "RNL-CONNECTION-INTERACTIVE-REFUSED",
            "connection",
            "",
            "--interactive needs a terminal on stdin.",
        )]);
    }
    for (_, expected, bytes) in assets::CATALOG {
        if sha256_hex(bytes) != *expected {
            return Err(refused(
                "an embedded manifest does not match the reviewed allowlist",
            ));
        }
    }

    // The source: a manifest of the bundle, or a shipped one. A local manifest under a shipped id
    // with other bytes would make the id mean two things, so it is refused until one is renamed.
    let manifests = source::collect(&args.dir).map_err(refused)?;
    let manifest: &SourceManifest = manifests
        .iter()
        .find(|manifest| manifest.id == args.source)
        .ok_or_else(|| {
            vec![Problem::new(
                "RNL-MANIFEST-NOT-FOUND",
                "source",
                "/source",
                "No manifest has this id: run `runnel source list` to see the ids.",
            )]
        })?;
    if manifest.shadows_shipped {
        return Err(vec![Problem::new(
            "RNL-MANIFEST-ID-AMBIGUOUS",
            "source",
            "/source",
            format!(
                "The id {} names a manifest under manifests/ whose bytes differ from the one this binary ships; rename one of them.",
                manifest.id
            ),
        )]);
    }
    let document = manifest.document().ok_or_else(|| {
        vec![Problem::new(
            "RNL-MANIFEST-INVALID",
            "source",
            "/source",
            "The manifest is not a readable document.",
        )]
    })?;
    if document.get("dynamic_streams").is_some() {
        return Err(vec![Problem::new(
            "RNL-MANIFEST-INVALID",
            "source",
            "/source",
            "A manifest with dynamic_streams is not supported by connection create: the streams it offers are known only by reading the API.",
        )]);
    }
    let source_schema = source::schema_of(&document).map_err(refused)?;
    let source_side = Resolved {
        id: manifest.id.clone(),
        descriptions: values_of(&source_schema, Role::Source),
        schema: source_schema,
    };

    // The destination, when one is named: a manifest of the compiled catalog this build can run.
    let write_mode = args
        .write_mode
        .clone()
        .unwrap_or_else(|| "append".to_owned());
    let destination_side = match &args.destination {
        None => None,
        Some(id) => {
            let entry = runnel_core::destinations::catalog_entry(id).ok_or_else(|| {
                vec![Problem::new(
                    "RNL-MANIFEST-NOT-FOUND",
                    "destination",
                    "/destination",
                    "No destination has this id: run `runnel destination list` to see the ids.",
                )]
            })?;
            if !crate::commands::destination::availability(&entry.connector).0 {
                let message = runnel_core::destinations::not_compiled(&entry.connector)
                    .map_or_else(
                        || format!("Destination type {id} is not available in this release."),
                        str::to_owned,
                    );
                return Err(vec![Problem::new(
                    runnel_core::adapters::ADAPTER_NOT_COMPILED,
                    "destination",
                    "/destination",
                    message,
                )]);
            }
            let modes: Vec<&str> = entry
                .manifest
                .get("write_modes")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
                .filter_map(Value::as_str)
                .collect();
            if !modes.is_empty() && !modes.contains(&write_mode.as_str()) {
                return Err(vec![Problem::new(
                    "RNL-VALUE-INVALID",
                    "connection",
                    "/output/write_mode",
                    format!(
                        "The destination {id} writes in {}, not {write_mode}.",
                        modes.join(", ")
                    ),
                )]);
            }
            let schema = entry
                .manifest
                .get("config_schema")
                .cloned()
                .unwrap_or_else(|| json!({}));
            Some(Resolved {
                id: id.clone(),
                descriptions: values_of(&schema, Role::Destination),
                schema,
            })
        }
    };
    if args.destination.is_none()
        && (!args.destination_value.is_empty() || !args.destination_secret.is_empty())
    {
        return Err(vec![Problem::new(
            "RNL-VALUE-UNKNOWN",
            "connection",
            "/destination",
            "A destination value needs --destination: no destination is named.",
        )]);
    }

    // The values: parsed as each schema types them, refused as each schema allows, asked for on a
    // terminal when required ones are missing.
    let asking = !args.yes && terminal;
    let mut problems = Vec::new();
    let mut source_block = read_flags(
        Role::Source,
        &source_side.id,
        &source_side.descriptions,
        &args.source_value,
        &args.source_secret,
        &mut problems,
    );
    let mut destination_block = destination_side
        .as_ref()
        .map(|side| {
            read_flags(
                Role::Destination,
                &side.id,
                &side.descriptions,
                &args.destination_value,
                &args.destination_secret,
                &mut problems,
            )
        })
        .unwrap_or_default();
    if !problems.is_empty() {
        return Err(problems);
    }
    let mut asked = false;
    let mut pending: Vec<(Role, &Resolved)> = vec![(Role::Source, &source_side)];
    pending.extend(
        destination_side
            .as_ref()
            .map(|side| (Role::Destination, side)),
    );
    for (role, side) in pending {
        let block = match role {
            Role::Source => &mut source_block,
            Role::Destination => &mut destination_block,
        };
        let (_, missing) = check_block(role, &side.id, &side.schema, &side.descriptions, block);
        let wanted: Vec<&ValueDescription> = side
            .descriptions
            .iter()
            .filter(|value| !block.holds(value))
            .filter(|value| {
                missing.iter().any(|lacking| lacking.name == value.name)
                    || (args.interactive && value.default.is_none())
            })
            .collect();
        if asking && (!wanted.is_empty()) && (args.interactive || !missing.is_empty()) {
            for value in wanted {
                if let Some(given) = ask_value(prompter, role, value).map_err(refused)? {
                    block.put(value, given);
                    asked = true;
                }
            }
        }
    }
    let mut missing_all = Vec::new();
    for (role, side, block) in [
        (Role::Source, Some(&source_side), &source_block),
        (
            Role::Destination,
            destination_side.as_ref(),
            &destination_block,
        ),
    ] {
        let Some(side) = side else {
            continue;
        };
        let (found, missing) = check_block(role, &side.id, &side.schema, &side.descriptions, block);
        problems.extend(found);
        missing_all.extend(missing.iter().map(|value| missing_problem(&side.id, value)));
    }
    problems.extend(missing_all);
    if !problems.is_empty() {
        return Err(problems);
    }

    // The staged tree: the manifest, the Connection, and the files a first Connection brings.
    let stage = Stage::new(&args.dir).map_err(refused)?;
    let manifest_relative = PathBuf::from(format!("manifests/{}/manifest.yaml", source_side.id));
    let staged_manifest = stage.0.join(&manifest_relative);
    std::fs::create_dir_all(staged_manifest.parent().expect("a manifest has a folder"))
        .and_then(|()| std::fs::write(&staged_manifest, &manifest.bytes))
        .map_err(|_| refused("the manifest could not be staged"))?;

    // The streams of an HTTP manifest come from the manifest, read with the defaults the schema
    // gives so its templates render; the file itself repeats only the values the flags gave. A
    // built-in source kind offers its streams only by reading the source, so its streams are the
    // ones named with `--stream`.
    let built_in = document.get("kind").and_then(Value::as_str) != Some("manifest");
    let (discovered, offered) = if !built_in {
        let mut discovery = source_block.config.clone();
        if let Some(properties) = source_side.schema["properties"].as_object() {
            for (key, field) in properties {
                let secret = source_side
                    .descriptions
                    .iter()
                    .any(|value| value.secret && value.name.split('.').next() == Some(key));
                if !secret && let Some(default) = field.get("default") {
                    discovery
                        .entry(key.clone())
                        .or_insert_with(|| default.clone());
                }
            }
        }
        let loaded = runnel_core::load_source_execution(
            &staged_manifest,
            json!({
                "id": args.connection,
                "streams": [],
                "config": discovery,
                "secrets": source_block.secrets,
            }),
        )
        .map_err(|failure| failure.0.iter().map(Problem::of).collect::<Vec<_>>())?;
        let discovered = loaded.plan.discover_streams();
        let offered = offered_streams(&discovered).map_err(|message| {
            vec![Problem::new(
                "RNL-MANIFEST-INVALID",
                "source",
                "/source",
                message,
            )]
        })?;
        (discovered, offered)
    } else {
        (Vec::new(), named_streams(&args.stream)?)
    };
    let chosen = if args.stream.is_empty() {
        choose_all(&offered, &args.mode)
    } else {
        choose_named(&offered, &args.stream, &args.mode).map_err(|message| {
            vec![Problem::new(
                "RNL-CONNECTION-STREAM-INVALID",
                "connection",
                "/streams",
                message,
            )]
        })?
    };
    // A stream is written with the schema its manifest declares, so the Connection repeats none; a
    // stream the manifest gives no schema is written as an open object, which the Connection has to say.
    let streams: Vec<Value> = chosen
        .iter()
        .map(|item: &Chosen| {
            let mut stream = json!({"name": item.stream.name, "sync_mode": item.mode});
            if let Some(namespace) = &item.stream.namespace {
                stream["namespace"] = json!(namespace);
            }
            let declared = discovered.iter().find(|found| {
                found.name == item.stream.name && found.namespace == item.stream.namespace
            });
            // A built-in source kind declares no schema for a stream it learns by reading the
            // source: its Connection says so once, in `output.schema`, below, because the loader
            // takes no per-stream schema of a built-in kind into an object store.
            if !built_in && declared.is_none_or(|found| found.json_schema.is_none()) {
                stream["schema"] = json!({"type": "object"});
            }
            stream
        })
        .collect();

    let block_of = |id: &str, block: &Block| {
        let mut value = json!({"manifest": id});
        if !block.config.is_empty() {
            value["config"] = Value::Object(block.config.clone());
        }
        if !block.secrets.is_empty() {
            value["secrets"] = Value::Object(block.secrets.clone());
        }
        value
    };
    let mut connection = json!({
        "id": args.connection,
        "source": block_of(&source_side.id, &source_block),
        "streams": streams,
    });
    if let Some(side) = &destination_side {
        connection["destination"] = block_of(&side.id, &destination_block);
        connection["output"] = json!({"write_mode": write_mode});
    } else if args.write_mode.is_some() {
        connection["output"] = json!({"write_mode": write_mode});
    }
    if built_in && connection.get("output").is_some() {
        connection["output"]["schema"] = json!({"type": "object"});
    }
    let connection_relative = format!("connections/{}/connection.yaml", args.connection);

    let mut files = Files::new();
    files.insert(manifest_relative.clone(), manifest.bytes.clone());
    files.insert(
        PathBuf::from(&connection_relative),
        render_connection(&connection).into_bytes(),
    );
    let mut digest = BodyDigest::new();
    for (name, bytes) in assets::SCHEMAS {
        digest.update(name.as_bytes());
        digest.update(b"\0");
        digest.update(bytes);
        files.insert(PathBuf::from(format!("schemas/{name}")), bytes.to_vec());
    }
    let mut lock = json!({"api_version": "runnel/v1", "runnel_version": env!("CARGO_PKG_VERSION"), "schemas_sha256": digest.finalize_hex(), "manifests": {}});
    let lock_path = args.dir.join("product.lock");
    install::check_path(&args.dir, Path::new("product.lock")).map_err(refused)?;
    if lock_path.exists() {
        let bytes =
            std::fs::read(&lock_path).map_err(|_| refused("product.lock could not be read"))?;
        let existing: Value =
            serde_json::from_slice(&bytes).map_err(|_| refused("product.lock is invalid"))?;
        if !args.force
            && ["api_version", "runnel_version", "schemas_sha256"]
                .iter()
                .any(|key| existing[key] != lock[key])
        {
            return Err(refused(
                "product.lock differs from this binary; use --force to replace generated files",
            ));
        }
        lock["manifests"] = existing
            .get("manifests")
            .filter(|value| value.is_object())
            .cloned()
            .ok_or_else(|| refused("product.lock has no manifests map"))?;
    }
    lock["manifests"][manifest_relative.to_string_lossy().as_ref()] =
        json!(sha256_hex(&manifest.bytes));
    files.insert(
        PathBuf::from("product.lock"),
        format!(
            "{}\n",
            serde_json::to_string_pretty(&lock).expect("a lock serializes")
        )
        .into_bytes(),
    );
    files.insert(
        PathBuf::from(".gitattributes"),
        b"* text=auto eol=lf\n".to_vec(),
    );
    files.insert(
        PathBuf::from(".gitignore"),
        b".runnel/\nconnections/*/data/\n".to_vec(),
    );
    files.insert(PathBuf::from("README.md"), README.as_bytes().to_vec());
    install::preflight(&args.dir, &files, &[args.connection.as_str()], args.force)
        .map_err(refused)?;
    stage.write(&files).map_err(refused)?;
    crate::commands::load_connection_for_source(Some(&stage.0.join(&connection_relative)))
        .and_then(|loaded| crate::commands::check_transform(&loaded))
        .map_err(|failure| failure.0.iter().map(Problem::of).collect::<Vec<_>>())?;
    let mut written: Vec<String> = files
        .iter()
        .filter(|(relative, bytes)| {
            std::fs::read(args.dir.join(relative)).ok().as_ref() != Some(*bytes)
        })
        .map(|(relative, _)| relative.to_string_lossy().into_owned())
        .collect();
    written.sort();
    install::publish(&args.dir, &files).map_err(refused)?;
    args.write_mode = Some(write_mode);
    let equivalent = asked.then(|| equivalent_command(&args, &source_block, &destination_block));
    Ok(Done {
        connection: connection_relative,
        files: written,
        equivalent,
    })
}

/// The streams a built-in source kind offers: the ones named, each able to run in either mode.
fn named_streams(requests: &[String]) -> Result<Vec<Offered>, Vec<Problem>> {
    if requests.is_empty() {
        return Err(vec![Problem::new(
            "RNL-CONNECTION-STREAM-INVALID",
            "connection",
            "/streams",
            "This source type lists its streams only by reading the source: name each one with --stream.",
        )]);
    }
    Ok(requests
        .iter()
        .map(|request| {
            let name = match request.rsplit_once(':') {
                Some((name, "full_refresh" | "incremental")) => name,
                _ => request.as_str(),
            };
            let (namespace, bare) = match name.split_once('/') {
                Some((namespace, bare)) => (Some(namespace.to_owned()), bare),
                None => (None, name),
            };
            Offered {
                name: bare.to_owned(),
                namespace,
                modes: vec!["full_refresh".to_owned(), "incremental".to_owned()],
            }
        })
        .collect())
}

fn offered_streams(
    streams: &[runnel_core::execution::DiscoveredStream],
) -> Result<Vec<Offered>, String> {
    let value = serde_json::to_value(streams).map_err(|_| "could not read static streams")?;
    let streams = value.as_array().expect("streams serialize as a list");
    if streams.is_empty() {
        return Err("the manifest declares no static streams".into());
    }
    streams
        .iter()
        .map(|stream| {
            Ok(Offered {
                name: stream["name"]
                    .as_str()
                    .ok_or("stream has no name")?
                    .to_owned(),
                namespace: stream["namespace"].as_str().map(str::to_owned),
                modes: stream["supported_sync_modes"]
                    .as_array()
                    .ok_or("stream has no modes")?
                    .iter()
                    .filter_map(|mode| mode.as_str().map(str::to_owned))
                    .collect(),
            })
        })
        .collect()
}

/// One YAML document: the editor modeline for the Connection schema, the version line, the kind and
/// the sorted fields. JSON values are YAML values too, and sorted keys give reproducible bytes.
fn render_connection(fields: &Value) -> String {
    let mut yaml = String::from(
        "# yaml-language-server: $schema=../../schemas/runnel-connection.schema.json\napi_version: runnel/v1\nkind: connection\n",
    );
    for (key, value) in fields.as_object().expect("a Connection is an object") {
        yaml.push_str(&format!("{key}: {value}\n"));
    }
    yaml
}

fn quote(text: &str) -> String {
    if !text.is_empty()
        && text
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || "_@%+=:,./-".contains(c))
    {
        text.to_owned()
    } else {
        format!("'{}'", text.replace('\'', "'\\''"))
    }
}

/// The dotted leaves of a config map, as `name=value` flag texts.
fn leaves(map: &Map<String, Value>, prefix: &str, out: &mut Vec<String>) {
    for (key, value) in map {
        let name = if prefix.is_empty() {
            key.clone()
        } else {
            format!("{prefix}.{key}")
        };
        match value {
            Value::Object(inner) => leaves(inner, &name, out),
            Value::String(text) => out.push(format!("{name}={text}")),
            other => out.push(format!("{name}={other}")),
        }
    }
}

/// The flags command that gives the answers a terminal run collected, so the next run needs no terminal.
fn equivalent_command(args: &CreateArgs, source: &Block, destination: &Block) -> String {
    let mut parts = vec![
        "runnel connection create".to_owned(),
        format!("--connection {}", quote(&args.connection)),
        format!("--source {}", quote(&args.source)),
    ];
    if let Some(id) = &args.destination {
        parts.push(format!("--destination {}", quote(id)));
    }
    for (flag, block, secrets) in [
        ("--source-value", source, false),
        ("--source-secret", source, true),
        ("--destination-value", destination, false),
        ("--destination-secret", destination, true),
    ] {
        let mut texts = Vec::new();
        if secrets {
            for (name, reference) in &block.secrets {
                texts.push(format!("{name}={}", reference.as_str().unwrap_or_default()));
            }
        } else {
            leaves(&block.config, "", &mut texts);
        }
        for text in texts {
            parts.push(format!("{flag} {}", quote(&text)));
        }
    }
    for stream in &args.stream {
        parts.push(format!("--stream {}", quote(stream)));
    }
    if args.mode != "full_refresh" {
        parts.push(format!("--mode {}", args.mode));
    }
    if let Some(mode) = &args.write_mode
        && mode != "append"
    {
        parts.push(format!("--write-mode {mode}"));
    }
    if args.dir != Path::new(".") {
        parts.push(format!("--dir {}", quote(&args.dir.to_string_lossy())));
    }
    if args.force {
        parts.push("--force".to_owned());
    }
    parts.push("--yes".to_owned());
    parts.join(" ")
}

#[cfg(test)]
#[path = "../../../tests/unit/commands/connection/create/tests.rs"]
mod tests;

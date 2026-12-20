//! `runnel manifest create`: write a minimal, valid native manifest from flags, offline.
//!
//! The command contacts nothing and opens no documentation it is given. It writes the keys a
//! first manifest needs (`id`, `version`, `base_url`, `auth`, `config_schema`, `check`, `streams`)
//! and nothing that `manifest detect-pagination` or `manifest infer-schema` add afterwards. A
//! credential is never a value here: it is a `config_schema` entry marked secret, so that
//! `runnel pipeline create` asks for it as a reference.
use crate::commands::pipeline::Problem;
use serde_json::{Map, Value, json};
use std::collections::BTreeMap;
use std::path::PathBuf;

use runnel_core::authoring::{MAX_DOCUMENTATION, MAX_STREAMS};

const ID_INVALID: &str = "RNL-MANIFEST-CREATE-ID-INVALID";
const BASE_URL_INVALID: &str = "RNL-MANIFEST-CREATE-BASE-URL-INVALID";
const STREAM_INVALID: &str = "RNL-MANIFEST-CREATE-STREAM-INVALID";
const AUTH_INVALID: &str = "RNL-MANIFEST-CREATE-AUTH-INVALID";
const DOCUMENTATION_INVALID: &str = "RNL-MANIFEST-CREATE-DOCUMENTATION-INVALID";
const FILE_EXISTS: &str = "RNL-MANIFEST-CREATE-FILE-EXISTS";

#[derive(clap::Args)]
pub(crate) struct CreateArgs {
    /// The `id` of the manifest: a lowercase letter, then lowercase letters, digits, hyphens or
    /// underscores, at most 64 characters.
    #[arg(long)]
    pub(crate) id: String,
    /// The base URL of the API, `https://` only, without user information, query or fragment.
    #[arg(long)]
    pub(crate) base_url: String,
    /// One stream, NAME=PATH: its name and its request path relative to the base URL. Repeatable;
    /// at least one.
    #[arg(long = "stream", value_name = "NAME=PATH", required = true)]
    pub(crate) stream: Vec<String>,
    /// Where the records are inside a stream's response, NAME=FIELD[.FIELD...]. Repeatable; without
    /// it the response is read as the records.
    #[arg(long = "records-path", value_name = "NAME=FIELD[.FIELD...]")]
    pub(crate) records_path: Vec<String>,
    /// The primary key of a stream, NAME=FIELD[,FIELD...]; several fields make a composite key.
    /// Repeatable.
    #[arg(long = "primary-key", value_name = "NAME=FIELD[,FIELD...]")]
    pub(crate) primary_key: Vec<String>,
    /// How the API authenticates a request. Every credential becomes a `config_schema` entry marked
    /// secret; the value is given as a reference to `runnel pipeline create`.
    #[arg(long, default_value = "none", value_parser = ["none", "bearer", "api_key", "basic"])]
    pub(crate) auth: String,
    /// With `--auth api_key`: the header that carries the key.
    #[arg(long = "auth-header", value_name = "HEADER")]
    pub(crate) auth_header: Option<String>,
    /// With `--auth api_key`: the query parameter that carries the key.
    #[arg(long = "auth-param", value_name = "PARAMETER")]
    pub(crate) auth_param: Option<String>,
    /// Documentation the manifest is written from, an `https://` URL without user information, query
    /// or fragment, or a relative path. It is recorded in the manifest's `description` and never
    /// opened or fetched. Repeatable.
    #[arg(long, value_name = "REFERENCE")]
    pub(crate) documentation: Vec<String>,
    /// Write the manifest YAML to this path instead of stdout.
    #[arg(short = 'o', long, visible_alias = "output")]
    pub(crate) out: Option<PathBuf>,
    /// Replace the file `--out` names when it exists.
    #[arg(long, requires = "out")]
    pub(crate) force: bool,
    /// Emit a JSON report to stderr, keeping stdout available for YAML. A refusal is one JSON array of
    /// diagnostics, each with `code`, `document`, `path` and `message`.
    #[arg(long)]
    pub(crate) report_json: bool,
}

/// One refusal in the document the manifest would be.
fn refusal(code: &'static str, path: impl Into<String>, message: impl Into<String>) -> Problem {
    Problem::new(code, "manifest", path, message)
}

pub(super) fn run(args: CreateArgs) -> Result<(), String> {
    let report_json = args.report_json;
    let render = |problems: Vec<Problem>| {
        if report_json {
            let all: Vec<Value> = problems.iter().map(Problem::to_json).collect();
            Value::Array(all).to_string()
        } else {
            problems
                .iter()
                .map(Problem::text)
                .collect::<Vec<_>>()
                .join("\n")
        }
    };
    let manifest = build(&args).map_err(&render)?;
    let exists = |found_file: bool| {
        let message = if found_file {
            "The file exists; nothing was written. Use --force to replace it."
        } else {
            "The path exists and is not a regular file; nothing was written."
        };
        render(vec![refusal(FILE_EXISTS, "", message)])
    };
    if let Some(out) = &args.out
        && let Ok(found) = std::fs::symlink_metadata(out)
        && (!args.force || !found.is_file())
    {
        return Err(exists(found.is_file()));
    }
    let yaml = super::serialize_yaml_clean(&manifest)?;
    if runnel_core::parse_config_yaml(yaml.as_bytes())
        .as_ref()
        .ok()
        != Some(&manifest)
    {
        return Err(
            "RNL-MANIFEST-SERIALIZE-FAILED: the YAML written did not preserve the manifest."
                .to_owned(),
        );
    }
    match &args.out {
        // The check above is early advice; this step is what decides, atomically.
        Some(out) if !args.force => {
            super::publish_manifest_without_replacing(out, &yaml).map_err(
                |failure| match failure {
                    super::PublishFailure::Exists => exists(true),
                    super::PublishFailure::Failed(message) => message,
                },
            )?;
        }
        _ => super::write_or_print_manifest(
            std::path::Path::new(""),
            args.out.as_deref(),
            false,
            &yaml,
        )?,
    }
    if report_json {
        eprintln!(
            "{}",
            json!({
                "status": "ok",
                "id": manifest["id"],
                "streams": manifest["streams"].as_array().map_or(0, Vec::len),
                "auth": manifest["auth"]["type"],
                "secrets": secret_names(&manifest),
            })
        );
    }
    Ok(())
}

/// The `config_schema` entries the manifest marks secret, in name order.
fn secret_names(manifest: &Value) -> Vec<String> {
    let mut names: Vec<String> = manifest["config_schema"]["properties"]
        .as_object()
        .into_iter()
        .flatten()
        .filter(|(_, property)| property["secret"] == true)
        .map(|(name, _)| name.clone())
        .collect();
    names.sort();
    names
}

/// The manifest the flags describe, or every refusal of them.
pub(crate) fn build(args: &CreateArgs) -> Result<Value, Vec<Problem>> {
    let mut problems = Vec::new();
    if !valid_id(&args.id) {
        problems.push(refusal(
            ID_INVALID,
            "/id",
            "A manifest id is a lowercase letter, then lowercase letters, digits, hyphens or underscores, at most 64 characters.",
        ));
    }
    let base_url = match runnel_core::authoring::base_url(&args.base_url) {
        Ok(url) => url,
        Err(message) => {
            problems.push(refusal(BASE_URL_INVALID, "/base_url", message));
            String::new()
        }
    };
    // A base URL that was refused still lets each stream path be checked, against a stand-in.
    let path_base = if base_url.is_empty() {
        "https://example.invalid/"
    } else {
        &base_url
    };
    let streams = streams(args, path_base, &mut problems);
    let (auth, config_schema) = match auth(args) {
        Ok(found) => found,
        Err(found) => {
            problems.extend(found);
            (Value::Null, Value::Null)
        }
    };
    let description = description(&args.documentation, &mut problems);
    if !problems.is_empty() {
        return Err(problems);
    }
    let first = streams[0]["name"].clone();
    let mut manifest = Map::new();
    manifest.insert(
        "api_version".into(),
        json!(runnel_core::product::document::API_VERSION),
    );
    manifest.insert("kind".into(), json!("manifest"));
    manifest.insert("id".into(), json!(args.id));
    manifest.insert("version".into(), json!("0.1.0"));
    if let Some(description) = description {
        manifest.insert("description".into(), json!(description));
    }
    if !config_schema.is_null() {
        manifest.insert("config_schema".into(), config_schema);
    }
    manifest.insert("base_url".into(), json!(base_url));
    manifest.insert("auth".into(), auth);
    manifest.insert("check".into(), json!({"stream_names": [first]}));
    manifest.insert("streams".into(), Value::Array(streams));
    Ok(Value::Object(manifest))
}

fn valid_id(id: &str) -> bool {
    let mut characters = id.chars();
    id.len() <= 64
        && characters.next().is_some_and(|c| c.is_ascii_lowercase())
        && characters
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || matches!(c, '-' | '_'))
}

/// `NAME=VALUE` as one flag gives it.
fn pair<'a>(flag: &str, shape: &str, text: &'a str) -> Result<(&'a str, &'a str), String> {
    text.split_once('=')
        .ok_or_else(|| format!("{flag} takes {shape}, and `{text}` has no `=`."))
}

fn valid_stream_name(name: &str) -> bool {
    name.len() <= 64
        && name
            .chars()
            .next()
            .is_some_and(|c| c.is_ascii_alphanumeric())
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_'))
}

/// A field name of a record or a response: one or more characters, none of the separators of the
/// flags.
fn valid_field(field: &str) -> bool {
    !field.is_empty()
        && field.len() <= 128
        && !field
            .bytes()
            .any(|b| b.is_ascii_control() || b == b' ' || matches!(b, b'.' | b',' | b'='))
}

fn streams(args: &CreateArgs, base_url: &str, problems: &mut Vec<Problem>) -> Vec<Value> {
    if args.stream.len() > MAX_STREAMS {
        problems.push(refusal(
            STREAM_INVALID,
            "/streams",
            "A manifest declares at most 256 streams.",
        ));
        return Vec::new();
    }
    let mut streams: Vec<Map<String, Value>> = Vec::new();
    let mut at: BTreeMap<String, usize> = BTreeMap::new();
    for (index, text) in args.stream.iter().enumerate() {
        let (name, path) = match pair("--stream", "NAME=PATH", text) {
            Ok(found) => found,
            Err(message) => {
                problems.push(refusal(
                    STREAM_INVALID,
                    format!("/streams/{index}"),
                    message,
                ));
                continue;
            }
        };
        if !valid_stream_name(name) {
            problems.push(refusal(
                STREAM_INVALID,
                format!("/streams/{index}/name"),
                "A stream name is a letter or digit, then letters, digits, hyphens or underscores, at most 64 characters.",
            ));
            continue;
        }
        if at.contains_key(name) {
            problems.push(refusal(
                STREAM_INVALID,
                format!("/streams/{index}/name"),
                "Two streams have this name; every stream name must be unique.",
            ));
            continue;
        }
        if !runnel_core::authoring::stream_path(base_url, path) {
            problems.push(refusal(
                STREAM_INVALID,
                format!("/streams/{index}/path"),
                "A stream path is a non-empty path relative to the base URL that stays below the base path on its origin, with no scheme, query, fragment, template, space or `.` or `..` segment, even percent-encoded.",
            ));
            continue;
        }
        at.insert(name.to_owned(), streams.len());
        let mut stream = Map::new();
        stream.insert("name".into(), json!(name));
        stream.insert("path".into(), json!(path.trim_start_matches('/')));
        stream.insert("method".into(), json!("GET"));
        streams.push(stream);
    }
    for text in &args.records_path {
        match pair("--records-path", "NAME=FIELD[.FIELD...]", text) {
            Ok((name, fields)) => {
                let Some(&index) = at.get(name) else {
                    problems.push(unknown_stream("--records-path", name));
                    continue;
                };
                let fields: Vec<&str> = fields.split('.').collect();
                if !fields.iter().all(|field| valid_field(field)) {
                    problems.push(refusal(
                        STREAM_INVALID,
                        format!("/streams/{index}/records_path"),
                        "A records path is field names joined by `.`; none may be empty or hold a space, `,` or `=`.",
                    ));
                } else if streams[index].contains_key("records_path") {
                    problems.push(refusal(
                        STREAM_INVALID,
                        format!("/streams/{index}/records_path"),
                        "This stream has two records paths; give one.",
                    ));
                } else {
                    streams[index].insert("records_path".into(), json!(fields));
                }
            }
            Err(message) => problems.push(refusal(STREAM_INVALID, "/streams", message)),
        }
    }
    for text in &args.primary_key {
        match pair("--primary-key", "NAME=FIELD[,FIELD...]", text) {
            Ok((name, fields)) => {
                let Some(&index) = at.get(name) else {
                    problems.push(unknown_stream("--primary-key", name));
                    continue;
                };
                let fields: Vec<&str> = fields.split(',').collect();
                if !fields.iter().all(|field| valid_field(field))
                    || runnel_core::mapping::parse_primary_key(&json!(fields)).is_err()
                {
                    problems.push(refusal(
                        STREAM_INVALID,
                        format!("/streams/{index}/primary_key"),
                        "A primary key is field names joined by `,`, each once; none may be empty or hold a space, `.` or `=`.",
                    ));
                } else if streams[index].contains_key("primary_key") {
                    problems.push(refusal(
                        STREAM_INVALID,
                        format!("/streams/{index}/primary_key"),
                        "This stream has two primary keys; give one.",
                    ));
                } else {
                    streams[index].insert("primary_key".into(), json!(fields));
                }
            }
            Err(message) => problems.push(refusal(STREAM_INVALID, "/streams", message)),
        }
    }
    streams
        .into_iter()
        .map(|mut stream| {
            // A schema `manifest infer-schema` replaces; `{type: object}` accepts every record.
            stream.insert("schema".into(), json!({"type": "object"}));
            Value::Object(stream)
        })
        .collect()
}

fn unknown_stream(flag: &str, name: &str) -> Problem {
    refusal(
        STREAM_INVALID,
        "/streams",
        format!("{flag} names `{name}`, and no --stream has that name."),
    )
}

/// The `auth` block and the `config_schema` that holds its credentials.
fn auth(args: &CreateArgs) -> Result<(Value, Value), Vec<Problem>> {
    let secret =
        |description: &str| json!({"type": "string", "secret": true, "description": description});
    let schema = |properties: Vec<(&str, Value)>| {
        let required: Vec<&str> = properties.iter().map(|(name, _)| *name).collect();
        json!({
            "type": "object",
            "additionalProperties": false,
            "required": required,
            "properties": properties.into_iter().map(|(name, property)| (name.to_owned(), property)).collect::<Map<String, Value>>(),
        })
    };
    let refuse = |path: &str, message: &str| Err(vec![refusal(AUTH_INVALID, path, message)]);
    let unused = |flag: &str, path: &str, value: &Option<String>| {
        value.as_ref().map(|_| {
            refusal(
                AUTH_INVALID,
                path,
                format!("{flag} applies only to --auth api_key."),
            )
        })
    };
    match args.auth.as_str() {
        "none" | "bearer" | "basic" => {
            let problems: Vec<Problem> = [
                unused("--auth-header", "/auth/header", &args.auth_header),
                unused("--auth-param", "/auth/param", &args.auth_param),
            ]
            .into_iter()
            .flatten()
            .collect();
            if !problems.is_empty() {
                return Err(problems);
            }
            Ok(match args.auth.as_str() {
                "bearer" => (
                    json!({"type": "bearer", "token": "{{ config.api_token }}"}),
                    schema(vec![("api_token", secret("The bearer token."))]),
                ),
                "basic" => (
                    json!({
                        "type": "basic",
                        "username": "{{ config.username }}",
                        "password": "{{ config.password }}",
                    }),
                    schema(vec![
                        (
                            "username",
                            json!({"type": "string", "description": "The user name."}),
                        ),
                        ("password", secret("The password.")),
                    ]),
                ),
                _ => (json!({"type": "none"}), Value::Null),
            })
        }
        _ => match (&args.auth_header, &args.auth_param) {
            (Some(_), Some(_)) => refuse(
                "/auth",
                "--auth api_key takes --auth-header or --auth-param, not both.",
            ),
            (None, None) => refuse(
                "/auth/header",
                "--auth api_key needs --auth-header HEADER or --auth-param PARAMETER to say where the key goes.",
            ),
            (Some(header), None) => {
                if !valid_header(header) {
                    return refuse(
                        "/auth/header",
                        "A header name is letters, digits and the characters ! # $ % & ' * + - . ^ _ ` | ~; Host, Content-Length, Transfer-Encoding, Content-Type and Connection are not credential headers.",
                    );
                }
                Ok((
                    json!({"type": "api_key", "header": header, "token": "{{ config.api_key }}"}),
                    schema(vec![("api_key", secret("The API key."))]),
                ))
            }
            (None, Some(param)) => {
                if !valid_param(param) {
                    return refuse(
                        "/auth/param",
                        "A query parameter name is letters, digits, `-`, `_` and `.`, at most 64 characters.",
                    );
                }
                Ok((
                    json!({"type": "api_key", "param": param, "token": "{{ config.api_key }}"}),
                    schema(vec![("api_key", secret("The API key."))]),
                ))
            }
        },
    }
}

fn valid_header(name: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    !name.is_empty()
        && name.len() <= 128
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&b))
        && !matches!(
            lower.as_str(),
            "host" | "content-length" | "transfer-encoding" | "content-type" | "connection"
        )
}

fn valid_param(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 64
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
}

/// The `description` that records the documentation: one `Documentation: REFERENCE` line each.
fn description(references: &[String], problems: &mut Vec<Problem>) -> Option<String> {
    if references.len() > MAX_DOCUMENTATION {
        problems.push(refusal(
            DOCUMENTATION_INVALID,
            "/description",
            "At most 16 documentation references are recorded.",
        ));
        return None;
    }
    let mut lines = Vec::new();
    for (index, reference) in references.iter().enumerate() {
        match runnel_core::authoring::documentation_reference(reference) {
            Ok(()) => {
                if lines.contains(reference) {
                    continue;
                }
                lines.push(reference.clone());
            }
            Err(message) => problems.push(refusal(
                DOCUMENTATION_INVALID,
                format!("/description/{index}"),
                message,
            )),
        }
    }
    (!lines.is_empty()).then(|| {
        lines
            .iter()
            .map(|reference| format!("Documentation: {reference}"))
            .collect::<Vec<_>>()
            .join("\n")
    })
}

#[cfg(test)]
#[path = "../../../tests/unit/commands/manifest/create/tests.rs"]
mod tests;

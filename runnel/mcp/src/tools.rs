//! The tools: one per command the server offers. A tool checks its arguments, keeps every path
//! inside the working directory, runs `runnel` with the command's own flags, or Runnel Transform or Runnel Enrich for
//! the two companion tools, and hands back what the command printed. No tool extracts, validates or
//! writes by itself.
use std::ffi::{OsStr, OsString};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;

use serde_json::{Map, Value, json};

use crate::audit::{self, Audit, Call};
use crate::child::{Captured, Ended, Running};
use crate::companion::{self, Companion, Executables};
use crate::confine::{ARGUMENT_INVALID, Refusal, Use, Workdir};
use crate::guard::{self, Admitted, Class, Policy};
use crate::redact::Mask;
use crate::report::{Shape, output_codes, report};

mod catalog;
mod manifest;
mod output;
mod refusal;
pub(crate) use catalog::TOOLS;
use catalog::path_flag;
use manifest::{manifest_create, manifest_import};
pub(crate) use output::offered as output_schemas_offered;
use refusal::{Dispatched, NOT_REFUSED, UNKNOWN_TOOL, refuse};

pub(crate) const EFFECTS_DISABLED: &str = "RNL-MCP-EFFECTS-DISABLED";
// Known feature-gated commands are offered only if the installed binary reports them available.
type FeatureCommand = (
    &'static str,
    &'static [&'static str],
    Option<Companion>,
    &'static str,
);
pub(crate) const FEATURE_COMMANDS: &[FeatureCommand] = &[
    (
        "iceberg_maintain",
        &["iceberg", "maintain"],
        None,
        "iceberg",
    ),
    (
        "ops_attachments_sync",
        &["attachments", "sync"],
        Some(Companion::Ops),
        "http",
    ),
];

pub(crate) const RUNNEL_UNAVAILABLE: &str = "RNL-MCP-RUNNEL-UNAVAILABLE";

/// What the server was started with.
pub(crate) struct Server {
    pub(crate) workdir: Workdir,
    /// `--allow-effects`: the tools that write are offered.
    pub(crate) allow_effects: bool,
    /// The `runnel` executable.
    pub(crate) runnel: PathBuf,
    /// The Runnel Transform and Runnel Enrich executables found at start-up. A companion that was not found has none.
    pub(crate) companions: Executables,
    pub(crate) feature_commands: std::collections::BTreeSet<&'static str>,
    /// The whole environment of a child: the same for `runnel`, Runnel Transform and Runnel Enrich.
    pub(crate) environment: Vec<(OsString, OsString)>,
    pub(crate) mask: Mask,
    pub(crate) running: Arc<Running>,
    /// `--allow-pipeline`, `--allow-destination-location` and `--max-destructive-calls`.
    pub(crate) policy: Policy,
    /// `--audit-log`: one line for every call. Required with `--allow-effects`.
    pub(crate) audit: Option<Audit>,
}

/// The result of a tool: the structured content, and whether it reports a failure.
pub(crate) struct Reply {
    pub(crate) body: Value,
    pub(crate) is_error: bool,
}

pub(crate) enum Called {
    Reply(Reply),
    /// The client cancelled the request: no response is sent.
    Cancelled,
    /// No tool has this name.
    Unknown,
    /// The request had no tool name, or its `arguments` was not an object: the reason, which the
    /// protocol answers as an invalid-params error. The call still has a span and a count.
    Invalid(&'static str),
}

/// What a `tools/call` request carried: the tool name and its arguments, or why the request is
/// malformed.
pub(crate) type Request<'a> = Result<(&'a str, &'a Map<String, Value>), &'static str>;

/// Why a tool stopped before it had a result of `runnel`.
enum Stop {
    Refused(Refusal),
    Cancelled,
}

impl From<Refusal> for Stop {
    fn from(refusal: Refusal) -> Self {
        Self::Refused(refusal)
    }
}

#[derive(Clone, Copy)]
pub(crate) enum Kind {
    /// A path inside the working directory.
    Path,
    /// A confined output path, which need not exist yet.
    OutputPath,
    /// The bundle directory for a catalog or creation command.
    Bundle,
    /// A serve project and all its listed Pipelines.
    ServeProject,
    /// A repeatable CLI flag; secret flags accept references only.
    TextList {
        secrets: bool,
    },
    Boolean,
    /// A Pipeline document inside the working directory, used as `Use` says. The guard follows
    /// the documents it links and checks them against the lists of the server.
    Pipeline(Use),
    /// The typed confirmation of a tool that deletes or resets: any value reaches the guard, which
    /// accepts one text only.
    Confirm,
    Text,
    /// A list of 1 to `max` texts: an option that may be given several times.
    Texts {
        max: usize,
    },
    Integer {
        min: u64,
        max: u64,
    },
    Choice(&'static [&'static str]),
}

pub(crate) struct Property {
    pub(crate) name: &'static str,
    pub(crate) kind: Kind,
    required: bool,
    description: &'static str,
}

const fn required(name: &'static str, kind: Kind, description: &'static str) -> Property {
    Property {
        name,
        kind,
        required: true,
        description,
    }
}

const fn optional(name: &'static str, kind: Kind, description: &'static str) -> Property {
    Property {
        name,
        kind,
        required: false,
        description,
    }
}

pub(crate) struct Tool {
    pub(crate) name: &'static str,
    title: &'static str,
    description: &'static str,
    /// What the tool does to what is committed. Every class but `Read` is offered only with
    /// `--allow-effects`.
    pub(crate) class: Class,
    /// The tool sends requests to the source or to a store outside this machine.
    pub(crate) network: bool,
    /// The companion executable the tool runs. The tool is offered only when the server found it.
    pub(crate) companion: Option<Companion>,
    /// Exactly one of these arguments is given, when there are any.
    one_of: &'static [&'static str],
    pub(crate) properties: &'static [Property],
    call: fn(&Server, &Arguments<'_>, &Value, &Admitted) -> Result<Reply, Stop>,
}

impl Tool {
    pub(crate) fn class_for(&self, arguments: &Map<String, Value>) -> Class {
        let enabled = |name| arguments.get(name) == Some(&Value::Bool(true));
        let deletes = |effect| Class::Deletes {
            effect,
            scope: None,
        };
        match self.name {
            "transform_develop" if arguments.contains_key("output") => {
                Class::Writes("writes_files")
            }
            "ops_gc" if enabled("delete") => deletes("gc"),
            // A dry run reads the control store and changes nothing, so it needs no `confirm`.
            "ops_migrate" if enabled("dry_run") => Class::Read,
            "ops_flat_parts" if enabled("prune") => deletes("flat_parts"),
            "ops_history_index" if enabled("remove") || enabled("apply") => {
                deletes("history_index")
            }
            "ops_history_index" if enabled("collect") => Class::Read,
            "enrich_cache_prune" if enabled("delete") => deletes("cache_prune"),
            "repair_run" if catalog::replaces_rows(arguments) => catalog::REPAIR_REPLACE,
            _ => self.class,
        }
    }

    fn accepts_conditional_confirmation(&self) -> bool {
        self.properties
            .iter()
            .any(|property| matches!(property.kind, Kind::Confirm) && !property.required)
    }
}

/// The arguments of one call, checked against the tool's properties.
pub(crate) struct Arguments<'a>(&'a Map<String, Value>);

pub(crate) fn pointer(name: &str) -> String {
    format!("/arguments/{name}")
}

impl<'a> Arguments<'a> {
    fn checked(tool: &Tool, arguments: &'a Map<String, Value>) -> Result<Self, Refusal> {
        let invalid =
            |name: &str, message: String| Refusal::new(ARGUMENT_INVALID, &pointer(name), message);
        for name in arguments.keys() {
            if !tool.properties.iter().any(|property| property.name == name) {
                return Err(invalid(
                    name,
                    format!("`{}` takes no such argument.", tool.name),
                ));
            }
        }
        for property in tool.properties {
            let Some(value) = arguments.get(property.name) else {
                // The guard refuses a missing `confirm` with its own code.
                if property.required && !matches!(property.kind, Kind::Confirm) {
                    return Err(invalid(
                        property.name,
                        "The argument is required.".to_owned(),
                    ));
                }
                continue;
            };
            match property.kind {
                Kind::Confirm => {}
                Kind::Boolean if value.is_boolean() => {}
                Kind::Boolean => {
                    return Err(invalid(property.name, "A boolean is expected.".into()));
                }
                Kind::TextList { secrets } => {
                    let valid = value.as_array().is_some_and(|items| {
                        items.iter().all(|item| {
                            item.as_str().is_some_and(|text| {
                                !text.is_empty()
                                    && !text.contains('\0')
                                    && (!secrets
                                        || text.split_once('=').is_some_and(|(key, reference)| {
                                            !key.is_empty()
                                                && (reference.starts_with("env:")
                                                    || reference.starts_with("projects/"))
                                                && runnel_core::execution::valid_secret_reference(
                                                    reference,
                                                )
                                        }))
                            })
                        })
                    });
                    if !valid {
                        return Err(invalid(
                            property.name,
                            if secrets {
                                "Supply NAME=REFERENCE entries with explicit env: or projects/ references."
                            } else {
                                "Supply a list of non-empty strings."
                            }
                            .into(),
                        ));
                    }
                }
                Kind::Path
                | Kind::OutputPath
                | Kind::Bundle
                | Kind::ServeProject
                | Kind::Pipeline(_)
                | Kind::Text => match value.as_str() {
                    Some(text) if !text.is_empty() && !text.contains('\0') => {}
                    _ => {
                        return Err(invalid(
                            property.name,
                            "A non-empty string is expected.".to_owned(),
                        ));
                    }
                },
                Kind::Texts { max } => {
                    let valid = value.as_array().is_some_and(|items| {
                        (1..=max).contains(&items.len())
                            && items.iter().all(|item| {
                                item.as_str()
                                    .is_some_and(|text| !text.is_empty() && !text.contains('\0'))
                            })
                    });
                    if !valid {
                        return Err(invalid(
                            property.name,
                            format!("A list of 1 to {max} non-empty strings is expected."),
                        ));
                    }
                }
                Kind::Integer { min, max } => match value.as_u64() {
                    Some(number) if (min..=max).contains(&number) => {}
                    _ => {
                        return Err(invalid(
                            property.name,
                            format!("An integer from {min} to {max} is expected."),
                        ));
                    }
                },
                Kind::Choice(choices) => {
                    if !value.as_str().is_some_and(|text| choices.contains(&text)) {
                        return Err(invalid(
                            property.name,
                            format!("One of {choices:?} is expected."),
                        ));
                    }
                }
            }
        }
        if tool.name == "ops_history_index" {
            let enabled = |name| arguments.get(name) == Some(&Value::Bool(true));
            if enabled("apply") && !enabled("collect") {
                return Err(invalid("apply", "Apply requires collect.".to_owned()));
            }
            if enabled("remove") && enabled("collect") {
                return Err(invalid(
                    "remove",
                    "Remove and collect are exclusive.".to_owned(),
                ));
            }
        }
        if let Some(first) = tool.one_of.first() {
            let given = tool
                .one_of
                .iter()
                .filter(|name| arguments.contains_key(**name))
                .count();
            if given != 1 {
                let names: Vec<String> =
                    tool.one_of.iter().map(|name| format!("`{name}`")).collect();
                return Err(invalid(
                    first,
                    format!("Give exactly one of {}.", names.join(" or ")),
                ));
            }
        }
        Ok(Self(arguments))
    }

    pub(crate) fn value(&self, name: &str) -> Option<&'a Value> {
        self.0.get(name)
    }

    pub(crate) fn text(&self, name: &str) -> Option<&'a str> {
        self.0.get(name).and_then(Value::as_str)
    }

    fn required_text(&self, name: &str) -> &'a str {
        self.text(name).unwrap_or_default()
    }

    fn number(&self, name: &str) -> Option<u64> {
        self.0.get(name).and_then(Value::as_u64)
    }

    /// `--flag=value` for an optional argument that was given. The `=` form keeps a value that
    /// starts with `-` a value.
    fn flag(&self, name: &str, flag: &str, argv: &mut Vec<OsString>) {
        match self.0.get(name) {
            Some(Value::Bool(true)) => argv.push(flag.into()),
            None | Some(Value::Bool(false)) => {}
            Some(Value::Array(items)) => {
                argv.extend(
                    items
                        .iter()
                        .filter_map(Value::as_str)
                        .map(|text| format!("{flag}={text}").into()),
                );
            }
            Some(Value::String(text)) => argv.push(format!("{flag}={text}").into()),
            Some(value) => argv.push(format!("{flag}={value}").into()),
        }
    }
}

fn input_schema(tool: &Tool) -> Value {
    let mut properties = Map::new();
    let mut required = Vec::new();
    for property in tool.properties {
        let mut schema = match property.kind {
            Kind::Boolean => json!({"type": "boolean"}),
            Kind::TextList { .. } => {
                json!({"type": "array", "items": {"type": "string", "minLength": 1}})
            }
            Kind::Path
            | Kind::OutputPath
            | Kind::Bundle
            | Kind::ServeProject
            | Kind::Pipeline(_)
            | Kind::Text
            | Kind::Confirm => {
                json!({"type": "string", "minLength": 1})
            }
            Kind::Texts { max } => json!({
                "type": "array",
                "minItems": 1,
                "maxItems": max,
                "items": {"type": "string", "minLength": 1},
            }),
            Kind::Integer { min, max } => {
                json!({"type": "integer", "minimum": min, "maximum": max})
            }
            Kind::Choice(choices) => json!({"type": "string", "enum": choices}),
        };
        schema["description"] = Value::from(property.description);
        properties.insert(property.name.to_owned(), schema);
        if property.required {
            required.push(property.name);
        }
    }
    let mut schema = json!({
        "type": "object",
        "properties": properties,
        "required": required,
        "additionalProperties": false,
    });
    if !tool.one_of.is_empty() {
        schema["oneOf"] = tool
            .one_of
            .iter()
            .map(|name| json!({"required": [name]}))
            .collect();
    }
    schema
}

/// The `tools/list` result: the tools this server offers with the options it was started with.
///
/// With `output_schemas` each tool also carries the `outputSchema` of its structured result: the
/// session negotiated a revision that defines it ([`output::offered`]).
pub(crate) fn list(server: &Server, output_schemas: bool) -> Value {
    let tools: Vec<Value> = TOOLS
        .iter()
        .filter(|tool| server.allow_effects || !tool.class.has_effect())
        .filter(|tool| missing_feature(server, tool).is_none())
        .filter(|tool| {
            tool.companion
                .is_none_or(|companion| server.companions.get(companion).is_some())
        })
        .map(|tool| {
            let mut listed = json!({
                "name": tool.name,
                "title": tool.title,
                "description": tool.description,
                "inputSchema": input_schema(tool),
                "annotations": {
                    "title": tool.title,
                    "readOnlyHint": !tool.class.has_effect(),
                    "destructiveHint": tool.class.is_destructive() || tool.accepts_conditional_confirmation(),
                    "idempotentHint": !tool.class.has_effect(),
                    "openWorldHint": tool.network,
                },
            });
            if output_schemas {
                listed["outputSchema"] = output::schema(tool.name);
            }
            listed
        })
        .collect();
    json!({ "tools": tools })
}

fn refused(refusal: Refusal) -> Reply {
    Reply {
        body: json!({
            "diagnostics": [{
                "code": refusal.code,
                "path": refusal.path,
                "message": refusal.message,
            }]
        }),
        is_error: true,
    }
}

/// The effect a tool span names: the one the guard and the audit record apply to this call, not
/// the catalog's default class of a tool whose effect depends on its arguments.
fn span_effect(tool: Option<&Tool>, arguments: &Map<String, Value>) -> &'static str {
    tool.map_or("unknown", |tool| tool.class_for(arguments).effect())
}

/// Call the tool `request` names for request `id`, and record the call in the audit log when there
/// is one. A malformed request is a failed call with the tool name `unknown` and the refusal code
/// of an invalid argument; it runs nothing and has no audit line.
pub(crate) fn call(server: &Server, request: Request<'_>, id: &Value) -> Called {
    let clock = std::time::Instant::now();
    let no_arguments = Map::new();
    let (name, arguments, malformed) = match request {
        Ok((name, arguments)) => (name, arguments, None),
        Err(reason) => ("", &no_arguments, Some(reason)),
    };
    let tool = TOOLS.iter().find(|tool| tool.name == name);
    let call = Call::new(tool, name, arguments);
    let tool_name = tool.map_or("unknown", |tool| tool.name);
    // The span starts first, so a call the audit log refuses is a span, a count and an event too.
    let operation = runnel_runtime::telemetry::Operation::start(
        "runnel-mcp.tool.call",
        &[("tool.effect", span_effect(tool, arguments))],
    );
    // A call with an effect is recorded before it runs, and does not run when that fails.
    let Ok(intent) = audit::begin(server, &call) else {
        let (called, label) = refuse(audit::failure());
        operation.finish_with(
            "failed",
            &[("tool.name", tool_name), ("refusal.code", label)],
        );
        return called;
    };
    let (called, refusal) = match malformed {
        Some(reason) => (Called::Invalid(reason), ARGUMENT_INVALID),
        None => dispatch(server, name, arguments, id),
    };
    operation.finish_with(
        match &called {
            Called::Reply(reply) if !reply.is_error => "succeeded",
            Called::Reply(_) | Called::Unknown | Called::Invalid(_) => "failed",
            Called::Cancelled => "cancelled",
        },
        &[("tool.name", tool_name), ("refusal.code", refusal)],
    );
    if malformed.is_none()
        && let Some(audit) = &server.audit
    {
        let call = Call {
            took: clock.elapsed(),
            ..call
        };
        audit.record(&server.mask, &call, &called, intent.as_deref());
    }
    called
}

fn missing_feature(server: &Server, tool: &Tool) -> Option<&'static str> {
    FEATURE_COMMANDS.iter().find_map(|&(name, _, _, feature)| {
        (tool.name == name && !server.feature_commands.contains(name)).then_some(feature)
    })
}

/// The guard, in the order a call meets it: read-only mode, the audit log, the companion, the
/// arguments, the paths and the lists, the confirmation and the bound. A refusal starts no child.
fn dispatch(server: &Server, name: &str, arguments: &Map<String, Value>, id: &Value) -> Dispatched {
    let Some(tool) = TOOLS.iter().find(|tool| tool.name == name) else {
        return (Called::Unknown, UNKNOWN_TOOL);
    };
    if tool
        .companion
        .is_none_or(|companion| server.companions.get(companion).is_some())
        && let Some(feature) = missing_feature(server, tool)
    {
        return refuse(Refusal::new(
            runnel_runtime::exit::COMMAND_NOT_COMPILED,
            "",
            format!("{name} requires the {feature} feature in the installed executable."),
        ));
    }
    let class = tool.class_for(arguments);
    if class.has_effect() && !server.allow_effects {
        return refuse(Refusal::new(
            EFFECTS_DISABLED,
            "",
            format!(
                "`{name}` has an effect, and this server offers only the tools that read and validate. A person can start runnel-mcp with --allow-effects to offer it."
            ),
        ));
    }
    if class.has_effect() && server.audit.as_ref().is_some_and(Audit::failed) {
        return refuse(audit::failure());
    }
    if let Some(companion) = tool.companion
        && server.companions.get(companion).is_none()
    {
        return refuse(Refusal::new(
            companion::UNAVAILABLE,
            "",
            format!(
                "`{name}` runs {}, and this server was started without it. {}",
                companion.name(),
                companion::install_hint(companion)
            ),
        ));
    }
    let result = Arguments::checked(tool, arguments)
        .and_then(|arguments| {
            let admitted = guard::admit(server, tool, &arguments, class)?;
            Ok((arguments, admitted))
        })
        .map_err(Stop::from)
        .and_then(|(arguments, admitted)| (tool.call)(server, &arguments, id, &admitted));
    match result {
        Ok(reply) => (Called::Reply(reply), NOT_REFUSED),
        Err(Stop::Refused(refusal)) => refuse(refusal),
        Err(Stop::Cancelled) => (Called::Cancelled, NOT_REFUSED),
    }
}

#[derive(Clone, Copy)]
pub(crate) enum ChildEnvironment {
    Probe,
    Runnel,
    Status { cloud: bool },
    Companion,
}

impl ChildEnvironment {
    fn allows(self, name: &OsStr) -> bool {
        if crate::BASE_ENVIRONMENT.iter().any(|base| name == *base) {
            return true;
        }
        let name = name.to_str();
        let cloud = matches!(
            name,
            Some("GOOGLE_APPLICATION_CREDENTIALS" | "GOOGLE_CLOUD_QUOTA_PROJECT" | "HOME")
        );
        match self {
            Self::Probe => false,
            Self::Runnel => true,
            Self::Status { cloud: enabled } => {
                enabled && (cloud || name == Some(runnel_core::product::env::CONTROL_BUCKET))
            }
            Self::Companion => {
                cloud
                    || name.is_some_and(|name| name.starts_with("OTEL_EXPORTER_OTLP_"))
                    || matches!(
                        name,
                        Some(
                            runnel_core::product::env::PIPELINE_CONFIG_SHA256
                                | runnel_core::product::env::TOKEN_LIMIT
                                | runnel_core::product::env::TOKEN_LIMIT_PERIOD
                                | runnel_core::product::env::TOKEN_LEDGER
                                | runnel_core::product::env::INSTANCE_MEMORY_BYTES
                                | runnel_core::product::env::DEDUP_SPILL_DIR
                                | runnel_core::product::env::DEDUP_SPILL_MAX_BYTES
                                | "OTEL_SDK_DISABLED"
                        )
                    )
            }
        }
    }
}

/// Run an installed binary in the working directory with only the environment for its command.
pub(crate) fn command_for(
    server: &Server,
    program: &Path,
    environment: ChildEnvironment,
) -> Command {
    let mut command = Command::new(program);
    command.current_dir(server.workdir.root()).env_clear().envs(
        server
            .environment
            .iter()
            .filter(|(name, _)| environment.allows(name))
            .map(|(name, value)| (name, value)),
    );
    command
}

/// Runs `program` with `argv` for request `id` and waits for it. A program that does not start is
/// refused with `code`; `what` names it in the message.
fn spawn(
    server: &Server,
    id: &Value,
    admitted: &Admitted,
    mut command: Command,
    argv: Vec<OsString>,
    code: &'static str,
    what: &str,
) -> Result<Captured, Stop> {
    // The last look before the child starts: the files the guard admitted are still the same.
    admitted.verify(&server.workdir)?;
    runnel_runtime::telemetry::configure_child(&mut command);
    command.args(argv);
    match server.running.run(id, command) {
        Ended::Finished(captured) => Ok(captured),
        Ended::Cancelled => Err(Stop::Cancelled),
        Ended::NotStarted(error) => Err(Stop::Refused(Refusal::new(
            code,
            "",
            format!("{what} did not start: {}.", error.kind()),
        ))),
    }
}

fn runnel(
    server: &Server,
    id: &Value,
    admitted: &Admitted,
    argv: Vec<OsString>,
) -> Result<Captured, Stop> {
    spawn(
        server,
        id,
        admitted,
        command_for(server, &server.runnel, ChildEnvironment::Runnel),
        argv,
        RUNNEL_UNAVAILABLE,
        "The runnel executable",
    )
}

/// Runs the companion executable `companion` for request `id`. The tool checks it is offered before
/// it gets here; a missing executable is refused all the same.
fn companion_run(
    server: &Server,
    id: &Value,
    admitted: &Admitted,
    companion: Companion,
    argv: Vec<OsString>,
    pin: Option<&str>,
) -> Result<Captured, Stop> {
    let Some(program) = server.companions.get(companion) else {
        return Err(Stop::Refused(Refusal::new(
            companion::UNAVAILABLE,
            "",
            companion::install_hint(companion),
        )));
    };
    let mut command = command_for(server, program, ChildEnvironment::Companion);
    if let Some(pin) = pin {
        command.env(runnel_core::product::env::PIPELINE_CONFIG_SHA256, pin);
    }
    spawn(
        server,
        id,
        admitted,
        command,
        argv,
        companion::UNAVAILABLE,
        &format!("The {} executable", companion.name()),
    )
}

fn words(words: &[&str]) -> Vec<OsString> {
    words.iter().map(OsString::from).collect()
}

fn validate(
    server: &Server,
    _: &Arguments<'_>,
    id: &Value,
    admitted: &Admitted,
) -> Result<Reply, Stop> {
    let mut argv = words(&["validate", "--json"]);
    let project = admitted.path("serve_project");
    if project.as_os_str().is_empty() {
        argv.push(path_flag("--pipeline", admitted.pipeline()));
    } else {
        argv.push(path_flag("--serve-project", project));
    }
    let mut command = command_for(server, &server.runnel, ChildEnvironment::Probe);
    if let Some(transform) = server.companions.get(Companion::Transform) {
        command.env(runnel_core::product::env::TRANSFORM_BIN, transform);
    }
    let captured = spawn(
        server,
        id,
        admitted,
        command,
        argv,
        RUNNEL_UNAVAILABLE,
        "The runnel executable",
    )?;
    Ok(report(captured, Shape::Json))
}

fn explain(_: &Server, arguments: &Arguments<'_>, _: &Value, _: &Admitted) -> Result<Reply, Stop> {
    let code = arguments.required_text("code");
    let Some(entry) = runnel_core::diagnostic_registry::lookup(code) else {
        return Err(Stop::Refused(Refusal::new(
            ARGUMENT_INVALID,
            &pointer("code"),
            "No diagnostic code with this name is registered.",
        )));
    };
    Ok(Reply {
        body: json!({
            "output": {
                "code": entry.code,
                "summary": entry.summary,
                "action": entry.action,
            }
        }),
        is_error: false,
    })
}

/// A command that takes `--pipeline <path> --json` and reads from the source.
fn source_command(
    server: &Server,
    id: &Value,
    admitted: &Admitted,
    command: &str,
    extra: Vec<OsString>,
) -> Result<Reply, Stop> {
    let mut argv = words(&[command, "--json", "--pipeline"]);
    argv.push(admitted.pipeline().into());
    argv.extend(extra);
    Ok(report(runnel(server, id, admitted, argv)?, Shape::Json))
}

fn discover(
    server: &Server,
    _: &Arguments<'_>,
    id: &Value,
    admitted: &Admitted,
) -> Result<Reply, Stop> {
    source_command(server, id, admitted, "discover", Vec::new())
}

fn dry_run(
    server: &Server,
    arguments: &Arguments<'_>,
    id: &Value,
    admitted: &Admitted,
) -> Result<Reply, Stop> {
    let mut extra = Vec::new();
    arguments.flag("sample_pages", "--sample-pages", &mut extra);
    source_command(server, id, admitted, "dry-run", extra)
}

fn check(
    server: &Server,
    _: &Arguments<'_>,
    id: &Value,
    admitted: &Admitted,
) -> Result<Reply, Stop> {
    source_command(server, id, admitted, "check", Vec::new())
}

fn read(
    server: &Server,
    arguments: &Arguments<'_>,
    id: &Value,
    admitted: &Admitted,
) -> Result<Reply, Stop> {
    let mut argv = words(&["read", "--pipeline"]);
    argv.push(admitted.pipeline().into());
    let returned = arguments.number("max_returned_records").unwrap_or(50) as usize;
    Ok(report(
        runnel(server, id, admitted, argv)?,
        Shape::Records { returned },
    ))
}

fn pipeline_create(
    server: &Server,
    arguments: &Arguments<'_>,
    id: &Value,
    admitted: &Admitted,
) -> Result<Reply, Stop> {
    let mut argv = words(&["pipeline", "create", "--json", "--yes"]);
    argv.push(path_flag("--dir", admitted.path("dir")));
    for name in [
        "pipeline",
        "source",
        "destination",
        "source_value",
        "source_secret",
        "destination_value",
        "destination_secret",
        "stream",
        "mode",
        "write_mode",
        "force",
    ] {
        arguments.flag(name, &format!("--{}", name.replace('_', "-")), &mut argv);
    }
    let mut command = command_for(server, &server.runnel, ChildEnvironment::Probe);
    for variable in ["TMPDIR", "TMP", "TEMP"] {
        command.env(variable, admitted.path("dir"));
    }
    let captured = spawn(
        server,
        id,
        admitted,
        command,
        argv,
        RUNNEL_UNAVAILABLE,
        "The runnel executable",
    )?;
    Ok(command_report(captured))
}

fn source_describe(
    server: &Server,
    arguments: &Arguments<'_>,
    id: &Value,
    admitted: &Admitted,
) -> Result<Reply, Stop> {
    let mut argv = words(&["source", "describe"]);
    // The id is a positional value: after `--`, a text that starts with a dash is never a flag.
    argv.push("--json".into());
    argv.push(path_flag("--dir", admitted.path("dir")));
    argv.push("--".into());
    argv.push(arguments.required_text("id").into());
    Ok(report(runnel(server, id, admitted, argv)?, Shape::Json))
}

/// `runnel manifest <helper> --pipeline <pipeline>`, without `--write`
/// and without `--output`: the manifest comes back on standard output.
fn manifest_helper(
    server: &Server,
    arguments: &Arguments<'_>,
    id: &Value,
    admitted: &Admitted,
    helper: &str,
    flags: &[(&str, &str)],
) -> Result<Reply, Stop> {
    let mut argv = words(&["manifest", helper, "--pipeline"]);
    argv.push(admitted.pipeline().into());
    for (name, flag) in flags {
        arguments.flag(name, flag, &mut argv);
    }
    Ok(report(
        runnel(server, id, admitted, argv)?,
        Shape::Text("manifest"),
    ))
}

fn manifest_infer_schema(
    server: &Server,
    arguments: &Arguments<'_>,
    id: &Value,
    admitted: &Admitted,
) -> Result<Reply, Stop> {
    manifest_helper(
        server,
        arguments,
        id,
        admitted,
        "infer-schema",
        &[
            ("stream", "--stream"),
            ("max_pages", "--max-pages"),
            ("max_records", "--max-records"),
        ],
    )
}

fn manifest_detect_pagination(
    server: &Server,
    arguments: &Arguments<'_>,
    id: &Value,
    admitted: &Admitted,
) -> Result<Reply, Stop> {
    manifest_helper(
        server,
        arguments,
        id,
        admitted,
        "detect-pagination",
        &[("stream", "--stream"), ("max_requests", "--max-requests")],
    )
}

/// `runnel status` of one run, through a Pipeline document (`gcs`, `bigquery`, or `duckdb`).
fn status(
    server: &Server,
    arguments: &Arguments<'_>,
    id: &Value,
    admitted: &Admitted,
) -> Result<Reply, Stop> {
    let mut argv = words(&["status", "--json", "--pipeline"]);
    argv.push(admitted.pipeline().into());
    arguments.flag("run_id", "--run-id", &mut argv);
    arguments.flag("limit", "--limit", &mut argv);
    let command = command_for(
        server,
        &server.runnel,
        ChildEnvironment::Status { cloud: true },
    );
    let captured = spawn(
        server,
        id,
        admitted,
        command,
        argv,
        RUNNEL_UNAVAILABLE,
        "The runnel executable",
    )?;
    Ok(report(captured, Shape::Json))
}

/// `runnel state show` of one Pipeline: the committed state of its streams, with every cursor
/// value left out (`--redact-cursors` is always given), through the same read-only environment
/// as `status`.
fn state_show(
    server: &Server,
    _arguments: &Arguments<'_>,
    id: &Value,
    admitted: &Admitted,
) -> Result<Reply, Stop> {
    let mut argv = words(&["state", "show", "--json", "--redact-cursors", "--pipeline"]);
    argv.push(admitted.pipeline().into());
    let command = command_for(
        server,
        &server.runnel,
        ChildEnvironment::Status { cloud: true },
    );
    let captured = spawn(
        server,
        id,
        admitted,
        command,
        argv,
        RUNNEL_UNAVAILABLE,
        "The runnel executable",
    )?;
    Ok(report(captured, Shape::Json))
}

fn run(
    server: &Server,
    arguments: &Arguments<'_>,
    id: &Value,
    admitted: &Admitted,
) -> Result<Reply, Stop> {
    // `--quiet` keeps the progress events of the run out of the result; errors still come.
    let mut argv = words(&["run", "--json", "--quiet", "--pipeline"]);
    argv.push(admitted.pipeline().into());
    arguments.flag("max_runs", "--max-runs", &mut argv);
    arguments.flag("idempotency_key", "--idempotency-key", &mut argv);
    Ok(report(runnel(server, id, admitted, argv)?, Shape::Json))
}

/// `runnel state reset` of one stream. The command asks for the stream twice; the guard has
/// already checked `confirm`, so the stream is repeated here for the command's own check.
fn state_reset(
    server: &Server,
    arguments: &Arguments<'_>,
    id: &Value,
    admitted: &Admitted,
) -> Result<Reply, Stop> {
    let mut argv = words(&["state", "reset", "--pipeline"]);
    argv.push(admitted.pipeline().into());
    arguments.flag("stream", "--stream-key", &mut argv);
    arguments.flag("stream", "--confirm", &mut argv);
    Ok(report(
        runnel(server, id, admitted, argv)?,
        Shape::Text("output"),
    ))
}

/// `runnel-transform run` of the `transform` block of a Pipeline. Runnel Transform reads a `view` or `files` source and
/// writes a `gcs` or `local` destination; the pipeline's documents are confined as for a companion.
fn transform_run(
    server: &Server,
    arguments: &Arguments<'_>,
    id: &Value,
    admitted: &Admitted,
) -> Result<Reply, Stop> {
    let mut argv = words(&["run", "--json", "--quiet", "--pipeline"]);
    argv.push(admitted.pipeline().into());
    arguments.flag("stage", "--stage", &mut argv);
    arguments.flag("max_runs", "--max-runs", &mut argv);
    arguments.flag("idempotency_key", "--idempotency-key", &mut argv);
    Ok(report(
        companion_run(server, id, admitted, Companion::Transform, argv, None)?,
        Shape::Json,
    ))
}

/// `runnel-enrich run` of the `enrich` block of a Pipeline. The operator must have approved the
/// Pipeline's digest and the model endpoint must be allowed before Runnel Enrich starts: see
/// [`check_enrich_pipeline`]. The token limits are Runnel Enrich's own, for every caller.
fn enrich_run(
    server: &Server,
    arguments: &Arguments<'_>,
    id: &Value,
    admitted: &Admitted,
) -> Result<Reply, Stop> {
    let path = admitted.pipeline();
    let pinned = approved_enrich(server, path)?;
    let mut argv = words(&["run", "--json", "--quiet", "--pipeline"]);
    argv.push(path.into());
    arguments.flag("stage", "--stage", &mut argv);
    arguments.flag("max_runs", "--max-runs", &mut argv);
    arguments.flag("idempotency_key", "--idempotency-key", &mut argv);
    arguments.flag("backfill", "--backfill", &mut argv);
    Ok(report(
        companion_run(server, id, admitted, Companion::Enrich, argv, Some(&pinned))?,
        Shape::Json,
    ))
}

fn approved_enrich(server: &Server, path: &Path) -> Result<String, Stop> {
    let pin = server.environment.iter().find_map(|(name, value)| {
        (name == runnel_core::product::env::ENRICH_MCP_PIPELINE_SHA256)
            .then_some(value)
            .and_then(|value| value.to_str())
    });
    check_enrich_pipeline(path, &pointer("pipeline"), pin)
}

fn command_report(captured: Captured) -> Reply {
    let mut reply = report(captured, Shape::Json);
    let known = |code: &str| {
        runnel_core::product::diagnostic::has_prefix(code)
            && runnel_core::diagnostic_registry::lookup(code).is_some()
    };
    // The code of a failure is on standard error as a diagnostic, or in the error object of
    // standard output, which the tool returns as `output` (CHANGELOG 0.1.0-rc.3, Breaking).
    let on_stderr = reply.body["diagnostics"].as_array().is_some_and(|items| {
        items
            .iter()
            .any(|item| item["code"].as_str().is_some_and(known))
    });
    if reply.is_error && !on_stderr && !output_codes(&reply.body).into_iter().any(known) {
        let diagnostic = json!({
            "code": "RNL-MCP-COMMAND-FAILED",
            "message": "The command failed. Read its output and messages for details.",
        });
        if let Some(items) = reply.body["diagnostics"].as_array_mut() {
            items.push(diagnostic);
        } else {
            reply.body["diagnostics"] = json!([diagnostic]);
        }
    }
    reply
}

/// Check the budget and the operator-approved digest against the same Pipeline bytes.
fn check_enrich_pipeline(path: &Path, argument: &str, pin: Option<&str>) -> Result<String, Stop> {
    use std::io::Read;

    let invalid = || {
        Refusal::new(
            ARGUMENT_INVALID,
            argument,
            "The Runnel Enrich Pipeline document cannot be read or parsed.",
        )
    };
    let mut bytes = Vec::new();
    std::fs::File::open(path)
        .and_then(|file| file.take(16 * 1024 * 1024 + 1).read_to_end(&mut bytes))
        .map_err(|_| invalid())?;
    let document = runnel_core::transform::pipeline_document(&bytes).ok_or_else(invalid)?;
    companion::check_enrich(&document, argument)?;
    let digest = runnel_core::digest::sha256_hex(&bytes);
    if !pin.is_some_and(|pin| pin.eq_ignore_ascii_case(&digest)) {
        return Err(Refusal::new(
            ARGUMENT_INVALID,
            argument,
            "The Runnel Enrich Pipeline must match the operator-approved RUNNEL_ENRICH_MCP_PIPELINE_SHA256 digest. The Pipeline sets the model pricing used to estimate spend.",
        ).into());
    }
    Ok(digest)
}

/// The options of `pipeline add`, as the arguments of the tool name them: the name without `--`
/// and with `_` for `-`.
const PIPELINE_ADD_OPTIONS: &[&str] = &[
    "with",
    "transform_stage",
    "transform_input",
    "transform_table",
    "transform_key",
    "enrich_stage",
    "enrich_stream",
    "enrich_input",
    "enrich_taxonomy",
    "enrich_operation",
    "enrich_table",
    "enrich_key",
    "enrich_model",
    "enrich_max_tokens",
    "enrich_period",
    "enrich_max_input_tokens_per_item",
    "enrich_max_output_tokens_per_item",
    "enrich_pricing",
];

/// `runnel pipeline add`: one stage inserted into a Pipeline document of the working
/// directory. The command writes only that document and, for a Runnel Transform stage, starter SQL files
/// named after its tables beside it. The taxonomy file it reads is confined here, because the
/// command resolves it from the Pipeline's directory.
fn pipeline_add(
    server: &Server,
    arguments: &Arguments<'_>,
    id: &Value,
    admitted: &Admitted,
) -> Result<Reply, Stop> {
    let path = admitted.pipeline();
    if let Some(taxonomy) = arguments.text("enrich_taxonomy") {
        let directory = path.parent().unwrap_or(server.workdir.root());
        server
            .workdir
            .inside(directory, taxonomy, &pointer("enrich_taxonomy"))?;
    }
    let mut argv = words(&["--json", "pipeline", "add", "--pipeline"]);
    argv.push(path.into());
    for name in PIPELINE_ADD_OPTIONS {
        arguments.flag(name, &format!("--{}", name.replace('_', "-")), &mut argv);
    }
    Ok(report(runnel(server, id, admitted, argv)?, Shape::Json))
}

#[cfg(test)]
mod tests {
    use super::manifest::manifest_with_report;
    use super::refusal::{REFUSAL_CODES, REFUSED_OTHER, refusal_label};
    use super::*;

    #[test]
    fn a_span_names_the_effective_effect_of_a_conditional_tool() {
        let tool = |name| TOOLS.iter().find(|tool| tool.name == name);
        let arguments = |value: Value| value.as_object().unwrap().clone();
        assert_eq!(span_effect(tool("ops_gc"), &arguments(json!({}))), "none");
        assert_eq!(
            span_effect(tool("ops_gc"), &arguments(json!({"delete": true}))),
            "gc"
        );
        assert_eq!(span_effect(None, &arguments(json!({}))), "unknown");
    }

    #[test]
    fn child_environments_exclude_unrelated_source_credentials() {
        let credential = OsStr::new("SOURCE_API_TOKEN");
        assert!(ChildEnvironment::Runnel.allows(credential));
        assert!(!ChildEnvironment::Companion.allows(credential));
        assert!(!ChildEnvironment::Status { cloud: true }.allows(credential));
        assert!(!ChildEnvironment::Probe.allows(credential));
        let adc = OsStr::new("GOOGLE_APPLICATION_CREDENTIALS");
        assert!(ChildEnvironment::Companion.allows(adc));
        assert!(ChildEnvironment::Status { cloud: true }.allows(adc));
        assert!(!ChildEnvironment::Status { cloud: false }.allows(adc));
        assert!(!ChildEnvironment::Probe.allows(adc));
        assert!(
            !ChildEnvironment::Companion
                .allows(OsStr::new("GOOGLE_EXTERNAL_ACCOUNT_ALLOW_EXECUTABLES"))
        );
        for name in [
            "RUNNEL_TOKEN_LIMIT",
            "RUNNEL_TOKEN_LIMIT_PERIOD",
            "RUNNEL_TOKEN_LEDGER",
        ] {
            assert!(
                ChildEnvironment::Companion.allows(OsStr::new(name)),
                "{name}"
            );
            assert!(!ChildEnvironment::Probe.allows(OsStr::new(name)), "{name}");
        }
    }

    fn captured(exit_code: i32, stdout: &str, stderr: &str) -> Captured {
        Captured {
            exit_code: Some(exit_code),
            stdout: stdout.as_bytes().to_vec(),
            stderr: stderr.as_bytes().to_vec(),
            stdout_cut: false,
            stderr_cut: false,
            timed_out: false,
        }
    }

    #[test]
    fn a_telemetry_warning_before_the_report_does_not_replace_it() {
        let warning =
            r#"{"severity":"WARNING","level":"WARN","message":"runnel_telemetry_exporter_failed"}"#;
        let created = r#"{"status":"ok","id":"orders-api","streams":2,"auth":"bearer","secrets":["api_token"]}"#;
        for stderr in [
            format!("{warning}\n{created}"),
            format!("{created}\n{warning}"),
            format!("{warning}\n{warning}\n{created}"),
        ] {
            let reply = manifest_with_report(captured(0, "kind: manifest\n", &stderr));
            assert_eq!(reply.body["report"]["status"], "ok", "{stderr}");
            assert_eq!(reply.body["report"]["id"], "orders-api", "{stderr}");
            assert_eq!(reply.body["report"]["streams"], 2, "{stderr}");
            assert_eq!(reply.body["report"]["secrets"], json!(["api_token"]));
            // The warning is kept, apart from the report.
            let events = reply.body["events"].as_array().expect("the warning stays");
            assert!(events.iter().all(|event| event["severity"] == "WARNING"));
        }
        // Without a report there is none: a warning alone is never taken for it.
        let reply = manifest_with_report(captured(0, "kind: manifest\n", warning));
        assert!(reply.body.get("report").is_none(), "{}", reply.body);
        assert_eq!(reply.body["events"][0]["severity"], "WARNING");
    }

    #[test]
    fn only_the_stream_cut_at_the_cap_loses_its_partial_line() {
        let mut output = captured(0, "partial credential", r#"{"code":"diagnostic"}"#);
        output.stdout_cut = true;
        let reply = report(output, Shape::Json);
        assert!(reply.body.get("output").is_none());
        assert_eq!(reply.body["diagnostics"][0]["code"], "diagnostic");

        let mut output = captured(0, r#"{"status":"ok"}"#, "partial credential");
        output.stderr_cut = true;
        let reply = report(output, Shape::Json);
        assert_eq!(reply.body["output"]["status"], "ok");
        assert!(reply.body.get("messages").is_none());
    }

    #[test]
    fn a_refused_validation_keeps_each_diagnostic_and_its_path() {
        let reply = report(
            captured(
                2,
                "",
                "[{\"code\":\"RNL-SYNC-MODE-INVALID\",\"document\":\"pipeline\",\"path\":\"/streams/0/sync_mode\",\"message\":\"m\"}]\n",
            ),
            Shape::Json,
        );
        assert!(reply.is_error);
        assert_eq!(reply.body["exit_code"], 2);
        assert_eq!(
            reply.body["diagnostics"][0]["code"],
            "RNL-SYNC-MODE-INVALID"
        );
        assert_eq!(reply.body["diagnostics"][0]["path"], "/streams/0/sync_mode");
        assert!(reply.body.get("output").is_none());
    }

    #[test]
    fn text_on_standard_error_is_a_message_or_a_coded_diagnostic() {
        let reply = report(
            captured(
                2,
                "",
                "Warning: plain HTTP is enabled.\n  Insecure host: 127.0.0.1:1\nRNL-RUN-BUDGET\nRNL-MANIFEST-INVALID: stream 'a' is wrong.\n{\"code\":\"RNL-SOURCE-HTTP\"}\n{\"event\":\"runnel_run_progress\",\"error_code\":null}\n",
            ),
            Shape::Json,
        );
        let codes: Vec<&str> = reply.body["diagnostics"]
            .as_array()
            .unwrap()
            .iter()
            .map(|diagnostic| diagnostic["code"].as_str().unwrap())
            .collect();
        assert_eq!(
            codes,
            ["RNL-RUN-BUDGET", "RNL-MANIFEST-INVALID", "RNL-SOURCE-HTTP"]
        );
        assert_eq!(reply.body["messages"].as_array().unwrap().len(), 2);
        assert_eq!(reply.body["events"][0]["event"], "runnel_run_progress");
    }

    #[test]
    fn read_lines_become_records_and_state_and_the_count_is_of_all() {
        let stdout = "{\"record\":{\"stream\":\"items\",\"data\":{\"id\":1}}}\n{\"record\":{\"stream\":\"items\",\"data\":{\"id\":2}}}\n{\"state\":{\"streams\":{}}}\n";
        let reply = report(captured(0, stdout, ""), Shape::Records { returned: 1 });
        assert!(!reply.is_error);
        assert_eq!(reply.body["records_read"], 2);
        assert_eq!(reply.body["records"].as_array().unwrap().len(), 1);
        assert_eq!(reply.body["records"][0]["data"]["id"], 1);
        assert_eq!(reply.body["state"], json!({"streams": {}}));
    }

    #[test]
    fn a_cut_output_drops_its_partial_line_and_says_so() {
        let mut cut = captured(0, "{\"record\":{\"data\":1}}\n{\"record\":{\"da", "");
        cut.stdout_cut = true;
        let reply = report(cut, Shape::Records { returned: 10 });
        assert_eq!(reply.body["records_read"], 1);
        assert_eq!(reply.body["truncated"], true);
    }

    #[test]
    fn every_tool_has_a_closed_schema_and_unknown_arguments_are_refused() {
        for tool in TOOLS {
            let schema = input_schema(tool);
            assert_eq!(schema["additionalProperties"], false, "{}", tool.name);
            let mut arguments = Map::new();
            arguments.insert("no_such_argument".to_owned(), json!(1));
            let refusal = Arguments::checked(tool, &arguments).err().unwrap();
            assert_eq!(refusal.code, ARGUMENT_INVALID, "{}", tool.name);
            assert_eq!(refusal.path, "/arguments/no_such_argument");
        }
    }

    #[test]
    fn arguments_are_checked_for_presence_type_and_range() {
        let tool = TOOLS.iter().find(|tool| tool.name == "dry_run").unwrap();
        let check = |value: Value| {
            let arguments = value.as_object().unwrap().clone();
            Arguments::checked(tool, &arguments)
                .map(|_| ())
                .map_err(|refusal| refusal.path)
        };
        assert_eq!(check(json!({"pipeline": "c.yaml"})), Ok(()));
        assert_eq!(
            check(json!({"pipeline": "c.yaml", "sample_pages": 10})),
            Ok(())
        );
        assert_eq!(check(json!({})), Err("/arguments/pipeline".to_owned()));
        assert_eq!(
            check(json!({"pipeline": 7})),
            Err("/arguments/pipeline".to_owned())
        );
        for pages in [json!(0), json!(11), json!("2"), json!(-1), json!(1.5)] {
            assert_eq!(
                check(json!({"pipeline": "c.yaml", "sample_pages": pages})),
                Err("/arguments/sample_pages".to_owned())
            );
        }
    }

    #[test]
    fn an_optional_value_is_passed_in_the_form_that_cannot_be_a_flag() {
        let arguments = json!({"stream": "--write", "max_pages": 4});
        let arguments = Arguments(arguments.as_object().unwrap());
        let mut argv = Vec::new();
        arguments.flag("stream", "--stream", &mut argv);
        arguments.flag("max_pages", "--max-pages", &mut argv);
        arguments.flag("absent", "--absent", &mut argv);
        assert_eq!(argv, words(&["--stream=--write", "--max-pages=4"]));
    }

    /// The commands of the four help trees that have no tool, each with the reason that
    /// `docs/operations/mcp.md` gives in its row, `None. <reason>`. A command has a tool or an
    /// entry here. A new command with neither fails
    /// `every_golden_command_has_one_tool_or_an_exclusion`, and so does an entry for a command
    /// that has a tool or that no tree lists.
    const EXCLUDED: &[(&str, &str)] = &[
        (
            "runnel completions",
            "Shell setup is performed outside MCP.",
        ),
        (
            "runnel serve",
            "This is a long-lived HTTP service with its own clients.",
        ),
        (
            "runnel serve-token-digest",
            "This is an offline helper that reads a token from standard input, and the token must not pass through the agent.",
        ),
        (
            "runnel-transform serve",
            "This is a long-lived service triggered by upstream commits.",
        ),
        (
            "runnel-transform completions",
            "Shell setup is performed outside MCP.",
        ),
        (
            "runnel-enrich eval",
            "It calls models and spends tokens, and its labelled set holds data the agent should not hand over: run it from a shell.",
        ),
        (
            "runnel-enrich ledger release",
            "The installation-wide ledger can release reservations still held by live runs. The operator verifies the run has stopped before releasing its reservations from a shell.",
        ),
        (
            "runnel-enrich completions",
            "Shell setup is performed outside MCP.",
        ),
        (
            "runnel-ops completions",
            "Shell setup is performed outside MCP.",
        ),
    ];

    /// The leaf commands of `runnel`, `runnel-transform`, `runnel-enrich` and `runnel-ops` against
    /// the catalog and the table of `docs/operations/mcp.md`, in both directions.
    ///
    /// The binaries are crates of their own with no library, so the server cannot call their
    /// `Cli::command()`. It reads the four `help --json` goldens instead. Each binary's own help
    /// test compares its real `help --json` (the walk of its clap tree, hidden commands left out)
    /// with its golden, so a command added to a tree changes the golden, and the golden then
    /// reaches this test. The chain is a gap in a build that turns off the golden comparison
    /// (`runnel`: `iceberg-rest`; `runnel-ops`: `gcs` with `http`).
    #[test]
    fn every_golden_command_has_one_tool_or_an_exclusion() {
        let trees = [
            include_str!("../../cli/tests/fixtures/help/runnel-help.golden.json"),
            include_str!("../../../transform/cli/tests/fixtures/help/transform-help.golden.json"),
            include_str!("../../../enrich/cli/tests/fixtures/help/enrich-help.golden.json"),
            include_str!("../../ops/tests/fixtures/help/runnel-ops-help.golden.json"),
        ];
        let doc = include_str!("../../../docs/operations/mcp.md");
        let mut rows = std::collections::BTreeMap::new();
        let table = doc
            .lines()
            .skip_while(|line| !line.starts_with("| Command path |"))
            .skip(2)
            .take_while(|line| line.starts_with('|'));
        for line in table {
            let mut fields = line.trim_matches('|').split('|').map(str::trim);
            let path = fields.next().unwrap().trim_matches('`');
            let entry = fields.next().unwrap();
            assert!(
                rows.insert(path, entry).is_none(),
                "duplicate command {path}"
            );
        }
        let mut tools = std::collections::BTreeSet::new();
        let mut excluded = std::collections::BTreeSet::new();
        for golden in trees {
            let tree: Value = serde_json::from_str(golden).unwrap();
            let binary = tree["binary"].as_str().unwrap();
            for entry in tree["commands"].as_array().unwrap() {
                let path: Vec<&str> = entry["path"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|word| word.as_str().unwrap())
                    .collect();
                let command = format!("{binary} {}", path.join(" "));
                let row = rows
                    .remove(command.as_str())
                    .unwrap_or_else(|| panic!("{command} is missing from docs/operations/mcp.md"));
                let verb = path.join("_").replace('-', "_");
                let (prefix, companion) = match binary {
                    "runnel" => ("", None),
                    "runnel-transform" => ("transform_", Some(Companion::Transform)),
                    "runnel-enrich" => ("enrich_", Some(Companion::Enrich)),
                    "runnel-ops" => ("ops_", Some(Companion::Ops)),
                    _ => panic!("unexpected binary {binary}"),
                };
                let expected = format!("{prefix}{verb}");
                let matching: Vec<_> = TOOLS.iter().filter(|tool| tool.name == expected).collect();
                if let Some(&(_, reason)) = EXCLUDED.iter().find(|entry| entry.0 == command) {
                    assert!(
                        matching.is_empty(),
                        "{command} has the tool {expected} and an entry in EXCLUDED: drop one"
                    );
                    assert!(
                        reason.ends_with('.') && reason.len() > 10,
                        "{command} needs a reason"
                    );
                    assert_eq!(
                        row,
                        format!("None. {reason}").as_str(),
                        "the row of {command} in docs/operations/mcp.md is not its entry in EXCLUDED"
                    );
                    assert!(excluded.insert(command.clone()), "{command}");
                    continue;
                }
                assert_eq!(
                    matching.len(),
                    1,
                    "{command} has no tool named {expected} and no entry in EXCLUDED"
                );
                assert_eq!(row.trim_matches('`'), expected, "{command}");
                assert_eq!(matching[0].companion, companion, "{command}");
                assert!(tools.insert(matching[0].name), "{command}");
                if let Some(feature) = entry["feature"].as_str() {
                    assert!(
                        FEATURE_COMMANDS.contains(&(matching[0].name, &path, companion, feature)),
                        "{command}"
                    );
                }
            }
        }
        assert!(rows.is_empty(), "obsolete command rows: {rows:?}");
        let listed: std::collections::BTreeSet<String> =
            EXCLUDED.iter().map(|entry| entry.0.to_owned()).collect();
        assert_eq!(listed.len(), EXCLUDED.len(), "a command is excluded twice");
        assert_eq!(
            listed, excluded,
            "an entry of EXCLUDED names a command that no help tree lists"
        );
        assert_eq!(
            tools.len(),
            TOOLS.len(),
            "a tool of the catalog mirrors no command of a help tree"
        );
    }

    #[test]
    fn ops_migrate_is_destructive_unless_it_is_a_dry_run() {
        let tool = TOOLS
            .iter()
            .find(|tool| tool.name == "ops_migrate")
            .unwrap();
        assert_eq!(tool.companion, Some(Companion::Ops));
        assert!(tool.class.is_destructive());
        let arguments = |value: Value| value.as_object().unwrap().clone();
        for destructive in [
            json!({}),
            json!({"dry_run": false}),
            // Only the boolean `true` is a dry run; the argument check refuses the text.
            json!({"dry_run": "true"}),
        ] {
            let class = tool.class_for(&arguments(destructive));
            assert!(class.is_destructive());
            assert_eq!(class.effect(), "migrate");
        }
        let dry = arguments(json!({"dry_run": true}));
        assert!(!tool.class_for(&dry).has_effect());
        assert_eq!(span_effect(Some(tool), &dry), "none");
        assert_eq!(span_effect(Some(tool), &arguments(json!({}))), "migrate");

        let schema = input_schema(tool);
        assert_eq!(schema["required"], json!(["pipeline"]));
        assert_eq!(schema["properties"].as_object().unwrap().len(), 4);
        for name in ["pipeline", "dry_run", "timeout_seconds", "confirm"] {
            assert!(schema["properties"].get(name).is_some(), "{name}");
        }
        assert_eq!(schema["properties"]["dry_run"]["type"], "boolean");
        assert_eq!(schema["properties"]["timeout_seconds"]["minimum"], 1);
        assert_eq!(schema["properties"]["timeout_seconds"]["maximum"], 900);

        let check = |value: Value| {
            let arguments = value.as_object().unwrap().clone();
            Arguments::checked(tool, &arguments)
                .map(|_| ())
                .map_err(|refusal| refusal.path)
        };
        assert_eq!(check(json!({"pipeline": "c.yaml"})), Ok(()));
        assert_eq!(
            check(json!({"pipeline": "c.yaml", "dry_run": true, "timeout_seconds": 900})),
            Ok(())
        );
        assert_eq!(
            check(json!({"pipeline": "c.yaml", "confirm": "c:migrate", "timeout_seconds": 1})),
            Ok(())
        );
        assert_eq!(check(json!({})), Err("/arguments/pipeline".to_owned()));
        assert_eq!(
            check(json!({"pipeline": "c.yaml", "dry_run": "yes"})),
            Err("/arguments/dry_run".to_owned())
        );
        for seconds in [json!(0), json!(901), json!("5"), json!(-1), json!(1.5)] {
            assert_eq!(
                check(json!({"pipeline": "c.yaml", "timeout_seconds": seconds})),
                Err("/arguments/timeout_seconds".to_owned())
            );
        }
        assert_eq!(
            check(json!({"pipeline": "c.yaml", "stream": "items"})),
            Err("/arguments/stream".to_owned())
        );
    }

    #[test]
    fn run_takes_max_runs_from_one_to_one_thousand() {
        let tool = TOOLS.iter().find(|tool| tool.name == "run").unwrap();
        let check = |value: Value| {
            let arguments = value.as_object().unwrap().clone();
            Arguments::checked(tool, &arguments)
                .map(|_| ())
                .map_err(|refusal| refusal.path)
        };
        assert_eq!(check(json!({"pipeline": "c.yaml"})), Ok(()));
        for runs in [json!(1), json!(1000)] {
            assert_eq!(
                check(json!({"pipeline": "c.yaml", "max_runs": runs})),
                Ok(())
            );
        }
        for runs in [json!(0), json!(1001), json!("2"), json!(-1), json!(1.5)] {
            assert_eq!(
                check(json!({"pipeline": "c.yaml", "max_runs": runs})),
                Err("/arguments/max_runs".to_owned())
            );
        }
        let schema = input_schema(tool);
        assert_eq!(schema["required"], json!(["pipeline"]));
        assert_eq!(schema["properties"]["max_runs"]["minimum"], 1);
        assert_eq!(schema["properties"]["max_runs"]["maximum"], 1000);
        // The tool kept its other argument and its class.
        assert!(schema["properties"].get("idempotency_key").is_some());
        assert_eq!(tool.class.effect(), "writes_destination");
    }

    #[test]
    fn status_takes_a_pipeline_with_a_run_id_or_a_limit_only() {
        let tool = TOOLS.iter().find(|tool| tool.name == "status").unwrap();
        for valid in [
            json!({"pipeline": "c.yaml", "run_id": "r"}),
            json!({"pipeline": "c.yaml"}),
            json!({"pipeline": "c.yaml", "limit": 20}),
        ] {
            assert!(Arguments::checked(tool, valid.as_object().unwrap()).is_ok());
        }
        for rejected in [
            json!({"run_id": "r"}),
            json!({"pipeline": "c.yaml", "limit": 0}),
            json!({"pipeline": "c.yaml", "limit": 101}),
            json!({"pipeline_id": "c", "run_id": "r", "pipeline": "c.yaml"}),
            json!({"run_id": "r", "database": "d.duckdb"}),
        ] {
            let err = Arguments::checked(tool, rejected.as_object().unwrap())
                .err()
                .unwrap();
            assert_eq!(err.code, ARGUMENT_INVALID, "{rejected}");
        }
        let schema = input_schema(tool);
        assert!(schema.get("oneOf").is_none());
        assert_eq!(schema["required"], json!(["pipeline"]));
        assert_eq!(schema["properties"]["limit"]["maximum"], 100);
    }

    #[test]
    fn state_show_takes_a_pipeline_only_and_reads() {
        let tool = TOOLS.iter().find(|tool| tool.name == "state_show").unwrap();
        assert!(!tool.class.has_effect());
        let schema = input_schema(tool);
        assert_eq!(schema["required"], json!(["pipeline"]));
        assert_eq!(schema["properties"].as_object().unwrap().len(), 1);
        for rejected in [
            json!({}),
            json!({"pipeline": "c.yaml", "redact_cursors": false}),
        ] {
            let err = Arguments::checked(tool, rejected.as_object().unwrap())
                .err()
                .unwrap();
            assert_eq!(err.code, ARGUMENT_INVALID, "{rejected}");
        }
    }

    #[test]
    fn pipeline_add_writes_files_and_gives_a_repeated_option_once_for_each_item() {
        let tool = TOOLS
            .iter()
            .find(|tool| tool.name == "pipeline_add")
            .unwrap();
        assert_eq!(tool.class.effect(), "writes_files");
        assert!(tool.class.has_effect() && !tool.network);
        let schema = input_schema(tool);
        assert_eq!(schema["required"], json!(["pipeline", "with"]));
        assert_eq!(schema["properties"]["transform_input"]["type"], "array");
        // Every option of the command but `--pipeline` is an argument of the same name.
        for name in PIPELINE_ADD_OPTIONS {
            assert!(schema["properties"].get(*name).is_some(), "{name}");
        }
        assert_eq!(
            schema["properties"].as_object().unwrap().len(),
            PIPELINE_ADD_OPTIONS.len() + 1
        );
        let given = json!({
            "pipeline": "c.yaml",
            "with": "transform",
            "transform_input": ["items", "other:orders=other_orders"],
        });
        let arguments = Arguments::checked(tool, given.as_object().unwrap())
            .ok()
            .unwrap();
        let mut argv = Vec::new();
        arguments.flag("transform_input", "--transform-input", &mut argv);
        assert_eq!(
            argv,
            [
                "--transform-input=items",
                "--transform-input=other:orders=other_orders"
            ]
        );
        for wrong in [json!("items"), json!([]), json!([""]), json!([1])] {
            let given =
                json!({"pipeline": "c.yaml", "with": "transform", "transform_input": wrong});
            assert!(
                Arguments::checked(tool, given.as_object().unwrap()).is_err(),
                "{wrong}"
            );
        }
    }

    #[test]
    fn enrich_run_has_no_default_that_spends() {
        let tool = TOOLS.iter().find(|tool| tool.name == "enrich_run").unwrap();
        let schema = input_schema(tool);
        assert_eq!(schema["required"], json!(["pipeline", "max_runs"]));
        assert!(schema["properties"]["max_runs"].get("default").is_none());
        assert!(
            tool.description
                .contains("No argument has a default that spends")
        );
        let transform = TOOLS
            .iter()
            .find(|tool| tool.name == "transform_run")
            .unwrap();
        assert_eq!(input_schema(transform)["required"], json!(["pipeline"]));
    }

    #[test]
    fn enrich_reads_a_pipeline_and_refuses_one_it_cannot_read_or_that_changed_after_approval() {
        let dir = std::env::temp_dir().join(format!("runnel-mcp-budget-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let capped = dir.join("capped.yaml");
        std::fs::write(
            &capped,
            "kind: pipeline\nenrich:\n  capped:\n    budget:\n      max_tokens: 1000000\n",
        )
        .unwrap();
        let uncapped = dir.join("uncapped.yaml");
        std::fs::write(
            &uncapped,
            "kind: pipeline\nenrich:\n  uncapped:\n    model: {}\n",
        )
        .unwrap();
        let broken = dir.join("broken.yaml");
        std::fs::write(&broken, "kind: [\n").unwrap();
        let pin = runnel_core::digest::sha256_hex(std::fs::read(&capped).unwrap());
        assert!(check_enrich_pipeline(&capped, "/a", Some(&pin)).is_ok());
        assert!(check_enrich_pipeline(&capped, "/a", None).is_err());
        // Runnel Enrich, not this server, refuses a block with no token total.
        let uncapped_pin = runnel_core::digest::sha256_hex(std::fs::read(&uncapped).unwrap());
        assert!(check_enrich_pipeline(&uncapped, "/a", Some(&uncapped_pin)).is_ok());
        assert!(check_enrich_pipeline(&broken, "/a", Some(&pin)).is_err());

        let mut changed = std::fs::read_to_string(&capped).unwrap();
        changed.push_str("    model:\n      pricing: {input_text: 0, input_audio: 0, output: 0}\n");
        std::fs::write(&capped, changed).unwrap();
        assert!(check_enrich_pipeline(&capped, "/a", Some(&pin)).is_err());
        let _ = std::fs::remove_dir_all(&dir);
    }

    fn plain_server() -> Server {
        Server {
            workdir: Workdir::open(&std::env::temp_dir()).unwrap(),
            allow_effects: false,
            runnel: "/nonexistent/runnel".into(),
            companions: Executables::default(),
            feature_commands: Default::default(),
            environment: Vec::new(),
            mask: Mask::new(&[]),
            running: Arc::new(Running::default()),
            policy: Policy::open(),
            audit: None,
        }
    }

    #[test]
    fn a_refusal_label_is_a_listed_code_or_other() {
        for code in REFUSAL_CODES {
            assert_eq!(refusal_label(code), code);
            assert!(code.starts_with("RNL-"), "{code}");
        }
        let unique: std::collections::BTreeSet<_> = REFUSAL_CODES.iter().collect();
        assert_eq!(unique.len(), REFUSAL_CODES.len());
        // A code that is not listed, and a value a caller could shape, is one bounded label.
        assert_eq!(refusal_label("RNL-MCP-NEW-CODE"), REFUSED_OTHER);
        assert_eq!(refusal_label("/tmp/secret/path"), REFUSED_OTHER);
        assert_eq!(refusal_label(""), REFUSED_OTHER);
    }

    #[test]
    fn a_dispatched_call_reports_its_refusal_label() {
        let server = plain_server();
        let arguments = Map::new();
        let id = json!(1);
        // No tool has the name: not a refusal reply, and its own label.
        let (called, label) = dispatch(&server, "no_such_tool", &arguments, &id);
        assert!(matches!(called, Called::Unknown));
        assert_eq!(label, UNKNOWN_TOOL);
        // A tool with an effect on a server without `--allow-effects`.
        let (called, label) = dispatch(&server, "run", &arguments, &id);
        let Called::Reply(reply) = called else {
            panic!("a refusal is a reply")
        };
        assert!(reply.is_error);
        assert_eq!(label, EFFECTS_DISABLED);
        // A tool with no effect and no value for its required `code`: the argument refusal.
        let (called, label) = dispatch(&server, "explain", &arguments, &id);
        let Called::Reply(reply) = called else {
            panic!("a refusal is a reply")
        };
        assert!(reply.is_error);
        assert_eq!(label, ARGUMENT_INVALID);
    }

    #[test]
    fn the_state_reset_text_names_every_destination_type_its_guard_admits() {
        // The guard of `state_reset` is `Use::Destination`: it takes no type out, so a `local`
        // store is admitted, and the text says so beside `gcs` and `bigquery`.
        let tool = TOOLS
            .iter()
            .find(|tool| tool.name == "state_reset")
            .expect("the tool is in the catalog");
        for name in ["`gcs`", "`local`", "`bigquery`"] {
            assert!(tool.description.contains(name), "{name}");
        }
    }

    #[test]
    fn a_malformed_request_is_a_failed_call_that_runs_nothing() {
        let server = plain_server();
        let id = json!(1);
        let called = call(&server, Err("`name` is required."), &id);
        assert!(matches!(called, Called::Invalid("`name` is required.")));
        let called = call(&server, Err("`arguments` is an object."), &id);
        assert!(matches!(
            called,
            Called::Invalid("`arguments` is an object.")
        ));
        // A well-formed request is dispatched as before.
        let arguments = Map::new();
        let called = call(&server, Ok(("no_such_tool", &arguments)), &id);
        assert!(matches!(called, Called::Unknown));
    }

    #[test]
    fn a_refusal_carries_its_code_to_the_label_not_its_message() {
        let (called, label) = refuse(Refusal::new(
            guard::NOT_ALLOWED,
            "/etc/passwd",
            "The path /etc/passwd is not allowed.",
        ));
        assert_eq!(label, guard::NOT_ALLOWED);
        let Called::Reply(reply) = called else {
            panic!("a refusal is a reply")
        };
        assert_eq!(reply.body["diagnostics"][0]["code"], guard::NOT_ALLOWED);
        let (_, other) = refuse(Refusal::new("RNL-MCP-NEW-CODE", "", "x"));
        assert_eq!(other, REFUSED_OTHER);
    }
}

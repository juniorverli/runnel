//! The `runnel-mcp` binary: a Model Context Protocol server over stdio that offers the read and
//! validation commands of `runnel` as tools, so an AI agent can write, validate and test a
//! pipeline. It runs the `runnel` executable for every command and holds no extraction or
//! validation logic. See docs/operations/mcp.md.
mod audit;
mod child;
mod companion;
mod confine;
mod guard;
mod prompts;
mod protocol;
mod redact;
mod report;
mod resources;
mod start_failure;
mod tools;

use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::Arc;

use clap::{CommandFactory, Parser, Subcommand};
use runnel_runtime::exit::{EXIT_FAILURE, EXIT_NOT_STARTED, EXIT_SUCCESS};

use audit::Audit;
use companion::{Companion, Executables};
use confine::Workdir;
use guard::Policy;
use redact::{MIN_SECRET_BYTES, Mask};
use tools::{ChildEnvironment, RUNNEL_UNAVAILABLE, Server};

const WORKDIR_INVALID: &str = "RNL-MCP-WORKDIR-INVALID";
const SECRET_UNMASKABLE: &str = "RNL-MCP-SECRET-UNMASKABLE";
const AUDIT_LOG_REQUIRED: &str = "RNL-MCP-AUDIT-LOG-REQUIRED";
const AUDIT_LOG_UNWRITABLE: &str = "RNL-MCP-AUDIT-LOG-UNWRITABLE";
const AUDIT_LOG_EXPOSED: &str = "RNL-MCP-AUDIT-LOG-EXPOSED";
const ALLOW_LIST_INVALID: &str = "RNL-MCP-ALLOW-LIST-INVALID";

/// The variables of this process a `runnel` child always receives: where executables, temporary
/// files, shared libraries and certificate authorities are, and the locale. Nothing else reaches
/// the child unless `--secret-env` or `--pass-env` names it, so a document cannot read a
/// credential of the person's shell through an `env:` secret.
const BASE_ENVIRONMENT: [&str; 13] = [
    "PATH",
    "TMPDIR",
    "TMP",
    "TEMP",
    "LANG",
    "LC_ALL",
    "TZ",
    "LD_LIBRARY_PATH",
    "DYLD_LIBRARY_PATH",
    "DYLD_FALLBACK_LIBRARY_PATH",
    "SSL_CERT_FILE",
    "SSL_CERT_DIR",
    "SYSTEMROOT",
];

#[derive(Parser)]
#[command(
    name = runnel_core::product::binary::MCP,
    version,
    disable_help_subcommand = true,
    subcommand_negates_reqs = true,
    about = "Serve Runnel commands to an AI agent, over the Model Context Protocol on stdio",
    long_about = "Serve Runnel commands to an AI agent, over the Model Context Protocol on stdio.\n\n\
A client starts this program and exchanges JSON-RPC messages with it on standard input and output. Each tool runs the \
`runnel` executable with the flags of one command and returns what the command printed. By default only tools that \
read and validate are offered; `--allow-effects` adds the tools that write, and it needs `--audit-log`. A tool that \
deletes or resets also needs the typed `confirm` of its call.\n\n\
Executables are found through RUNNEL_BIN, RUNNEL_TRANSFORM_BIN, RUNNEL_ENRICH_BIN, and \
RUNNEL_OPS_BIN, or beside this program. They must be from the same release. PATH is never searched."
)]
struct Cli {
    /// Emit machine-readable JSON on stdout and errors on stderr.
    #[arg(long, global = true)]
    json: bool,
    /// The working directory. Every path a tool receives, and every document a pipeline links,
    /// must be inside it; a path that leaves it is refused.
    #[arg(long, value_name = "DIR", required = true)]
    workdir: Option<PathBuf>,
    /// Offer tools with effects, such as creating Pipelines, running Pipelines and changing
    /// state. Without this flag those calls are refused. Requires --audit-log.
    #[arg(long)]
    allow_effects: bool,
    /// Append one JSON line to this file for every tool call: the time, the tool, its arguments
    /// with every `--secret-env` value masked, the effect, the outcome and how long it took. A
    /// relative path is read from the working directory. Required with `--allow-effects`. The
    /// server refuses a log inside the working directory or inside a path an allow-list names,
    /// links followed, because a tool could read or change it there.
    #[arg(long, value_name = "FILE")]
    audit_log: Option<PathBuf>,
    /// Let a tool load only this Pipeline document, a path from the working directory. Repeat
    /// for several. Without one, a tool loads any Pipeline inside the working directory.
    #[arg(long, value_name = "PATH")]
    allow_pipeline: Vec<PathBuf>,
    /// Let a tool read or write only a destination at this place: a bucket, a directory, or a
    /// database host and schema (`host/schema`). A place below the one named is allowed. Repeat
    /// for several. Without one, any destination.
    #[arg(long, value_name = "TEXT")]
    allow_destination_location: Vec<String>,
    /// The calls of tools that delete or reset that this process allows. Past it, every such
    /// tool is refused until the server is started again.
    #[arg(long, value_name = "N", default_value_t = guard::DEFAULT_MAX_DESTRUCTIVE)]
    max_destructive_calls: usize,
    /// Give `runnel` this environment variable, which holds a secret: its value is masked in
    /// everything the server sends. Repeat for several. The value has at least 6 bytes.
    #[arg(long, value_name = "NAME")]
    secret_env: Vec<String>,
    /// Give `runnel` this environment variable, which holds no secret. Repeat for several.
    #[arg(long, value_name = "NAME")]
    pass_env: Vec<String>,
    #[command(subcommand)]
    command: Option<Command>,
}

#[derive(Subcommand)]
enum Command {
    /// Print help for a command, or emit the command tree as JSON.
    Help {
        /// Command path to describe.
        #[arg(value_name = "COMMAND")]
        path: Vec<String>,
    },
}

/// Effect and document annotations for `runnel-mcp`.
const COMMAND_ANNOTATIONS: &[runnel_runtime::help::CommandAnnotation] = {
    use runnel_runtime::help::{CommandAnnotation as Ann, Effect};
    &[
        Ann {
            path: &[],
            takes_documents: &[],
            effect: Effect::None,
            effect_flags: &[("--allow-effects", Effect::WritesDestination)],
            reaches: &[],
            unavailable_feature: None,
        },
        Ann {
            path: &["help"],
            takes_documents: &[],
            effect: Effect::None,
            effect_flags: &[],
            reaches: &[],
            unavailable_feature: None,
        },
    ]
};

/// A refusal at start-up: the line for standard error.
fn refusal(code: &str, message: &str) -> String {
    format!("{code}: {message}")
}

/// The variables of the installation's token limit, passed to every child that has them.
const TOKEN_ENVIRONMENT: [&str; 3] = [
    runnel_core::product::env::TOKEN_LIMIT,
    runnel_core::product::env::TOKEN_LIMIT_PERIOD,
    runnel_core::product::env::TOKEN_LEDGER,
];

/// The environment of a `runnel` child and the mask over the secret values in it.
fn environment(cli: &Cli) -> Result<(Vec<(OsString, OsString)>, Mask), String> {
    let mut variables = Vec::new();
    let mut secrets = Vec::new();
    for name in BASE_ENVIRONMENT {
        if let Some(value) = std::env::var_os(name) {
            variables.push((OsString::from(name), value));
        }
    }
    // The installation's token limit is the operator's, set where the server runs, and every
    // `runnel-enrich` the server starts must keep it.
    for name in TOKEN_ENVIRONMENT {
        if let Some(value) = std::env::var_os(name) {
            variables.push((OsString::from(name), value));
        }
    }
    for name in &cli.pass_env {
        match std::env::var_os(name) {
            Some(value) => variables.push((OsString::from(name), value)),
            None => eprintln!("runnel-mcp: --pass-env {name}: the variable is not set"),
        }
    }
    for name in &cli.secret_env {
        let Some(value) = std::env::var_os(name) else {
            eprintln!("runnel-mcp: --secret-env {name}: the variable is not set");
            continue;
        };
        match value.to_str() {
            Some(text) if text.len() >= MIN_SECRET_BYTES => secrets.push(text.to_owned()),
            _ => {
                return Err(refusal(
                    SECRET_UNMASKABLE,
                    &format!(
                        "the value of {name} is shorter than {MIN_SECRET_BYTES} bytes or is not UTF-8, so it cannot be masked. Name it with --pass-env to give it to runnel unmasked."
                    ),
                ));
            }
        }
        variables.push((OsString::from(name), value));
    }
    Ok((variables, Mask::new(&secrets)))
}

/// Verify installed executables under a smaller deadline than tool requests.
fn probe(server: &Server, program: &Path, args: &[&str]) -> child::Ended {
    let mut command = tools::command_for(server, program, ChildEnvironment::Probe);
    command.args(args);
    server.running.run_with_timeout(
        &serde_json::Value::Null,
        command,
        std::time::Duration::from_secs(10),
    )
}

/// The audit log, opened for append. `--allow-effects` without one is refused: a call that
/// changes something is always recorded.
fn open_audit_log(cli: &Cli, workdir: &Workdir, policy: &Policy) -> Result<Option<Audit>, String> {
    let Some(path) = &cli.audit_log else {
        return if cli.allow_effects {
            Err(refusal(
                AUDIT_LOG_REQUIRED,
                "--allow-effects needs --audit-log FILE, so that every call is recorded.",
            ))
        } else {
            Ok(None)
        };
    };
    let absolute = if path.is_absolute() {
        path.clone()
    } else {
        workdir.root().join(path)
    };
    let target = Workdir::resolve(&absolute).ok_or_else(|| {
        refusal(
            AUDIT_LOG_UNWRITABLE,
            &format!("{} cannot be resolved.", path.display()),
        )
    })?;
    // The log is for the operator. A path a tool can name, or a document a call can link, must
    // not lead to it: the working directory and every path an allow-list names are out.
    // A location is a bucket or a path; a bucket name read as a path from the working directory
    // lies inside it, which is the first entry already, and an absolute path is taken as it is.
    let places = policy.pipelines.iter().cloned().chain(
        cli.allow_destination_location
            .iter()
            .filter_map(|place| Workdir::resolve(&workdir.root().join(place))),
    );
    let inside = std::iter::once(workdir.root().to_path_buf())
        .chain(places)
        .find(|place| target.starts_with(place));
    if let Some(place) = inside {
        return Err(refusal(
            AUDIT_LOG_EXPOSED,
            &format!(
                "{} lies inside {}, which a tool can read or change. Put the audit log in a directory only the operator can change.",
                target.display(),
                place.display()
            ),
        ));
    }
    Audit::open(&target).map(Some).map_err(|error| {
        refusal(
            AUDIT_LOG_UNWRITABLE,
            &format!(
                "{} cannot be opened for append: {}.",
                target.display(),
                error.kind()
            ),
        )
    })
}

/// The lists and the bound of the server. A Pipeline on the list is a path in the working
/// directory, read from its root, as the path of a tool argument is.
fn policy(cli: &Cli, workdir: &Workdir) -> Result<Policy, String> {
    let mut pipelines = Vec::new();
    for path in &cli.allow_pipeline {
        let resolved = path
            .to_str()
            .and_then(|text| workdir.inside(workdir.root(), text, "/allow-pipeline").ok())
            .ok_or_else(|| {
                refusal(
                    ALLOW_LIST_INVALID,
                    &format!(
                        "--allow-pipeline {} is not a path inside the working directory.",
                        path.display()
                    ),
                )
            })?;
        pipelines.push(resolved);
    }
    if cli.allow_destination_location.iter().any(String::is_empty) {
        return Err(refusal(
            ALLOW_LIST_INVALID,
            "--allow-destination-location needs a bucket, a directory or a host and schema.",
        ));
    }
    Ok(Policy::new(
        pipelines,
        cli.allow_destination_location.clone(),
        cli.max_destructive_calls,
    ))
}

fn start(cli: &Cli) -> Result<Server, String> {
    let workdir_path = cli
        .workdir
        .as_deref()
        .expect("--workdir is required when starting runnel-mcp");
    let workdir = Workdir::open(workdir_path).ok_or_else(|| {
        refusal(
            WORKDIR_INVALID,
            &format!("{} is not a directory.", workdir_path.display()),
        )
    })?;
    let policy = policy(cli, &workdir)?;
    let audit = open_audit_log(cli, &workdir, &policy)?;
    let (environment, mask) = environment(cli)?;
    let unavailable = |reason: String| {
        refusal(
            RUNNEL_UNAVAILABLE,
            &format!(
                "{reason} Install runnel {} beside runnel-mcp, or set RUNNEL_BIN to its absolute path.",
                env!("CARGO_PKG_VERSION")
            ),
        )
    };
    let runnel = runnel_runtime::companion::installed(&runnel_runtime::companion::RUNNEL)
        .map_err(|reason| unavailable(reason.lines().collect::<Vec<_>>().join(" ")))?
        .path;
    let mut server = Server {
        workdir,
        allow_effects: cli.allow_effects,
        runnel,
        environment,
        mask,
        running: Arc::default(),
        companions: Executables::default(),
        feature_commands: Default::default(),
        policy,
        audit,
    };
    // The same check `runnel` makes of its companions: the product and the version, before any
    // document is handed over.
    let expected = format!("runnel {}", env!("CARGO_PKG_VERSION"));
    let program = server.runnel.display();
    match probe(&server, &server.runnel, &["--version"]) {
        child::Ended::Finished(output)
            if output.exit_code == Some(0)
                && !output.stdout_cut
                && String::from_utf8_lossy(&output.stdout).trim() == expected => {}
        child::Ended::NotStarted(error) => {
            return Err(unavailable(format!(
                "{program} did not start: {}.",
                error.kind()
            )));
        }
        _ => {
            return Err(unavailable(format!(
                "{program} did not report `{expected}`."
            )));
        }
    }
    for companion in Companion::ALL {
        let Some(path) = companion::locate(companion)? else {
            continue;
        };
        verify_companion(&server, companion, &path)?;
        server.companions.set(companion, path);
    }
    for &(name, path, companion, _) in tools::FEATURE_COMMANDS {
        let program = match companion {
            Some(companion) => server.companions.get(companion),
            None => Some(server.runnel.as_path()),
        };
        let Some(program) = program else { continue };
        let args: Vec<&str> = ["help", "--json"]
            .into_iter()
            .chain(path.iter().copied())
            .collect();
        if let child::Ended::Finished(output) = probe(&server, program, &args)
            && output.exit_code == Some(0)
            && !output.stdout_cut
            && let Ok(help) = serde_json::from_slice::<serde_json::Value>(&output.stdout)
            && help["commands"][0]["path"] == serde_json::json!(path)
            && help["commands"][0]["available"] != false
        {
            server.feature_commands.insert(name);
        }
    }
    Ok(server)
}

/// The companion executable `path` must report this companion's product and this version.
fn verify_companion(server: &Server, companion: Companion, path: &Path) -> Result<(), String> {
    let flags: &[&str] = if companion == Companion::Ops {
        &["--version"]
    } else {
        &["--version", "--json"]
    };
    let matches_identity = |bytes: &[u8]| {
        if companion == Companion::Ops {
            String::from_utf8_lossy(bytes).trim()
                == concat!("runnel-ops ", env!("CARGO_PKG_VERSION"))
        } else {
            companion::reports_this_release(companion, bytes)
        }
    };
    match probe(server, path, flags) {
        child::Ended::Finished(output)
            if output.exit_code == Some(0)
                && !output.stdout_cut
                && matches_identity(&output.stdout) =>
        {
            Ok(())
        }
        child::Ended::NotStarted(error) => Err(companion::refusal(
            companion,
            &format!("{} did not start: {}.", path.display(), error.kind()),
        )),
        _ => Err(companion::refusal(
            companion,
            &format!(
                "{} did not report `{} {}`.",
                path.display(),
                companion.name(),
                env!("CARGO_PKG_VERSION")
            ),
        )),
    }
}

fn main() -> ExitCode {
    runnel_runtime::panic_hook::install();
    let cli = match runnel_runtime::exit::parse_cli_with_help::<Cli>() {
        Ok(cli) => cli,
        Err(code) => return code,
    };
    if let Some(Command::Help { path }) = &cli.command {
        return runnel_runtime::help::run_help_command(
            &Cli::command(),
            COMMAND_ANNOTATIONS,
            path,
            cli.json,
        );
    }
    // Started before `start`, so a refusal to start is counted by its class and exported.
    let _telemetry = runnel_runtime::telemetry::ProcessTelemetry::from_environment(
        env!("CARGO_BIN_NAME"),
        env!("CARGO_PKG_VERSION"),
    );
    let server = match start(&cli) {
        Ok(server) => server,
        Err(message) => {
            eprintln!("{message}");
            runnel_runtime::telemetry::record_start_failure(start_failure::class_of(&message));
            return ExitCode::from(EXIT_NOT_STARTED);
        }
    };
    let companion_line = |companion: Companion| {
        server
            .companions
            .get(companion)
            .map_or_else(|| "not found".to_owned(), |path| path.display().to_string())
    };
    eprintln!(
        "{}",
        server.mask.text(&format!(
            "runnel-mcp {}: working directory {}; runnel {}; runnel-transform {}; runnel-enrich {}; runnel-ops {}; tools that write: {}; audit log: {}",
            env!("CARGO_PKG_VERSION"),
            server.workdir.root().display(),
            server.runnel.display(),
            companion_line(Companion::Transform),
            companion_line(Companion::Enrich),
            companion_line(Companion::Ops),
            if server.allow_effects { "on" } else { "off" },
            if server.audit.is_some() { "on" } else { "off" }
        ))
    );
    // A termination signal ends the child of the request being served, flushes the telemetry
    // produced so far within its bound, and exits; the default action would skip both.
    let running = std::sync::Arc::clone(&server.running);
    let _ = runnel_runtime::cancellation::on_termination(move || {
        running.terminate_current();
        runnel_runtime::telemetry::shutdown();
        std::process::exit(i32::from(EXIT_SUCCESS));
    });
    let input = std::io::BufReader::new(std::io::stdin());
    match protocol::serve(&server, input, &mut std::io::stdout().lock()) {
        Ok(()) => ExitCode::from(EXIT_SUCCESS),
        // The client closed standard output: there is no one left to answer.
        Err(_) => ExitCode::from(EXIT_FAILURE),
    }
}

#[cfg(test)]
mod locate_tests {
    use super::*;

    #[test]
    fn u14_t24_runnel_mcp_help_tree_has_no_drift() {
        runnel_runtime::help::verify_tree(&Cli::command(), COMMAND_ANNOTATIONS)
            .unwrap_or_else(|errors| panic!("runnel-mcp help drifted:\n{}", errors.join("\n")));
    }
}

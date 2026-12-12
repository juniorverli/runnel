//! `runnel connection list`, `runnel connection create` and `runnel connection add`: read the
//! Connection files of a bundle, write one Connection from flags and from what each manifest's
//! `config_schema` says must be filled, and add one stage of a companion tool (Runnel Transform or Runnel Enrich) to a
//! Connection file that exists, checked against the schemas before the file is touched.
mod add;
mod create;
mod enrich_stage;
mod insert;
mod install;
pub(super) mod interactive;
mod list;
pub(super) mod selection;
mod transform_stage;

use clap::Subcommand;
use serde_json::{Value, json};
use std::{collections::BTreeMap, path::PathBuf, process::ExitCode};

/// The files one creation writes, by path relative to the bundle.
type Files = BTreeMap<PathBuf, Vec<u8>>;

#[derive(clap::Args)]
#[command(disable_help_subcommand = true, arg_required_else_help = true)]
pub(crate) struct ConnectionArgs {
    #[command(subcommand)]
    command: ConnectionCommand,
}

#[derive(Subcommand)]
enum ConnectionCommand {
    /// List the Connection files under the bundle's connections folder, without contacting anything.
    List(list::ListArgs),
    /// Write one Connection from flags and from what each manifest asks for; secrets only as references.
    Create(Box<create::CreateArgs>),
    /// Add one Runnel Transform or Runnel Enrich stage to a Connection file, inserting its lines without reformatting the rest.
    Add(Box<add::AddArgs>),
}

pub(crate) fn run(args: ConnectionArgs, json: bool) -> ExitCode {
    match args.command {
        ConnectionCommand::List(inner) => list::run(&inner, json),
        ConnectionCommand::Create(inner) => create::run(*inner, json),
        ConnectionCommand::Add(inner) => add::run(*inner, json),
    }
}

/// One selected stream of the Connection's source, as a stage needs it.
pub(crate) struct StreamInfo {
    pub(crate) name: String,
    /// The stream's JSON schema; absent when the manifest declares a runtime-discovered one.
    pub(crate) schema: Option<Value>,
    /// The source's primary key, one column per entry; empty when the manifest declares none.
    pub(crate) primary_key: Vec<Vec<String>>,
}

/// A stage the flags describe: its id, the compact JSON of each of its keys, and the starter files
/// it needs beside the Connection file (path relative to that file, content).
pub(crate) struct Built {
    pub(crate) id: String,
    pub(crate) fields: Vec<(String, String)>,
    pub(crate) files: Vec<(PathBuf, String)>,
    /// The output table whose schema the tool computes, when it does.
    pub(crate) table: Option<String>,
}

/// One refusal of `connection create` or `connection add`, in the shape of every diagnostic: code, document, JSON pointer,
/// message. A refusal about a value that is missing also carries the description of that value, so a
/// caller reads it as it reads `source describe --json`.
#[derive(Debug)]
pub(crate) struct Problem {
    pub(crate) code: &'static str,
    pub(crate) document: &'static str,
    pub(crate) path: String,
    pub(crate) message: String,
    pub(crate) value: Option<Value>,
}

impl Problem {
    pub(crate) fn new(
        code: &'static str,
        document: &'static str,
        path: impl Into<String>,
        message: impl Into<String>,
    ) -> Self {
        Self {
            code,
            document,
            path: path.into(),
            message: message.into(),
            value: None,
        }
    }

    /// A refusal with its own registered code.
    pub(crate) fn coded(code: &'static str, message: impl Into<String>) -> Self {
        Self::new(code, "connection", "", message)
    }

    /// A refusal of the flags of `connection add` that no more specific code names.
    pub(crate) fn refused(message: impl Into<String>) -> Self {
        Self::coded("RNL-CONNECTION-ADD-REFUSED", message)
    }

    pub(crate) fn of(diagnostic: &runnel_core::Diagnostic) -> Self {
        Self::new(
            diagnostic.code,
            diagnostic.document,
            diagnostic.path.clone(),
            diagnostic.message,
        )
    }

    pub(crate) fn text(&self) -> String {
        runnel_core::diagnostic_text_line(self.code, self.document, &self.message, &self.path)
    }

    pub(crate) fn to_json(&self) -> Value {
        let mut found = json!({
            "code": self.code,
            "document": self.document,
            "path": self.path,
            "message": self.message,
        });
        if let Some(value) = &self.value {
            found["value"] = value.clone();
        }
        found
    }
}

/// Print every refusal on stderr: one line each, or one JSON array with `--json`.
pub(crate) fn print_problems(problems: &[Problem], json: bool) {
    if json {
        let all: Vec<Value> = problems.iter().map(Problem::to_json).collect();
        eprintln!("{}", Value::Array(all));
    } else {
        for problem in problems {
            eprintln!("{}", problem.text());
        }
    }
}

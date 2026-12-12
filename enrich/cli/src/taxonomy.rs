//! `runnel-enrich taxonomy`: how a smart classification gets its labels.
//!
//! - `runnel-enrich taxonomy propose` samples the texts the classification reads and drafts a taxonomy
//!   ([`propose`]). The draft is written to the destination's store, create-only, and never
//!   activates anything.
//! - `runnel-enrich taxonomy approve` checks a draft a person edited, stamps it approved and writes the
//!   approved file into the configuration repository ([`approve`]). When the classification
//!   reclassifies on a version change it also writes the backfill connection stub ([`backfill`]).
//!
//! - `runnel-enrich taxonomy drift` sums the stats of the runs over a window and, when the share of `other`
//!   passes the threshold, drafts the next version ([`drift`]).
//!
//! All the commands load the connection offline like `runnel-enrich validate` and exit with `0` on success,
//! `2` when they refuse before changing anything (invalid documents, an invalid draft, nothing to
//! sample), and `3` when the model or a store fails after the work began.

use std::path::PathBuf;
use std::process::ExitCode;

use clap::Subcommand;
use runnel_enrich::{
    Classification, Diagnostic, EnrichBlock, Operation, OperationKind, TaxonomyRef,
};
use runnel_runtime::result::{Console, Process};

use crate::validate::{Failure, ValidateArgs};

mod approve;
mod backfill;
mod candidates;
pub mod drift;
mod propose;

pub use approve::ApproveArgs;
pub use drift::DriftArgs;
pub use propose::ProposeArgs;

pub(crate) use runnel_runtime::exit::EXIT_RUN_FAILED as EXIT_FAILED;

#[derive(Subcommand)]
pub enum TaxonomyCommand {
    /// Draft a taxonomy from a deterministic sample of the texts a smart classification reads.
    /// The draft `v<N>.draft.yaml` is written to the destination's store, create-only: a second
    /// propose for the same version changes nothing and pays nothing. Exit codes: 0 done, 2 refused
    /// before any call (invalid documents, no text to sample), 3 the model or the store failed.
    Propose(Box<ProposeArgs>),
    /// Check an edited draft, stamp it approved and write the approved taxonomy file. With
    /// `on_version_change: reclassify` also write the backfill connection stub. Exit codes: 0 done,
    /// 2 refused (the draft is invalid, or the file in the repository is as new or newer), 3 a file
    /// could not be written.
    Approve(Box<ApproveArgs>),
    /// Check whether the active taxonomy still covers the items: sum the stats of the committed runs
    /// over the window and, with at least `min_items` items and an `other` share above the
    /// threshold, write the draft `v<N+1>.draft.yaml` (create-only, never active), seeded with the
    /// current labels and the model's suggestions, and announce it with a `taxonomy.proposed` event
    /// when the destination has `events`. A repeat changes nothing. Exit codes: 0 checked, 2 refused
    /// (invalid documents, no approved taxonomy yet), 3 the store failed or the event could not be
    /// sent after the draft was written.
    Drift(Box<DriftArgs>),
}

/// The documents of a connection, as every Runnel Enrich command names them.
#[derive(clap::Args, Clone, Default)]
pub struct Documents {
    /// Connection document that holds the `enrich` block. It names its source and
    /// destination documents itself.
    #[arg(long)]
    pub connection: Option<PathBuf>,
    /// The stage of the Connection: its key under `enrich`. Needed only when the Connection holds
    /// more than one.
    #[arg(long)]
    pub stage: Option<String>,
}

impl Documents {
    pub fn validate_args(&self) -> ValidateArgs {
        ValidateArgs {
            connection: self.connection.clone(),
            stage: self.stage.clone(),
            json: false,
        }
    }
}

/// The process entry of `runnel-enrich taxonomy`.
pub fn taxonomy(command: &TaxonomyCommand) -> ExitCode {
    let console = &mut Process;
    ExitCode::from(match command {
        TaxonomyCommand::Propose(args) => propose::execute(args, console),
        TaxonomyCommand::Approve(args) => approve::execute(args, console),
        TaxonomyCommand::Drift(args) => drift::execute(args, console),
    })
}

/// A smart classification: the one a taxonomy file belongs to.
pub struct Target<'a> {
    pub table: &'a str,
    pub operation: &'a Operation,
    pub classification: &'a Classification,
    /// The taxonomy file as the connection spells it, relative to the connection's directory.
    pub file: &'a str,
}

/// The file name without its directory and extension: the name a taxonomy gets by default.
pub(crate) fn file_stem(file: &str) -> &str {
    let name = file.rsplit('/').next().unwrap_or(file);
    name.rsplit_once('.').map_or(name, |(stem, _)| stem)
}

/// Every smart classification of the block, with its table and its taxonomy file.
pub(crate) fn all(
    block: &EnrichBlock,
) -> impl Iterator<Item = (&str, &Operation, &Classification, &str)> {
    block.outputs.iter().flat_map(|output| {
        output.operations.iter().filter_map(|op| match &op.kind {
            OperationKind::Classification(classification) => match &classification.taxonomy {
                TaxonomyRef::File { path } => {
                    Some((output.table.as_str(), op, classification, path.as_str()))
                }
                TaxonomyRef::Manual { .. } => None,
            },
            _ => None,
        })
    })
}

/// The smart classification a command acts on: the one named by `operation`, or the only one the
/// block has. When several are left, `name` (the taxonomy's name) picks the one whose file is named
/// after it.
pub fn select<'a>(
    block: &'a EnrichBlock,
    operation: Option<&str>,
    name: Option<&str>,
) -> Result<Target<'a>, Failure> {
    let mut found: Vec<Target<'a>> = Vec::new();
    for output in &block.outputs {
        for op in &output.operations {
            if let OperationKind::Classification(classification) = &op.kind
                && let TaxonomyRef::File { path } = &classification.taxonomy
                && operation.is_none_or(|wanted| wanted == op.name)
            {
                found.push(Target {
                    table: &output.table,
                    operation: op,
                    classification,
                    file: path,
                });
            }
        }
    }
    if found.len() > 1
        && let Some(name) = name
    {
        found.retain(|target| file_stem(target.file) == name);
    }
    if found.len() == 1 {
        return Ok(found.remove(0));
    }
    let named: Vec<&str> = found.iter().map(|t| t.operation.name.as_str()).collect();
    let detail = match (operation, named.is_empty()) {
        (Some(wanted), true) => format!("`{wanted}` is not a classification with a taxonomy file"),
        (None, true) => "the connection has no classification with a taxonomy file".to_owned(),
        _ => format!("several classifications fit: {}", named.join(", ")),
    };
    Err(Failure(vec![
        Diagnostic::new(
            "ENR-TAXONOMY-OPERATION-UNKNOWN",
            "connection",
            "/enrich/outputs",
            "The connection has no single smart classification the command could act on.",
        )
        .with_detail(detail),
    ]))
}

/// Prints the diagnostics of a refusal, as `runnel-enrich validate` does, and returns exit code `2`.
pub(crate) fn refuse(console: &mut dyn Console, json: bool, failure: &Failure) -> u8 {
    if json {
        console.err(&serde_json::to_string(&failure.0).expect("diagnostics serialize"));
    } else {
        console.err_raw(&failure.to_string());
    }
    runnel_runtime::exit::EXIT_NOT_STARTED
}

/// Prints one diagnostic of a failure after the work began and returns exit code `3`.
pub(crate) fn failed(console: &mut dyn Console, json: bool, diagnostic: Diagnostic) -> u8 {
    refuse(console, json, &Failure(vec![diagnostic]));
    EXIT_FAILED
}

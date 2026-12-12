use std::path::PathBuf;

use clap::{CommandFactory, Parser, Subcommand, ValueEnum};

use super::*;

#[derive(Clone, ValueEnum)]
enum Mode {
    FullRefresh,
    Incremental,
}

#[derive(Parser)]
#[command(
    name = "sample",
    version = "0.1.0",
    disable_help_subcommand = true,
    arg_required_else_help = true,
    about = "Sample binary for testing the shared help walker"
)]
struct SampleCli {
    #[arg(long, global = true)]
    json: bool,
    #[arg(long, global = true, value_name = "LEVEL")]
    log_level: Option<String>,
    #[command(subcommand)]
    command: SampleCommand,
}

#[derive(Subcommand)]
enum SampleCommand {
    /// Manage items.
    Item(ItemArgs),
    /// Run a check.
    Check {
        /// Config file path.
        #[arg(long)]
        file: PathBuf,
        #[arg(long, conflicts_with = "interactive")]
        yes: bool,
        #[arg(long)]
        interactive: bool,
    },
    #[command(hide = true)]
    HiddenStub {
        #[arg(trailing_var_arg = true)]
        args: Vec<String>,
    },
    /// Show help.
    Help { path: Vec<String> },
}

#[derive(clap::Args)]
#[command(disable_help_subcommand = true, arg_required_else_help = true)]
struct ItemArgs {
    #[command(subcommand)]
    command: ItemCommand,
}

#[derive(Subcommand)]
enum ItemCommand {
    /// Create one item.
    Create {
        #[arg(long, value_name = "ID")]
        id: String,
        #[arg(long, value_name = "NAME=VALUE")]
        set: Vec<String>,
        #[arg(long, value_enum, default_value = "full-refresh")]
        mode: Mode,
        #[arg(long)]
        delete: bool,
    },
}

const SAMPLE_ANNOTATIONS: &[CommandAnnotation] = &[
    CommandAnnotation {
        path: &["item", "create"],
        takes_documents: &["connection:writes"],
        effect: Effect::WritesFiles,
        effect_flags: &[("--delete", Effect::Deletes)],
        reaches: &[Reach::Destination],
        unavailable_feature: None,
    },
    CommandAnnotation {
        path: &["check"],
        takes_documents: &["connection:reads"],
        effect: Effect::None,
        effect_flags: &[],
        reaches: &[Reach::Source],
        unavailable_feature: None,
    },
    CommandAnnotation {
        path: &["help"],
        takes_documents: &[],
        effect: Effect::None,
        effect_flags: &[],
        reaches: &[],
        unavailable_feature: None,
    },
];

#[test]
fn walker_builds_and_verifies_tree_excluding_hidden_and_global_args() {
    let cmd = SampleCli::command();
    let tree = verify_tree(&cmd, SAMPLE_ANNOTATIONS).expect("annotations match parser");

    assert_eq!(tree.schema_version, 1);
    assert_eq!(tree.binary, "sample");
    assert_eq!(tree.version, "0.1.0");
    assert_eq!(tree.global_arguments.len(), 2);

    let paths: Vec<Vec<&str>> = tree
        .commands
        .iter()
        .map(|c| c.path.iter().map(String::as_str).collect())
        .collect();
    assert_eq!(
        paths,
        vec![vec!["item", "create"], vec!["check"], vec!["help"]]
    );

    let create = &tree.commands[0];
    assert_eq!(create.effect, Effect::WritesFiles);
    assert_eq!(create.effect_flags.get("--delete"), Some(&Effect::Deletes));
    assert_eq!(create.reaches, vec![Reach::Destination]);

    let id = create
        .arguments
        .iter()
        .find(|a| a.long.as_deref() == Some("--id"))
        .unwrap();
    assert_eq!(id.value_name.as_deref(), Some("ID"));
    assert_eq!(id.value_type, "string");
    assert!(id.required);
    assert!(!id.repeatable);

    let set = create
        .arguments
        .iter()
        .find(|a| a.long.as_deref() == Some("--set"))
        .unwrap();
    assert_eq!(set.value_type, "key_value");
    assert!(set.repeatable);

    let mode = create
        .arguments
        .iter()
        .find(|a| a.long.as_deref() == Some("--mode"))
        .unwrap();
    assert_eq!(mode.default.as_deref(), Some("full-refresh"));
    assert_eq!(mode.possible_values, vec!["full-refresh", "incremental"]);

    let check = &tree.commands[1];
    assert_eq!(
        check.conflicts,
        vec![vec!["--interactive".to_owned(), "--yes".to_owned()]]
    );
    let file = check
        .arguments
        .iter()
        .find(|a| a.long.as_deref() == Some("--file"))
        .unwrap();
    assert_eq!(file.value_type, "path");

    assert_eq!(top_level_subcommands(&cmd), vec!["item", "check", "help"]);
}

#[test]
fn drift_checker_rejects_missing_extra_and_bad_effect_flag_annotations() {
    let cmd = SampleCli::command();

    // Missing annotation for `help`.
    let missing = verify_tree(&cmd, &SAMPLE_ANNOTATIONS[..2]).unwrap_err();
    assert!(
        missing
            .iter()
            .any(|e| e.contains("missing annotation for command `help`")),
        "{missing:?}"
    );

    // Extra annotation for a nonexistent command.
    let mut with_extra = SAMPLE_ANNOTATIONS.to_vec();
    with_extra.push(CommandAnnotation {
        path: &["ghost"],
        takes_documents: &[],
        effect: Effect::None,
        effect_flags: &[],
        reaches: &[],
        unavailable_feature: None,
    });
    let extra = verify_tree(&cmd, &with_extra).unwrap_err();
    assert!(
        extra.iter().any(|e| e.contains("annotation for `ghost`")),
        "{extra:?}"
    );

    // Bad flag in `effect_flags`.
    let mut with_bad_flag = SAMPLE_ANNOTATIONS.to_vec();
    with_bad_flag[1].effect_flags = &[("--not-a-flag", Effect::Deletes)];
    let bad_flag = verify_tree(&cmd, &with_bad_flag).unwrap_err();
    assert!(
        bad_flag
            .iter()
            .any(|e| e.contains("unknown flag `--not-a-flag`")),
        "{bad_flag:?}"
    );
}

#[test]
fn subtree_and_text_help_reject_hidden_and_unknown_paths() {
    let cmd = SampleCli::command();

    let sub = build_subtree(&cmd, SAMPLE_ANNOTATIONS, &["item".to_owned()]).unwrap();
    assert_eq!(sub.commands.len(), 1);
    assert_eq!(sub.commands[0].path, vec!["item", "create"]);

    let unknown = build_subtree(
        &cmd,
        SAMPLE_ANNOTATIONS,
        &["item".to_owned(), "bogus".to_owned()],
    )
    .unwrap_err();
    assert_eq!(
        unknown,
        PathResolutionError {
            valid_prefix: vec!["item".to_owned()],
            unknown: "bogus".to_owned(),
        }
    );

    let hidden = render_text_help(&cmd, &["hidden-stub".to_owned()]).unwrap_err();
    assert_eq!(hidden.valid_prefix, Vec::<String>::new());
    assert_eq!(hidden.unknown, "hidden-stub");
}

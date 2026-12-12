//! Shared CLI help tree walker, drift checker, text help renderer, and completions extractor.
//!
//! Every binary (`runnel`, `runnel-ops`, `runnel-transform`, `runnel-enrich`, `runnel-mcp`) walks its real Clap
//! `Command` through this module so `help`, `help --json`, `completions`, and MCP tool generation
//! read one source of truth.
use std::any::TypeId;
use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::process::ExitCode;

use clap::{Arg, ArgAction, Command};
use serde::{Deserialize, Serialize};

use crate::exit::{EXIT_SUCCESS, EXIT_USAGE, format_help_command};

/// Schema version of the JSON document emitted by `<binary> help --json`.
pub const HELP_SCHEMA_VERSION: u32 = 1;

/// Side-effect class of a command, used by `help --json` and MCP guards.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Effect {
    None,
    WritesFiles,
    WritesDestination,
    ChangesState,
    Deletes,
    Spends,
}

/// External target a command contacts over the network or storage layer.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Reach {
    Source,
    Destination,
    Model,
}

/// Per-command metadata that Clap does not carry.
#[derive(Clone, Copy, Debug)]
pub struct CommandAnnotation {
    /// Command path from the binary root, e.g. `&["destination", "check"]` (or `&[]` for a
    /// binary without subcommands).
    pub path: &'static [&'static str],
    /// Documents read or written, e.g. `&["connection:reads"]`.
    pub takes_documents: &'static [&'static str],
    /// Base effect of the command when no effect-raising flag is given.
    pub effect: Effect,
    /// Flags that raise the command's effect, e.g. `&[("--out", Effect::WritesFiles)]`.
    pub effect_flags: &'static [(&'static str, Effect)],
    /// External targets the command contacts (`source`, `destination`, `model`).
    pub reaches: &'static [Reach],
    /// When `Some(feature)`, the command is a compiled-out stub requiring that Cargo feature.
    pub unavailable_feature: Option<&'static str>,
}

/// Companion executable status carried by `runnel help --json`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompanionInfo {
    pub binary: String,
    pub available: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub install: Option<String>,
}

/// One CLI argument walked from a Clap `Command`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArgumentHelp {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub long: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub short: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub positional: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub value_name: Option<String>,
    pub value_type: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub possible_values: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub default: Option<String>,
    pub required: bool,
    pub repeatable: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub aliases: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub help: Option<String>,
    /// Smallest integer the parser accepts; exported with `maximum` when either narrows the type.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub minimum: Option<i64>,
    /// Largest integer the parser accepts; exported with `minimum` when either narrows the type.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub maximum: Option<i64>,
}

/// One non-hidden leaf command walked from a Clap `Command`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommandHelp {
    pub path: Vec<String>,
    pub about: String,
    pub takes_documents: Vec<String>,
    pub effect: Effect,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub effect_flags: BTreeMap<String, Effect>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub reaches: Vec<Reach>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub available: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub feature: Option<String>,
    pub arguments: Vec<ArgumentHelp>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub conflicts: Vec<Vec<String>>,
}

/// The complete (or subtree-filtered) help JSON document for a binary.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct HelpTree {
    pub schema_version: u32,
    pub binary: String,
    pub version: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub global_arguments: Vec<ArgumentHelp>,
    pub commands: Vec<CommandHelp>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub companions: Vec<CompanionInfo>,
}

/// Error returned when a requested `help <path...>` does not match a visible command.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PathResolutionError {
    pub valid_prefix: Vec<String>,
    pub unknown: String,
}

/// Build the full `HelpTree` from `cmd` and `annotations`.
///
/// Returns `Err` with a list of diagnostic strings when annotations drift from `cmd` (missing
/// annotation, extra annotation, duplicate annotation, or unknown flag in `effect_flags`).
pub fn build_tree(
    cmd: &Command,
    annotations: &[CommandAnnotation],
) -> Result<HelpTree, Vec<String>> {
    // Record local argument IDs before `Command::build()` propagates global args into subcommands.
    let mut local_ids_by_path: BTreeMap<Vec<String>, BTreeSet<String>> = BTreeMap::new();
    collect_local_arg_ids(cmd, &mut Vec::new(), &mut local_ids_by_path);

    let mut built = cmd.clone();
    built.build();

    let mut annotation_map: BTreeMap<Vec<String>, &CommandAnnotation> = BTreeMap::new();
    let mut errors = Vec::new();
    for annotation in annotations {
        let key: Vec<String> = annotation.path.iter().map(|s| (*s).to_owned()).collect();
        if annotation_map.insert(key.clone(), annotation).is_some() {
            errors.push(format!(
                "duplicate annotation for command `{}`",
                key.join(" ")
            ));
        }
    }

    let global_arguments: Vec<ArgumentHelp> = built
        .get_arguments()
        .filter(|arg| is_visible_user_arg(arg) && arg.is_global_set())
        .map(describe_arg)
        .collect();

    let mut commands = Vec::new();
    let mut seen_paths: BTreeSet<Vec<String>> = BTreeSet::new();

    let root_local_args: Vec<&Arg> = built
        .get_arguments()
        .filter(|arg| is_visible_user_arg(arg) && !arg.is_global_set())
        .collect();
    let has_visible_subs = !visible_subcommands(&built).is_empty();

    if !has_visible_subs || !root_local_args.is_empty() {
        let path = Vec::new();
        seen_paths.insert(path.clone());
        match annotation_map.get(&path) {
            Some(annotation) => {
                commands.push(build_leaf_entry(
                    &built,
                    &path,
                    &root_local_args,
                    annotation,
                    &mut errors,
                ));
            }
            None => errors.push("missing annotation for root command".to_owned()),
        }
    }
    if has_visible_subs {
        walk_leaves(
            &built,
            &mut Vec::new(),
            &local_ids_by_path,
            &annotation_map,
            &mut seen_paths,
            &mut commands,
            &mut errors,
        );
    }

    for path in annotation_map.keys() {
        if !seen_paths.contains(path) {
            errors.push(format!(
                "annotation for `{}` does not match any visible leaf command",
                path.join(" ")
            ));
        }
    }

    if !errors.is_empty() {
        return Err(errors);
    }

    Ok(HelpTree {
        schema_version: HELP_SCHEMA_VERSION,
        binary: built.get_name().to_owned(),
        version: built.get_version().unwrap_or_default().to_owned(),
        global_arguments,
        commands,
        companions: Vec::new(),
    })
}

/// Build the `HelpTree` filtered to a command path (either a group subtree or one leaf).
pub fn build_subtree(
    cmd: &Command,
    annotations: &[CommandAnnotation],
    path: &[String],
) -> Result<HelpTree, PathResolutionError> {
    let mut built = cmd.clone();
    built.build();
    let canonical_path = resolve_visible_path(&built, path)?;
    let mut tree = build_tree(cmd, annotations)
        .unwrap_or_else(|errors| panic!("CLI help annotations drifted from parser: {errors:?}"));
    if !canonical_path.is_empty() {
        tree.commands
            .retain(|entry| entry.path.starts_with(&canonical_path));
    }
    Ok(tree)
}

/// Render the help text for `path` (matching `<binary> <path...> --help` byte for byte).
pub fn render_text_help(cmd: &Command, path: &[String]) -> Result<String, PathResolutionError> {
    let mut built = cmd.clone();
    built.build();
    let canonical = resolve_visible_path(&built, path)?;
    let mut argv = Vec::with_capacity(canonical.len() + 2);
    argv.push(built.get_name().to_owned());
    argv.extend(canonical);
    argv.push("--help".to_owned());
    match cmd.clone().try_get_matches_from(argv) {
        Err(error) if error.kind() == clap::error::ErrorKind::DisplayHelp => Ok(error.to_string()),
        _ => {
            let target = find_visible_subcommand_mut(&mut built, path)?;
            Ok(target.render_help().to_string())
        }
    }
}

/// Visible top-level subcommand names in declaration order, for shell completions.
pub fn top_level_subcommands(cmd: &Command) -> Vec<String> {
    visible_subcommands(cmd)
        .into_iter()
        .map(|sub| sub.get_name().to_owned())
        .collect()
}

/// Full drift verification for unit tests:
///
/// 1. Every visible leaf command in Clap has an annotation, and every annotation matches one.
/// 2. Every flag in `effect_flags` exists on its command.
/// 3. For every leaf command, the JSON tree has the exact same local arguments as Clap, and the
///    reverse.
/// 4. Every visible group sets `arg_required_else_help`, and every visible subcommand has a
///    non-empty `about`.
/// 5. The top-level completions list matches the visible root subcommands of the tree.
pub fn verify_tree(
    cmd: &Command,
    annotations: &[CommandAnnotation],
) -> Result<HelpTree, Vec<String>> {
    let tree = build_tree(cmd, annotations)?;
    let mut errors = Vec::new();

    let mut local_ids_by_path: BTreeMap<Vec<String>, BTreeSet<String>> = BTreeMap::new();
    collect_local_arg_ids(cmd, &mut Vec::new(), &mut local_ids_by_path);

    let mut built = cmd.clone();
    built.build();

    // Check group requirements and non-empty `about` text across every visible subcommand.
    verify_groups_and_abouts(&built, &mut Vec::new(), &mut errors);

    // Bidirectional argument check between Clap and the JSON tree.
    let mut clap_leaves: BTreeMap<Vec<String>, Vec<String>> = BTreeMap::new();
    collect_clap_leaf_arg_keys(
        &built,
        &mut Vec::new(),
        &local_ids_by_path,
        &mut clap_leaves,
    );

    let mut tree_leaves: BTreeMap<Vec<String>, Vec<String>> = BTreeMap::new();
    for entry in &tree.commands {
        let keys: Vec<String> = entry.arguments.iter().map(argument_help_key).collect();
        tree_leaves.insert(entry.path.clone(), keys);
    }

    for (path, clap_args) in &clap_leaves {
        match tree_leaves.get(path) {
            Some(tree_args) if tree_args == clap_args => {}
            Some(tree_args) => errors.push(format!(
                "arguments drifted for `{}`: clap={clap_args:?}, tree={tree_args:?}",
                path.join(" ")
            )),
            None => errors.push(format!(
                "Clap leaf `{}` missing from JSON tree",
                path.join(" ")
            )),
        }
    }
    for path in tree_leaves.keys() {
        if !clap_leaves.contains_key(path) {
            errors.push(format!(
                "JSON tree entry `{}` missing from Clap",
                path.join(" ")
            ));
        }
    }

    // Completions walk agrees with the tree's top-level commands.
    if !visible_subcommands(&built).is_empty() {
        let completions = top_level_subcommands(cmd);
        let mut from_tree = Vec::new();
        for entry in &tree.commands {
            if let Some(first) = entry.path.first()
                && !from_tree.contains(first)
            {
                from_tree.push(first.clone());
            }
        }
        if completions != from_tree {
            errors.push(format!(
                "completions list drifted from tree: completions={completions:?}, tree={from_tree:?}"
            ));
        }
    }

    if errors.is_empty() {
        Ok(tree)
    } else {
        Err(errors)
    }
}

/// Execute a binary's `help [PATH]... [--json]` subcommand.
pub fn run_help_command(
    cmd: &Command,
    annotations: &[CommandAnnotation],
    path: &[String],
    json: bool,
) -> ExitCode {
    run_help_command_with_companions(cmd, annotations, path, json, Vec::new(), None)
}

/// Execute a binary's `help [PATH]... [--json]` subcommand, attaching companion tool status on
/// top-level help (`path.is_empty()`).
pub fn run_help_command_with_companions(
    cmd: &Command,
    annotations: &[CommandAnnotation],
    path: &[String],
    json: bool,
    companions: Vec<CompanionInfo>,
    companions_text: Option<&str>,
) -> ExitCode {
    let binary = cmd.get_name();
    if json {
        match build_subtree(cmd, annotations, path) {
            Ok(mut tree) => {
                if path.is_empty() {
                    tree.companions = companions;
                }
                println!(
                    "{}",
                    serde_json::to_string_pretty(&tree).expect("help tree serializes")
                );
                ExitCode::from(EXIT_SUCCESS)
            }
            Err(error) => {
                let help_cmd = format_help_command(binary, &error.valid_prefix);
                let message = format!(
                    "unrecognized subcommand '{}'\n\nRun '{help_cmd}' for its arguments.",
                    error.unknown
                );
                eprintln!(
                    "{}",
                    serde_json::json!({
                        "error": "usage",
                        "message": message,
                        "help": error.valid_prefix,
                        "help_command": help_cmd,
                    })
                );
                ExitCode::from(EXIT_USAGE)
            }
        }
    } else {
        match render_text_help(cmd, path) {
            Ok(text) => {
                print!("{text}");
                if path.is_empty()
                    && let Some(section) = companions_text
                {
                    println!("\n{section}");
                }
                ExitCode::from(EXIT_SUCCESS)
            }
            Err(error) => {
                let help_cmd = format_help_command(binary, &error.valid_prefix);
                eprintln!(
                    "error: unrecognized subcommand '{}'\n\nRun '{help_cmd}' for its arguments.",
                    error.unknown
                );
                ExitCode::from(EXIT_USAGE)
            }
        }
    }
}

fn visible_subcommands(cmd: &Command) -> Vec<&Command> {
    cmd.get_subcommands()
        .filter(|sub| !sub.is_hide_set())
        .collect()
}

fn is_visible_user_arg(arg: &Arg) -> bool {
    !arg.is_hide_set()
        && !matches!(
            arg.get_action(),
            ArgAction::Help | ArgAction::HelpShort | ArgAction::HelpLong | ArgAction::Version
        )
}

fn collect_local_arg_ids(
    cmd: &Command,
    path: &mut Vec<String>,
    out: &mut BTreeMap<Vec<String>, BTreeSet<String>>,
) {
    let visible = visible_subcommands(cmd);
    if visible.is_empty() {
        let ids: BTreeSet<String> = cmd
            .get_arguments()
            .filter(|arg| is_visible_user_arg(arg) && (path.is_empty() || !arg.is_global_set()))
            .map(|arg| arg.get_id().as_str().to_owned())
            .collect();
        out.insert(path.clone(), ids);
    } else {
        for sub in visible {
            path.push(sub.get_name().to_owned());
            collect_local_arg_ids(sub, path, out);
            path.pop();
        }
    }
}

fn walk_leaves(
    cmd: &Command,
    path: &mut Vec<String>,
    local_ids_by_path: &BTreeMap<Vec<String>, BTreeSet<String>>,
    annotations: &BTreeMap<Vec<String>, &CommandAnnotation>,
    seen_paths: &mut BTreeSet<Vec<String>>,
    out: &mut Vec<CommandHelp>,
    errors: &mut Vec<String>,
) {
    for sub in visible_subcommands(cmd) {
        path.push(sub.get_name().to_owned());
        if visible_subcommands(sub).is_empty() {
            seen_paths.insert(path.clone());
            match annotations.get(path) {
                Some(annotation) => {
                    let local_ids = local_ids_by_path.get(path);
                    let args: Vec<&Arg> = sub
                        .get_arguments()
                        .filter(|arg| {
                            is_visible_user_arg(arg)
                                && local_ids.is_some_and(|ids| ids.contains(arg.get_id().as_str()))
                        })
                        .collect();
                    out.push(build_leaf_entry(sub, path, &args, annotation, errors));
                }
                None => errors.push(format!(
                    "missing annotation for command `{}`",
                    path.join(" ")
                )),
            }
        } else {
            walk_leaves(
                sub,
                path,
                local_ids_by_path,
                annotations,
                seen_paths,
                out,
                errors,
            );
        }
        path.pop();
    }
}

fn build_leaf_entry(
    cmd: &Command,
    path: &[String],
    args: &[&Arg],
    annotation: &CommandAnnotation,
    errors: &mut Vec<String>,
) -> CommandHelp {
    let arguments: Vec<ArgumentHelp> = args.iter().copied().map(describe_arg).collect();

    let mut effect_flags = BTreeMap::new();
    for (flag, effect) in annotation.effect_flags {
        let flag_exists = arguments.iter().any(|arg| {
            arg.long.as_deref() == Some(*flag)
                || arg.short.as_deref() == Some(*flag)
                || arg.aliases.iter().any(|alias| alias == flag)
        });
        if !flag_exists {
            errors.push(format!(
                "effect_flags for `{}` names unknown flag `{flag}`",
                path.join(" ")
            ));
        }
        effect_flags.insert((*flag).to_owned(), *effect);
    }

    let local_arg_ids: BTreeSet<&str> = args.iter().map(|arg| arg.get_id().as_str()).collect();
    let mut conflict_pairs: BTreeSet<[String; 2]> = BTreeSet::new();
    for arg in args {
        let Some(lhs) = arg_display_name(arg) else {
            continue;
        };
        for other in cmd.get_arg_conflicts_with(arg) {
            if !local_arg_ids.contains(other.get_id().as_str()) {
                continue;
            }
            let Some(rhs) = arg_display_name(other) else {
                continue;
            };
            if lhs == rhs {
                continue;
            }
            let pair = if lhs < rhs {
                [lhs.clone(), rhs]
            } else {
                [rhs, lhs.clone()]
            };
            conflict_pairs.insert(pair);
        }
    }
    let conflicts = conflict_pairs
        .into_iter()
        .map(|[a, b]| vec![a, b])
        .collect();

    let (available, feature) = match annotation.unavailable_feature {
        Some(feature) => (Some(false), Some(feature.to_owned())),
        None => (None, None),
    };

    CommandHelp {
        path: path.to_vec(),
        about: cmd
            .get_about()
            .map(|text| text.to_string())
            .unwrap_or_default(),
        takes_documents: annotation
            .takes_documents
            .iter()
            .map(|doc| (*doc).to_owned())
            .collect(),
        effect: annotation.effect,
        effect_flags,
        reaches: annotation.reaches.to_vec(),
        available,
        feature,
        arguments,
        conflicts,
    }
}

fn describe_arg(arg: &Arg) -> ArgumentHelp {
    let long = arg.get_long().map(|name| format!("--{name}"));
    let short = arg.get_short().map(|ch| format!("-{ch}"));
    let positional = arg
        .is_positional()
        .then(|| arg.get_id().as_str().to_owned());

    let takes_values = arg.get_action().takes_values();
    let value_name = takes_values
        .then(|| {
            arg.get_value_names()
                .and_then(|names| names.first())
                .map(|name| name.as_str().to_owned())
        })
        .flatten();

    let value_type = infer_value_type(arg, value_name.as_deref());

    let possible_values = if takes_values {
        arg.get_possible_values()
            .into_iter()
            .filter(|value| !value.is_hide_set())
            .map(|value| value.get_name().to_owned())
            .collect()
    } else {
        Vec::new()
    };

    let default = if takes_values {
        let defaults: Vec<String> = arg
            .get_default_values()
            .iter()
            .map(|value| value.to_string_lossy().into_owned())
            .collect();
        (!defaults.is_empty()).then(|| defaults.join(","))
    } else {
        None
    };

    let repeatable = matches!(arg.get_action(), ArgAction::Append | ArgAction::Count)
        || arg.get_value_delimiter().is_some()
        || arg
            .get_num_args()
            .is_some_and(|range| range.max_values() > 1);

    let aliases = arg
        .get_visible_aliases()
        .unwrap_or_default()
        .into_iter()
        .map(|alias| format!("--{alias}"))
        .collect();

    let help = arg.get_help().map(|text| text.to_string());
    let (minimum, maximum) = if takes_values && value_type == "integer" {
        integer_range(arg)
    } else {
        (None, None)
    };

    ArgumentHelp {
        long,
        short,
        positional,
        value_name,
        value_type,
        possible_values,
        default,
        required: arg.is_required_set(),
        repeatable,
        aliases,
        help,
        minimum,
        maximum,
    }
}

/// The integer bounds the parser enforces, found by asking the parser itself so that no second
/// declaration can drift from it. Both bounds are exported when either is narrower than the type.
fn integer_range(arg: &Arg) -> (Option<i64>, Option<i64>) {
    let id = arg.get_value_parser().type_id();
    let (low, high): (i128, i128) = if id == TypeId::of::<u8>() {
        (0, u8::MAX.into())
    } else if id == TypeId::of::<u16>() {
        (0, u16::MAX.into())
    } else if id == TypeId::of::<u32>() {
        (0, u32::MAX.into())
    } else if id == TypeId::of::<u64>() || id == TypeId::of::<usize>() {
        (0, i64::MAX.into())
    } else if id == TypeId::of::<i8>() {
        (i8::MIN.into(), i8::MAX.into())
    } else if id == TypeId::of::<i16>() {
        (i16::MIN.into(), i16::MAX.into())
    } else if id == TypeId::of::<i32>() {
        (i32::MIN.into(), i32::MAX.into())
    } else {
        (i64::MIN.into(), i64::MAX.into())
    };
    let accepts = |value: i128| {
        // Only the value parser: relations such as `requires` name arguments the probe lacks.
        let probe = clap::Arg::new("value")
            .action(clap::ArgAction::Set)
            .allow_hyphen_values(true)
            .value_parser(arg.get_value_parser().clone());
        let args = vec![value.to_string()];
        clap::Command::new("probe")
            .no_binary_name(true)
            .disable_help_flag(true)
            .disable_version_flag(true)
            .arg(probe)
            .try_get_matches_from(args)
            .is_ok()
    };
    let probe_min = |from: i128, to: i128| {
        // Smallest accepted value in [from, to], when the accepted values are contiguous.
        let (mut lo, mut hi) = (from, to);
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            if accepts(mid) { hi = mid } else { lo = mid + 1 }
        }
        lo
    };
    let probe_max = |from: i128, to: i128| {
        let (mut lo, mut hi) = (from, to);
        while lo < hi {
            let mid = lo + (hi - lo + 1) / 2;
            if accepts(mid) { lo = mid } else { hi = mid - 1 }
        }
        lo
    };
    // Anchor on a value the parser accepts: try the type's edges and zero.
    let Some(anchor) = [low, 0.clamp(low, high), high, 1.clamp(low, high)]
        .into_iter()
        .find(|value| accepts(*value))
    else {
        return (None, None);
    };
    let minimum = probe_min(low, anchor);
    let maximum = probe_max(anchor, high);
    if minimum == low && maximum == high {
        return (None, None);
    }
    (i64::try_from(minimum).ok(), i64::try_from(maximum).ok())
}

fn infer_value_type(arg: &Arg, value_name: Option<&str>) -> String {
    match arg.get_action() {
        ArgAction::SetTrue | ArgAction::SetFalse => return "boolean".to_owned(),
        ArgAction::Count => return "integer".to_owned(),
        _ => {}
    }
    if value_name.is_some_and(|name| name.contains('=')) {
        return "key_value".to_owned();
    }
    let id = arg.get_value_parser().type_id();
    if id == TypeId::of::<bool>() {
        "boolean".to_owned()
    } else if id == TypeId::of::<u8>()
        || id == TypeId::of::<u16>()
        || id == TypeId::of::<u32>()
        || id == TypeId::of::<u64>()
        || id == TypeId::of::<usize>()
        || id == TypeId::of::<i8>()
        || id == TypeId::of::<i16>()
        || id == TypeId::of::<i32>()
        || id == TypeId::of::<i64>()
        || id == TypeId::of::<isize>()
    {
        "integer".to_owned()
    } else if id == TypeId::of::<f32>() || id == TypeId::of::<f64>() {
        "number".to_owned()
    } else if id == TypeId::of::<PathBuf>() {
        "path".to_owned()
    } else {
        "string".to_owned()
    }
}

fn arg_display_name(arg: &Arg) -> Option<String> {
    if let Some(long) = arg.get_long() {
        Some(format!("--{long}"))
    } else if let Some(short) = arg.get_short() {
        Some(format!("-{short}"))
    } else if arg.is_positional() {
        Some(arg.get_id().as_str().to_owned())
    } else {
        None
    }
}

fn argument_help_key(arg: &ArgumentHelp) -> String {
    if let Some(long) = &arg.long {
        long.clone()
    } else if let Some(short) = &arg.short {
        short.clone()
    } else if let Some(positional) = &arg.positional {
        positional.clone()
    } else {
        String::new()
    }
}

fn resolve_visible_path(
    cmd: &Command,
    path: &[String],
) -> Result<Vec<String>, PathResolutionError> {
    let mut current = cmd;
    let mut resolved = Vec::with_capacity(path.len());
    for segment in path {
        let Some(next) = visible_subcommands(current)
            .into_iter()
            .find(|sub| sub.get_name() == segment || sub.get_all_aliases().any(|a| a == segment))
        else {
            return Err(PathResolutionError {
                valid_prefix: resolved,
                unknown: segment.clone(),
            });
        };
        resolved.push(next.get_name().to_owned());
        current = next;
    }
    Ok(resolved)
}

fn find_visible_subcommand_mut<'a>(
    mut current: &'a mut Command,
    path: &[String],
) -> Result<&'a mut Command, PathResolutionError> {
    let mut valid_prefix = Vec::with_capacity(path.len());
    for segment in path {
        let matched_name = visible_subcommands(current)
            .into_iter()
            .find(|sub| sub.get_name() == segment || sub.get_all_aliases().any(|a| a == segment))
            .map(|sub| sub.get_name().to_owned());
        let Some(name) = matched_name else {
            return Err(PathResolutionError {
                valid_prefix,
                unknown: segment.clone(),
            });
        };
        valid_prefix.push(name.clone());
        current = current
            .find_subcommand_mut(&name)
            .expect("matched visible subcommand exists");
    }
    Ok(current)
}

fn verify_groups_and_abouts(cmd: &Command, path: &mut Vec<String>, errors: &mut Vec<String>) {
    let visible = visible_subcommands(cmd);
    if !path.is_empty()
        && cmd
            .get_about()
            .is_none_or(|a| a.to_string().trim().is_empty())
    {
        errors.push(format!(
            "command `{}` has empty `about` text",
            path.join(" ")
        ));
    }
    if !visible.is_empty() && !cmd.is_arg_required_else_help_set() {
        let root_has_local_args = path.is_empty()
            && cmd
                .get_arguments()
                .any(|arg| is_visible_user_arg(arg) && !arg.is_global_set());
        if !root_has_local_args {
            let label = if path.is_empty() {
                cmd.get_name().to_owned()
            } else {
                path.join(" ")
            };
            errors.push(format!(
                "group `{label}` does not set `arg_required_else_help`"
            ));
        }
    }
    for sub in visible {
        path.push(sub.get_name().to_owned());
        verify_groups_and_abouts(sub, path, errors);
        path.pop();
    }
}

fn collect_clap_leaf_arg_keys(
    cmd: &Command,
    path: &mut Vec<String>,
    local_ids_by_path: &BTreeMap<Vec<String>, BTreeSet<String>>,
    out: &mut BTreeMap<Vec<String>, Vec<String>>,
) {
    let visible = visible_subcommands(cmd);
    if path.is_empty() {
        let root_local_keys: Vec<String> = cmd
            .get_arguments()
            .filter(|arg| is_visible_user_arg(arg) && !arg.is_global_set())
            .filter_map(arg_display_name)
            .collect();
        if visible.is_empty() || !root_local_keys.is_empty() {
            out.insert(Vec::new(), root_local_keys);
        }
    }
    if visible.is_empty() {
        if !path.is_empty() {
            let local_ids = local_ids_by_path.get(path);
            let keys: Vec<String> = cmd
                .get_arguments()
                .filter(|arg| {
                    is_visible_user_arg(arg)
                        && local_ids.is_some_and(|ids| ids.contains(arg.get_id().as_str()))
                })
                .filter_map(arg_display_name)
                .collect();
            out.insert(path.clone(), keys);
        }
    } else {
        for sub in visible {
            path.push(sub.get_name().to_owned());
            collect_clap_leaf_arg_keys(sub, path, local_ids_by_path, out);
            path.pop();
        }
    }
}

#[cfg(test)]
#[path = "../tests/unit/help/tests.rs"]
mod tests;

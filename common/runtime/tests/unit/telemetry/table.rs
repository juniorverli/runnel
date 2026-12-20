use super::*;

fn args(words: &[&str]) -> Vec<OsString> {
    words.iter().map(OsString::from).collect()
}

fn tree() -> clap::Command {
    clap::Command::new("tool")
        .arg(
            clap::Arg::new("json")
                .long("json")
                .global(true)
                .action(clap::ArgAction::SetTrue),
        )
        .subcommand(clap::Command::new("validate"))
        .subcommand(clap::Command::new("flat-parts"))
        .subcommand(
            clap::Command::new("cache")
                .subcommand(clap::Command::new("prune").visible_alias("clean")),
        )
}

const TABLE: &CommandTable = &[
    (&["validate"], observed("tool.validate")),
    (&["flat-parts"], observed("tool.flat_parts")),
    (&["cache", "prune"], CommandTelemetry::Own),
];

#[test]
fn the_operation_of_a_command_is_the_prefix_and_its_path_with_underscores() {
    assert_eq!(operation_name("tool", &["validate"]), "tool.validate");
    assert_eq!(operation_name("tool", &["flat-parts"]), "tool.flat_parts");
    assert_eq!(
        operation_name("runnel-ops", &["attachments", "inventory"]),
        "runnel-ops.attachments.inventory"
    );
}

#[test]
fn the_invoked_command_is_the_one_clap_selects() {
    let path = |words: &[&str]| invoked_path(tree(), &args(words));
    assert_eq!(path(&["tool", "validate"]), ["validate"]);
    assert_eq!(path(&["tool", "--json", "validate"]), ["validate"]);
    assert_eq!(path(&["tool", "cache", "prune"]), ["cache", "prune"]);
    // An alias resolves to the command's own name.
    assert_eq!(path(&["tool", "cache", "clean"]), ["cache", "prune"]);
    assert!(path(&["tool", "no-such-command"]).is_empty());
    assert!(path(&["tool"]).is_empty());
}

#[test]
fn a_path_finds_its_entry_and_an_unlisted_path_has_none() {
    let found = |words: &[&str]| telemetry_of(TABLE, &invoked_path(tree(), &args(words)));
    assert_eq!(
        found(&["tool", "flat-parts"]),
        Some(&observed("tool.flat_parts"))
    );
    assert_eq!(
        found(&["tool", "cache", "prune"]),
        Some(&CommandTelemetry::Own)
    );
    assert_eq!(found(&["tool", "no-such-command"]), None);
    // A path that stops at a group is not a leaf.
    assert_eq!(telemetry_of(TABLE, &["cache".to_owned()]), None);
}

#[test]
fn an_observed_command_counts_an_exit_code_two_as_class_other() {
    assert_eq!(
        observed("tool.validate"),
        CommandTelemetry::Observed {
            operation: "tool.validate",
            start_failure_class: "other",
        }
    );
}

fn annotation(path: &'static [&'static str]) -> crate::help::CommandAnnotation {
    crate::help::CommandAnnotation {
        path,
        takes_documents: &[],
        effect: crate::help::Effect::None,
        effect_flags: &[],
        reaches: &[],
        unavailable_feature: None,
    }
}

#[test]
fn a_table_that_covers_every_command_once_is_accepted() {
    let annotations = [
        annotation(&["validate"]),
        annotation(&["flat-parts"]),
        annotation(&["cache", "prune"]),
    ];
    assert_eq!(verify_table("tool", &annotations, TABLE), Ok(()));
}

#[test]
fn a_command_without_an_entry_and_an_entry_without_a_command_are_named() {
    let annotations = [annotation(&["validate"]), annotation(&["cache", "prune"])];
    let errors = verify_table("tool", &annotations, TABLE).unwrap_err();
    assert_eq!(
        errors,
        ["telemetry entry `flat-parts` is no visible command"]
    );
    let annotations = [
        annotation(&["validate"]),
        annotation(&["flat-parts"]),
        annotation(&["cache", "prune"]),
        annotation(&["new-command"]),
    ];
    let errors = verify_table("tool", &annotations, TABLE).unwrap_err();
    assert_eq!(errors, ["`new-command` has no telemetry entry"]);
}

#[test]
fn a_path_listed_twice_a_wrong_operation_and_an_unknown_class_are_named() {
    const BAD: &CommandTable = &[
        (&["validate"], observed("tool.validate")),
        (&["validate"], observed("tool.validate")),
        (&["flat-parts"], observed("tool.flat-parts")),
        (
            &["cache", "prune"],
            CommandTelemetry::Observed {
                operation: "tool.cache.prune",
                start_failure_class: "invented",
            },
        ),
    ];
    let annotations = [
        annotation(&["validate"]),
        annotation(&["flat-parts"]),
        annotation(&["cache", "prune"]),
    ];
    let errors = verify_table("tool", &annotations, BAD).unwrap_err();
    assert_eq!(errors.len(), 3, "{errors:?}");
    assert!(errors[0].contains("`validate` has 2 telemetry entries"));
    assert!(
        errors
            .iter()
            .any(|error| error.contains("not `tool.flat_parts`"))
    );
    assert!(errors.iter().any(|error| error.contains("`invented`")));
}

#[test]
fn the_paths_a_table_selects_are_sorted_and_joined() {
    assert_eq!(
        paths_where(TABLE, |telemetry| matches!(
            telemetry,
            CommandTelemetry::Observed { .. }
        )),
        ["flat-parts", "validate"]
    );
    assert_eq!(
        paths_where(TABLE, |telemetry| *telemetry == CommandTelemetry::Own),
        ["cache prune"]
    );
}

use super::*;

fn words(list: &[&str]) -> Vec<String> {
    list.iter().map(|word| (*word).to_owned()).collect()
}

/// The error Clap reports for `arguments` against a tool with `status` and `state reset`.
fn unknown_argument(arguments: &[&str]) -> clap::Error {
    clap::Command::new("tool")
        .subcommand(clap::Command::new("status"))
        .subcommand(clap::Command::new("state").subcommand(clap::Command::new("reset")))
        .try_get_matches_from(arguments)
        .expect_err("the arguments carry a flag the tool does not know")
}

const REMOVED: &[RemovedFlag] = &[
    RemovedFlag {
        path: &["status"],
        flag: "--pipeline-id",
        reason: REASON_PIPELINE_ID,
    },
    RemovedFlag {
        path: &["state", "reset"],
        flag: "--pipeline-id",
        reason: REASON_PIPELINE_ID,
    },
];

#[test]
fn the_command_path_skips_the_flags_before_the_command_and_stops_at_one_after_it() {
    assert_eq!(
        command_path_from_args(words(&["runnel", "status", "--pipeline-id", "p"])),
        ["status"]
    );
    assert_eq!(
        command_path_from_args(words(&["runnel", "--json", "state", "reset", "--x"])),
        ["state", "reset"]
    );
    assert_eq!(
        command_path_from_args(words(&["runnel", "--log-level", "debug", "status"])),
        ["status"]
    );
    assert_eq!(
        command_path_from_args(words(&[
            "runnel",
            "--log_level",
            "debug",
            "state",
            "show",
            "x"
        ])),
        ["state", "show"]
    );
    assert!(command_path_from_args(words(&["runnel", "--", "status"])).is_empty());
    assert!(command_path_from_args(words(&["runnel"])).is_empty());
}

#[test]
fn a_removed_flag_is_refused_with_its_replacement_and_the_help_of_its_command() {
    let arguments = ["tool", "status", "--pipeline-id", "p"];
    let error = unknown_argument(&arguments);
    assert_eq!(
        removed_flag_diagnostic(&error, "tool", REMOVED, words(&arguments)),
        Some(
            "error: `--pipeline-id` was removed; pass `--pipeline` (the pipeline id is read from \
             the Pipeline document). See `tool status --help`."
                .to_owned()
        )
    );
}

#[test]
fn a_removed_flag_of_a_nested_command_names_the_whole_path() {
    let arguments = ["tool", "state", "reset", "--pipeline-id=p"];
    let error = unknown_argument(&arguments);
    let text = removed_flag_diagnostic(&error, "tool", REMOVED, words(&arguments))
        .expect("the flag was removed from `state reset`");
    assert!(text.contains("`--pipeline-id` was removed"), "{text}");
    assert!(text.ends_with("See `tool state reset --help`."), "{text}");
}

#[test]
fn a_flag_that_was_not_removed_from_the_command_is_not_explained() {
    // The same flag under a command the table does not list.
    let arguments = ["tool", "state", "--pipeline-id", "p"];
    let error = unknown_argument(&arguments);
    assert_eq!(
        removed_flag_diagnostic(&error, "tool", REMOVED, words(&arguments)),
        None
    );
    // Another flag under a listed command.
    let arguments = ["tool", "status", "--other", "p"];
    let error = unknown_argument(&arguments);
    assert_eq!(
        removed_flag_diagnostic(&error, "tool", REMOVED, words(&arguments)),
        None
    );
}

#[test]
fn an_error_that_is_not_an_unknown_argument_is_not_explained() {
    let error = clap::Command::new("tool")
        .subcommand(clap::Command::new("status"))
        .try_get_matches_from(["tool", "nothing-like-it"])
        .expect_err("no such command");
    assert_ne!(error.kind(), clap::error::ErrorKind::UnknownArgument);
    assert_eq!(
        removed_flag_diagnostic(&error, "tool", REMOVED, words(&["tool", "status"])),
        None
    );
}

#[test]
fn the_log_variables_of_each_executable_are_its_own() {
    use runnel_core::product::env;
    assert_eq!(RUNTIME_LOG.level, env::LOG_LEVEL);
    assert_eq!(RUNTIME_LOG.quiet, env::QUIET);
    assert_eq!(TRANSFORM_LOG.level, env::TRANSFORM_LOG_LEVEL);
    assert_eq!(TRANSFORM_LOG.quiet, env::TRANSFORM_QUIET);
    assert_eq!(ENRICH_LOG.level, env::ENRICH_LOG_LEVEL);
    assert_eq!(ENRICH_LOG.quiet, env::ENRICH_QUIET);
}

#[test]
fn an_unobserved_command_runs_as_it_is_and_an_observed_one_returns_its_exit_code() {
    let ran = std::cell::Cell::new(0);
    let code = run_observed(None, || {
        ran.set(ran.get() + 1);
        ExitCode::from(3)
    });
    assert_eq!(code, ExitCode::from(3));
    let code = run_observed(Some(&CommandTelemetry::Own), || {
        ran.set(ran.get() + 1);
        ExitCode::from(4)
    });
    assert_eq!(code, ExitCode::from(4));
    let code = run_observed(Some(&crate::telemetry::observed("tool.status")), || {
        ran.set(ran.get() + 1);
        ExitCode::SUCCESS
    });
    assert_eq!(code, ExitCode::SUCCESS);
    assert_eq!(ran.get(), 3);
}

use super::*;

#[test]
fn an_exit_code_follows_the_terminal_state() {
    assert_eq!(failed_exit_code("succeeded"), None);
    assert_eq!(failed_exit_code("failed"), Some(EXIT_RUN_FAILED));
    assert_eq!(failed_exit_code("cancelled"), Some(EXIT_RUN_CANCELLED));
}

#[test]
fn a_run_refused_because_the_pipeline_is_held_exits_75_and_any_other_failure_keeps_its_code() {
    assert_eq!(EXIT_RETRY_LATER, 75);
    assert_eq!(
        run_failure_exit_code("failed", Some("pipeline_active")),
        EXIT_RETRY_LATER
    );
    assert_eq!(run_failure_exit_code("failed", Some("storage_failed")), 3);
    assert_eq!(run_failure_exit_code("failed", None), 3);
    assert_eq!(run_failure_exit_code("cancelled", Some("cancelled")), 4);
    // An outcome that is not known stays a failed run.
    assert_eq!(
        run_failure_exit_code("unknown", Some("commit_outcome_unknown")),
        3
    );
}

#[test]
fn process_codes_are_stable_across_binaries() {
    assert_eq!(
        [
            EXIT_SUCCESS,
            EXIT_FAILURE,
            EXIT_NOT_STARTED,
            EXIT_RUN_FAILED,
            EXIT_RUN_CANCELLED,
            EXIT_USAGE,
            EXIT_RETRY_LATER,
        ],
        [0, 1, 2, 3, 4, 64, 75]
    );
    assert_eq!(Exit::code(EXIT_NOT_STARTED).0, ExitCode::from(2));
    assert_eq!(failed_exit_code("running"), None);
    assert_eq!(failed_exit_code("unknown"), None);
}

#[test]
fn clap_help_and_version_are_successful_but_bad_arguments_are_usage_errors() {
    use clap::error::ErrorKind;

    for kind in [ErrorKind::DisplayHelp, ErrorKind::DisplayVersion] {
        assert_eq!(
            cli_diagnostic_code(&clap::Error::raw(kind, "")),
            EXIT_SUCCESS
        );
    }
    for kind in [
        ErrorKind::UnknownArgument,
        ErrorKind::InvalidValue,
        ErrorKind::MissingRequiredArgument,
        ErrorKind::DisplayHelpOnMissingArgumentOrSubcommand,
    ] {
        assert_eq!(cli_diagnostic_code(&clap::Error::raw(kind, "")), EXIT_USAGE);
    }
}

#[test]
fn format_cli_error_names_help_path_for_text_and_json_refusals() {
    use clap::{CommandFactory, Parser, Subcommand};

    #[derive(Parser)]
    #[command(
        name = "demo",
        disable_help_subcommand = true,
        arg_required_else_help = true
    )]
    struct DemoCli {
        #[arg(long, global = true)]
        json: bool,
        #[arg(long, global = true)]
        log_level: Option<String>,
        #[command(subcommand)]
        command: DemoCommand,
    }

    #[derive(Subcommand)]
    enum DemoCommand {
        /// Group command.
        Group(GroupArgs),
    }

    #[derive(clap::Args)]
    #[command(disable_help_subcommand = true, arg_required_else_help = true)]
    struct GroupArgs {
        #[command(subcommand)]
        command: GroupCommand,
    }

    #[derive(Subcommand)]
    enum GroupCommand {
        /// Leaf verb.
        Run {
            #[arg(long)]
            target: String,
        },
    }

    let cmd = DemoCli::command();
    let parse_err = |argv: &[&str]| {
        let os: Vec<OsString> = argv.iter().map(OsString::from).collect();
        let err = DemoCli::try_parse_from(&os).err().expect("usage error");
        format_cli_error(&cmd, &os, &err)
    };

    // Missing required argument names full subcommand path.
    let (code, to_stderr, text) = parse_err(&["demo", "--log-level", "debug", "group", "run"]);
    assert_eq!(code, EXIT_USAGE);
    assert!(to_stderr);
    assert!(
        text.trim_end()
            .ends_with("Run 'demo help group run' for its arguments."),
        "{text}"
    );
    assert!(!text.contains("try '--help'"), "{text}");

    // Unknown argument on root names `demo help`.
    let (code, to_stderr, text) = parse_err(&["demo", "--bogus"]);
    assert_eq!(code, EXIT_USAGE);
    assert!(to_stderr);
    assert!(
        text.trim_end()
            .ends_with("Run 'demo help' for its arguments."),
        "{text}"
    );

    // Group without verb lists verbs and ends with `demo help group`.
    let (code, to_stderr, text) = parse_err(&["demo", "group"]);
    assert_eq!(code, EXIT_USAGE);
    assert!(to_stderr);
    assert!(text.contains("Leaf verb"), "{text}");
    assert!(
        text.trim_end()
            .ends_with("Run 'demo help group' for its arguments."),
        "{text}"
    );

    // JSON refusal includes `"help": ["group", "run"]`.
    let (code, to_stderr, text) = parse_err(&["demo", "--json", "group", "run"]);
    assert_eq!(code, EXIT_USAGE);
    assert!(to_stderr);
    let json: serde_json::Value = serde_json::from_str(&text).expect("JSON error");
    assert_eq!(json["help"], serde_json::json!(["group", "run"]));

    // `--help` stays exit 0 on stdout untouched.
    let (code, to_stderr, text) = parse_err(&["demo", "--help"]);
    assert_eq!(code, EXIT_SUCCESS);
    assert!(!to_stderr);
    assert!(text.contains("Usage: demo"), "{text}");
}

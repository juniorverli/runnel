use super::*;

#[test]
fn env_reference_resolves_a_present_variable_and_refuses_an_absent_one() {
    let present = EnvSecrets
        .access("env:PATH", Duration::from_secs(1))
        .expect("PATH is set for every test process");
    assert_eq!(present.version, "env:PATH@1");
    assert!(!present.value.is_empty());
    assert!(matches!(
        EnvSecrets.access(
            "env:RUNNEL_ABSENT_VARIABLE_FOR_TESTS",
            Duration::from_secs(1)
        ),
        Err(ExecutionError::Secret)
    ));
    assert!(matches!(
        EnvSecrets.access("env:PATH", Duration::ZERO),
        Err(ExecutionError::Deadline)
    ));
}

#[test]
fn is_set_answers_without_a_value_and_refuses_what_access_refuses() {
    assert!(EnvSecrets::is_set("env:PATH"));
    assert!(!EnvSecrets::is_set("env:RUNNEL_ABSENT_VARIABLE_FOR_TESTS"));
    assert!(!EnvSecrets::is_set("env:1-bad"));
    assert!(!EnvSecrets::is_set("PATH"));
}

#[test]
fn env_syntax_accepts_only_the_reference_and_resolved_forms() {
    let syntax = EnvSyntax;
    for accepted in ["env:A", "env:_x9", "env:PATH", "env:PATH@1"] {
        assert!(syntax.parses(accepted), "{accepted}");
    }
    let longest = format!("env:A{}", "b".repeat(127));
    assert!(syntax.parses(&longest));
    let too_long = format!("env:A{}", "b".repeat(128));
    for refused in [
        "env:",
        "env:1ABC",
        "env:A-B",
        "env:A@2",
        "env:A@1@1",
        "env: A",
        "ENV:A",
        "env:@1",
        too_long.as_str(),
    ] {
        assert!(!syntax.parses(refused), "{refused}");
    }
}

#[test]
fn env_syntax_pins_resolve_to_the_fixed_version_only() {
    let syntax = EnvSyntax;
    assert!(!syntax.is_pinned("env:NAME"));
    assert!(!syntax.is_pinned("env:NAME@1"));
    assert!(syntax.check_pin("env:NAME", "env:NAME@1"));
    assert!(syntax.check_pin("env:NAME@1", "env:NAME@1"));
    assert!(!syntax.check_pin("env:NAME", "env:OTHER@1"));
    assert!(!syntax.check_pin("env:NAME", "env:NAME@2"));
    assert!(!syntax.check_pin("env:NAME", "env:NAME"));
    assert!(!syntax.check_pin("not-env", "env:NAME@1"));
    assert_eq!(syntax.secret_of("env:NAME"), "env:NAME");
    assert_eq!(syntax.latest("env:NAME"), "env:NAME");
}

#[test]
fn env_handles_is_the_whole_env_namespace() {
    assert!(EnvSecrets::handles("env:PATH"));
    assert!(EnvSecrets::handles("env:not a name"));
    assert!(!EnvSecrets::handles("projects-like-text"));
}

/// The reserved names refuse at the syntax, whether or not the variable is set.
#[test]
fn serve_token_variables_are_never_accepted_as_an_env_reference() {
    for name in RESERVED_VARIABLES {
        let reference = format!("env:{name}");
        assert!(names_reserved_variable(&reference), "{reference}");
        assert!(names_reserved_variable(&format!("{reference}@1")));
        assert!(!EnvSyntax.parses(&reference), "{reference}");
        assert!(!EnvSyntax.parses(&format!("{reference}@1")));
        let lower = reference.to_ascii_lowercase();
        assert!(!EnvSyntax.parses(&lower), "{lower}");
    }
    assert_eq!(
        RESERVED_VARIABLES,
        [
            "RUNNEL_SERVE_AUTH_TOKEN",
            "RUNNEL_SERVE_AUTH_TOKEN_SHA256",
            "RUNNEL_SERVE_AUTH_PREVIOUS_TOKEN",
            "RUNNEL_SERVE_AUTH_PREVIOUS_TOKEN_SHA256",
            "RUNNEL_TRANSFORM_SERVE_TOKEN",
            "RUNNEL_TRANSFORM_SERVE_TOKEN_SHA256",
            "RUNNEL_TRANSFORM_SERVE_PREVIOUS_TOKEN",
            "RUNNEL_TRANSFORM_SERVE_PREVIOUS_TOKEN_SHA256",
        ]
    );
    // Neighbours stay readable.
    assert!(EnvSyntax.parses("env:RUNNEL_SERVE_AUTH_HEADER"));
    assert!(EnvSyntax.parses("env:RUNNEL_TRANSFORM_SERVE_TOKEN_HEADER"));
    assert!(EnvSyntax.parses("env:MY_RUNNEL_TRANSFORM_SERVE_TOKEN"));
}

/// The variable of a reserved name holds a value in the process, and `access` and `is_set` still
/// refuse it. The test runs this binary again with the variables set, because the tree forbids the
/// `unsafe` that `std::env::set_var` needs.
#[test]
fn a_set_serve_token_variable_is_still_refused_by_access_and_is_set() {
    let program = std::env::current_exe().unwrap();
    let mut command = std::process::Command::new(program);
    command.args([
        "--exact",
        "secrets::env::tests::reserved_variables_set_child",
        "--ignored",
        "--nocapture",
    ]);
    for name in RESERVED_VARIABLES {
        command.env(name, "a-value-the-child-must-not-be-able-to-read");
    }
    let output = command.output().unwrap();
    assert!(
        output.status.success(),
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        String::from_utf8_lossy(&output.stdout).contains("1 passed"),
        "the child test did not run"
    );
}

/// Run only by `a_set_serve_token_variable_is_still_refused_by_access_and_is_set`, in a process
/// whose environment holds the reserved variables.
#[test]
#[ignore = "runs in a child process with the reserved variables set"]
fn reserved_variables_set_child() {
    for name in RESERVED_VARIABLES {
        assert!(std::env::var_os(name).is_some(), "{name} is not set here");
        let reference = format!("env:{name}");
        assert!(!EnvSecrets::is_set(&reference), "{name}");
        assert!(matches!(
            EnvSecrets.access(&reference, Duration::from_secs(1)),
            Err(ExecutionError::Secret)
        ));
    }
    // A variable that is not reserved, set the same way, is read.
    assert!(EnvSecrets::is_set("env:PATH"));
}

//! The Sluice child of a serve project without running it: its command line, its share of the
//! process memory, and how a refusal of `sluice validate` is reported.
use super::*;

const MIB: usize = 1024 * 1024;

fn runner(memory_bytes: Option<usize>, runs: u32) -> SluiceRunner {
    let resources = match memory_bytes {
        Some(bytes) => ResourceArgs::default().with_memory_limit_bytes(bytes),
        None => ResourceArgs::default(),
    };
    SluiceRunner {
        program: PathBuf::from("/opt/example/sluice"),
        runs,
        resources,
        memory: memory_environment(memory_bytes, runs),
        children: Arc::new(Children::default()),
    }
}

fn arguments(command: &Command) -> Vec<String> {
    command
        .get_args()
        .map(|arg| arg.to_string_lossy().into_owned())
        .collect()
}

fn environment(command: &Command, name: &str) -> Option<Option<String>> {
    command
        .get_envs()
        .find(|(key, _)| *key == name)
        .map(|(_, value)| value.map(|value| value.to_string_lossy().into_owned()))
}

#[test]
fn a_sluice_run_gets_the_document_the_key_json_and_one_run_share_of_the_memory() {
    let runner = runner(Some(1024 * MIB), 4);
    let command = runner.command(
        Path::new("/srv/derived/connection.yaml"),
        None,
        "after:00000000-0000-4000-8000-000000000001",
    );
    assert_eq!(command.get_program(), "/opt/example/sluice");
    assert_eq!(
        arguments(&command),
        [
            "run",
            "--connection",
            "/srv/derived/connection.yaml",
            "--idempotency-key=after:00000000-0000-4000-8000-000000000001",
            "--json",
            "--memory-limit-bytes",
            "268435456",
        ]
    );
    // The share of memory_bytes is the child's instance memory, from which Sluice sizes its stage.
    assert_eq!(
        environment(&command, INSTANCE_MEMORY_ENV),
        Some(Some((256 * MIB).to_string()))
    );
    // No pin is set, and none is inherited.
    assert_eq!(environment(&command, CONNECTION_PIN_ENV), Some(None));
}

#[test]
fn a_sluice_child_never_inherits_the_serve_token_variables() {
    let command = runner(None, 2).command(Path::new("c.yaml"), None, "key");
    let removed: Vec<_> = command
        .get_envs()
        .filter(|(_, value)| value.is_none())
        .map(|(name, _)| name.to_string_lossy().into_owned())
        .collect();
    for name in runnel_core::serve_auth::SERVE_ENV_VARIABLES {
        assert!(removed.iter().any(|r| r == name), "{name} is inherited");
    }
}

#[test]
fn a_pinned_entry_hands_its_pin_to_sluice() {
    let pin = "ab".repeat(32);
    let command = runner(None, 2).command(Path::new("c.yaml"), Some(&pin), "key");
    assert_eq!(environment(&command, CONNECTION_PIN_ENV), Some(Some(pin)));
    assert!(!arguments(&command).contains(&"--memory-limit-bytes".to_owned()));
}

#[test]
fn the_memory_share_divides_the_project_memory_among_its_runs() {
    assert_eq!(
        memory_environment(Some(512 * MIB), 2),
        [(INSTANCE_MEMORY_ENV.to_owned(), (256 * MIB).to_string())]
    );
    // Without memory_bytes the instance memory is split the same way as for a run child.
    assert_eq!(memory_environment(None, 3), child_environment(3));
}

#[test]
fn a_refusal_keeps_sluice_diagnostics_at_the_entry_place() {
    let output = r#"[{"code":"RNL-SLUICE-SQL-SYNTAX","document":"connection","path":"/sluice/outputs/legs/sql","message":"m"}]"#;
    let found = refusal(2, output);
    assert_eq!(found.len(), 2);
    assert_eq!(found[0]["code"], project::TRANSFORM_INVALID);
    assert_eq!(found[0]["path"], "/connections/2");
    assert_eq!(found[1]["code"], "RNL-SLUICE-SQL-SYNTAX");
    assert_eq!(found[1]["path"], "/connections/2/sluice/outputs/legs/sql");
    let plain = refusal(0, "sluice: something else");
    assert_eq!(plain.len(), 1);
    assert_eq!(plain[0]["detail"], "sluice: something else");
}

#[cfg(feature = "otel")]
#[test]
fn a_sluice_child_gets_only_its_runs_trace_environment() {
    use crate::commands::telemetry::trace_context::remote_context;

    const PARENT: &str = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
    let child_env = |command: &Command, key: &str| {
        command
            .get_envs()
            .find(|(name, _)| *name == key)
            .map(|(_, value)| value.map(|value| value.to_string_lossy().into_owned()))
    };
    let runner = runner(None, 1);
    {
        let _attached = remote_context(Some(PARENT), Some("vendor=value")).attach();
        let command = runner.command(Path::new("c.yaml"), None, "key");
        assert_eq!(
            child_env(&command, "RUNNEL_TRACEPARENT"),
            Some(Some(PARENT.into()))
        );
        assert_eq!(
            child_env(&command, "RUNNEL_TRACESTATE"),
            Some(Some("vendor=value".into()))
        );
    }
    let _attached = remote_context(None, None).attach();
    let command = runner.command(Path::new("c.yaml"), None, "key");
    assert_eq!(child_env(&command, "RUNNEL_TRACEPARENT"), Some(None));
    assert_eq!(child_env(&command, "RUNNEL_TRACESTATE"), Some(None));
}

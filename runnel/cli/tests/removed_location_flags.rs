//! T27: removed location flags exit 64 (`EXIT_USAGE`), name `--connection` as the replacement,
//! and name the command's help path.
use std::process::Command;

fn runnel() -> Command {
    Command::new(env!("CARGO_BIN_EXE_runnel"))
}

#[test]
fn removed_location_flags_exit_64_with_replacement_and_help_path() {
    let cases: &[(&[&str], &str, &str)] = &[
        (
            &[
                "status",
                "--connection-id",
                "orders",
                "--connection",
                "connection.yaml",
                "--run-id",
                "00000000-0000-0000-0000-000000000001",
            ],
            "--connection-id",
            "runnel status --help",
        ),
        (
            &[
                "status",
                "--database",
                "state.duckdb",
                "--run-id",
                "00000000-0000-0000-0000-000000000001",
            ],
            "--database",
            "runnel status --help",
        ),
        (
            &[
                "state",
                "reset",
                "--connection-id",
                "orders",
                "--connection",
                "connection.yaml",
                "--stream-key",
                "items",
                "--confirm",
                "items",
            ],
            "--connection-id",
            "runnel state reset --help",
        ),
        (
            &[
                "state",
                "import",
                "--from",
                "airbyte",
                "--state-file",
                "state.json",
                "--connection",
                "connection.yaml",
                "--bucket",
                "example-bucket",
            ],
            "--bucket",
            "runnel state import --help",
        ),
        (
            &[
                "run",
                "--connection",
                "connection.yaml",
                "--control-database",
                "control.duckdb",
            ],
            "--control-database",
            "runnel run --help",
        ),
        (
            &[
                "serve",
                "--connection",
                "connection.yaml",
                "--control-database",
                "control.duckdb",
            ],
            "--control-database",
            "runnel serve --help",
        ),
    ];

    for (args, flag, help_path) in cases {
        let output = runnel().args(*args).output().expect("runnel runs");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert_eq!(
            output.status.code(),
            Some(64),
            "expected exit 64 for {args:?}; stderr:\n{stderr}"
        );
        assert!(
            stderr.contains(flag),
            "expected stderr to name removed flag {flag} for {args:?}; stderr:\n{stderr}"
        );
        assert!(
            stderr.contains("--connection"),
            "expected stderr to name replacement --connection for {args:?}; stderr:\n{stderr}"
        );
        assert!(
            stderr.contains(help_path),
            "expected stderr to name help path `{help_path}` for {args:?}; stderr:\n{stderr}"
        );
    }
}

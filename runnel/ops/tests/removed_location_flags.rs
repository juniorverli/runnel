//! T27 (runnel-ops): removed location flags exit 64 (`EXIT_USAGE`), name `--connection` as the
//! replacement, and name the command's help path.
use std::process::Command;

fn runnel_ops() -> Command {
    Command::new(env!("CARGO_BIN_EXE_runnel-ops"))
}

#[test]
fn removed_location_flags_exit_64_with_replacement_and_help_path() {
    let cases: &[(&[&str], &str, &str)] = &[
        (
            &[
                "history",
                "audit",
                "--connection-id",
                "orders",
                "--connection",
                "connection.yaml",
            ],
            "--connection-id",
            "runnel-ops history audit --help",
        ),
        (
            &["history", "audit", "--database", "state.duckdb"],
            "--database",
            "runnel-ops history audit --help",
        ),
        (
            &[
                "history",
                "index",
                "--connection-id",
                "orders",
                "--connection",
                "connection.yaml",
            ],
            "--connection-id",
            "runnel-ops history index --help",
        ),
        (
            &["history", "index", "--database", "state.duckdb"],
            "--database",
            "runnel-ops history index --help",
        ),
        (
            &[
                "attachments",
                "inventory",
                "--connection",
                "connection.yaml",
                "--connection-id",
                "orders",
                "--stream",
                "items",
                "--pointer-generation",
                "1",
                "--descriptor",
                "desc.json",
                "--format",
                "parquet",
            ],
            "--connection-id",
            "runnel-ops attachments inventory --help",
        ),
    ];

    for (args, flag, help_path) in cases {
        let output = runnel_ops().args(*args).output().expect("runnel-ops runs");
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

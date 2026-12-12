//! `runnel sluice` is a hidden stub that refuses with `RNL-COMMAND-MOVED` and exit code 2,
//! pointing the operator to the `sluice` executable.
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

struct Scratch(PathBuf);

impl Scratch {
    fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "runnel-sluice-stub-{name}-{}-{}",
            std::process::id(),
            uuid::Uuid::new_v4()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }

    fn command(&self, args: &[&str]) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_runnel"));
        command
            .args(args)
            .env("PATH", "")
            .env_remove("RUNNEL_SLUICE_BIN");
        command
    }

    fn write_executable(&self, relative: &str, body: &str) -> PathBuf {
        let path = self.0.join(relative);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(&path, body).unwrap();
        #[cfg(unix)]
        fs::set_permissions(&path, std::os::unix::fs::PermissionsExt::from_mode(0o755)).unwrap();
        path
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn text(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

#[test]
fn u13_t22_runnel_sluice_stub_refuses_with_exit_2_and_names_sluice() {
    let scratch = Scratch::new("refusal");
    let output: Output = scratch
        .command(&["sluice", "run", "--connection", "c.yaml"])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(2), "{}", text(&output.stderr));
    let stderr = text(&output.stderr);
    assert!(stderr.contains("RNL-COMMAND-MOVED"), "{stderr}");
    assert!(stderr.contains("sluice is its own executable"), "{stderr}");
    assert!(
        stderr.contains("sluice run --connection c.yaml"),
        "{stderr}"
    );
    assert!(output.stdout.is_empty(), "{}", text(&output.stdout));

    // Flags without an explicit subcommand still suggest `sluice run ...`.
    let implicit = scratch
        .command(&["sluice", "--connection", "c.yaml"])
        .output()
        .unwrap();
    assert_eq!(implicit.status.code(), Some(2));
    let stderr = text(&implicit.stderr);
    assert!(stderr.contains("RNL-COMMAND-MOVED"), "{stderr}");
    assert!(
        stderr.contains("sluice run --connection c.yaml"),
        "{stderr}"
    );

    // Even `--help` on the stub refuses with exit 2 (disable_help_flag).
    let help = scratch.command(&["sluice", "--help"]).output().unwrap();
    assert_eq!(help.status.code(), Some(2), "{}", text(&help.stderr));
    assert!(text(&help.stderr).contains("RNL-COMMAND-MOVED"));
}

#[test]
fn u13_t22_runnel_sluice_stub_reports_location_or_install_hint_and_stays_hidden() {
    let scratch = Scratch::new("location");
    let fake = scratch.write_executable("fake/sluice", "#!/bin/sh\nexit 0\n");

    // When RUNNEL_SLUICE_BIN points to an executable, the refusal notes it was found.
    let found = scratch
        .command(&["sluice", "validate", "--connection", "c.yaml"])
        .env("RUNNEL_SLUICE_BIN", &fake)
        .output()
        .unwrap();
    assert_eq!(found.status.code(), Some(2));
    let stderr = text(&found.stderr);
    assert!(stderr.contains("RNL-COMMAND-MOVED"), "{stderr}");
    assert!(
        stderr.contains("sluice validate --connection c.yaml"),
        "{stderr}"
    );
    assert!(stderr.contains("RUNNEL_SLUICE_BIN"), "{stderr}");

    // When not found (and not beside runnel), the refusal includes install guidance naming
    // RUNNEL_SLUICE_BIN without mentioning PATH.
    let missing_bin = scratch.0.join("absent/sluice");
    let missing = scratch
        .command(&["sluice", "run", "--connection", "c.yaml"])
        .env("RUNNEL_SLUICE_BIN", &missing_bin)
        .output()
        .unwrap();
    assert_eq!(missing.status.code(), Some(2));
    let stderr = text(&missing.stderr);
    assert!(stderr.contains("RNL-COMMAND-MOVED"), "{stderr}");
    assert!(stderr.contains("RUNNEL_SLUICE_BIN"), "{stderr}");

    // Hidden from `runnel --help` Commands section and `runnel help sluice`.
    let top = scratch.command(&["--help"]).output().unwrap();
    assert_eq!(top.status.code(), Some(0));
    let top_commands = text(&top.stdout)
        .lines()
        .skip_while(|line| *line != "Commands:")
        .skip(1)
        .take_while(|line| line.starts_with("  "))
        .filter_map(|line| line.split_whitespace().next())
        .map(str::to_owned)
        .collect::<Vec<_>>();
    assert!(
        !top_commands.iter().any(|name| name == "sluice"),
        "sluice must be hidden from top-level commands: {top_commands:?}"
    );

    let help_sluice = scratch.command(&["help", "sluice"]).output().unwrap();
    assert_eq!(help_sluice.status.code(), Some(64));
}

#[test]
fn the_old_name_of_the_command_is_an_unknown_subcommand() {
    let scratch = Scratch::new("old-name");
    let output = scratch
        .command(&["transform", "validate", "--connection", "c.yaml"])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(64));
    let stderr = text(&output.stderr);
    assert!(
        stderr.contains("unrecognized subcommand 'transform'"),
        "{stderr}"
    );
    assert!(!stderr.contains("similar"), "{stderr}");
    assert!(!stderr.contains("sluice"), "{stderr}");
}

#[allow(dead_code)]
fn _keep_path_import(_: &Path) {}

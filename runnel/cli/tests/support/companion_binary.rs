//! Test-only: a binary of another package, built the way a user would build it, into a Cargo target
//! directory of its own.
//!
//! `runnel-ops` and `runnel-transform-cli` cannot be dependencies of this package, so a test that
//! runs one of their binaries builds it with a nested `cargo build`. That build must not write
//! into the target directory of the test run. A workspace run unifies the features of the shared
//! crates (`cargo test --workspace --features runnel/duckdb,...` turns `duckdb` on for
//! `runnel-destinations` in every binary), and a nested build with the default features of the
//! package would replace `target/<profile>/<binary>` with a build that has a different set of
//! destinations. Every later test that runs `CARGO_BIN_EXE_<binary>` of that package would then run
//! the replaced file, not the one its own test executable was built with. The nested build
//! therefore goes to `<target dir>/companions`, with the default features and the profile of this
//! test, and the shared binaries are never touched.
//!
//! A companion with more features than the default (`runnel-ops` with `s3` or `azure`, which the
//! object-store emulator proofs run) is built into a directory of its own, `companions-<features>`,
//! for the same reason: two feature sets must never write the same file.

// Integration test binaries each use a subset of these helpers.
#![allow(dead_code)]

use std::path::{Path, PathBuf};
use std::process::Command;

/// The binary `bin` of `package`, built with the default features into `<target dir>/companions`
/// in the profile of the `runnel` binary under test, and up to date when this returns.
///
/// All the tests of a run share that directory, so the third-party crates compile once for every
/// companion. A second call finds the build fresh and costs a Cargo no-op.
pub fn companion_binary(package: &str, bin: &str) -> PathBuf {
    companion_binary_with(package, bin, &[])
}

/// The same binary built with the default features and `features` besides. Each feature set has
/// its own directory, so builds of different sets never replace each other's file.
pub fn companion_binary_with(package: &str, bin: &str, features: &[&str]) -> PathBuf {
    let runnel = Path::new(env!("CARGO_BIN_EXE_runnel"));
    let profile_dir = runnel.parent().expect("the binary has a directory");
    let profile = profile_dir
        .file_name()
        .and_then(|name| name.to_str())
        .expect("the profile directory has a name");
    let target_dir = profile_dir.parent().expect("the profile has a target dir");
    let companions = target_dir.join(if features.is_empty() {
        "companions".to_owned()
    } else {
        format!("companions-{}", features.join("-"))
    });
    let mut build = Command::new(std::env::var_os("CARGO").unwrap_or_else(|| "cargo".into()));
    build
        .args(["build", "--locked", "-p", package, "--bin", bin])
        .arg("--target-dir")
        .arg(&companions);
    if !features.is_empty() {
        build.arg("--features").arg(features.join(","));
    }
    match profile {
        "debug" => {}
        "release" => {
            build.arg("--release");
        }
        other => {
            build.args(["--profile", other]);
        }
    }
    let output = build
        .output()
        .unwrap_or_else(|error| panic!("run cargo build for {bin}: {error}"));
    assert!(
        output.status.success(),
        "the {bin} binary did not build in {}:\n{}",
        companions.display(),
        String::from_utf8_lossy(&output.stderr)
    );
    companions
        .join(profile)
        .join(format!("{bin}{}", std::env::consts::EXE_SUFFIX))
}

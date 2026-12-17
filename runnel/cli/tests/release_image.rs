//! Checks the release image, binary list and local build utilities.

use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

use serde_json::Value;

const LIST: &str = "deploy/release-binaries.txt";
const BUILD_SCRIPT: &str = "deploy/build-binaries.sh";
const PUBLISH_SCRIPT: &str = "dev/scripts/publish-release-binaries.sh";
const TEST_DOCKERFILE: &str = "dev/scripts/cloud-build-test-image/Dockerfile.runtime-only";
/// The image of the Kubernetes end-to-end job: ubuntu, tini and the small binary, never published.
const E2E_DOCKERFILE: &str = "deploy/orchestrators/e2e/kubernetes/Dockerfile";
const RELEASE_WORKFLOW: &str = ".github/workflows/release.yml";
const TEST_BUILD: &str = "dev/scripts/cloud-build-test-image/cloudbuild.yaml";
const RELEASE_BUILD: &str = "dev/scripts/cloud-build-release-image/cloudbuild.yaml";
const MAIN_DOCKERFILE: &str = "deploy/Dockerfile";
const PLATFORM: &str = "linux-amd64";

fn root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn read(relative: &str) -> String {
    let path = root().join(relative);
    fs::read_to_string(&path).unwrap_or_else(|error| panic!("{}: {error}", path.display()))
}

fn yaml(relative: &str) -> Value {
    serde_saphyr::from_str(&read(relative)).unwrap_or_else(|error| panic!("{relative}: {error}"))
}

/// The `(package, binary)` pairs of the list, in order.
fn declared() -> Vec<(String, String)> {
    declared_in(&read(LIST))
}

fn declared_in(text: &str) -> Vec<(String, String)> {
    text.lines()
        .map(str::trim)
        .filter(|line| !line.is_empty() && !line.starts_with('#'))
        .map(|line| {
            let words: Vec<&str> = line.split_whitespace().collect();
            assert_eq!(
                words.len(),
                2,
                "list line `{line}` is not `<package> <binary>`"
            );
            (words[0].to_string(), words[1].to_string())
        })
        .collect()
}

/// Every workspace member manifest, as `(package name, binary names)`.
fn workspace_binaries() -> Vec<(String, Vec<String>)> {
    let workspace = read("Cargo.toml");
    let members_line = workspace
        .lines()
        .find(|line| line.starts_with("members = ["))
        .expect("the workspace lists its members on one line");
    members_line
        .split('"')
        .skip(1)
        .step_by(2)
        .map(|member| {
            let manifest = read(&format!("{member}/Cargo.toml"));
            let package = quoted_after(&manifest, "[package]", "name").expect("a package name");
            let mut binaries = Vec::new();
            let mut rest = manifest.as_str();
            while let Some(index) = rest.find("[[bin]]") {
                rest = &rest[index..];
                binaries.extend(quoted_after(rest, "[[bin]]", "name"));
                rest = &rest["[[bin]]".len()..];
            }
            (package, binaries)
        })
        .collect()
}

/// The quoted value of the first `key = "value"` line after `header`.
fn quoted_after(text: &str, header: &str, key: &str) -> Option<String> {
    let after = &text[text.find(header)? + header.len()..];
    let prefix = format!("{key} = \"");
    after
        .lines()
        .take_while(|line| !line.starts_with('['))
        .find_map(|line| line.strip_prefix(prefix.as_str()))
        .and_then(|value| value.split('"').next())
        .map(str::to_string)
}

/// Every instruction that starts with `keyword`, comments dropped and continued lines joined.
fn instructions(dockerfile: &str, keyword: &str) -> Vec<String> {
    let mut joined = Vec::new();
    let mut pending = String::new();
    for line in dockerfile.lines().map(str::trim) {
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        match line.strip_suffix('\\') {
            Some(head) => pending.push_str(&format!("{head} ")),
            None => {
                pending.push_str(line);
                joined.push(std::mem::take(&mut pending));
            }
        }
    }
    joined
        .into_iter()
        .filter(|instruction| {
            instruction
                .split_whitespace()
                .next()
                .is_some_and(|word| word.eq_ignore_ascii_case(keyword))
        })
        .collect()
}

#[test]
fn every_declared_binary_is_a_workspace_binary() {
    let workspace = workspace_binaries();
    let list = declared();
    assert!(!list.is_empty(), "{LIST} names no binary");
    for (package, binary) in &list {
        let (_, binaries) = workspace
            .iter()
            .find(|(name, _)| name == package)
            .unwrap_or_else(|| panic!("{LIST}: package {package} is not a workspace member"));
        let produced = if binaries.is_empty() {
            vec![package.clone()]
        } else {
            binaries.clone()
        };
        assert!(
            produced.contains(binary),
            "{LIST}: package {package} builds {produced:?}, not {binary}"
        );
    }
    let names: BTreeSet<&str> = list.iter().map(|(_, binary)| binary.as_str()).collect();
    assert_eq!(names.len(), list.len(), "{LIST} repeats a binary");
    for required in [
        "runnel",
        "runnel-ops",
        "runnel-transform",
        "runnel-enrich",
        "runnel-mcp",
    ] {
        assert!(names.contains(required), "{LIST} must name {required}");
    }
}

#[test]
fn the_release_dockerfile_copies_exactly_the_declared_binaries() {
    let dockerfile = read(MAIN_DOCKERFILE);
    let builds = instructions(&dockerfile, "RUN");
    assert!(
        builds
            .iter()
            .any(|run| run.contains("deploy/build-binaries.sh /out/bin")),
        "the builder must run {BUILD_SCRIPT} into /out/bin"
    );
    let copies = instructions(&dockerfile, "COPY");
    assert_eq!(
        copies,
        [
            "COPY . .",
            "COPY --from=builder /out/bin/ /usr/local/bin/",
            "COPY --from=builder /out/docs/ /usr/share/doc/runnel/",
            "COPY --from=builder /out/manifests/ /usr/share/runnel/manifests/",
        ],
        "the runtime stage copies the binaries and official manifests"
    );
    assert_eq!(
        instructions(&dockerfile, "ENTRYPOINT").last().unwrap(),
        "ENTRYPOINT [\"/usr/bin/tini\", \"--\", \"/usr/local/bin/runnel\"]",
        "the entrypoint stays runnel"
    );
    assert_eq!(instructions(&dockerfile, "USER"), ["USER runnel"]);
    assert!(
        !dockerfile.contains("COPY deploy/runtime-config/"),
        "runtime configuration is external"
    );
}

#[test]
fn every_dockerfile_uses_the_reviewed_context_and_copy_rules() {
    let output = Command::new("git")
        .current_dir(root())
        .args([
            "ls-files",
            "--cached",
            "--others",
            "--exclude-standard",
            "--",
            "*Dockerfile*",
        ])
        .output()
        .unwrap();
    assert!(output.status.success());
    let listing = String::from_utf8(output.stdout).unwrap();
    let paths: BTreeSet<_> = listing
        .lines()
        .filter(|path| root().join(path).is_file())
        .collect();
    assert_eq!(
        paths,
        [MAIN_DOCKERFILE, TEST_DOCKERFILE, E2E_DOCKERFILE]
            .into_iter()
            .collect()
    );
    for path in paths {
        assert!(instructions(&read(path), "ADD").is_empty(), "{path}");
        assert!(!root().join(format!("{path}.dockerignore")).exists());
    }
}

#[test]
fn the_test_dockerfile_copies_the_same_output_directory() {
    let dockerfile = read(TEST_DOCKERFILE);
    assert_eq!(
        instructions(&dockerfile, "COPY"),
        [
            "COPY sources/ sources/",
            "COPY out/ /usr/local/bin/",
            "COPY --from=manifests /out/manifests/ /usr/share/runnel/manifests/"
        ]
    );
    let runs = instructions(&dockerfile, "RUN");
    assert!(runs.iter().any(|run| {
        run.contains("sha256sum --check sources/image-manifest-allowlist.sha256")
            && run.ends_with("done < sources/image-manifest-allowlist.sha256")
    }));
    assert_eq!(
        instructions(&dockerfile, "ENTRYPOINT"),
        ["ENTRYPOINT [\"/usr/local/bin/runnel\"]"]
    );
}

#[test]
fn release_runtime_inherits_the_licensed_nonroot_base_and_is_the_default() {
    let dockerfile = read(MAIN_DOCKERFILE);
    assert_eq!(
        instructions(&dockerfile, "FROM").last().unwrap(),
        "FROM base AS runtime"
    );
    let base = dockerfile.split("FROM base AS ops").next().unwrap();
    assert!(base.contains("USER runnel"));
    assert!(base.contains("org.opencontainers.image.licenses=\"Apache-2.0\""));
    // The image runs Runnel's own commands: no stage packages it as an Airbyte connector.
    assert!(!dockerfile.contains("airbyte"));
}

#[test]
fn the_test_build_configuration_is_valid_and_complete() {
    let path = TEST_BUILD;
    let required = ["_CACHE", "_IMAGE", "_LTO", "_CGU"];
    let config = yaml(path);
    let substitutions = config["substitutions"]
        .as_object()
        .unwrap_or_else(|| panic!("{path}: no substitutions"));
    for name in required {
        assert!(
            substitutions.contains_key(name),
            "{path}: missing substitution {name}"
        );
    }
    let text = read(path);
    for (name, value) in substitutions {
        if name == "_IMAGE" || name == "_CACHE" || name == "_BINARIES" {
            let value = value.as_str().expect("a string");
            assert!(
                value.is_empty()
                    || value.contains("example-project")
                    || value.contains("example-bucket"),
                "{path}: {name} must be a placeholder, got {value}"
            );
        }
        assert!(
            text.contains(&format!("${{{name}}}")),
            "{path}: substitution {name} is never used"
        );
    }
    assert!(
        config["steps"]
            .as_array()
            .is_some_and(|steps| !steps.is_empty()),
        "{path}: no steps"
    );
    assert_eq!(
        config["images"],
        Value::from(vec!["${_IMAGE}"]),
        "{path}: the image is pushed"
    );
}

#[test]
fn the_release_workflow_builds_both_targets_with_the_workspace_release_profile() {
    let config = yaml(RELEASE_WORKFLOW);
    assert!(config["jobs"]["build"]["timeout-minutes"].as_u64().unwrap() >= 60);
    let text = read(RELEASE_WORKFLOW);
    for target in ["runtime", "ops"] {
        assert!(text.contains(&format!(
            "docker buildx build --file {MAIN_DOCKERFILE} --target {target}"
        )));
    }
    assert!(!read(MAIN_DOCKERFILE).contains("CARGO_PROFILE_RELEASE_LTO"));
    let cargo = read("Cargo.toml");
    assert!(
        cargo.contains("lto = \"fat\""),
        "Cargo.toml [profile.release] is fat LTO"
    );
}

#[test]
fn the_test_build_is_cached_and_without_lto() {
    let config = yaml(TEST_BUILD);
    assert_eq!(config["substitutions"]["_LTO"], "off");
    let text = read(TEST_BUILD);
    assert!(text.contains("CARGO_PROFILE_RELEASE_LTO=${_LTO}"));
    assert!(
        text.contains("deploy/build-binaries.sh out"),
        "the test build uses {BUILD_SCRIPT}"
    );
    assert!(
        text.contains("${_CACHE}"),
        "the test build restores and saves the target cache"
    );
    assert!(
        !text.contains("cargo build --locked --release --package runnel &&"),
        "no hard-coded single-binary build"
    );
}

/// The Cloud Build release config builds the file and the target that the release workflow builds,
/// with the build arguments the Dockerfile declares, and names no file that does not exist.
#[test]
fn the_release_build_configuration_builds_the_real_dockerfile_and_target() {
    let config = yaml(RELEASE_BUILD);
    let text = read(RELEASE_BUILD);
    assert!(!text.contains("Dockerfile.release"));
    let image = config["steps"]
        .as_array()
        .and_then(|steps| steps.iter().find(|step| step["id"] == "image"))
        .expect("an image step");
    let args: Vec<&str> = image["args"]
        .as_array()
        .expect("docker build arguments")
        .iter()
        .map(|arg| arg.as_str().expect("a string"))
        .collect();
    let after = |flag: &str| {
        let at = args.iter().position(|arg| *arg == flag);
        at.and_then(|at| args.get(at + 1).copied())
    };
    assert_eq!(after("-f"), Some(MAIN_DOCKERFILE));
    assert!(root().join(MAIN_DOCKERFILE).is_file());
    assert_eq!(after("--target"), Some("runtime"));
    let dockerfile = read(MAIN_DOCKERFILE);
    for argument in ["RUNNEL_FEATURES", "RUNNEL_OPS_FEATURES"] {
        assert!(
            dockerfile.contains(&format!("ARG {argument}=")),
            "{MAIN_DOCKERFILE} declares {argument}"
        );
        assert!(
            args.iter()
                .any(|arg| arg.starts_with(&format!("{argument}="))),
            "{RELEASE_BUILD} passes {argument}"
        );
    }
    assert_eq!(config["substitutions"]["_FEATURES"], "");
    assert_eq!(config["substitutions"]["_OPS_FEATURES"], "");
    // Every script the config runs exists.
    assert!(root().join(PUBLISH_SCRIPT).is_file());
    assert!(text.contains(PUBLISH_SCRIPT));
    assert_eq!(config["images"], Value::from(vec!["${_IMAGE}"]));
}

fn run(command: &mut Command) -> Output {
    command
        .output()
        .unwrap_or_else(|error| panic!("cannot run {command:?}: {error}"))
}

fn scratch(name: &str) -> PathBuf {
    let directory = std::env::temp_dir().join(format!(
        "runnel-release-image-{name}-{}",
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&directory);
    fs::create_dir_all(&directory).expect("create scratch directory");
    directory
}

fn write_executable(path: &Path, text: &str) {
    use std::os::unix::fs::PermissionsExt;
    fs::write(path, text).expect("write script");
    fs::set_permissions(path, fs::Permissions::from_mode(0o755)).expect("chmod");
}

/// Where the fake cargo logs, for each call, the package and the profile settings it was given.
fn profile_log(log: &Path) -> PathBuf {
    log.with_file_name("profile.log")
}

/// A fake cargo that logs its arguments and leaves a file for the package's binary.
fn fake_cargo(directory: &Path, log: &Path) -> PathBuf {
    let path = directory.join("fake-cargo");
    let script = format!(
        "#!/usr/bin/env bash\nset -eu\nprintf '%s\\n' \"$*\" >> '{}'\nwhile [ $# -gt 0 ]; do [ \"$1\" = --package ] && package=$2; shift; done\nprintf '%s lto=%s cgu=%s\\n' \"$package\" \"${{CARGO_PROFILE_RELEASE_LTO-unset}}\" \"${{CARGO_PROFILE_RELEASE_CODEGEN_UNITS-unset}}\" >> '{}'\ncase $package in runnel-transform-cli) name=runnel-transform;; runnel-enrich-cli) name=runnel-enrich;; *) name=$package;; esac\nmkdir -p \"$CARGO_TARGET_DIR/release\"\nprintf 'binary' > \"$CARGO_TARGET_DIR/release/$name\"\nchmod +x \"$CARGO_TARGET_DIR/release/$name\"\n",
        log.display(),
        profile_log(log).display()
    );
    write_executable(&path, &script);
    path
}

#[test]
fn the_build_script_builds_and_stages_exactly_the_declared_binaries() {
    let directory = scratch("build");
    let log = directory.join("cargo.log");
    let cargo = fake_cargo(&directory, &log);
    let output_dir = directory.join("out");
    let output = run(Command::new("bash")
        .arg(root().join(BUILD_SCRIPT))
        .arg(&output_dir)
        .env("CARGO", &cargo)
        .env("CARGO_TARGET_DIR", directory.join("target"))
        .env("RUNNEL_FEATURES", "http,gcs,localfs")
        .env_remove("RUNNEL_OPS_FEATURES"));
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let staged: BTreeSet<String> = fs::read_dir(&output_dir)
        .expect("output directory")
        .map(|entry| {
            entry
                .expect("entry")
                .file_name()
                .to_string_lossy()
                .into_owned()
        })
        .collect();
    let expected: BTreeSet<String> = declared().into_iter().map(|(_, binary)| binary).collect();
    assert_eq!(
        staged, expected,
        "the output directory holds exactly the declared binaries"
    );
    let calls = fs::read_to_string(&log).expect("cargo log");
    let calls: Vec<&str> = calls.lines().collect();
    assert_eq!(calls.len(), expected.len(), "one cargo build per binary");
    assert!(
        calls
            .iter()
            .all(|call| call.starts_with("build --locked --release --package "))
    );
    assert!(calls.iter().any(|call| {
        call.ends_with("--package runnel --no-default-features --features http,gcs,localfs")
    }));
    assert!(
        calls
            .iter()
            .any(|call| call.ends_with("--package runnel-ops")),
        "empty features keep the package default"
    );
    let _ = fs::remove_dir_all(&directory);
}

/// The profile settings the fake cargo saw, as `package -> "lto=... cgu=..."`.
fn profile_settings(log: &Path) -> std::collections::BTreeMap<String, String> {
    fs::read_to_string(profile_log(log))
        .expect("profile log")
        .lines()
        .map(|line| {
            let (package, settings) = line.split_once(' ').expect("package and settings");
            (package.to_owned(), settings.to_owned())
        })
        .collect()
}

/// The release profile (fat LTO, one codegen unit) is the one of every binary of the image but one:
/// `runnel-transform` links the DataFusion SQL engine, and fat LTO over it ran out of memory on a 16 GB
/// builder, so `deploy/build-binaries.sh` builds that package with the values of `release-dev`. A
/// second package, or the loss of the exception, is a decision that changes this test.
#[test]
fn only_the_transform_binary_is_built_with_thin_lto_and_16_codegen_units() {
    let cargo_toml = read("Cargo.toml");
    let release_dev = cargo_toml
        .split("[profile.release-dev]")
        .nth(1)
        .expect("a release-dev profile");
    assert!(release_dev.contains("lto = \"thin\"") && release_dev.contains("codegen-units = 16"));
    let release = cargo_toml
        .split("[profile.release]")
        .nth(1)
        .and_then(|text| text.split("[profile.").next())
        .expect("a release profile");
    assert!(release.contains("lto = \"fat\"") && release.contains("codegen-units = 1\n"));

    let directory = scratch("build-profile");
    let log = directory.join("cargo.log");
    let cargo = fake_cargo(&directory, &log);
    let run_build = |name: &str, setting: Option<(&str, &str)>| {
        let _ = fs::remove_file(profile_log(&log));
        let output_dir = directory.join(name);
        let mut command = Command::new("bash");
        command
            .arg(root().join(BUILD_SCRIPT))
            .arg(&output_dir)
            .env("CARGO", &cargo)
            .env("CARGO_TARGET_DIR", directory.join("target"))
            .env_remove("CARGO_PROFILE_RELEASE_LTO")
            .env_remove("CARGO_PROFILE_RELEASE_CODEGEN_UNITS");
        if let Some((key, value)) = setting {
            command.env(key, value);
        }
        let output = run(&mut command);
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        profile_settings(&log)
    };
    let packages: BTreeSet<String> = declared().into_iter().map(|(package, _)| package).collect();
    assert!(packages.contains("runnel-transform-cli"));

    let seen = run_build("default", None);
    assert_eq!(seen.keys().cloned().collect::<BTreeSet<_>>(), packages);
    for (package, settings) in &seen {
        let expected = if package == "runnel-transform-cli" {
            "lto=thin cgu=16"
        } else {
            "lto=unset cgu=unset"
        };
        assert_eq!(settings, expected, "{package}");
    }

    // A setting of the caller wins over the exception, as in the Cloud Build test image (no LTO).
    let seen = run_build("caller", Some(("CARGO_PROFILE_RELEASE_LTO", "off")));
    assert_eq!(seen["runnel-transform-cli"], "lto=off cgu=16");
    assert_eq!(seen["runnel"], "lto=off cgu=unset");

    // The Dockerfile sets nothing: the exception is in the script alone.
    let dockerfile = read(MAIN_DOCKERFILE);
    assert!(!dockerfile.contains("CARGO_PROFILE") && !dockerfile.contains("RUSTFLAGS"));
    let _ = fs::remove_dir_all(&directory);
}

#[test]
fn the_build_script_follows_a_list_with_one_more_line() {
    let directory = scratch("build-extra");
    let log = directory.join("cargo.log");
    let cargo = fake_cargo(&directory, &log);
    let list = directory.join("list.txt");
    fs::write(
        &list,
        "# comment\n\nrunnel runnel\nrunnel-enrich-cli runnel-enrich\n",
    )
    .expect("write list");
    let output_dir = directory.join("out");
    let output = run(Command::new("bash")
        .arg(root().join(BUILD_SCRIPT))
        .arg(&output_dir)
        .env("CARGO", &cargo)
        .env("BINARY_LIST", &list)
        .env("CARGO_TARGET_DIR", directory.join("target")));
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(output_dir.join("runnel").is_file() && output_dir.join("runnel-enrich").is_file());
    assert!(
        !output_dir.join("runnel-transform").exists(),
        "a binary that is not listed is not built"
    );
    let _ = fs::remove_dir_all(&directory);
}

#[test]
fn the_build_script_rejects_a_malformed_list_and_a_missing_argument() {
    let directory = scratch("build-bad");
    let list = directory.join("list.txt");
    fs::write(&list, "runnel\n").expect("write list");
    let output = run(Command::new("bash")
        .arg(root().join(BUILD_SCRIPT))
        .arg(directory.join("out"))
        .env("CARGO", "false")
        .env("BINARY_LIST", &list));
    assert_eq!(output.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&output.stderr).contains("malformed line"));
    let output = run(Command::new("bash").arg(root().join(BUILD_SCRIPT)));
    assert_eq!(output.status.code(), Some(2));
    let _ = fs::remove_dir_all(&directory);
}

#[test]
fn the_scripts_fail_on_any_error_and_name_no_binary() {
    for path in [BUILD_SCRIPT, PUBLISH_SCRIPT] {
        let text = read(path);
        assert!(text.starts_with("#!/usr/bin/env bash\n"), "{path}: shebang");
        assert!(
            text.contains("\nset -euo pipefail\n"),
            "{path}: must set -euo pipefail"
        );
        assert!(
            text.contains("release-binaries.txt"),
            "{path}: reads the list"
        );
        for (_, binary) in declared() {
            if binary == "runnel" {
                continue;
            }
            for line in text
                .lines()
                .filter(|line| !line.trim_start().starts_with('#') && !line.contains("_FEATURES"))
            {
                assert!(
                    !line
                        .split(|c: char| !(c.is_alphanumeric() || c == '-'))
                        .any(|word| word == binary),
                    "{path}: names the binary {binary} outside the list: {line}"
                );
            }
        }
    }
}

fn fake_gcloud(directory: &Path, log: &Path) -> PathBuf {
    let path = directory.join("fake-gcloud");
    let script = format!(
        "#!/usr/bin/env bash\nset -eu\nprintf '%s\\n' \"$*\" >> '{}'\nfor argument in \"$@\"; do case $argument in /*) mkdir -p '{}/uploaded' && cp \"$argument\" '{}/uploaded/';; esac; done\n",
        log.display(),
        directory.display(),
        directory.display()
    );
    write_executable(&path, &script);
    path
}

fn binary_directory(directory: &Path, extra: Option<&str>) -> PathBuf {
    let bin = directory.join("bin");
    fs::create_dir_all(&bin).expect("bin directory");
    for (_, binary) in declared() {
        write_executable(&bin.join(&binary), &format!("#!/bin/sh\necho {binary}\n"));
    }
    if let Some(name) = extra {
        write_executable(&bin.join(name), "#!/bin/sh\n");
    }
    bin
}

#[test]
fn the_publish_script_uploads_one_tarball_and_one_checksum_per_binary() {
    let directory = scratch("publish");
    let log = directory.join("gcloud.log");
    let gcloud = fake_gcloud(&directory, &log);
    let bin = binary_directory(&directory, None);
    let output = run(Command::new("bash")
        .arg(root().join(PUBLISH_SCRIPT))
        .args([
            bin.to_str().unwrap(),
            "gs://example-bucket/releases/",
            "1.2.3",
        ])
        .env("GCLOUD", &gcloud));
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let uploaded = directory.join("uploaded");
    for (_, binary) in declared() {
        let archive = format!("{binary}-1.2.3-{PLATFORM}.tar.gz");
        let tarball = uploaded.join(&archive);
        let checksum =
            fs::read_to_string(uploaded.join(format!("{archive}.sha256"))).expect("checksum file");
        let (hash, name) = checksum.trim().split_once("  ").expect("sha256sum format");
        assert_eq!(hash.len(), 64);
        assert!(
            hash.bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        );
        assert_eq!(name, archive);
        let tool = if cfg!(target_os = "macos") {
            ("shasum", vec!["-a", "256"])
        } else {
            ("sha256sum", vec![])
        };
        let actual = run(Command::new(tool.0).args(&tool.1).arg(&tarball));
        assert!(
            String::from_utf8_lossy(&actual.stdout).starts_with(hash),
            "{archive}: checksum matches the tarball"
        );
        let listing = run(Command::new("tar").arg("-tzf").arg(&tarball));
        assert_eq!(
            String::from_utf8_lossy(&listing.stdout).trim(),
            binary,
            "the tarball holds the one executable"
        );
    }
    let calls = fs::read_to_string(&log).expect("gcloud log");
    assert_eq!(calls.lines().count(), declared().len());
    assert!(calls.lines().all(|call| call.starts_with("storage cp ")
        && call.ends_with(" gs://example-bucket/releases/1.2.3/")));
    let _ = fs::remove_dir_all(&directory);
}

#[test]
fn the_publish_script_refuses_before_any_upload() {
    let directory = scratch("publish-bad");
    let log = directory.join("gcloud.log");
    let gcloud = fake_gcloud(&directory, &log);
    let bin = binary_directory(&directory, Some("stray"));
    let publish = |bin: &Path, prefix: &str, version: &str| {
        run(Command::new("bash")
            .arg(root().join(PUBLISH_SCRIPT))
            .args([bin.to_str().unwrap(), prefix, version])
            .env("GCLOUD", &gcloud))
    };
    let stray = publish(&bin, "gs://example-bucket/releases", "1.2.3");
    assert_eq!(stray.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&stray.stderr).contains("stray is in"));
    fs::remove_file(bin.join("stray")).expect("remove stray");
    assert_eq!(
        publish(&bin, "/local/path", "1.2.3").status.code(),
        Some(2),
        "a prefix must be gs://"
    );
    assert_eq!(
        publish(&bin, "gs://example-bucket/releases", "../1")
            .status
            .code(),
        Some(2),
        "a version is one path segment"
    );
    fs::remove_file(bin.join("runnel-transform")).expect("remove runnel-transform");
    let missing = publish(&bin, "gs://example-bucket/releases", "1.2.3");
    assert_eq!(missing.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&missing.stderr).contains("runnel-transform is missing"));
    assert!(!log.exists(), "no upload happened");
    let _ = fs::remove_dir_all(&directory);
}

#[test]
fn declared_list_parser_reads_comments_and_blank_lines() {
    assert_eq!(
        declared_in("# c\n\nfoo-pkg foo\n  bar bar  \n"),
        [
            ("foo-pkg".to_string(), "foo".to_string()),
            ("bar".to_string(), "bar".to_string())
        ]
    );
}

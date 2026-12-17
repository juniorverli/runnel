//! Release workflow structure guard. `.github/workflows/release.yml` must keep the
//! shape NFR-9 and NFR-10 rely on: version tags only, a verified tag, the Gate workflow's success
//! for the tagged commit and the hosted memory gate before any image is built, native amd64 and arm64 builds with an SBOM and provenance, one signed
//! multi-architecture image, no floating tag, and a GitHub release. The workflow has run on GitHub as a dry
//! run and as a tag push (the release candidates, v0.1.0 and v0.1.1); this test holds only its text. The `verify` step's shell text is run here on temp files.

use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

use serde_json::Value;

const WORKFLOW: &str = ".github/workflows/release.yml";
const VERIFY_STEP: &str = "Check the tag against Cargo.toml and CHANGELOG.md";
const JOBS: &[&str] = &[
    "verify",
    "require-gate",
    "memory-gate",
    "build",
    "publish",
    "release",
];
const REQUIRE_GATE_STEP: &str = "Require the Gate workflow to have succeeded for this commit";

fn workspace_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .ancestors()
        .nth(2)
        .expect("runnel/cli lives two levels below the workspace root")
        .to_path_buf()
}

fn workflow_text() -> String {
    let path = workspace_root().join(WORKFLOW);
    fs::read_to_string(&path).unwrap_or_else(|error| panic!("{}: {error}", path.display()))
}

fn workflow() -> Value {
    serde_saphyr::from_str(&workflow_text()).expect("release.yml parses")
}

fn jobs(workflow: &Value) -> &serde_json::Map<String, Value> {
    workflow["jobs"].as_object().expect("jobs mapping")
}

fn steps(job: &Value) -> &[Value] {
    job["steps"].as_array().map_or(&[][..], Vec::as_slice)
}

/// Every `run:` script of every job, joined with newlines.
fn all_run_text(workflow: &Value) -> String {
    let mut text = String::new();
    for job in jobs(workflow).values() {
        for step in steps(job) {
            if let Some(script) = step.get("run").and_then(Value::as_str) {
                text.push_str(script);
                text.push('\n');
            }
        }
    }
    text
}

fn needs(job: &Value) -> Vec<String> {
    match &job["needs"] {
        Value::String(name) => vec![name.clone()],
        Value::Array(names) => names
            .iter()
            .filter_map(|name| name.as_str().map(str::to_string))
            .collect(),
        _ => Vec::new(),
    }
}

/// The jobs that grant `permission: write`; the empty id stands for the top-level block.
fn jobs_granting(workflow: &Value, permission: &str) -> Vec<String> {
    let mut granting: Vec<String> = jobs(workflow)
        .iter()
        .filter(|(_, job)| job["permissions"][permission].as_str() == Some("write"))
        .map(|(id, _)| id.clone())
        .collect();
    if workflow["permissions"][permission].as_str() == Some("write") {
        granting.push(String::new());
    }
    granting.sort();
    granting
}

#[test]
fn triggers_are_version_tags_only() {
    let workflow = workflow();
    let on = workflow["on"].as_object().expect("on is a mapping");
    assert_eq!(
        on.keys().collect::<Vec<_>>(),
        ["push", "workflow_dispatch"],
        "a tag push, and a manual dry run"
    );
    assert!(
        on["workflow_dispatch"].is_null(),
        "a manual run takes no input: it is always a dry run"
    );
    let push = on["push"].as_object().expect("push is a mapping");
    assert_eq!(
        push.keys().collect::<Vec<_>>(),
        ["tags"],
        "push filters by tags only, never by branch"
    );
    let tags: Vec<&str> = push["tags"]
        .as_array()
        .expect("tags list")
        .iter()
        .map(|tag| tag.as_str().unwrap())
        .collect();
    assert_eq!(
        tags,
        ["v[0-9]+.[0-9]+.[0-9]+", "v[0-9]+.[0-9]+.[0-9]+-rc.[0-9]+"]
    );
}

#[test]
fn top_level_permissions_are_read_only_and_runs_do_not_overlap() {
    let workflow = workflow();
    let permissions = workflow["permissions"].as_object().expect("permissions");
    assert_eq!(permissions.len(), 1);
    assert_eq!(permissions["contents"].as_str(), Some("read"));
    assert_eq!(workflow["concurrency"]["cancel-in-progress"], false);
    let group = workflow["concurrency"]["group"].as_str().unwrap();
    assert!(group.starts_with("release-"), "concurrency group {group}");
}

#[test]
fn jobs_form_the_needs_chain() {
    let workflow = workflow();
    let jobs = jobs(&workflow);
    let mut found: Vec<&str> = jobs.keys().map(String::as_str).collect();
    found.sort_unstable();
    let mut expected = JOBS.to_vec();
    expected.sort_unstable();
    assert_eq!(found, expected);
    assert!(needs(&jobs["verify"]).is_empty());
    assert_eq!(needs(&jobs["require-gate"]), ["verify"]);
    assert_eq!(needs(&jobs["memory-gate"]), ["verify", "require-gate"]);
    assert_eq!(needs(&jobs["build"]), ["verify", "memory-gate"]);
    assert_eq!(needs(&jobs["publish"]), ["verify", "build"]);
    assert_eq!(needs(&jobs["release"]), ["verify", "publish"]);
}

#[test]
fn the_memory_gate_is_the_local_reusable_workflow() {
    let workflow = workflow();
    assert_eq!(
        jobs(&workflow)["memory-gate"]["uses"].as_str(),
        Some("./.github/workflows/memory-gate.yml")
    );
    let gate = fs::read_to_string(workspace_root().join(".github/workflows/memory-gate.yml"))
        .expect("memory-gate.yml");
    let gate: Value = serde_saphyr::from_str(&gate).expect("memory-gate.yml parses");
    assert!(
        gate["on"]
            .as_object()
            .is_some_and(|on| on.contains_key("workflow_call")),
        "memory-gate.yml must stay callable (workflow_call)"
    );
}

#[test]
fn the_build_matrix_is_exactly_amd64_and_arm64_on_native_runners() {
    let workflow = workflow();
    let include = jobs(&workflow)["build"]["strategy"]["matrix"]["include"]
        .as_array()
        .expect("matrix include list");
    let pairs: Vec<(&str, &str)> = include
        .iter()
        .map(|entry| {
            (
                entry["runner"].as_str().unwrap(),
                entry["arch"].as_str().unwrap(),
            )
        })
        .collect();
    assert_eq!(
        pairs,
        [("ubuntu-24.04", "amd64"), ("ubuntu-24.04-arm", "arm64")]
    );
    let matrix = jobs(&workflow)["build"]["strategy"]["matrix"]
        .as_object()
        .unwrap();
    assert_eq!(matrix.keys().collect::<Vec<_>>(), ["include"]);
}

/// The two jobs that publish name the environment `release`, where the repository settings can
/// require a reviewer. A job that publishes nothing names none.
#[test]
fn the_publishing_jobs_use_the_release_environment() {
    let workflow = workflow();
    let jobs = jobs(&workflow);
    for (name, job) in jobs {
        let expected = matches!(name.as_str(), "publish" | "release");
        assert_eq!(
            job["environment"].as_str() == Some("release"),
            expected,
            "{name}: environment {:?}",
            job["environment"]
        );
    }
}

/// The job that reads the Gate checks only needs to read them: `checks: read`, nothing written.
#[test]
fn the_gate_check_reads_the_commit_checks_with_a_read_only_token() {
    let workflow = workflow();
    let job = &jobs(&workflow)["require-gate"];
    let permissions = job["permissions"].as_object().expect("job permissions");
    assert_eq!(permissions.len(), 2, "{permissions:?}");
    assert_eq!(permissions["contents"].as_str(), Some("read"));
    assert_eq!(permissions["checks"].as_str(), Some("read"));
    let script = require_gate_script();
    assert!(script.contains("commits/$GITHUB_SHA/check-runs"));
    for check in ["gate", "feature-matrix", "postgres", "mysql"] {
        assert!(script.contains(check), "the script does not name {check}");
    }
}

#[test]
fn write_permissions_are_granted_only_where_needed() {
    let workflow = workflow();
    assert_eq!(jobs_granting(&workflow, "packages"), ["build", "publish"]);
    assert_eq!(jobs_granting(&workflow, "id-token"), ["publish"]);
    assert_eq!(jobs_granting(&workflow, "contents"), ["release"]);
    for other in ["actions", "attestations", "deployments", "pull-requests"] {
        assert!(
            jobs_granting(&workflow, other).is_empty(),
            "{other}: write is not needed"
        );
    }
}

#[test]
fn the_run_scripts_carry_the_release_steps() {
    let workflow = workflow();
    let text = all_run_text(&workflow);
    for needle in [
        "--sbom=true",
        "--provenance=mode=max",
        "--target runtime",
        "--target ops",
        "imagetools create",
        "cosign sign --yes",
        "cosign verify",
        "--certificate-oidc-issuer",
        "gh release create",
        "--verify-tag",
        "cargo metadata --locked",
        "memory-report",
        "docker cp \"$container:/usr/share/doc/runnel/.\" package/",
        "tar -czf \"$archive\" -C package \"$binary\" LICENSE NOTICE THIRD_PARTY_NOTICES",
        "published/LICENSE published/NOTICE published/THIRD_PARTY_NOTICES",
        "published/*.tar.gz published/*.tar.gz.sha256",
    ] {
        assert!(text.contains(needle), "no run script contains {needle:?}");
    }
}

#[test]
fn every_release_build_names_the_existing_product_dockerfile() {
    let workflow = workflow();
    let scripts = all_run_text(&workflow);
    let mut count = 0;
    for line in scripts
        .lines()
        .filter(|line| line.contains("docker buildx build "))
    {
        let file = line
            .split_whitespace()
            .skip_while(|word| *word != "--file")
            .nth(1);
        assert_eq!(file, Some("deploy/Dockerfile"));
        assert!(workspace_root().join(file.unwrap()).is_file());
        count += 1;
    }
    assert_eq!(count, 2);
}

#[test]
fn only_checksum_reviewed_manifests_enter_the_image_context() {
    use sha2::{Digest, Sha256};
    use std::collections::BTreeSet;
    let root = workspace_root();
    let ignore = fs::read_to_string(root.join(".dockerignore")).unwrap();
    let mut exceptions = BTreeSet::new();
    for rule in ignore
        .lines()
        .skip_while(|rule| *rule != "sources/*")
        .skip(1)
    {
        if let Some(path) = rule.strip_prefix("!sources/") {
            // A directory re-included on the way to a file names no manifest itself.
            if path != "image-manifest-allowlist.sha256" && !path.ends_with('/') {
                exceptions.insert(format!("sources/{path}"));
            }
        } else if rule.starts_with('!') {
            assert!(rule.starts_with("!dev/") || rule.starts_with("!docs/"));
        }
    }
    let allowlist =
        fs::read_to_string(root.join("sources/image-manifest-allowlist.sha256")).unwrap();
    let converted: Value = serde_json::from_slice(
        &fs::read(root.join("deploy/provenance/01-converted-manifests.json")).unwrap(),
    )
    .unwrap();
    assert!(converted["files"].as_array().unwrap().is_empty());
    assert_eq!(converted["removed_count"], 310);
    let mut approved = BTreeSet::new();
    for entry in allowlist
        .lines()
        .filter(|s| !s.is_empty() && !s.starts_with('#'))
    {
        let (digest, path) = entry.split_once("  ").unwrap();
        assert_eq!(
            hex::encode(Sha256::digest(fs::read(root.join(path)).unwrap())),
            digest
        );
        approved.insert(path.to_owned());
    }
    assert_eq!(exceptions, approved);
}

/// The `.dockerignore` rules, applied the way Docker applies them: patterns are relative to the
/// context root, the last matching rule wins, `!` re-includes, `*` stays inside one path segment and
/// `**` spans any number of them. A pattern that matches a directory matches everything below it.
fn docker_ignored(rules: &str, path: &str) -> bool {
    fn segments_match(pattern: &[&str], path: &[&str]) -> bool {
        match pattern.split_first() {
            None => path.is_empty(),
            Some((&"**", rest)) => (0..=path.len()).any(|skip| segments_match(rest, &path[skip..])),
            Some((first, rest)) => path
                .split_first()
                .is_some_and(|(head, tail)| word_match(first, head) && segments_match(rest, tail)),
        }
    }
    fn word_match(pattern: &str, word: &str) -> bool {
        match pattern.split_once('*') {
            None => pattern == word,
            Some((before, after)) => word.strip_prefix(before).is_some_and(|rest| {
                (0..=rest.len())
                    .filter(|at| rest.is_char_boundary(*at))
                    .any(|at| word_match(after, &rest[at..]))
            }),
        }
    }
    let parts: Vec<&str> = path.split('/').collect();
    let mut ignored = false;
    for rule in rules
        .lines()
        .map(str::trim)
        .filter(|rule| !rule.is_empty() && !rule.starts_with('#'))
    {
        let (negated, pattern) = match rule.strip_prefix('!') {
            Some(pattern) => (true, pattern),
            None => (false, rule),
        };
        let pattern: Vec<&str> = pattern.trim_end_matches('/').split('/').collect();
        if (1..=parts.len()).any(|end| segments_match(&pattern, &parts[..end])) {
            ignored = !negated;
        }
    }
    ignored
}

#[test]
fn the_docker_ignore_matcher_follows_the_documented_rules() {
    let rules = "docs/\n!docs/a.md\ndev/\n!dev/**/Cargo.toml\n*.tfvars\n.env.*\n";
    assert!(docker_ignored(rules, "docs/b.md"));
    assert!(!docker_ignored(rules, "docs/a.md"));
    assert!(docker_ignored(rules, "dev/tools/x/src/main.rs"));
    assert!(!docker_ignored(rules, "dev/tools/x/Cargo.toml"));
    assert!(!docker_ignored(rules, "dev/Cargo.toml"));
    assert!(docker_ignored(rules, "prod.tfvars"));
    assert!(docker_ignored(rules, ".env.local"));
    assert!(!docker_ignored(rules, "runnel/docs/x.md"));
}

/// Whether one rule of `.dockerignore` names exactly this path (not a path below it).
fn rule_names_exactly(pattern: &str, path: &str) -> bool {
    let pattern: Vec<&str> = pattern.trim_end_matches('/').split('/').collect();
    let parts: Vec<&str> = path.split('/').collect();
    pattern.len() == parts.len()
        && pattern.iter().zip(&parts).all(|(rule, part)| {
            *rule == "**"
                || match rule.split_once('*') {
                    None => rule == part,
                    Some((before, after)) => {
                        part.len() >= before.len() + after.len()
                            && part.starts_with(before)
                            && part.ends_with(after)
                    }
                }
        })
}

/// The `!` rules that `gcloud builds submit` would drop. Docker re-includes a file below an excluded
/// directory; `gcloud builds submit` reads `.dockerignore` with the rules of `.gitignore`, where a
/// path cannot be included again once a directory above it is excluded. Each `!` rule must name one
/// explicit path (no wildcard), and every directory above that path must be kept by the rules that
/// come before the `!` rule, each directory re-included by its own `!` rule. Returns the offending rules.
fn exceptions_below_excluded_directories(rules: &str) -> Vec<String> {
    let rules: Vec<&str> = rules
        .lines()
        .map(str::trim)
        .filter(|rule| !rule.is_empty() && !rule.starts_with('#'))
        .collect();
    let mut offending = Vec::new();
    for (index, rule) in rules.iter().enumerate() {
        let Some(path) = rule.strip_prefix('!') else {
            continue;
        };
        let path = path.trim_end_matches('/');
        if path.contains('*') {
            offending.push(format!("{rule}: an exception names an explicit path"));
            continue;
        }
        let parts: Vec<&str> = path.split('/').collect();
        for end in 1..parts.len() {
            let directory = parts[..end].join("/");
            let mut excluded = false;
            for earlier in &rules[..index] {
                let (negated, pattern) = match earlier.strip_prefix('!') {
                    Some(pattern) => (true, pattern),
                    None => (false, *earlier),
                };
                if rule_names_exactly(pattern, &directory) {
                    excluded = !negated;
                }
            }
            if excluded {
                offending.push(format!("{rule}: {directory} is excluded above it"));
                break;
            }
        }
    }
    offending
}

#[test]
fn an_exception_below_an_excluded_directory_is_found() {
    let old = "dev/\n!dev/**/Cargo.toml\nsources/\n!sources/pokeapi/manifest.yaml\n";
    let found = exceptions_below_excluded_directories(old);
    assert_eq!(found.len(), 2, "{found:?}");
    let new = "dev/*\n!dev/tools/\ndev/tools/*\n!dev/tools/a/\n!dev/test-fixtures/\n";
    assert!(exceptions_below_excluded_directories(new).is_empty());
    // A directory excluded again after it was kept hides what the next exception names.
    let hidden = "dev/*\n!dev/tools/\ndev/tools/*\n!dev/tools/a/Cargo.toml\n";
    assert_eq!(exceptions_below_excluded_directories(hidden).len(), 1);
}

#[test]
fn the_docker_ignore_exceptions_survive_cloud_build() {
    let rules = fs::read_to_string(workspace_root().join(".dockerignore")).unwrap();
    let offending = exceptions_below_excluded_directories(&rules);
    assert!(
        offending.is_empty(),
        "`gcloud builds submit` drops these .dockerignore exceptions: {offending:?}"
    );
}

/// The release image is built in a container whose context is the repository minus `.dockerignore`,
/// and nothing runs there but the build. Every file that the image's packages read at compile time (a
/// build script, an `include_str!` or an `include_bytes!` outside a test module) and every file the
/// Dockerfile copies must survive the ignore rules, or the first hosted build stops on it.
#[test]
fn every_file_the_image_build_reads_is_in_the_docker_context() {
    let root = workspace_root();
    let rules = fs::read_to_string(root.join(".dockerignore")).unwrap();
    let mut needed: Vec<String> = vec![
        "Cargo.toml".into(),
        "Cargo.lock".into(),
        "rust-toolchain.toml".into(),
        "LICENSE".into(),
        "NOTICE".into(),
        "deploy/build-binaries.sh".into(),
        "deploy/release-binaries.txt".into(),
        "deploy/third-party-notices.py".into(),
        "docs/compatibility/THIRD_PARTY_NOTICES.md".into(),
        // runnel/cli/build.rs: the manifest allowlist, the manifests it names and the schemas.
        "sources/image-manifest-allowlist.sha256".into(),
        "enrich/engine/registry/diagnostics.tsv".into(),
        "schemas/runnel-manifest.schema.json".into(),
        "schemas/runnel-pipeline.schema.json".into(),
    ];
    // runnel/core/build.rs reads destinations/<id>/manifest.yaml of every directory.
    let destinations = fs::read_dir(root.join("destinations")).unwrap();
    let mut count = 0;
    for entry in destinations.map(|entry| entry.unwrap().path()) {
        if entry.is_dir() {
            let id = entry.file_name().unwrap().to_str().unwrap().to_owned();
            needed.push(format!("destinations/{id}/manifest.yaml"));
            count += 1;
        }
    }
    assert!(count > 0, "the destination catalog is empty");
    // runnel/cli/build.rs: every manifest of the allowlist.
    let allowlist =
        fs::read_to_string(root.join("sources/image-manifest-allowlist.sha256")).unwrap();
    for entry in allowlist
        .lines()
        .filter(|line| !line.is_empty() && !line.starts_with('#'))
    {
        needed.push(entry.split_once("  ").unwrap().1.to_owned());
    }
    // runnel/cli/build.rs: every schema of schemas/.
    for entry in fs::read_dir(root.join("schemas")).unwrap() {
        let name = entry.unwrap().file_name().into_string().unwrap();
        if name.ends_with(".schema.json") {
            needed.push(format!("schemas/{name}"));
        }
    }
    // runnel-mcp embeds pages of docs/: read the include_str! lines of its resources.
    let resources = fs::read_to_string(root.join("runnel/mcp/src/resources.rs")).unwrap();
    let mut pages = 0;
    for line in resources
        .lines()
        .filter(|line| line.contains("include_str!("))
    {
        let literal = line.split('"').nth(1).expect("an include_str! path");
        needed.push(
            literal
                .strip_prefix("../../../")
                .unwrap_or_else(|| panic!("unexpected include path {literal}"))
                .to_owned(),
        );
        pages += 1;
    }
    assert!(
        pages >= 3,
        "runnel-mcp resources lost their include_str! lines"
    );
    // Cargo reads every workspace member while it resolves the workspace: the manifest, the sources and
    // each target path the manifest names, so every tracked file of a member must reach the build.
    let workspace = fs::read_to_string(root.join("Cargo.toml")).unwrap();
    let members_line = workspace
        .lines()
        .find(|line| line.starts_with("members = ["))
        .expect("the workspace lists its members on one line");
    let members: Vec<&str> = members_line.split('"').skip(1).step_by(2).collect();
    assert!(members.iter().any(|member| member.starts_with("dev/")));
    for member in members {
        let output = Command::new("git")
            .args(["ls-files", "--", member])
            .current_dir(&root)
            .output()
            .unwrap();
        assert!(output.status.success());
        let files = String::from_utf8(output.stdout).unwrap();
        assert!(
            files.lines().any(|path| path.ends_with("/Cargo.toml")),
            "{member} has no tracked manifest"
        );
        needed.extend(files.lines().map(str::to_owned));
    }
    let missing_on_disk: Vec<&String> = needed
        .iter()
        .filter(|path| !root.join(path).is_file())
        .collect();
    assert!(missing_on_disk.is_empty(), "not files: {missing_on_disk:?}");
    let excluded: Vec<&String> = needed
        .iter()
        .filter(|path| docker_ignored(&rules, path))
        .collect();
    assert!(
        excluded.is_empty(),
        ".dockerignore keeps these out of the image build context: {excluded:?}"
    );
}

#[test]
fn no_floating_tag_is_pushed() {
    let workflow = workflow();
    let text = all_run_text(&workflow);
    assert!(!workflow_text().contains(":latest"), "no :latest anywhere");
    assert!(!text.contains("--tag latest"));
    let joined = text.replace("\\\n", " ");
    // `--push` appears only in the publishing branch of the build, which a tag push selects.
    let pushes: Vec<&str> = joined.lines().filter(|l| l.contains("--push")).collect();
    assert_eq!(pushes.len(), 2, "one push per image: {pushes:?}");
    for line in pushes {
        assert!(
            line.trim_start().starts_with("output=(--sbom=true"),
            "{line}"
        );
    }
    let builds: Vec<&str> = joined
        .lines()
        .filter(|l| l.contains("docker buildx build"))
        .collect();
    assert_eq!(builds.len(), 2);
    for line in builds {
        assert!(
            line.contains("--tag \"$IMAGE:$VERSION-$ARCH\"")
                || line.contains("--tag \"$IMAGE:$VERSION-$ARCH-ops\""),
            "a build without a version tag: {line}"
        );
    }
    for line in joined.lines().filter(|l| l.contains("imagetools create")) {
        assert!(
            line.contains("--tag \"$IMAGE:$VERSION\"")
                || line.contains("--tag \"$IMAGE:$VERSION-ops\""),
            "imagetools create without a version tag: {line}"
        );
    }
}

#[test]
fn the_tag_comes_from_the_environment_never_from_an_event_payload() {
    let workflow = workflow();
    let text = all_run_text(&workflow);
    assert!(text.contains("GITHUB_REF_NAME"));
    let squeezed: String = text.chars().filter(|c| !c.is_whitespace()).collect();
    for forbidden in ["${{github.ref", "${{github.event", "${{github.head_ref"] {
        assert!(
            !squeezed.contains(forbidden),
            "a run script interpolates {forbidden}"
        );
    }
}

#[test]
fn cosign_is_installed_from_a_pinned_module_version() {
    let workflow = workflow();
    let version = workflow["env"]["COSIGN_VERSION"]
        .as_str()
        .expect("COSIGN_VERSION in the workflow env");
    let parts: Vec<&str> = version
        .strip_prefix("v2.")
        .map_or(Vec::new(), |rest| rest.split('.').collect());
    assert!(
        parts.len() == 2
            && parts
                .iter()
                .all(|p| !p.is_empty() && p.bytes().all(|b| b.is_ascii_digit())),
        "COSIGN_VERSION must name an exact v2.MINOR.PATCH release, got {version}"
    );
    let text = all_run_text(&workflow);
    assert!(
        text.contains("go install \"github.com/sigstore/cosign/v2/cmd/cosign@$COSIGN_VERSION\"")
    );
    assert!(!text.contains("curl") && !text.contains("wget"));
}

#[test]
fn every_external_action_is_pinned_with_a_version_comment() {
    let text = workflow_text();
    let mut seen = 0;
    for line in text.lines() {
        let Some((_, reference)) = line.split_once("uses:") else {
            continue;
        };
        let reference = reference.trim();
        if reference.starts_with("./") {
            continue;
        }
        seen += 1;
        let (action, comment) = reference
            .split_once(" # ")
            .unwrap_or_else(|| panic!("no version comment: {line}"));
        let sha = action.rsplit_once('@').expect("action@sha").1;
        assert!(
            sha.len() == 40 && sha.bytes().all(|b| b.is_ascii_hexdigit()),
            "not a full SHA: {line}"
        );
        assert!(
            comment.starts_with('v')
                && comment[1..]
                    .bytes()
                    .all(|b| b.is_ascii_digit() || b == b'.'),
            "version comment must look like vN: {line}"
        );
    }
    assert!(
        seen >= 5,
        "expected the checkout, upload and download actions"
    );
}

#[test]
fn the_release_job_reads_the_sizes_the_report_command_can_use() {
    let workflow = workflow();
    let text = all_run_text(&workflow);
    // memory-report measures a file; the release job must give it files, not byte counts.
    assert!(text.contains("truncate -s"));
    assert!(text.contains("--binary \"amd64=sizes/runnel-amd64\""));
    assert!(text.contains("--bin runnel-ci"), "runnel-ci has two bins");
}

// ---- the Gate check, run with a fake `gh` ----

fn require_gate_script() -> String {
    let workflow = workflow();
    let step = steps(&jobs(&workflow)["require-gate"])
        .iter()
        .find(|step| step["name"].as_str() == Some(REQUIRE_GATE_STEP))
        .unwrap_or_else(|| panic!("require-gate has no step named {REQUIRE_GATE_STEP:?}"));
    step["run"]
        .as_str()
        .expect("the step has a run script")
        .to_string()
}

/// Every Gate check as the API lists it: name, status, conclusion, tab separated. The
/// `gcs-emulator` check reports and does not gate, so it fails here without blocking a release.
const GATE_CHECKS_PASSED: &str = "\
gate\tcompleted\tsuccess
feature-group (profiles)\tcompleted\tsuccess
feature-matrix\tcompleted\tsuccess
postgres\tcompleted\tsuccess
mysql\tcompleted\tsuccess
gcs-emulator\tcompleted\tfailure
";

/// The passing checks with one check in another state.
fn gate_checks_with(check: &str, status: &str, conclusion: &str) -> String {
    let passed = format!("{check}\tcompleted\tsuccess\n");
    assert!(GATE_CHECKS_PASSED.contains(&passed), "{check}");
    GATE_CHECKS_PASSED.replace(&passed, &format!("{check}\t{status}\t{conclusion}\n"))
}

/// The passing checks without one check.
fn gate_checks_without(check: &str) -> String {
    let passed = format!("{check}\tcompleted\tsuccess\n");
    assert!(GATE_CHECKS_PASSED.contains(&passed), "{check}");
    GATE_CHECKS_PASSED.replace(&passed, "")
}

/// What one run of the Gate check did.
struct GateRun {
    ok: bool,
    stderr: String,
    /// Whether the script called `gh`.
    queried: bool,
}

/// Runs the Gate check with a `gh` that prints `checks` and records that it was called.
fn run_require_gate(case: &str, event: &str, ref_type: &str, checks: &str) -> GateRun {
    use std::os::unix::fs::PermissionsExt;
    let dir =
        std::env::temp_dir().join(format!("runnel-release-gate-{}-{case}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(dir.join("bin")).unwrap();
    fs::write(dir.join("checks.tsv"), checks).unwrap();
    let gh = dir.join("bin/gh");
    fs::write(
        &gh,
        "#!/bin/sh\ntouch \"$FAKE_GH_CALLED\"\ncat \"$FAKE_GH_CHECKS\"\n",
    )
    .unwrap();
    fs::set_permissions(&gh, fs::Permissions::from_mode(0o755)).unwrap();
    let path = format!(
        "{}:{}",
        dir.join("bin").display(),
        std::env::var("PATH").unwrap()
    );
    let output = Command::new("bash")
        .args(["--noprofile", "--norc", "-eo", "pipefail", "-c"])
        .arg(require_gate_script())
        .current_dir(&dir)
        .env("PATH", path)
        .env("GITHUB_EVENT_NAME", event)
        .env("GITHUB_REF_TYPE", ref_type)
        .env("GITHUB_REPOSITORY", "example/runnel")
        .env("GITHUB_SHA", "0123456789abcdef0123456789abcdef01234567")
        .env("FAKE_GH_CHECKS", dir.join("checks.tsv"))
        .env("FAKE_GH_CALLED", dir.join("called"))
        .output()
        .expect("bash runs");
    let run = GateRun {
        ok: output.status.success(),
        stderr: String::from_utf8_lossy(&output.stderr).into_owned(),
        queried: dir.join("called").exists(),
    };
    let _ = fs::remove_dir_all(&dir);
    run
}

#[test]
fn a_tag_push_passes_the_gate_check_when_every_gating_check_succeeded() {
    let run = run_require_gate("pass", "push", "tag", GATE_CHECKS_PASSED);
    assert!(run.ok, "stderr: {}", run.stderr);
    assert!(run.queried, "a tag push queries the checks");
}

#[test]
fn a_tag_push_is_refused_when_a_gating_check_failed_is_missing_or_is_still_running() {
    for (case, checks, named) in [
        (
            "failed",
            gate_checks_with("feature-matrix", "completed", "failure"),
            "feature-matrix",
        ),
        ("missing", gate_checks_without("mysql"), "mysql"),
        (
            "running",
            gate_checks_with("gate", "in_progress", "none"),
            "gate",
        ),
        (
            "cancelled",
            gate_checks_with("postgres", "completed", "cancelled"),
            "postgres",
        ),
        ("none", String::new(), "gate"),
    ] {
        let run = run_require_gate(case, "push", "tag", &checks);
        assert!(!run.ok, "{case}: the check passed");
        assert!(
            run.stderr
                .contains(&format!("Gate check '{named}' did not conclude success")),
            "{case}: {}",
            run.stderr
        );
        assert!(run.stderr.contains("Release refused"), "{case}");
    }
}

#[test]
fn a_manual_run_passes_the_gate_check_without_querying_anything() {
    let run = run_require_gate("dispatch", "workflow_dispatch", "branch", "");
    assert!(run.ok, "stderr: {}", run.stderr);
    assert!(!run.queried, "a manual dry run queries no checks");
}

// ---- the verify step, run on temp files ----

const CARGO_TOML: &str = "[workspace.package]\nversion = \"1.2.3\"\nedition = \"2024\"\n\n[workspace.dependencies]\nfoo = { version = \"9.9.9\" }\n";

const CHANGELOG: &str = "# Changelog\n\n## [Unreleased]\n\n### Added\n\n- Pending thing.\n\n## [1.2.3] - 2026-01-01\n\n### Added\n\n- Released thing.\n\n## [1.2.2] - 2025-12-01\n\n- Older thing.\n";

fn verify_script() -> String {
    let workflow = workflow();
    let verify = &jobs(&workflow)["verify"];
    let step = steps(verify)
        .iter()
        .find(|step| step["name"].as_str() == Some(VERIFY_STEP))
        .unwrap_or_else(|| panic!("verify has no step named {VERIFY_STEP:?}"));
    step["run"]
        .as_str()
        .expect("the step has a run script")
        .to_string()
}

struct Outcome {
    ok: bool,
    notes: Option<String>,
    stderr: String,
}

fn run_verify(case: &str, tag: &str, cargo_toml: &str, changelog: &str) -> Outcome {
    let dir = std::env::temp_dir().join(format!(
        "runnel-release-verify-{}-{case}",
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    fs::write(dir.join("Cargo.toml"), cargo_toml).unwrap();
    fs::write(dir.join("CHANGELOG.md"), changelog).unwrap();
    let output = Command::new("bash")
        .args(["--noprofile", "--norc", "-eo", "pipefail", "-c"])
        .arg(verify_script())
        .current_dir(&dir)
        .env("RELEASE_TAG", tag)
        .output()
        .expect("bash runs");
    let outcome = Outcome {
        ok: output.status.success(),
        notes: fs::read_to_string(dir.join("release-notes.md")).ok(),
        stderr: String::from_utf8_lossy(&output.stderr).into_owned(),
    };
    let _ = fs::remove_dir_all(&dir);
    outcome
}

#[test]
fn verify_accepts_a_matching_tag_and_extracts_only_its_section() {
    let outcome = run_verify("match", "v1.2.3", CARGO_TOML, CHANGELOG);
    assert!(outcome.ok, "stderr: {}", outcome.stderr);
    let notes = outcome.notes.expect("release-notes.md written");
    assert!(notes.contains("Released thing."));
    assert!(!notes.contains("Pending thing.") && !notes.contains("Older thing."));
    assert!(
        !notes.contains("## ["),
        "the headings are not part of the notes"
    );
}

#[test]
fn verify_rejects_a_version_mismatch() {
    let outcome = run_verify("mismatch", "v1.2.4", CARGO_TOML, CHANGELOG);
    assert!(!outcome.ok);
    assert!(
        outcome.stderr.contains("does not match"),
        "{}",
        outcome.stderr
    );
}

#[test]
fn verify_rejects_a_missing_or_empty_section() {
    let only_unreleased = "# Changelog\n\n## [Unreleased]\n\n- Pending thing.\n";
    let missing = run_verify("missing", "v1.2.3", CARGO_TOML, only_unreleased);
    assert!(!missing.ok);
    assert!(missing.stderr.contains("no section"), "{}", missing.stderr);

    let empty =
        "# Changelog\n\n## [1.2.3] - 2026-01-01\n\n\n## [1.2.2] - 2025-12-01\n\n- Older thing.\n";
    let empty = run_verify("empty", "v1.2.3", CARGO_TOML, empty);
    assert!(!empty.ok);
    assert!(empty.stderr.contains("is empty"), "{}", empty.stderr);
}

#[test]
fn verify_handles_a_release_candidate_tag() {
    // An rc takes its own version section when there is one.
    let own = run_verify("rc-section", "v1.2.3-rc.1", CARGO_TOML, CHANGELOG);
    assert!(own.ok, "stderr: {}", own.stderr);
    assert!(own.notes.unwrap().contains("Released thing."));

    // Otherwise it takes Unreleased.
    let only_unreleased =
        "# Changelog\n\n## [Unreleased]\n\n- Pending thing.\n\n## [1.2.2]\n\n- Older thing.\n";
    let unreleased = run_verify("rc-unreleased", "v1.2.3-rc.2", CARGO_TOML, only_unreleased);
    assert!(unreleased.ok, "stderr: {}", unreleased.stderr);
    let notes = unreleased.notes.unwrap();
    assert!(notes.contains("Pending thing.") && !notes.contains("Older thing."));

    // The version still has to match, and a final tag never falls back to Unreleased.
    let wrong = run_verify("rc-mismatch", "v1.2.4-rc.1", CARGO_TOML, CHANGELOG);
    assert!(!wrong.ok);
    let final_tag = run_verify("final-unreleased", "v1.2.3", CARGO_TOML, only_unreleased);
    assert!(!final_tag.ok);
}

#[test]
fn verify_accepts_a_workspace_version_that_carries_the_rc_suffix() {
    // The workspace version of a candidate is `X.Y.Z-rc.N`, and its changelog section has that name.
    let cargo_toml = CARGO_TOML.replace("\"1.2.3\"", "\"1.2.3-rc.1\"");
    let changelog = "# Changelog\n\n## [Unreleased]\n\n## [1.2.3-rc.1] - 2026-01-01\n\n### Added\n\n- Candidate thing.\n\n## [1.2.2] - 2025-12-01\n\n- Older thing.\n";
    let own = run_verify("rc-version", "v1.2.3-rc.1", &cargo_toml, changelog);
    assert!(own.ok, "stderr: {}", own.stderr);
    let notes = own.notes.unwrap();
    assert!(notes.contains("Candidate thing.") && !notes.contains("Older thing."));

    // Another candidate of the same base, and the final tag, do not match this version.
    let next = run_verify("rc-version-next", "v1.2.3-rc.2", &cargo_toml, changelog);
    assert!(!next.ok);
    let final_tag = run_verify("rc-version-final", "v1.2.3", &cargo_toml, changelog);
    assert!(!final_tag.ok);
}

#[test]
fn provenance_records_cover_the_tracked_material_in_each_group() {
    use std::collections::BTreeSet;

    let root = workspace_root();
    let mut inventory = BTreeSet::new();
    let mut tracked = BTreeSet::new();
    let mut groups = BTreeSet::new();
    for entry in fs::read_dir(root.join("deploy/provenance")).unwrap() {
        let entry = entry.unwrap();
        let name = entry.file_name();
        let (group, _) = name.to_str().unwrap().split_once('-').unwrap();
        assert!(groups.insert(group.parse::<u8>().unwrap()));
        let record: Value = serde_json::from_slice(&fs::read(entry.path()).unwrap()).unwrap();
        for key in ["origin", "license"] {
            assert!(!record[key].as_str().unwrap().is_empty());
        }
        let patterns = record["patterns"].as_array().unwrap();
        if !patterns.is_empty() {
            // `git ls-files --` with no pathspecs lists every tracked file in the repository.
            let files = Command::new("git")
                .current_dir(&root)
                .args(["ls-files", "--"])
                .args(patterns.iter().map(|p| p.as_str().unwrap()))
                .output()
                .unwrap();
            assert!(files.status.success());
            // A tracked file removed from the working tree is a deletion on its way to a commit:
            // the records describe the tree as it will be committed.
            let deleted = Command::new("git")
                .current_dir(&root)
                .args(["ls-files", "--deleted", "--"])
                .args(patterns.iter().map(|p| p.as_str().unwrap()))
                .output()
                .unwrap();
            assert!(deleted.status.success());
            let deleted: BTreeSet<String> = String::from_utf8(deleted.stdout)
                .unwrap()
                .lines()
                .map(str::to_owned)
                .collect();
            tracked.extend(
                String::from_utf8(files.stdout)
                    .unwrap()
                    .lines()
                    .filter(|path| !deleted.contains(*path))
                    .map(str::to_owned),
            );
        }
        for path in record["files"].as_array().unwrap() {
            let path = path.as_str().unwrap();
            assert!(root.join(path).is_file(), "{path}");
            assert!(
                inventory.insert(path.to_owned()),
                "duplicate record for {path}"
            );
        }
    }
    assert_eq!(groups, (1..=15).collect());
    assert_eq!(inventory, tracked);
}

/// A shipped binary is a build without the `airbyte-import` feature, and the packaging loop proves it:
/// every binary of the release list goes through the vocabulary check before its archive is made.
#[test]
fn shipped_binaries_are_checked_for_the_airbyte_name_before_they_are_packaged() {
    let workflow = workflow();
    let package_step = steps(&workflow["jobs"]["build"])
        .iter()
        .find(|step| step["name"].as_str() == Some("Package the shipped binaries and notices"))
        .expect("the packaging step exists");
    let script = package_step["run"]
        .as_str()
        .expect("the packaging step runs a script");
    let check = script
        .find("dev/scripts/check-default-binary-vocabulary.sh \"package/$binary\"")
        .expect("the packaging loop checks each copied binary");
    let copy = script
        .find("docker cp \"$container:/usr/local/bin/$binary\"")
        .expect("the packaging loop copies each binary out of the image");
    let archive = script
        .find("tar -czf \"$archive\"")
        .expect("the packaging loop makes one archive per binary");
    assert!(
        copy < check && check < archive,
        "copy, then check, then archive"
    );
    assert!(
        workspace_root()
            .join("dev/scripts/check-default-binary-vocabulary.sh")
            .is_file(),
        "the checked-in script the workflow runs"
    );
}

/// What the release builds and the images carry. A feature list that names `airbyte-import` would
/// put the importer, and with it the Airbyte-format reader, into a shipped binary.
#[test]
fn no_release_build_enables_the_airbyte_import_feature() {
    let root = workspace_root();
    let mut checked = vec![workflow_text()];
    for file in [
        "deploy/Dockerfile",
        "deploy/build-binaries.sh",
        "deploy/release-binaries.txt",
    ] {
        checked.push(fs::read_to_string(root.join(file)).unwrap_or_else(|e| panic!("{file}: {e}")));
    }
    for (index, text) in checked.iter().enumerate() {
        assert!(
            !text.contains("airbyte-import"),
            "release input {index} names the airbyte-import feature"
        );
    }
}

/// A tag filter is a glob, not a regular expression: `+` repeats the character or class before it,
/// `[0-9]` is a class and every other character, `.` and `-` included, is literal.
fn filter_matches(pattern: &str, tag: &str) -> bool {
    fn at(pattern: &[u8], text: &[u8]) -> bool {
        match pattern.split_first() {
            None => text.is_empty(),
            Some((b'[', rest)) => {
                let close = rest.iter().position(|&b| b == b']').expect("class closes");
                let class = &rest[..close];
                assert_eq!(class, b"0-9", "only [0-9] is used");
                let after = &rest[close + 1..];
                let digits = text.iter().take_while(|b| b.is_ascii_digit()).count();
                let plus = after.first() == Some(&b'+');
                let tail = if plus { &after[1..] } else { after };
                let counts: Vec<usize> = if plus {
                    (1..=digits).collect()
                } else {
                    vec![1]
                };
                counts
                    .into_iter()
                    .filter(|&n| n <= digits.max(1) && (n <= text.len()))
                    .any(|n| text[..n].iter().all(u8::is_ascii_digit) && at(tail, &text[n..]))
            }
            Some((&literal, rest)) => text.first() == Some(&literal) && at(rest, &text[1..]),
        }
    }
    at(pattern.as_bytes(), tag.as_bytes())
}

#[test]
fn the_tag_filters_start_the_workflow_for_final_and_candidate_tags_only() {
    let workflow = workflow();
    let patterns: Vec<String> = workflow["on"]["push"]["tags"]
        .as_array()
        .unwrap()
        .iter()
        .map(|tag| tag.as_str().unwrap().to_owned())
        .collect();
    let starts = |tag: &str| patterns.iter().any(|pattern| filter_matches(pattern, tag));
    for tag in ["v1.2.3", "v0.1.0", "v0.1.0-rc.1", "v10.20.30-rc.12"] {
        assert!(starts(tag), "{tag} must start the release workflow");
    }
    for tag in [
        "0.1.0-rc.1",
        "v0.1",
        "v0.1.0-rc",
        "v0.1.0-rc.",
        "v0.1.0-beta.1",
        "v0.1.0-rc.1-x",
        "latest",
        "v0.1.0x",
    ] {
        assert!(!starts(tag), "{tag} must not start the release workflow");
    }
    // The first pattern alone does not match a candidate: the second one is what starts it.
    assert!(!filter_matches(&patterns[0], "v0.1.0-rc.1"));
}

#[test]
fn a_release_candidate_tag_gives_valid_image_tags_and_archive_names() {
    let tag = "v0.1.0-rc.1";
    let version = tag.strip_prefix('v').unwrap();
    assert_eq!(version, "0.1.0-rc.1");
    // A registry tag is at most 128 characters of letters, digits, `_`, `.` and `-`, not starting with `.` or `-`.
    for image_tag in [
        version.to_string(),
        format!("{version}-ops"),
        format!("{version}-amd64"),
        format!("{version}-arm64-ops"),
    ] {
        assert!(image_tag.len() <= 128);
        assert!(!image_tag.starts_with(['.', '-']));
        assert!(
            image_tag
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || "_.-".contains(c)),
            "{image_tag}"
        );
    }
    let text = all_run_text(&workflow());
    assert!(
        text.contains("archive=\"assets/$binary-$VERSION-linux-$ARCH.tar.gz\""),
        "the archive name is built from the version without its `v`"
    );
}

#[test]
fn a_release_candidate_is_a_prerelease_and_never_the_latest_release() {
    let workflow = workflow();
    let release = steps(&jobs(&workflow)["release"])
        .iter()
        .find_map(|step| {
            step["run"]
                .as_str()
                .filter(|run| run.contains("gh release create"))
        })
        .expect("the release step");
    assert!(
        release.contains("*-rc.*) flags+=(--prerelease --latest=false) ;;"),
        "{release}"
    );
    assert!(release.contains("\"${flags[@]}\""));
}

#[test]
fn a_manual_run_is_a_dry_run_that_publishes_nothing() {
    let workflow = workflow();
    let jobs = jobs(&workflow);
    // The jobs that sign, tag or release only run for a tag push.
    for job in ["publish", "release"] {
        let condition = jobs[job]["if"].as_str().unwrap_or_default();
        assert!(
            condition.contains("github.event_name == 'push'")
                && condition.contains("github.ref_type == 'tag'"),
            "{job} must run only for a tag push, found {condition:?}"
        );
    }
    // The build job decides once whether it publishes, and the same flag guards the login.
    let build = &jobs["build"];
    let flag = build["env"]["PUBLISH"].as_str().expect("PUBLISH");
    assert!(
        flag.contains("github.event_name == 'push'") && flag.contains("github.ref_type == 'tag'")
    );
    for step in steps(build) {
        let run = step["run"].as_str().unwrap_or_default();
        if run.contains("docker login") {
            assert_eq!(
                step["if"].as_str(),
                Some("env.PUBLISH == 'true'"),
                "login is for a tag push only"
            );
        }
        if run.contains("--push") {
            assert!(run.contains("if [ \"$PUBLISH\" = true ]; then"));
            assert!(
                run.contains("else\n  output=(--load)"),
                "a dry run keeps the image local"
            );
        }
    }
    // The dry run still keeps the archives and sizes as workflow artifacts.
    let uploads: Vec<&str> = steps(build)
        .iter()
        .filter(|step| {
            step["uses"]
                .as_str()
                .is_some_and(|u| u.contains("upload-artifact"))
        })
        .filter_map(|step| step["with"]["name"].as_str())
        .collect();
    assert!(
        uploads.contains(&"release-packages-${{ matrix.arch }}"),
        "{uploads:?}"
    );
    // Nothing outside `publish` and `release` signs or creates a release.
    for (name, job) in jobs {
        if name == "publish" || name == "release" {
            continue;
        }
        let text: String = steps(job)
            .iter()
            .filter_map(|step| step["run"].as_str())
            .collect::<Vec<_>>()
            .join("\n");
        assert!(
            !text.contains("cosign")
                && !text.contains("gh release")
                && !text.contains("imagetools create"),
            "{name}"
        );
    }
}

#[test]
fn the_release_tag_is_the_pushed_tag_or_the_one_the_workspace_version_would_get() {
    let workflow = workflow();
    let step = steps(&jobs(&workflow)["verify"])
        .iter()
        .find(|step| step["name"].as_str() == Some("Name the release tag"))
        .expect("the tag step");
    let script = step["run"].as_str().unwrap();
    for (case, ref_type, ref_name, expected) in [
        ("pushed-rc", "tag", "v1.2.3-rc.1", "tag=v1.2.3-rc.1"),
        ("pushed-final", "tag", "v1.2.3", "tag=v1.2.3"),
        ("dispatch", "branch", "main", "tag=v1.2.3"),
    ] {
        let dir =
            std::env::temp_dir().join(format!("runnel-release-tag-{}-{case}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        fs::write(dir.join("Cargo.toml"), CARGO_TOML).unwrap();
        let output_file = dir.join("output");
        let output = Command::new("bash")
            .args(["--noprofile", "--norc", "-eo", "pipefail", "-c", script])
            .current_dir(&dir)
            .env("GITHUB_REF_TYPE", ref_type)
            .env("GITHUB_REF_NAME", ref_name)
            .env("GITHUB_OUTPUT", &output_file)
            .output()
            .expect("bash runs");
        assert!(
            output.status.success(),
            "{case}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert_eq!(
            fs::read_to_string(&output_file).unwrap().trim(),
            expected,
            "{case}"
        );
        let _ = fs::remove_dir_all(&dir);
    }
}

/// The vocabulary check is run here on small files: what a default binary may carry passes, and
/// prose or identifiers that name the format fail, whatever case the name has.
#[test]
fn the_vocabulary_check_passes_the_allowed_texts_and_fails_every_other_name() {
    let have_tools = ["strings", "perl"].iter().all(|tool| {
        Command::new(tool)
            .arg("--version")
            .output()
            .is_ok_and(|output| output.status.success())
    });
    if !have_tools {
        eprintln!("skipped: strings and perl are needed");
        return;
    }
    let script = workspace_root().join("dev/scripts/check-default-binary-vocabulary.sh");
    let dir = std::env::temp_dir().join(format!("runnel-vocabulary-{}", std::process::id()));
    fs::create_dir_all(&dir).unwrap();
    let run = |text: &str| -> bool {
        let file = dir.join("binary");
        fs::write(&file, text).unwrap();
        Command::new("bash")
            .arg(&script)
            .arg(&file)
            .output()
            .unwrap()
            .status
            .success()
    };
    for allowed in [
        "plain text without the name",
        "This document is in the Airbyte declarative format. This build reads Runnel manifests only. Convert it with `runnel manifest import --from airbyte` in a build with the `airbyte-import` feature.",
        "RNL-TYPE-NOT-COMPILED: the Airbyte importer is not compiled into this build. Rebuild with the airbyte-import feature.",
        "xairbyteopenapistream did not contain valid UTF-8",
        "stateimportairbyteExport format.state_file",
        "number of read bytes exceeds limitairbyteassertion failed: lock.idle.is_empty()",
        "yourself.`airbyte`, or `openapi` for an OpenAPI 3 document",
        "RNL-IMPORT-UNSUPPORTED\timport\trunnel-core\tAn Airbyte field could not be preserved.\tAdjust it.",
    ] {
        assert!(run(allowed), "the check refused an allowed text: {allowed}");
    }
    for refused in [
        "The Airbyte connector list",
        "Uses airbyte directly",
        "airbyteConnector",
        "AIRBYTE_HOME",
        "https://connectors.airbyte.com/registry",
        "runnel_airbyte::state_import",
        "RNL-X\timport\tsome-other-crate\tAn Airbyte field\tAdjust it.",
        "This document is in the airbyte declarative format.",
        "airbyte_home airbyte-x",
        "aairbytebairbytecairbytedairbytee",
        "xairbyteConnector",
    ] {
        assert!(!run(refused), "the check passed a leak: {refused}");
    }
    let _ = fs::remove_dir_all(&dir);
}

//! Workflow policy guard. Every workflow in `.github/workflows/` must:
//! (a) declare `permissions` as a mapping, with `write` only where `WRITE_ALLOWED` names it;
//! (b) never trigger on `pull_request_target`;
//! (c) reference each action and reusable workflow by a full commit SHA, or by a local path;
//! (d) bound each job with `timeout-minutes`;
//! (e) run on a runner label from `RUNNERS`, never a `-latest` alias;
//! (f) keep event text out of `run:` scripts and never pipe a download into a shell.
//!
//! Three more tests keep the workflows in step with the repository: every `paths` filter matches a
//! file, every package a `run:` script names is a workspace member, and every repository file a
//! `run:` script names exists.
//!
//! Violations that the existing workflows really have are listed in `KNOWN_GAPS` and reported,
//! not fixed here. The test fails on any violation outside that list and on any listed gap that
//! no longer matches a violation.

use std::fmt;
use std::fs;
use std::path::{Path, PathBuf};

use serde_json::Value;

const WORKFLOW_DIR: &str = ".github/workflows";

/// Runner labels a job may use: one per distributed target (Linux x86_64, Linux arm64, macOS
/// arm64). `-latest` aliases are refused, and so is a platform that is not distributed.
const RUNNERS: &[&str] = &["ubuntu-24.04", "ubuntu-24.04-arm", "macos-15"];

/// Permissions that may ever be `write`.
const WRITABLE: &[&str] = &["id-token", "packages", "contents"];

/// `write` grants allowed: `(workflow file, job id, permission)`. Only the release workflow
/// needs them: the image push, the keyless signature and the GitHub release.
const WRITE_ALLOWED: &[(&str, &str, &str)] = &[
    ("release.yml", "build", "packages"),
    ("release.yml", "publish", "packages"),
    ("release.yml", "publish", "id-token"),
    ("release.yml", "release", "contents"),
];

/// Violations the existing workflows have: `(file, job, rule, reason)`. An empty job means the
/// workflow itself. Remove an entry once its violation is fixed; the test fails while it is stale.
const KNOWN_GAPS: &[(&str, &str, &str, &str)] = &[];

#[derive(Debug, PartialEq, Eq)]
struct Violation {
    file: String,
    job: String,
    rule: &'static str,
    detail: String,
}

impl Violation {
    fn new(file: &str, job: &str, rule: &'static str, detail: impl Into<String>) -> Self {
        Self {
            file: file.to_string(),
            job: job.to_string(),
            rule,
            detail: detail.into(),
        }
    }

    fn is_known(&self) -> bool {
        KNOWN_GAPS.iter().any(|gap| self.is_gap(gap))
    }

    fn is_gap(&self, (file, job, rule, _): &(&str, &str, &str, &str)) -> bool {
        self.file == *file && self.job == *job && self.rule == *rule
    }
}

impl fmt::Display for Violation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let job = if self.job.is_empty() {
            "workflow"
        } else {
            self.job.as_str()
        };
        write!(f, "{} {job} [{}] {}", self.file, self.rule, self.detail)
    }
}

fn workspace_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .ancestors()
        .nth(2)
        .expect("runnel/cli lives two levels below the workspace root")
        .to_path_buf()
}

fn workflow_files() -> Vec<PathBuf> {
    let dir = workspace_root().join(WORKFLOW_DIR);
    let mut files: Vec<PathBuf> = fs::read_dir(&dir)
        .unwrap_or_else(|error| panic!("{}: {error}", dir.display()))
        .map(|entry| entry.unwrap().path())
        .filter(|path| {
            matches!(
                path.extension().and_then(|ext| ext.to_str()),
                Some("yml" | "yaml")
            )
        })
        .collect();
    files.sort();
    files
}

fn check_workflow(file: &str, text: &str) -> Vec<Violation> {
    let mut found = Vec::new();
    let document: Value = match serde_saphyr::from_str(text) {
        Ok(document) => document,
        Err(error) => {
            found.push(Violation::new(file, "", "parse", error.to_string()));
            return found;
        }
    };
    let Some(root) = document.as_object() else {
        found.push(Violation::new(
            file,
            "",
            "parse",
            "workflow is not a mapping",
        ));
        return found;
    };
    match root.get("on") {
        Some(on) if triggers(on, "pull_request_target") => found.push(Violation::new(
            file,
            "",
            "pull_request_target",
            "workflow triggers on pull_request_target",
        )),
        Some(_) => {}
        None => found.push(Violation::new(
            file,
            "",
            "parse",
            "workflow has no on trigger",
        )),
    }
    check_permissions(file, "", root.get("permissions"), &mut found);
    let Some(jobs) = root.get("jobs").and_then(Value::as_object) else {
        found.push(Violation::new(
            file,
            "",
            "parse",
            "workflow has no jobs mapping",
        ));
        return found;
    };
    for (job_id, job) in jobs {
        check_job(file, job_id, job, &mut found);
    }
    found
}

fn triggers(on: &Value, event: &str) -> bool {
    match on {
        Value::String(name) => name.as_str() == event,
        Value::Array(names) => names.iter().any(|name| name.as_str() == Some(event)),
        Value::Object(events) => events.contains_key(event),
        _ => false,
    }
}

/// `job` is empty for the top-level block.
fn check_permissions(file: &str, job: &str, value: Option<&Value>, found: &mut Vec<Violation>) {
    match value {
        None if job.is_empty() => found.push(Violation::new(
            file,
            job,
            "permissions",
            "top-level permissions is missing",
        )),
        None => {}
        Some(Value::String(text)) if !job.is_empty() && text.as_str() == "read-all" => {}
        Some(Value::Object(grants)) => {
            for (permission, level) in grants {
                if level.as_str() == Some("write") && !write_allowed(file, job, permission) {
                    found.push(Violation::new(
                        file,
                        job,
                        "permissions",
                        format!("{permission}: write is not allowed"),
                    ));
                }
            }
        }
        Some(other) => found.push(Violation::new(
            file,
            job,
            "permissions",
            format!("permissions must be a mapping, found {other}"),
        )),
    }
}

fn write_allowed(file: &str, job: &str, permission: &str) -> bool {
    WRITABLE.contains(&permission)
        && WRITE_ALLOWED
            .iter()
            .any(|(f, j, p)| *f == file && *j == job && *p == permission)
}

fn check_job(file: &str, job_id: &str, job: &Value, found: &mut Vec<Violation>) {
    let Some(job) = job.as_object() else {
        found.push(Violation::new(
            file,
            job_id,
            "parse",
            "job is not a mapping",
        ));
        return;
    };
    check_permissions(file, job_id, job.get("permissions"), found);
    if let Some(uses) = job.get("uses") {
        check_uses(file, job_id, uses, found);
        // A reusable-workflow caller takes no runner or timeout. The called file is checked itself.
        return;
    }
    if !job.contains_key("timeout-minutes") {
        found.push(Violation::new(
            file,
            job_id,
            "timeout",
            "timeout-minutes is missing",
        ));
    }
    let runs_on = resolve_matrix_runner(job);
    check_runs_on(file, job_id, runs_on.as_ref(), found);
    let steps = job
        .get("steps")
        .and_then(Value::as_array)
        .map_or(&[][..], Vec::as_slice);
    for step in steps {
        if let Some(uses) = step.get("uses") {
            check_uses(file, job_id, uses, found);
        }
        if let Some(script) = step.get("run").and_then(Value::as_str) {
            check_run(file, job_id, script, found);
        }
    }
}

fn check_uses(file: &str, job: &str, uses: &Value, found: &mut Vec<Violation>) {
    let Some(reference) = uses.as_str() else {
        found.push(Violation::new(
            file,
            job,
            "pinned-uses",
            "uses is not a string",
        ));
        return;
    };
    if reference.starts_with("./.github/workflows/") || is_pinned(reference) {
        return;
    }
    found.push(Violation::new(
        file,
        job,
        "pinned-uses",
        format!("{reference} is not pinned to a full commit SHA"),
    ));
}

fn is_pinned(reference: &str) -> bool {
    let Some((action, sha)) = reference.rsplit_once('@') else {
        return false;
    };
    action.contains('/')
        && !action.starts_with("docker:")
        && sha.len() == 40
        && sha.bytes().all(|byte| byte.is_ascii_hexdigit())
}

/// `runs-on: ${{ matrix.<key> }}` becomes every value the matrix can give that key: the list
/// `strategy.matrix.<key>` and the `<key>` of each `strategy.matrix.include` entry that sets it. So
/// every runner a matrix can pick is checked against `RUNNERS`. A matrix that gives the key no value,
/// or a value that is not a plain label (an expression, for example), is a violation. Any other
/// `runs-on` value is unchanged.
fn resolve_matrix_runner(job: &serde_json::Map<String, Value>) -> Option<Value> {
    let runs_on = job.get("runs-on")?;
    let key = runs_on
        .as_str()
        .and_then(|text| text.trim().strip_prefix("${{"))
        .and_then(|text| text.strip_suffix("}}"))
        .and_then(|text| text.trim().strip_prefix("matrix."));
    let Some(key) = key else {
        return Some(runs_on.clone());
    };
    let matrix = job
        .get("strategy")
        .and_then(|strategy| strategy.get("matrix"))?;
    let mut runners: Vec<Value> = match matrix.get(key) {
        Some(Value::Array(values)) => values.clone(),
        Some(other) => vec![other.clone()],
        None => Vec::new(),
    };
    if let Some(entries) = matrix.get("include").and_then(Value::as_array) {
        runners.extend(entries.iter().filter_map(|entry| entry.get(key).cloned()));
    }
    Some(Value::Array(runners))
}

fn check_runs_on(file: &str, job: &str, runs_on: Option<&Value>, found: &mut Vec<Violation>) {
    let allowed = match runs_on {
        Some(Value::String(label)) => RUNNERS.contains(&label.as_str()),
        Some(Value::Array(labels)) => {
            !labels.is_empty()
                && labels
                    .iter()
                    .all(|label| label.as_str().is_some_and(|label| RUNNERS.contains(&label)))
        }
        _ => false,
    };
    if !allowed {
        found.push(Violation::new(
            file,
            job,
            "runs-on",
            format!("runs-on must be one of {}", RUNNERS.join(", ")),
        ));
    }
}

fn check_run(file: &str, job: &str, script: &str, found: &mut Vec<Violation>) {
    for expression in interpolations(script) {
        if expression.starts_with("github.event") || expression.starts_with("github.head_ref") {
            found.push(Violation::new(
                file,
                job,
                "script-injection",
                format!("run interpolates {expression}"),
            ));
        }
    }
    for line in logical_lines(script) {
        if pipes_download_into_shell(&line) {
            found.push(Violation::new(
                file,
                job,
                "pipe-to-shell",
                format!("a download is piped into a shell: {}", line.trim()),
            ));
        }
    }
}

/// The expressions inside `${{ ... }}`, with whitespace removed.
fn interpolations(script: &str) -> Vec<String> {
    script
        .split("${{")
        .skip(1)
        .map(|rest| {
            rest.split("}}")
                .next()
                .unwrap_or("")
                .chars()
                .filter(|c| !c.is_whitespace())
                .collect()
        })
        .collect()
}

/// Lines with a trailing `\` joined to the next line, so one shell command is one entry.
fn logical_lines(script: &str) -> Vec<String> {
    let mut lines = Vec::new();
    let mut current = String::new();
    for raw in script.lines() {
        let trimmed = raw.trim_end();
        if let Some(body) = trimmed.strip_suffix('\\') {
            current.push_str(body);
            current.push(' ');
        } else {
            current.push_str(trimmed);
            lines.push(std::mem::take(&mut current));
        }
    }
    if !current.is_empty() {
        lines.push(current);
    }
    lines
}

/// True when a `curl` or `wget` appears before a pipe whose next command is `sh`, `bash` or `sudo`.
fn pipes_download_into_shell(line: &str) -> bool {
    line.match_indices('|').any(|(index, _)| {
        let before = &line[..index];
        let downloads = before.contains("curl") || before.contains("wget");
        let next = line[index + 1..].split_whitespace().next().unwrap_or("");
        let command = next.rsplit('/').next().unwrap_or("");
        downloads && matches!(command, "sh" | "bash" | "sudo")
    })
}

#[test]
fn every_workflow_meets_the_policy() {
    let files = workflow_files();
    assert!(!files.is_empty(), "no workflows found in {WORKFLOW_DIR}");
    let mut found = Vec::new();
    for path in &files {
        let name = path.file_name().unwrap().to_string_lossy().into_owned();
        let text = fs::read_to_string(path).unwrap();
        found.extend(check_workflow(&name, &text));
    }
    let unexpected: Vec<String> = found
        .iter()
        .filter(|violation| !violation.is_known())
        .map(ToString::to_string)
        .collect();
    let stale: Vec<String> = KNOWN_GAPS
        .iter()
        .filter(|&gap| !found.iter().any(|violation| violation.is_gap(gap)))
        .map(|(file, job, rule, _)| format!("{file} {job} [{rule}]"))
        .collect();
    assert!(
        unexpected.is_empty(),
        "workflow policy violations not listed in KNOWN_GAPS:\n{}",
        unexpected.join("\n")
    );
    assert!(
        stale.is_empty(),
        "KNOWN_GAPS entries that no longer match a violation; remove them:\n{}",
        stale.join("\n")
    );
}

/// A workflow a person can start by hand must not reach a job that signs or releases unless that
/// job requires a tag push: `id-token: write` and `contents: write` are the grants that publish.
#[test]
fn a_manual_trigger_never_reaches_a_publishing_job_without_a_tag_guard() {
    let mut checked = 0;
    for path in workflow_files() {
        let name = path.file_name().unwrap().to_string_lossy().into_owned();
        let workflow: Value = serde_saphyr::from_str(&fs::read_to_string(&path).unwrap()).unwrap();
        if workflow["on"].get("workflow_dispatch").is_none() {
            continue;
        }
        for (job_id, job) in workflow["jobs"].as_object().expect("jobs") {
            let publishes = ["id-token", "contents"]
                .iter()
                .any(|permission| job["permissions"][*permission].as_str() == Some("write"));
            if !publishes {
                continue;
            }
            checked += 1;
            let condition = job["if"].as_str().unwrap_or_default();
            assert!(
                condition.contains("github.event_name == 'push'")
                    && condition.contains("github.ref_type == 'tag'"),
                "{name} job {job_id} can publish from a manual run; add a tag-push condition"
            );
        }
    }
    assert!(
        checked >= 2,
        "the release workflow's publishing jobs were not found"
    );
}

const CLEAN: &str = "\
name: Fixture
on:
  pull_request:
permissions:
  contents: read
jobs:
  check:
    runs-on: ubuntu-24.04
    timeout-minutes: 10
    steps:
      - uses: actions/checkout@11d5960a326750d5838078e36cf38b85af677262 # v4
      - run: cargo test --locked
";

fn variant(from: &str, to: &str) -> String {
    assert!(CLEAN.contains(from), "fixture no longer contains {from:?}");
    CLEAN.replacen(from, to, 1)
}

#[test]
fn checker_reports_each_rule_on_a_bad_fixture() {
    let clean = check_workflow("fixture.yml", CLEAN);
    assert!(clean.is_empty(), "clean fixture reported: {clean:?}");

    let cases = [
        (
            "pinned-uses",
            variant("@11d5960a326750d5838078e36cf38b85af677262", "@v4"),
        ),
        (
            "permissions",
            variant("permissions:\n  contents: read\n", ""),
        ),
        (
            "permissions",
            variant("  contents: read\n", "  contents: write\n"),
        ),
        (
            "permissions",
            variant(
                "    runs-on: ubuntu-24.04\n",
                "    permissions: write-all\n    runs-on: ubuntu-24.04\n",
            ),
        ),
        (
            "pull_request_target",
            variant("  pull_request:\n", "  pull_request_target:\n"),
        ),
        ("timeout", variant("    timeout-minutes: 10\n", "")),
        ("runs-on", variant("ubuntu-24.04", "ubuntu-latest")),
        (
            "runs-on",
            variant(
                "    runs-on: ubuntu-24.04\n",
                "    runs-on: ${{ matrix.runner }}\n    strategy:\n      matrix:\n        include:\n          - runner: ubuntu-24.04\n          - runner: ubuntu-latest\n",
            ),
        ),
        (
            "script-injection",
            variant("cargo test --locked", "echo \"${{ github.head_ref }}\""),
        ),
        (
            "pipe-to-shell",
            variant(
                "cargo test --locked",
                "curl -fsSL https://example.invalid/install.sh | sh",
            ),
        ),
    ];
    for (rule, text) in cases {
        let found = check_workflow("fixture.yml", &text);
        assert!(
            found.iter().any(|violation| violation.rule == rule),
            "rule {rule} not reported for:\n{text}\nfound: {found:?}"
        );
    }
}

#[test]
fn checker_accepts_pinned_platform_runners_in_a_matrix() {
    let fixture = variant(
        "    runs-on: ubuntu-24.04\n",
        "    runs-on: ${{ matrix.runner }}\n    strategy:\n      matrix:\n        include:\n          - runner: ubuntu-24.04-arm\n          - runner: macos-15\n",
    );
    let found = check_workflow("fixture.yml", &fixture);
    assert!(found.is_empty(), "platform matrix reported: {found:?}");
    // The list form of the same matrix.
    let fixture = variant(
        "    runs-on: ubuntu-24.04\n",
        "    runs-on: ${{ matrix.runner }}\n    strategy:\n      matrix:\n        runner: [ubuntu-24.04, ubuntu-24.04-arm, macos-15]\n",
    );
    let found = check_workflow("fixture.yml", &fixture);
    assert!(found.is_empty(), "platform list matrix reported: {found:?}");
}

#[test]
fn checker_reports_an_unpinned_or_missing_runner_in_a_list_matrix() {
    for matrix in [
        "        runner: [ubuntu-24.04, ubuntu-latest]\n",
        // Pinned labels of platforms that are not distributed targets.
        "        runner: [ubuntu-24.04, windows-2025]\n",
        "        runner: [macos-15, macos-15-intel]\n",
        "        runner: ${{ fromJSON(inputs.runners) }}\n",
        "        other: [ubuntu-24.04]\n",
        "        runner: [ubuntu-24.04]\n        include:\n          - runner: ubuntu-latest\n",
    ] {
        let fixture = variant(
            "    runs-on: ubuntu-24.04\n",
            &format!(
                "    runs-on: ${{{{ matrix.runner }}}}\n    strategy:\n      matrix:\n{matrix}"
            ),
        );
        let found = check_workflow("fixture.yml", &fixture);
        assert!(
            found.iter().any(|violation| violation.rule == "runs-on"),
            "runs-on not reported for:\n{fixture}\nfound: {found:?}"
        );
    }
}

/// Every workflow as `(file name, parsed document)`.
fn workflow_documents() -> Vec<(String, Value)> {
    workflow_files()
        .iter()
        .map(|path| {
            let name = path.file_name().unwrap().to_string_lossy().into_owned();
            let text = fs::read_to_string(path).unwrap();
            let document = serde_saphyr::from_str(&text)
                .unwrap_or_else(|error| panic!("{name} does not parse: {error}"));
            (name, document)
        })
        .collect()
}

/// The `paths` and `paths-ignore` filters of every event of a workflow.
fn path_filters(document: &Value) -> Vec<String> {
    let Some(events) = document.get("on").and_then(Value::as_object) else {
        return Vec::new();
    };
    events
        .values()
        .flat_map(|event| {
            ["paths", "paths-ignore"]
                .into_iter()
                .filter_map(|key| event.get(key).and_then(Value::as_array))
                .flatten()
                .filter_map(Value::as_str)
                .map(|filter| filter.trim_start_matches('!').to_owned())
                .collect::<Vec<_>>()
        })
        .collect()
}

/// Every `run:` script of every job of a workflow.
fn run_scripts(document: &Value) -> Vec<String> {
    document
        .get("jobs")
        .and_then(Value::as_object)
        .into_iter()
        .flat_map(|jobs| jobs.values())
        .filter_map(|job| job.get("steps").and_then(Value::as_array))
        .flatten()
        .filter_map(|step| step.get("run").and_then(Value::as_str))
        .map(str::to_owned)
        .collect()
}

/// Whether one path segment matches a filter segment, where `*` stands for any run of characters.
fn segment_matches(pattern: &str, segment: &str) -> bool {
    match pattern.split_once('*') {
        None => pattern == segment,
        Some((before, after)) => {
            segment.starts_with(before)
                && (before.len()..=segment.len())
                    .filter(|&index| segment.is_char_boundary(index))
                    .any(|index| segment_matches(after, &segment[index..]))
        }
    }
}

/// Whether a repository path matches a workflow path filter: `**` stands for any number of
/// directories (and, as the last segment, for everything below), `*` for part of one segment.
fn filter_matches(pattern: &[&str], path: &[&str]) -> bool {
    match pattern.split_first() {
        None => path.is_empty(),
        Some((&"**", [])) => !path.is_empty(),
        Some((&"**", rest)) => {
            (0..=path.len()).any(|skipped| filter_matches(rest, &path[skipped..]))
        }
        Some((first, rest)) => path.split_first().is_some_and(|(segment, remaining)| {
            segment_matches(first, segment) && filter_matches(rest, remaining)
        }),
    }
}

/// Every file of the repository as a `/`-separated path, without build output, Git data or
/// local tool directories.
fn repository_files() -> Vec<String> {
    fn walk(root: &Path, directory: &Path, found: &mut Vec<String>) {
        let entries = fs::read_dir(directory)
            .unwrap_or_else(|error| panic!("{}: {error}", directory.display()));
        for entry in entries {
            let path = entry.unwrap().path();
            let name = path.file_name().unwrap().to_string_lossy().into_owned();
            let top_level = directory == root;
            if top_level && (name == "target" || name == ".git" || name == ".claude") {
                continue;
            }
            if path.is_dir() {
                walk(root, &path, found);
            } else {
                let relative = path.strip_prefix(root).unwrap();
                found.push(
                    relative
                        .components()
                        .map(|part| part.as_os_str().to_string_lossy())
                        .collect::<Vec<_>>()
                        .join("/"),
                );
            }
        }
    }
    let root = workspace_root();
    let mut found = Vec::new();
    walk(&root, &root, &mut found);
    found
}

/// The package names of the workspace members, read from each member's `Cargo.toml`.
fn workspace_packages() -> Vec<String> {
    let root = workspace_root();
    let manifest = fs::read_to_string(root.join("Cargo.toml")).unwrap();
    let start = manifest.find("members").expect("workspace members");
    let open = start + manifest[start..].find('[').expect("members list");
    let close = open + manifest[open..].find(']').expect("closed members list");
    manifest[open + 1..close]
        .split('"')
        .skip(1)
        .step_by(2)
        .map(|member| {
            let path = root.join(member).join("Cargo.toml");
            let text = fs::read_to_string(&path)
                .unwrap_or_else(|error| panic!("{}: {error}", path.display()));
            package_name(&text).unwrap_or_else(|| panic!("{} names no package", path.display()))
        })
        .collect()
}

/// `name` in the `[package]` table of a manifest.
fn package_name(manifest: &str) -> Option<String> {
    let mut in_package = false;
    for line in manifest.lines().map(str::trim) {
        if line.starts_with('[') {
            in_package = line == "[package]";
        } else if in_package
            && let Some((key, value)) = line.split_once('=')
            && key.trim() == "name"
        {
            return Some(value.trim().trim_matches('"').to_owned());
        }
    }
    None
}

/// The words of a script, without quotes.
fn script_words(script: &str) -> Vec<String> {
    script
        .split_whitespace()
        .map(|word| word.trim_matches(|c| matches!(c, '"' | '\'' | '(' | ')' | ';')))
        .filter(|word| !word.is_empty())
        .map(str::to_owned)
        .collect()
}

/// The packages the `cargo` commands of a script select with `-p <name>`, `--package <name>` or
/// `--package=<name>`. Other commands have their own `-p` (`mkdir -p`), so only the words after
/// `cargo` on one logical line count. A name that holds `$` is a shell variable and is left out.
fn named_packages(script: &str) -> Vec<String> {
    let mut packages = Vec::new();
    for line in logical_lines(script) {
        let words = script_words(&line);
        let Some(cargo) = words.iter().position(|word| word == "cargo") else {
            continue;
        };
        let words = &words[cargo..];
        for (index, word) in words.iter().enumerate() {
            let name = match word.strip_prefix("--package=") {
                Some(name) => Some(name),
                None if word == "-p" || word == "--package" => {
                    words.get(index + 1).map(String::as_str)
                }
                None => None,
            };
            if let Some(name) = name.filter(|name| !name.contains('$')) {
                packages.push(name.to_owned());
            }
        }
    }
    packages
}

/// The repository files a script names: words that start with a top-level source directory.
fn named_files(script: &str) -> Vec<String> {
    script_words(script)
        .into_iter()
        .filter(|word| {
            ["dev/", "deploy/", "docs/", "sources/", "destinations/"]
                .iter()
                .any(|directory| word.starts_with(directory))
                && !word.contains(['*', '<', '>', '{', '$'])
        })
        .collect()
}

#[test]
fn every_path_filter_matches_a_file() {
    let files = repository_files();
    let mut filters = 0;
    let mut dead = Vec::new();
    for (name, document) in workflow_documents() {
        for filter in path_filters(&document) {
            filters += 1;
            let pattern: Vec<&str> = filter.split('/').collect();
            let matched = files
                .iter()
                .any(|file| filter_matches(&pattern, &file.split('/').collect::<Vec<_>>()));
            if !matched {
                dead.push(format!("{name}: {filter}"));
            }
        }
    }
    assert!(filters > 0, "no workflow declares a path filter");
    assert!(
        dead.is_empty(),
        "workflow path filters that match no file in the repository:\n{}",
        dead.join("\n")
    );
}

#[test]
fn every_package_a_workflow_names_is_a_workspace_member() {
    let packages = workspace_packages();
    let mut named = 0;
    let mut unknown = Vec::new();
    for (name, document) in workflow_documents() {
        for package in run_scripts(&document)
            .iter()
            .flat_map(|run| named_packages(run))
        {
            named += 1;
            if !packages.contains(&package) {
                unknown.push(format!("{name}: {package}"));
            }
        }
    }
    assert!(named > 0, "no workflow names a package");
    assert!(
        unknown.is_empty(),
        "workflow package names that are not workspace members:\n{}",
        unknown.join("\n")
    );
}

#[test]
fn every_repository_file_a_workflow_runs_or_reads_exists() {
    let root = workspace_root();
    let mut named = 0;
    let mut missing = Vec::new();
    for (name, document) in workflow_documents() {
        for file in run_scripts(&document)
            .iter()
            .flat_map(|run| named_files(run))
        {
            named += 1;
            if !root.join(&file).exists() {
                missing.push(format!("{name}: {file}"));
            }
        }
    }
    assert!(named > 0, "no workflow names a repository file");
    assert!(
        missing.is_empty(),
        "repository files a workflow names that do not exist:\n{}",
        missing.join("\n")
    );
}

#[test]
fn the_path_filter_matcher_follows_the_workflow_glob_rules() {
    let matches = |filter: &str, path: &str| {
        filter_matches(
            &filter.split('/').collect::<Vec<_>>(),
            &path.split('/').collect::<Vec<_>>(),
        )
    };
    assert!(matches("Cargo.toml", "Cargo.toml"));
    assert!(!matches("Cargo.toml", "runnel/core/Cargo.toml"));
    assert!(matches("**/Cargo.toml", "runnel/core/Cargo.toml"));
    assert!(matches("**/Cargo.toml", "Cargo.toml"));
    assert!(matches("runnel/core/**", "runnel/core/src/lib.rs"));
    assert!(!matches("runnel/core/**", "runnel/core"));
    assert!(!matches(
        "common/gcs-client/**",
        "providers/gcp/gcs-client/src/lib.rs"
    ));
    assert!(matches("dev/scripts/*.sh", "dev/scripts/gate.sh"));
    assert!(!matches(
        "dev/scripts/*.sh",
        "dev/scripts/live-proofs/prove.sh"
    ));
    assert!(matches("docs/**/*.md", "docs/operations/release.md"));
}

#[test]
fn the_script_readers_find_packages_and_files_and_skip_shell_variables() {
    let script = "cargo test --locked -p runnel-core --package=runnel-transform --package \"$package\"\n\
                  mkdir -p target/ci\n\
                  dev/scripts/gate.sh fmt && cat \"deploy/release-binaries.txt\" \"$DIR/dev/x\"";
    assert_eq!(named_packages(script), ["runnel-core", "runnel-transform"]);
    assert_eq!(
        named_files(script),
        ["dev/scripts/gate.sh", "deploy/release-binaries.txt"]
    );
    assert_eq!(
        package_name("[package]\nname = \"runnel\"\n[[bin]]\nname = \"other\"\n").as_deref(),
        Some("runnel")
    );
}

/// CI and CONTRIBUTING.md run the gate through one script, so the two cannot drift apart.
#[test]
fn the_workflows_and_the_contributing_guide_call_the_same_gate_script() {
    const SCRIPT: &str = "dev/scripts/gate.sh";
    let documents = workflow_documents();
    let calls = |file: &str, step: &str| {
        let call = format!("{SCRIPT} {step}");
        documents
            .iter()
            .filter(|(name, _)| name == file)
            .flat_map(|(_, document)| run_scripts(document))
            .any(|run| run.lines().any(|line| line.trim() == call))
    };
    for step in ["fmt", "clippy", "test"] {
        assert!(
            calls("gate.yml", step),
            "gate.yml does not run `{SCRIPT} {step}`"
        );
    }
    assert!(
        calls("supply-chain.yml", "deny"),
        "supply-chain.yml does not run `{SCRIPT} deny`"
    );
    for (name, document) in &documents {
        for run in run_scripts(document) {
            for direct in ["cargo fmt", "cargo clippy", "cargo deny"] {
                assert!(
                    !run.contains(direct),
                    "{name} runs `{direct}` itself; call {SCRIPT} instead"
                );
            }
        }
    }
    let guide = fs::read_to_string(workspace_root().join("CONTRIBUTING.md")).unwrap();
    assert!(
        guide.lines().any(|line| line.trim() == SCRIPT),
        "CONTRIBUTING.md does not tell the reader to run {SCRIPT}"
    );
    let script = fs::read_to_string(workspace_root().join(SCRIPT)).unwrap();
    for step in ["fmt", "clippy", "test", "deny"] {
        assert!(
            script.contains(&format!("step_{step}() {{")),
            "{SCRIPT} has no {step} step"
        );
    }
}

/// One workflow as a parsed document.
fn workflow_document(file: &str) -> Value {
    workflow_documents()
        .into_iter()
        .find(|(name, _)| name == file)
        .unwrap_or_else(|| panic!("no workflow {file}"))
        .1
}

/// The group names `dev/scripts/check-features.sh list` prints, in order.
fn script_feature_groups() -> Vec<String> {
    let output = std::process::Command::new("bash")
        .arg(workspace_root().join("dev/scripts/check-features.sh"))
        .arg("list")
        .output()
        .expect("bash runs");
    assert!(
        output.status.success(),
        "check-features.sh list failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout)
        .unwrap()
        .lines()
        .map(str::to_owned)
        .collect()
}

/// The feature matrix is split into groups that run as parallel jobs, and the jobs are the groups
/// of the script: a group the workflow leaves out would never run in CI, and a group the script
/// does not know would fail.
#[test]
fn every_feature_group_runs_in_the_gate_matrix() {
    let gate = workflow_document("gate.yml");
    let job = &gate["jobs"]["feature-group"];
    let in_workflow: Vec<String> = job["strategy"]["matrix"]["group"]
        .as_array()
        .expect("feature-group has a matrix of groups")
        .iter()
        .map(|group| group.as_str().expect("a group name").to_owned())
        .collect();
    assert_eq!(in_workflow, script_feature_groups());
    assert_eq!(
        job["strategy"]["fail-fast"],
        Value::Bool(false),
        "one failed group must not hide the others"
    );
    assert!(
        job["timeout-minutes"].as_u64().is_some_and(|m| m <= 60),
        "each group has at most 60 minutes"
    );
    let runs = run_scripts(&gate);
    assert!(
        runs.iter()
            .any(|run| run.contains("dev/scripts/check-features.sh \"$FEATURE_GROUP\"")),
        "the group job runs the script with its group"
    );
    assert!(
        !runs
            .iter()
            .any(|run| run.trim() == "dev/scripts/check-features.sh"),
        "no job runs the whole matrix in one process"
    );
}

/// The branch rule of the public repository requires a check named `feature-matrix`. That job
/// needs every group and fails unless every group passed, also when a group failed or was skipped.
#[test]
fn the_feature_matrix_check_fails_unless_every_group_passed() {
    let gate = workflow_document("gate.yml");
    let job = &gate["jobs"]["feature-matrix"];
    assert!(job.is_object(), "gate.yml has no job feature-matrix");
    assert!(
        job.get("name").is_none(),
        "a job name would change the check name `feature-matrix`"
    );
    assert!(
        job.get("strategy").is_none(),
        "the required check is one job"
    );
    assert_eq!(job["needs"].as_str(), Some("feature-group"));
    assert!(
        job["if"]
            .as_str()
            .is_some_and(|text| text.contains("always()")),
        "the check must report when a group failed"
    );
    let script = job["steps"]
        .as_array()
        .expect("steps")
        .iter()
        .filter_map(|step| step["run"].as_str())
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        job["steps"]
            .to_string()
            .contains("needs.feature-group.result"),
        "the check reads the result of the group jobs"
    );
    assert!(script.contains("!= success"), "{script}");
    assert!(script.contains("exit 1"), "{script}");
    // No other job takes the name of the required check.
    let named: Vec<&str> = gate["jobs"]
        .as_object()
        .unwrap()
        .iter()
        .filter(|(_, other)| other["name"].as_str() == Some("feature-matrix"))
        .map(|(id, _)| id.as_str())
        .collect();
    assert!(named.is_empty(), "{named:?}");
}

/// A reusable workflow runs in the group of its caller's context. The memory gate is called by the
/// release and the full sweep and also starts on a push to the same ref, so its group names the
/// workflow that started it and the callers' own groups never begin with its prefix.
#[test]
fn a_called_memory_gate_does_not_share_a_concurrency_group_with_its_push_run() {
    let gate = workflow_document("memory-gate.yml");
    let group = gate["concurrency"]["group"].as_str().expect("a group");
    assert!(
        group.contains("github.workflow") && group.contains("github.ref"),
        "{group}"
    );
    assert_eq!(gate["concurrency"]["cancel-in-progress"], Value::Bool(true));
    let mut callers = 0;
    for (name, document) in workflow_documents() {
        let calls = document["jobs"]
            .as_object()
            .unwrap()
            .values()
            .any(|job| job["uses"].as_str() == Some("./.github/workflows/memory-gate.yml"));
        if !calls {
            continue;
        }
        callers += 1;
        let own = document["concurrency"]["group"]
            .as_str()
            .unwrap_or_default();
        assert!(
            !own.starts_with("memory-gate"),
            "{name}: its group {own:?} would be the gate's"
        );
    }
    assert_eq!(callers, 2, "the release and the full sweep call the gate");
}

/// The full sweep starts by hand only: no event starts it and no workflow calls it. It reads
/// the repository and writes nothing, and its result is one job that needs the others.
#[test]
fn the_full_sweep_runs_by_hand_and_needs_every_one_of_its_jobs() {
    let sweep = workflow_document("full-sweep.yml");
    let on = sweep["on"].as_object().expect("on is a mapping");
    assert_eq!(on.keys().collect::<Vec<_>>(), ["workflow_dispatch"]);
    assert_eq!(
        sweep["permissions"],
        serde_json::json!({ "contents": "read" })
    );
    for (name, document) in workflow_documents() {
        let calls_sweep = document["jobs"].as_object().unwrap().values().any(|job| {
            job["uses"]
                .as_str()
                .is_some_and(|uses| uses.contains("full-sweep"))
        });
        assert!(!calls_sweep, "{name} calls the full sweep");
    }
    let jobs = sweep["jobs"].as_object().expect("jobs");
    let mut others: Vec<&str> = jobs
        .keys()
        .map(String::as_str)
        .filter(|id| *id != "sweep")
        .collect();
    others.sort_unstable();
    let mut needed: Vec<&str> = jobs["sweep"]["needs"]
        .as_array()
        .expect("sweep needs a list")
        .iter()
        .map(|id| id.as_str().unwrap())
        .collect();
    needed.sort_unstable();
    assert_eq!(needed, others, "sweep must need every other job");
    assert!(
        jobs["sweep"]["if"]
            .as_str()
            .is_some_and(|text| text.contains("always()"))
    );
    assert_eq!(
        jobs["memory-gate"]["uses"].as_str(),
        Some("./.github/workflows/memory-gate.yml")
    );
    // Every emulator job names a script that exists, and the sweep runs each store's emulator.
    let root = workspace_root();
    let stores: Vec<&str> = jobs["emulators"]["strategy"]["matrix"]["include"]
        .as_array()
        .expect("the emulator matrix")
        .iter()
        .map(|entry| {
            let script = entry["script"].as_str().unwrap();
            assert!(root.join(script).is_file(), "{script} does not exist");
            entry["store"].as_str().unwrap()
        })
        .collect();
    assert_eq!(stores, ["gcs", "s3", "azure"]);
}

/// The release needs the Gate's success, so the check names it queries exist as jobs of gate.yml.
#[test]
fn the_release_gate_check_names_jobs_of_the_gate_workflow() {
    let release = workflow_document("release.yml");
    let script = release["jobs"]["require-gate"]["steps"]
        .as_array()
        .expect("steps")
        .iter()
        .filter_map(|step| step["run"].as_str())
        .collect::<Vec<_>>()
        .join("\n");
    let gate = workflow_document("gate.yml");
    let jobs = gate["jobs"].as_object().unwrap();
    let line = script
        .lines()
        .find(|line| line.trim_start().starts_with("for check in "))
        .expect("the loop over the checks");
    let names: Vec<&str> = line
        .trim_start()
        .trim_start_matches("for check in ")
        .trim_end_matches("; do")
        .split_whitespace()
        .collect();
    assert!(!names.is_empty());
    for name in names {
        assert!(
            jobs.contains_key(name) && jobs[name].get("name").is_none(),
            "the release queries a check `{name}` that gate.yml does not produce under that name"
        );
        assert!(
            jobs[name].get("continue-on-error").is_none(),
            "`{name}` does not gate, so a release must not wait on it"
        );
    }
}

/// The test that guards the published index (`the_published_entries_of_the_base_index_are_unchanged`
/// in `runnel/core/tests/shipped_sources.rs`) fails in CI when it cannot read `origin/main`, and a
/// hosted checkout holds only the commit under test. So a job that runs the tests of `runnel-core`
/// (the workspace tests of the Gate, a feature group, a package of the sweep) fetches the branch in
/// a step that comes before them.
#[test]
fn every_job_that_runs_the_core_tests_fetches_the_published_index_base() {
    const RUNS_THE_CORE_TESTS: [&str; 3] = [
        "dev/scripts/gate.sh test",
        "dev/scripts/check-features.sh",
        "dev/scripts/sweep-package-tests.sh",
    ];
    let mut checked = 0;
    for (file, document) in workflow_documents() {
        let Some(jobs) = document["jobs"].as_object() else {
            continue;
        };
        for (id, job) in jobs {
            let Some(steps) = job["steps"].as_array() else {
                continue;
            };
            let scripts: Vec<&str> = steps
                .iter()
                .filter_map(|step| step["run"].as_str())
                .collect();
            let position = |needle: &str| scripts.iter().position(|run| run.contains(needle));
            let Some(first) = RUNS_THE_CORE_TESTS
                .iter()
                .filter_map(|needle| position(needle))
                .min()
            else {
                continue;
            };
            assert!(
                position("dev/scripts/fetch-sources-index-base.sh")
                    .is_some_and(|fetch| fetch < first),
                "{file} job {id} runs the workspace tests without first running dev/scripts/fetch-sources-index-base.sh"
            );
            checked += 1;
        }
    }
    assert!(
        checked >= 3,
        "expected the gate, the feature groups and the sweep shards, found {checked} jobs"
    );
}

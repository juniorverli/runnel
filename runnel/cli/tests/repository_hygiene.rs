//! Repository hygiene guard: the product repository names no real account, project,
//! bucket, machine path or private contact. Tracked files and unstaged additions are scanned for:
//! (a) `projects/<12 digits>`, a GCP project number. Use `PROJECT_NUMBER` in prose and `12345` in
//!     parsed fixtures; see the placeholder table in CONTRIBUTING.md;
//! (b) a `/Users/<name>` or `/home/<name>/` path;
//! (c) an email address that is neither a reserved example address nor on an allowlist;
//! (d) a planning label: `epic` or `sprint` followed by a number, such as the name of a folder
//!     after the plan that produced it. A file says what it does, not which plan asked for it.
//!
//! The domain guard (`the_repository_names_no_api_or_business_domain`) is described at the end.
//!
//! The allowlists below give a reason per entry. A file-specific entry that no longer matches
//! fails the test, so the lists can only shrink. `checker_reports_each_rule_on_a_bad_fixture`
//! proves that each rule bites.

use std::fmt;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

/// This file holds the forbidden strings on purpose, so it is the one file that is not scanned.
const SELF_PATH: &str = "runnel/cli/tests/repository_hygiene.rs";

/// Email addresses allowed in any file: `(address, reason)`.
const ALLOWED_EMAILS: &[(&str, &str)] = &[(
    "noreply@anthropic.com",
    "the co-author address of commit trailers; it reaches no person",
)];

/// Email addresses allowed in one file: `(file, address, reason)`. Each entry must still match.
const ALLOWED_EMAILS_IN_FILE: &[(&str, &str, &str)] = &[
    (
        "docs/operations/deployment-contract.md",
        "-compute@developer.gserviceaccount.com",
        "names the suffix of Google's default Compute Engine account in a rule; it is no address",
    ),
    (
        "dev/scripts/live-proofs/prove-cloud-run-transform-pubsub.sh",
        "project_number@gcp-sa-pubsub.iam.gserviceaccount.com",
        "a shell template: `$project_number` is a variable that holds the project number, and the \
         address is Google's Pub/Sub service agent, which must end in its real domain to be granted a role",
    ),
];

/// Domains reserved for documentation and testing (RFC 2606). Any address in them is fake.
const RESERVED_DOMAINS: &[&str] = &["example.com", "example.net", "example.org"];

/// Top-level domains reserved for testing (RFC 2606, RFC 6761).
const RESERVED_TLDS: &[&str] = &["invalid", "test", "example", "localhost"];

const PROJECTS_PREFIX: &str = "projects/";
const PROJECT_NUMBER_DIGITS: usize = 12;

#[derive(Debug, PartialEq, Eq)]
struct Finding {
    file: String,
    line: usize,
    rule: &'static str,
    detail: String,
}

impl fmt::Display for Finding {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}:{} [{}] {}",
            self.file, self.line, self.rule, self.detail
        )
    }
}

fn workspace_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .ancestors()
        .nth(2)
        .expect("runnel/cli lives two levels below the workspace root")
        .to_path_buf()
}

fn tracked_files(root: &Path) -> Vec<String> {
    // Review happens before staging: include new files and omit paths removed in the worktree.
    let output = Command::new("git")
        .arg("-C")
        .arg(root)
        .args([
            "ls-files",
            "--cached",
            "--others",
            "--exclude-standard",
            "-z",
        ])
        .output()
        .unwrap_or_else(|error| panic!("cannot run git ls-files: {error}"));
    assert!(
        output.status.success(),
        "git ls-files failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout)
        .expect("git ls-files printed a non-UTF-8 path")
        .split('\0')
        .filter(|path| !path.is_empty() && root.join(path).is_file())
        .map(str::to_owned)
        .collect()
}

fn is_local_part_byte(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'%' | b'+' | b'-')
}

fn is_domain_byte(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'-')
}

/// Every `local@domain` on the line, with a domain that ends in a letter-only top-level domain.
fn email_addresses(line: &str) -> Vec<&str> {
    let bytes = line.as_bytes();
    let mut found = Vec::new();
    for (at, _) in line.match_indices('@') {
        let start = bytes[..at]
            .iter()
            .rposition(|byte| !is_local_part_byte(*byte))
            .map_or(0, |index| index + 1);
        let domain_end = bytes[at + 1..]
            .iter()
            .position(|byte| !is_domain_byte(*byte))
            .map_or(bytes.len(), |offset| at + 1 + offset);
        let domain = line
            .get(at + 1..domain_end)
            .unwrap_or("")
            .trim_end_matches('.');
        let tld = domain.rsplit('.').next().unwrap_or("");
        if start == at || !domain.contains('.') || tld.len() < 2 {
            continue;
        }
        if !tld.bytes().all(|byte| byte.is_ascii_alphabetic()) {
            continue;
        }
        let end = at + 1 + domain.len();
        if let Some(address) = line.get(start..end) {
            found.push(address);
        }
    }
    found
}

fn is_reserved_address(address: &str) -> bool {
    let domain = address
        .rsplit('@')
        .next()
        .unwrap_or("")
        .to_ascii_lowercase();
    let tld = domain.rsplit('.').next().unwrap_or("");
    // `name@.service` is a systemd unit instance, and `container@account.dfs.core.windows.net` is
    // the authority of an Azure storage location: neither names a mailbox.
    domain.starts_with('.')
        || domain.ends_with(".core.windows.net")
        || RESERVED_TLDS.contains(&tld)
        || RESERVED_DOMAINS
            .iter()
            .any(|reserved| domain == *reserved || domain.ends_with(&format!(".{reserved}")))
}

/// A project number in `projects/<12 digits>`: exactly twelve digits after the prefix.
fn names_project_number(line: &str) -> bool {
    line.match_indices(PROJECTS_PREFIX).any(|(at, _)| {
        let rest = &line.as_bytes()[at + PROJECTS_PREFIX.len()..];
        let digits = rest.iter().take_while(|byte| byte.is_ascii_digit()).count();
        digits == PROJECT_NUMBER_DIGITS
            && !matches!(rest.get(digits), Some(byte) if byte.is_ascii_digit())
    })
}

/// `/Users/` followed by a name, or `/home/<name>/`.
fn names_home_path(line: &str) -> bool {
    if line.contains("/Users/") {
        return true;
    }
    line.match_indices("/home/").any(|(at, _)| {
        let rest = &line[at + "/home/".len()..];
        let name = rest
            .bytes()
            .take_while(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'));
        let length = name.count();
        length > 0 && rest.as_bytes().get(length) == Some(&b'/')
    })
}

/// `epic` or `sprint` followed by a number, in any case, with at most one space, hyphen or
/// underscore between them. A letter before the word means another word, which is not reported.
fn names_planning_label(line: &str) -> bool {
    let bytes = line.as_bytes();
    let lower = line.to_ascii_lowercase();
    ["epic", "sprint"].iter().any(|word| {
        lower.match_indices(word).any(|(at, _)| {
            let starts_a_word = at == 0 || !bytes[at - 1].is_ascii_alphabetic();
            let rest = &bytes[at + word.len()..];
            let digit_at = usize::from(matches!(rest.first(), Some(b' ' | b'-' | b'_')));
            starts_a_word && matches!(rest.get(digit_at), Some(byte) if byte.is_ascii_digit())
        })
    })
}

/// Every rule violation in one file, before the allowlists apply.
fn findings(file: &str, text: &str) -> Vec<Finding> {
    let mut found = Vec::new();
    for (index, line) in text.lines().enumerate() {
        let number = index + 1;
        if names_project_number(line) {
            found.push(Finding {
                file: file.to_owned(),
                line: number,
                rule: "project-number",
                detail: format!("{PROJECTS_PREFIX}<{PROJECT_NUMBER_DIGITS} digits>"),
            });
        }
        if names_home_path(line) {
            found.push(Finding {
                file: file.to_owned(),
                line: number,
                rule: "home-path",
                detail: "a /Users/ or /home/<name>/ path".to_owned(),
            });
        }
        if names_planning_label(line) {
            found.push(Finding {
                file: file.to_owned(),
                line: number,
                rule: "planning-label",
                detail: "`epic` or `sprint` followed by a number".to_owned(),
            });
        }
        for address in email_addresses(line) {
            found.push(Finding {
                file: file.to_owned(),
                line: number,
                rule: "email",
                detail: address.to_owned(),
            });
        }
    }
    found
}

fn is_allowed(finding: &Finding) -> bool {
    if finding.rule != "email" {
        return false;
    }
    is_reserved_address(&finding.detail)
        || ALLOWED_EMAILS
            .iter()
            .any(|(address, _)| *address == finding.detail)
        || ALLOWED_EMAILS_IN_FILE
            .iter()
            .any(|(file, address, _)| *file == finding.file && *address == finding.detail)
}

#[test]
fn planning_tooling_and_spikes_live_outside_the_product_repository() {
    let files = tracked_files(&workspace_root());
    let misplaced: Vec<_> = files
        .iter()
        .filter(|file| file.starts_with("_bmad") || file.starts_with("spikes/"))
        .collect();
    assert!(
        misplaced.is_empty(),
        "planning records, planning tooling and spikes are not part of the product repository:\n{misplaced:#?}"
    );
}

#[test]
fn no_tracked_file_names_a_real_identifier() {
    let root = workspace_root();
    let files = tracked_files(&root);
    assert!(!files.is_empty(), "git ls-files listed no files");

    let mut raw = Vec::new();
    for file in files.iter().filter(|file| file.as_str() != SELF_PATH) {
        let bytes = fs::read(root.join(file))
            .unwrap_or_else(|error| panic!("tracked file {file} cannot be read: {error}"));
        // A binary file (a protobuf descriptor, an image) holds no addresses.
        if bytes.contains(&0) {
            continue;
        }
        let text = String::from_utf8_lossy(&bytes);
        raw.extend(findings(file, &text));
    }

    let unexpected: Vec<String> = raw
        .iter()
        .filter(|finding| !is_allowed(finding))
        .map(ToString::to_string)
        .collect();
    let stale: Vec<String> = ALLOWED_EMAILS_IN_FILE
        .iter()
        .filter(|(file, address, _)| {
            !raw.iter()
                .any(|finding| finding.file == *file && finding.detail == *address)
        })
        .map(|(file, address, _)| format!("{file} {address}"))
        .collect();

    assert!(
        unexpected.is_empty(),
        "identifiers that must not be tracked; replace them with a placeholder (CONTRIBUTING.md):\n{}",
        unexpected.join("\n")
    );
    assert!(
        stale.is_empty(),
        "ALLOWED_EMAILS_IN_FILE entries that no longer match a tracked file; remove them:\n{}",
        stale.join("\n")
    );
}

#[test]
fn checker_reports_each_rule_on_a_bad_fixture() {
    let clean = "\
project: example-project
number: 12345 and PROJECT_NUMBER
bucket: example-bucket
path: $HOME/.cargo/bin/cargo
contact: user@example.com, a@host.invalid, noreply@anthropic.com
note: an epic of 24 chapters, a sprint to the line, topic 7 and depict3
";
    assert!(
        findings("fixture.md", clean).iter().all(is_allowed),
        "clean fixture reported: {:?}",
        findings("fixture.md", clean)
    );

    let cases: [(&str, &str); 7] = [
        (
            "project-number",
            "name: projects/123456789012/secrets/key/versions/1",
        ),
        ("home-path", "run: /Users/someone/.cargo/bin/cargo test"),
        ("home-path", "run: /home/someone/work/target"),
        ("planning-label", "dir: dev/scripts/epic24-cloud"),
        ("planning-label", "the Epic 24 proof"),
        ("planning-label", "branch: integration/epic-24"),
        ("planning-label", "Owned rules (Sprint 4 decisions)"),
    ];
    for (rule, text) in cases {
        let found = findings("fixture.md", text);
        assert!(
            found.iter().any(|finding| finding.rule == rule),
            "rule {rule} not reported for {text:?}; found: {found:?}"
        );
    }

    let email = findings("fixture.md", "owner: person@company.dev");
    assert!(
        email
            .iter()
            .any(|finding| finding.rule == "email" && !is_allowed(finding)),
        "a real-looking address was allowed: {email:?}"
    );
}

// ---- the domain guard --------------------------------------------------------------------------
//
// Runnel is a general tool: everything specific to one API exists only as a filled-in manifest that
// a user supplies. No tracked text file names a business domain, a vendor, the layer names of one
// architecture or an old tool name. The terms live in `tests/hygiene/deny.txt`. Files that still
// offend are listed in `tests/hygiene/pending.txt` and leave it as they are cleaned; files that
// offend for good are in `tests/hygiene/allow.txt`, each with a reason. A pending entry that no
// longer offends fails the test, and so does an offending file that is on neither list.
// `write_the_pending_list` (ignored) regenerates the pending list from today's offenders.

const HYGIENE_DIR: &str = "runnel/cli/tests/hygiene/";
/// User-supplied manifests: they name real services by design.
const USER_MANIFESTS: &str = "sources/";
const RULE_SENTENCE: &str = "Source code, tests, fixtures and examples carry no knowledge of a particular API, vendor or \
     business domain, and name data by what Runnel does with it (raw, derived, enriched), never by an \
     architecture's layer names; tools are named runnel-transform and runnel-enrich.";

#[derive(Debug, PartialEq, Eq)]
enum Rule {
    Word(String),
    Exact(String),
    YamlTop(String),
    JsonTop(String),
    Vendor(String),
    VendorWord(String),
}

impl Rule {
    fn term(&self) -> &str {
        match self {
            Rule::Word(t)
            | Rule::Exact(t)
            | Rule::YamlTop(t)
            | Rule::JsonTop(t)
            | Rule::Vendor(t)
            | Rule::VendorWord(t) => t,
        }
    }
}

/// The lines of a data file that carry an entry: not blank, not a `#` comment.
fn data_lines(name: &str) -> Vec<String> {
    let path = workspace_root().join(HYGIENE_DIR).join(name);
    fs::read_to_string(&path)
        .unwrap_or_else(|error| panic!("{} cannot be read: {error}", path.display()))
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty() && !line.starts_with('#'))
        .map(str::to_owned)
        .collect()
}

fn parse_rules(lines: &[String]) -> Vec<Rule> {
    lines
        .iter()
        .map(|line| {
            let (kind, term) = line
                .split_once(' ')
                .unwrap_or_else(|| panic!("deny.txt: `{line}` is not `<kind> <text>`"));
            let term = term.to_owned();
            match kind {
                "word" => Rule::Word(term),
                "exact" => Rule::Exact(term),
                "yaml-top" => Rule::YamlTop(term),
                "json-top" => Rule::JsonTop(term),
                "vendor" => Rule::Vendor(term),
                "vendor-word" => Rule::VendorWord(term),
                other => panic!("deny.txt: unknown kind `{other}` in `{line}`"),
            }
        })
        .collect()
}

/// A path entry: a file, a folder ending in `/`, or a prefix and a suffix around one `*`.
fn path_matches(entry: &str, path: &str) -> bool {
    if entry.ends_with('/') {
        return path.starts_with(entry);
    }
    match entry.split_once('*') {
        Some((prefix, suffix)) => {
            path.len() >= prefix.len() + suffix.len()
                && path.starts_with(prefix)
                && path.ends_with(suffix)
        }
        None => entry == path,
    }
}

/// The 1-based line of byte `offset` in `text`.
fn line_of(text: &str, offset: usize) -> usize {
    text[..offset].bytes().filter(|byte| *byte == b'\n').count() + 1
}

/// The offsets at which `term` stands alone in `lower` (both lower-case ASCII-folded): the byte
/// before and the byte after are not letters or digits, so `_` and `-` end a word.
fn word_hits(lower: &str, term: &str) -> Vec<usize> {
    let term = term.to_ascii_lowercase();
    let bytes = lower.as_bytes();
    lower
        .match_indices(&term)
        .map(|(at, _)| at)
        .filter(|at| {
            let before = at.checked_sub(1).map(|index| bytes[index]);
            let after = bytes.get(at + term.len()).copied();
            !before.is_some_and(|byte| byte.is_ascii_alphanumeric())
                && !after.is_some_and(|byte| byte.is_ascii_alphanumeric())
        })
        .collect()
}

/// A vendor name that is also a common word counts only as `name's` or in backticks.
fn vendor_word_hits(lower: &str, term: &str) -> Vec<usize> {
    let term = term.to_ascii_lowercase();
    word_hits(lower, &term)
        .into_iter()
        .filter(|at| {
            let after = &lower[at + term.len()..];
            let before_tick = at
                .checked_sub(1)
                .is_some_and(|i| lower.as_bytes()[i] == b'`');
            after.starts_with("'s") || (before_tick && after.starts_with('`'))
        })
        .collect()
}

/// Every denied term in one file: `(line, term)`.
fn domain_findings(file: &str, text: &str, rules: &[Rule]) -> Vec<(usize, String)> {
    let lower = text.to_ascii_lowercase();
    let in_rust_source =
        file.ends_with(".rs") && (file.contains("/src/") || file.starts_with("src/"));
    let mut found = Vec::new();
    for rule in rules {
        let term = rule.term();
        match rule {
            Rule::Word(_) => {
                found.extend(
                    word_hits(&lower, term)
                        .into_iter()
                        .map(|at| (line_of(text, at), term)),
                );
            }
            Rule::Vendor(_) if in_rust_source => {
                found.extend(
                    word_hits(&lower, term)
                        .into_iter()
                        .map(|at| (line_of(text, at), term)),
                );
            }
            Rule::VendorWord(_) if in_rust_source => {
                found.extend(
                    vendor_word_hits(&lower, term)
                        .into_iter()
                        .map(|at| (line_of(text, at), term)),
                );
            }
            Rule::Exact(_) => {
                found.extend(
                    text.match_indices(term)
                        .map(|(at, _)| (line_of(text, at), term)),
                );
            }
            Rule::YamlTop(_) if file.ends_with(".yaml") || file.ends_with(".yml") => {
                let key = format!("{term}:");
                for (index, line) in text.lines().enumerate() {
                    if line.starts_with(&key) {
                        found.push((index + 1, term));
                    }
                }
            }
            Rule::JsonTop(_) if file.ends_with(".json") => {
                let key = format!("  \"{term}\":");
                for (index, line) in text.lines().enumerate() {
                    if line.starts_with(&key) {
                        found.push((index + 1, term));
                    }
                }
            }
            _ => {}
        }
    }
    found.sort();
    found.dedup();
    found
        .into_iter()
        .map(|(line, term)| (line, term.to_owned()))
        .collect()
}

/// Every tracked text file that names a denied term, with its findings.
fn domain_offenders(rules: &[Rule]) -> Vec<(String, Vec<(usize, String)>)> {
    let root = workspace_root();
    let mut offenders = Vec::new();
    for file in tracked_files(&root) {
        if file == SELF_PATH || file.starts_with(HYGIENE_DIR) || file.starts_with(USER_MANIFESTS) {
            continue;
        }
        let bytes = fs::read(root.join(&file))
            .unwrap_or_else(|error| panic!("tracked file {file} cannot be read: {error}"));
        if bytes.contains(&0) {
            continue;
        }
        let found = domain_findings(&file, &String::from_utf8_lossy(&bytes), rules);
        if !found.is_empty() {
            offenders.push((file, found));
        }
    }
    offenders
}

fn allow_entries() -> Vec<(String, String)> {
    data_lines("allow.txt")
        .into_iter()
        .map(|line| {
            let (path, reason) = line
                .split_once(" | ")
                .unwrap_or_else(|| panic!("allow.txt: `{line}` is not `<path> | <reason>`"));
            assert!(
                !reason.trim().is_empty(),
                "allow.txt: `{line}` gives no reason"
            );
            (path.trim().to_owned(), reason.trim().to_owned())
        })
        .collect()
}

#[test]
fn the_repository_names_no_api_or_business_domain() {
    let rules = parse_rules(&data_lines("deny.txt"));
    let allow = allow_entries();
    let pending = data_lines("pending.txt");
    let offenders = domain_offenders(&rules);

    let unexpected: Vec<String> = offenders
        .iter()
        .filter(|(file, _)| {
            !allow.iter().any(|(entry, _)| path_matches(entry, file))
                && !pending.iter().any(|entry| path_matches(entry, file))
        })
        .flat_map(|(file, found)| {
            found
                .iter()
                .map(move |(line, term)| format!("{file}:{line}  `{term}`"))
        })
        .collect();
    let stale_pending: Vec<&String> = pending
        .iter()
        .filter(|entry| !offenders.iter().any(|(file, _)| path_matches(entry, file)))
        .collect();
    let stale_allow: Vec<&String> = allow
        .iter()
        .map(|(entry, _)| entry)
        .filter(|entry| !offenders.iter().any(|(file, _)| path_matches(entry, file)))
        .collect();

    assert!(
        unexpected.is_empty(),
        "{RULE_SENTENCE}\n\nThese tracked files name a denied term (runnel/cli/tests/hygiene/deny.txt):\n{}",
        unexpected.join("\n")
    );
    assert!(
        stale_pending.is_empty(),
        "these pending entries no longer offend; remove them from tests/hygiene/pending.txt:\n{stale_pending:#?}"
    );
    assert!(
        stale_allow.is_empty(),
        "these allow entries match no offending file; remove them from tests/hygiene/allow.txt:\n{stale_allow:#?}"
    );
}

#[test]
fn the_domain_guard_matches_words_exact_names_top_level_keys_and_vendors() {
    let rules = parse_rules(&data_lines("deny.txt"));
    let hits = |file: &str, text: &str| -> Vec<String> {
        domain_findings(file, text, &rules)
            .into_iter()
            .map(|(_, term)| term)
            .collect()
    };
    // A word counts as a word: `_` and `-` end it, letters and digits do not.
    assert!(hits("a.md", "write_silver and Silver-first").contains(&"silver".to_owned()));
    assert!(hits("a.md", "a golden file, a goldfish, silvers").is_empty());
    assert!(hits("a.md", "a contact center").contains(&"contact center".to_owned()));
    // Exact names are matched as written, and a top-level key in the file kinds that have keys.
    let mut lines = data_lines("deny.txt");
    lines.extend(["exact RNL-EXAMPLE-", "yaml-top example", "json-top example"].map(str::to_owned));
    let rules = parse_rules(&lines);
    let hits = |file: &str, text: &str| -> Vec<String> {
        domain_findings(file, text, &rules)
            .into_iter()
            .map(|(_, term)| term)
            .collect()
    };
    assert!(hits("a.md", "the code `RNL-EXAMPLE-ONE`").contains(&"RNL-EXAMPLE-".to_owned()));
    assert!(hits("a.md", "the transform and the enrich steps").is_empty());
    assert!(hits("c.yaml", "example:\n  a: 1").contains(&"example".to_owned()));
    assert!(hits("c.yaml", "a:\n  example: 1").is_empty());
    assert!(hits("c.json", "{\n  \"example\": {}\n}").contains(&"example".to_owned()));
    assert!(hits("c.json", "{\n  \"a\": {\n    \"example\": {}\n  }\n}").is_empty());
    // A vendor: in Rust source only; a common word only as `name's` or in backticks.
    assert!(hits("x/src/a.rs", "// like Mailgun does").contains(&"mailgun".to_owned()));
    assert!(hits("x/tests/a.rs", "// like Mailgun does").is_empty());
    assert!(hits("x/src/a.md", "// like Mailgun does").is_empty());
    assert!(hits("x/src/a.rs", "// Linear's tokens, `ramp` too").len() == 2);
    assert!(hits("x/src/a.rs", "// a linear scan on Monday").is_empty());
    // Entries match a file, a folder or a prefix and suffix.
    assert!(path_matches("LICENSE", "LICENSE"));
    assert!(path_matches("docs/x/", "docs/x/y.md"));
    assert!(path_matches("docs/airbyte-*", "docs/airbyte-a.json"));
    assert!(path_matches("docs/a-*.json", "docs/a-b.json"));
    assert!(!path_matches("docs/a-*.json", "docs/a-b.md"));
    assert!(!path_matches("LICENSE", "docs/LICENSE"));
}

#[test]
#[ignore = "writes tests/hygiene/pending.txt from today's offenders; run only to regenerate"]
fn write_the_pending_list() {
    let rules = parse_rules(&data_lines("deny.txt"));
    let allow = allow_entries();
    let offenders = domain_offenders(&rules);
    let mut text = String::from(
        "# Tracked files that still name a denied term (deny.txt). One path per line, a folder ends in `/`.\n\
         # A unit of the cleanup plan removes its entries; the test fails when an entry no longer offends.\n\
         # The list is generated: `cargo test -p runnel --test integration repository_hygiene::write_the_pending_list -- --ignored`.\n",
    );
    let mut group = String::new();
    for (file, _) in &offenders {
        if allow.iter().any(|(entry, _)| path_matches(entry, file)) {
            continue;
        }
        let top = file.split('/').next().unwrap_or(file).to_owned();
        if top != group {
            text.push_str(&format!("\n# {top}\n"));
            group = top;
        }
        text.push_str(file);
        text.push('\n');
    }
    fs::write(workspace_root().join(HYGIENE_DIR).join("pending.txt"), text).unwrap();
}

// The project is open source under `Apache-2.0`. These guards assert that licence fact. The
// retired terms are built from pieces so that this file does not contain them itself.
const PROJECT_LICENSE: &str = "Apache-2.0";

fn retired_license_terms() -> [String; 2] {
    [["poly", "form"].concat(), ["source", "-available"].concat()]
}

#[test]
fn the_license_file_is_present_and_the_dual_licence_files_are_gone() {
    let root = workspace_root();
    let files = tracked_files(&root);
    assert!(
        files.iter().any(|file| file == "LICENSE"),
        "LICENSE is missing"
    );
    let apache = fs::read_to_string(root.join("LICENSE")).unwrap();
    assert!(apache.contains("Apache License") && apache.contains("Version 2.0, January 2004"));
    assert!(
        apache.contains("APPENDIX: How to apply the Apache License to your work."),
        "LICENSE must carry the full text, appendix included"
    );
    for name in ["LICENSE-MIT", "LICENSE-APACHE"] {
        assert!(
            !files.iter().any(|file| file == name),
            "{name} contradicts the single licence"
        );
    }
}

#[test]
fn every_crate_carries_the_project_license_expression() {
    let root = workspace_root();
    let workspace = fs::read_to_string(root.join("Cargo.toml")).unwrap();
    assert!(
        workspace.contains(&format!("license = \"{PROJECT_LICENSE}\"")),
        "the workspace license field must be {PROJECT_LICENSE}"
    );
    let mut wrong = Vec::new();
    let mut crates = 0;
    for file in tracked_files(&root) {
        // `dev/fuzz` is excluded from the workspace and publishes nothing.
        if !file.ends_with("Cargo.toml") || file == "Cargo.toml" || file.starts_with("dev/fuzz/") {
            continue;
        }
        crates += 1;
        let text = fs::read_to_string(root.join(&file)).unwrap();
        let inherits = text
            .lines()
            .any(|line| line.trim() == "license.workspace = true");
        let states = text
            .lines()
            .any(|line| line.trim() == format!("license = \"{PROJECT_LICENSE}\""));
        if !inherits && !states {
            wrong.push(file);
        }
    }
    assert!(crates > 0, "no crate manifest found");
    assert!(
        wrong.is_empty(),
        "crates without the project licence:\n{wrong:#?}"
    );
}

#[test]
fn shipped_files_name_no_retired_license_wording() {
    let root = workspace_root();
    let terms = retired_license_terms();
    let mut hits = Vec::new();
    for file in tracked_files(&root) {
        if file == SELF_PATH || file.starts_with(".orchestration/") {
            continue;
        }
        let Ok(text) = fs::read_to_string(root.join(&file)) else {
            continue;
        };
        let lower = text.to_lowercase();
        for term in &terms {
            if lower.contains(term.as_str()) {
                hits.push(format!("{file}: {term}"));
            }
        }
    }
    assert!(
        hits.is_empty(),
        "retired licence wording remains:\n{hits:#?}"
    );
}

// ---- delivery and latency wording guard --------------------------------------------------------
//
// Runnel states what its mechanism guarantees (a conditional commit pointer and a lease: at most
// one committer; a retried window is not published twice; near real time polling with measured
// cadences) and never claims "exactly-once", "no data loss", or "real-time"/"realtime".

const REFUSED_WORDING: &[(&str, &[&str])] = &[
    (
        "exactly-once",
        &["exactly-once", "exactly once", "exactly_once"],
    ),
    (
        "no-data-loss",
        &["no data loss", "no-data-loss", "no_data_loss"],
    ),
    ("real-time", &["real-time", "realtime"]),
];

/// Minimal file-level exceptions: `(file, rule, reason)`. Every entry must still match a tracked
/// file so the list can only shrink.
const ALLOWED_WORDING_IN_FILE: &[(&str, &str, &str)] = &[
    (
        "docs/compatibility/airbyte-cdk-v7.32.0-declarative-component-schema.yaml",
        "no-data-loss",
        "pinned upstream Airbyte CDK v7.32.0 schema quoting upstream description text",
    ),
    (
        "runnel/core/schema/airbyte-cdk-v7.45.0-declarative-component-schema.yaml",
        "no-data-loss",
        "pinned upstream Airbyte CDK v7.45.0 schema quoting upstream description text",
    ),
    (
        "runnel/core/schema/airbyte-cdk-v7.45.0-declarative-component-schema.json",
        "no-data-loss",
        "generated JSON copy of the pinned upstream Airbyte CDK v7.45.0 schema",
    ),
    (
        "sources/gtfs-realtime/gtfs-realtime.proto",
        "real-time",
        "the upstream GTFS Realtime proto, kept verbatim: its comments use the word for the feed",
    ),
    (
        "docs/README.md",
        "real-time",
        "links to the existing filename operations/near-real-time.md",
    ),
];

/// Names of third-party specifications that contain a refused word. They name a format Runnel
/// reads; they claim nothing about Runnel's latency.
const SPECIFICATION_NAMES: &[&str] = &[
    "gtfs-realtime",
    "gtfs_realtime",
    "gtfs realtime",
    "transit_realtime",
];

/// `lower` with each specification name blanked out, so that offsets and lines stay the same.
fn without_specification_names(lower: &str) -> String {
    let mut masked = lower.to_owned();
    for name in SPECIFICATION_NAMES {
        masked = masked.replace(name, &" ".repeat(name.len()));
    }
    masked
}

fn wording_findings(file: &str, text: &str) -> Vec<Finding> {
    let lower = without_specification_names(&text.to_ascii_lowercase());
    let mut found = Vec::new();
    for (rule, terms) in REFUSED_WORDING {
        for term in *terms {
            for at in word_hits(&lower, term) {
                found.push(Finding {
                    file: file.to_owned(),
                    line: line_of(text, at),
                    rule,
                    detail: (*term).to_owned(),
                });
            }
        }
    }
    found.sort_by(|a, b| {
        a.line
            .cmp(&b.line)
            .then_with(|| a.rule.cmp(b.rule))
            .then_with(|| a.detail.cmp(&b.detail))
    });
    found.dedup();
    found
}

fn is_allowed_wording(finding: &Finding) -> bool {
    ALLOWED_WORDING_IN_FILE
        .iter()
        .any(|(file, rule, _)| *file == finding.file && *rule == finding.rule)
}

#[test]
fn no_tracked_file_uses_overstated_delivery_or_latency_wording() {
    let root = workspace_root();
    let files = tracked_files(&root);
    assert!(!files.is_empty(), "git ls-files listed no files");

    let mut raw = Vec::new();
    for file in files.iter().filter(|file| file.as_str() != SELF_PATH) {
        let bytes = fs::read(root.join(file))
            .unwrap_or_else(|error| panic!("tracked file {file} cannot be read: {error}"));
        if bytes.contains(&0) {
            continue;
        }
        let text = String::from_utf8_lossy(&bytes);
        raw.extend(wording_findings(file, &text));
    }

    let unexpected: Vec<String> = raw
        .iter()
        .filter(|finding| !is_allowed_wording(finding))
        .map(ToString::to_string)
        .collect();
    let stale: Vec<String> = ALLOWED_WORDING_IN_FILE
        .iter()
        .filter(|(file, rule, _)| {
            !raw.iter()
                .any(|finding| finding.file == *file && finding.rule == *rule)
        })
        .map(|(file, rule, _)| format!("{file} [{rule}]"))
        .collect();

    assert!(
        unexpected.is_empty(),
        "overstated delivery or latency wording found; describe what the mechanism guarantees \
         (conditional commit pointer and lease, at most one committer, near real time polling):\n{}",
        unexpected.join("\n")
    );
    assert!(
        stale.is_empty(),
        "ALLOWED_WORDING_IN_FILE entries that no longer match a tracked file; remove them:\n{}",
        stale.join("\n")
    );
}

#[test]
fn wording_checker_reports_each_refused_expression() {
    let clean = "\
Near real time polling with a 30-second measured cadence.
A conditional commit pointer and a lease allow at most one committer per round.
A retried window is not published twice; waits cost no real time.
";
    assert!(
        wording_findings("fixture.md", clean).is_empty(),
        "clean fixture reported: {:?}",
        wording_findings("fixture.md", clean)
    );

    let cases: [(&str, &str); 8] = [
        ("exactly-once", "guarantees exactly-once delivery"),
        ("exactly-once", "commits exactly once"),
        ("exactly-once", "fn commit_exactly_once() {}"),
        ("no-data-loss", "ensures no data loss on retries"),
        ("no-data-loss", "zero or no-data-loss pipeline"),
        ("real-time", "streams in real-time"),
        ("real-time", "realtime ingestion class"),
        ("real-time", "near-real-time extraction"),
    ];
    for (rule, text) in cases {
        let found = wording_findings("fixture.md", text);
        assert!(
            found.iter().any(|finding| finding.rule == rule),
            "rule {rule} not reported for {text:?}; found: {found:?}"
        );
    }
}

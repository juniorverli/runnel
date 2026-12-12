//! The questions `connection create` asks on a terminal, and the cases where it asks none.
//!
//! The bundle of these tests writes to the `local` destination, which the `localfs` feature
//! compiles; a build without it has no destination of that type to ask about.
#![cfg_attr(not(feature = "localfs"), allow(dead_code, unused_imports))]
use super::*;
use clap::Parser;

#[derive(Parser)]
struct Wrapper {
    #[command(flatten)]
    args: CreateArgs,
}

/// A scripted terminal: each answer belongs to the question that names its value, and every
/// question asked is kept.
struct Script {
    answers: Vec<(&'static str, Vec<&'static str>)>,
    asked: Vec<String>,
}

impl Script {
    fn new(answers: &[(&'static str, &[&'static str])]) -> Self {
        Self {
            answers: answers
                .iter()
                .map(|(name, given)| (*name, given.iter().rev().copied().collect()))
                .collect(),
            asked: Vec::new(),
        }
    }
}

impl Prompter for Script {
    fn ask(&mut self, question: &str) -> Option<String> {
        self.asked.push(question.to_owned());
        // A question the script has no answer for is answered with a bare Enter.
        Some(
            self.answers
                .iter_mut()
                .find(|(name, _)| question.contains(*name))
                .and_then(|(_, given)| given.pop())
                .unwrap_or("")
                .to_owned(),
        )
    }
    fn tell(&mut self, _line: &str) {}
}

const TICKETS: &str = "\
api_version: runnel/v1
kind: manifest
id: tickets
version: 0.2.0
config_schema:
  type: object
  additionalProperties: false
  required: [api_key, start_date]
  properties:
    api_key: {type: string, secret: true}
    start_date: {type: string, format: date}
    page_size: {type: integer, minimum: 1, maximum: 500, default: 100}
    note: {type: string}
base_url: https://api.example.com/v1/
auth:
  type: api_key
  header: X-Api-Key
  token: \"{{ config.api_key }}\"
streams:
  - name: tickets
    path: tickets
    records_path: [data]
    incremental:
      cursor_field: updated_at
      format: \"%Y-%m-%d\"
      start: \"{{ config.start_date }}\"
      start_param: updated_since
      inject_into: request_parameter
    schema: {type: object}
";

struct Bundle(PathBuf);

impl Bundle {
    fn new() -> Self {
        // `main` registers the destinations before it dispatches a command.
        crate::register_for_validation().expect("destinations register");
        let path =
            std::env::temp_dir().join(format!("runnel-create-unit-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(path.join("manifests/tickets")).unwrap();
        std::fs::write(path.join("manifests/tickets/manifest.yaml"), TICKETS).unwrap();
        Self(path)
    }

    fn args(&self, extra: &[&str]) -> CreateArgs {
        let dir = self.0.to_string_lossy().into_owned();
        let path = format!("path={}/data", self.0.display());
        let mut argv = vec![
            "create",
            "--connection",
            "support",
            "--source",
            "tickets",
            "--destination",
            "local",
            "--destination-value",
            &path,
            "--destination-value",
            "format=parquet",
            "--dir",
            &dir,
        ];
        argv.extend_from_slice(extra);
        Wrapper::parse_from(argv).args
    }
}

impl Drop for Bundle {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn written(bundle: &Bundle) -> String {
    std::fs::read_to_string(bundle.0.join("connections/support/connection.yaml")).unwrap()
}

#[cfg(feature = "localfs")]
#[test]
fn a_terminal_is_asked_only_for_the_required_values_no_flag_gave() {
    let bundle = Bundle::new();
    let mut script = Script::new(&[
        ("api_key", &["env:TICKETS_API_KEY"]),
        ("start_date", &["2026-01-01"]),
    ]);
    let done = create(bundle.args(&[]), &mut script, true).map_err(|p| p[0].text());
    let done = done.unwrap();
    assert_eq!(script.asked.len(), 2, "{:?}", script.asked);
    let secret = script.asked.iter().find(|q| q.contains("api_key")).unwrap();
    assert!(secret.contains("reference"), "{:?}", script.asked);
    assert!(script.asked.iter().any(|q| q.contains("start_date")));
    let text = written(&bundle);
    assert!(text.contains("env:TICKETS_API_KEY"), "{text}");
    assert!(!text.contains("page_size"), "{text}");
    let command = done.equivalent.expect("the equivalent command is printed");
    assert!(
        command.contains("--source-secret api_key=env:TICKETS_API_KEY"),
        "{command}"
    );
    assert!(
        command.contains("--source-value start_date=2026-01-01"),
        "{command}"
    );
    assert!(command.ends_with("--yes"), "{command}");
}

#[cfg(feature = "localfs")]
#[test]
fn a_value_a_flag_gave_is_not_asked() {
    let bundle = Bundle::new();
    let mut script = Script::new(&[("start_date", &["2026-01-01"])]);
    let args = bundle.args(&["--source-secret", "api_key=env:TICKETS_API_KEY"]);
    create(args, &mut script, true)
        .map_err(|p| p[0].text())
        .unwrap();
    assert_eq!(script.asked.len(), 1, "{:?}", script.asked);
    assert!(script.asked[0].contains("start_date"));
}

#[cfg(feature = "localfs")]
#[test]
fn a_secret_answer_must_be_a_reference_and_is_asked_again_until_it_is_one() {
    let bundle = Bundle::new();
    let mut script = Script::new(&[
        ("api_key", &["sk-live-1234567890", "env:TICKETS_API_KEY"]),
        ("start_date", &["2026-01-01"]),
    ]);
    create(bundle.args(&[]), &mut script, true)
        .map_err(|p| p[0].text())
        .unwrap();
    assert_eq!(script.asked.len(), 3, "{:?}", script.asked);
    let text = written(&bundle);
    assert!(!text.contains("sk-live-1234567890"), "{text}");
}

#[cfg(feature = "localfs")]
#[test]
fn without_a_terminal_nothing_is_asked_and_every_missing_value_is_named() {
    let bundle = Bundle::new();
    let mut script = Script::new(&[
        ("api_key", &["env:TICKETS_API_KEY"]),
        ("start_date", &["2026-01-01"]),
    ]);
    let problems = create(bundle.args(&[]), &mut script, false)
        .err()
        .expect("missing values refuse");
    assert!(script.asked.is_empty());
    assert_eq!(problems.len(), 2);
    assert!(
        problems
            .iter()
            .all(|problem| problem.code == "RNL-VALUE-REQUIRED")
    );
    assert!(!bundle.0.join("connections").exists());
}

#[cfg(feature = "localfs")]
#[test]
fn yes_never_asks_even_on_a_terminal() {
    let bundle = Bundle::new();
    let mut script = Script::new(&[
        ("api_key", &["env:TICKETS_API_KEY"]),
        ("start_date", &["2026-01-01"]),
    ]);
    let problems = create(bundle.args(&["--yes"]), &mut script, true)
        .err()
        .expect("missing values refuse");
    assert!(script.asked.is_empty());
    assert_eq!(problems.len(), 2);
}

#[cfg(feature = "localfs")]
#[test]
fn interactive_asks_for_the_optional_values_too_and_an_empty_answer_skips_one() {
    let bundle = Bundle::new();
    let mut script = Script::new(&[
        ("api_key", &["env:TICKETS_API_KEY"]),
        ("start_date", &["2026-01-01"]),
        ("note", &["a note"]),
    ]);
    let args = bundle.args(&["--interactive"]);
    create(args, &mut script, true)
        .map_err(|p| p[0].text())
        .unwrap();
    // page_size has a default, so it is not asked; `note` has none and is optional. The destination's
    // optional values are asked too, and a bare Enter skips each.
    let source: Vec<&String> = script
        .asked
        .iter()
        .filter(|q| q.starts_with("source "))
        .collect();
    assert_eq!(source.len(), 3, "{:?}", script.asked);
    assert!(source.iter().any(|q| q.contains("note")), "{source:?}");
    assert!(script.asked.iter().any(|q| q.starts_with("destination ")));
    assert!(written(&bundle).contains("a note"));
}

#[test]
fn interactive_without_a_terminal_is_refused() {
    let bundle = Bundle::new();
    let mut script = Script::new(&[]);
    let problems = create(bundle.args(&["--interactive"]), &mut script, false)
        .err()
        .expect("interactive needs a terminal");
    assert_eq!(problems[0].code, "RNL-CONNECTION-INTERACTIVE-REFUSED");
}

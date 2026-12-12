//! No credential in any output, log or stored object: the persisted effects of the secrets scenario
//! and the command probes (64
//! invocations).
//!
//! Two authentications (bearer header, API key in the URL), the right and a wrong credential,
//! log levels `info` and `debug`. Each synthetic credential is searched as text, as base64 and
//! as the base64 of `Bearer <credential>`. The name of a scenario directory holds no
//! credential, or the paths a command prints would.

use super::needles::{contains, needles};
use super::scenario::{BACKENDS, BUCKET, Backend, Fixture, Outcome, Scenario};
use super::source::{BEARER_TOKEN, Fault, URL_KEY};
use std::path::Path;

const WRONG: &str = "ERRADO_SEGREDO_FASE2_9f3a";
const DOCUMENTS: [&str; 1] = ["connection.yaml"];

/// Every place a credential could have been persisted or printed, as `(where, bytes)`.
#[derive(Default)]
pub struct Evidence(Vec<(String, Vec<u8>)>);

impl Evidence {
    pub fn add_outcome(&mut self, label: &str, outcome: &Outcome) {
        self.0.push((
            format!("{label} stdout"),
            outcome.stdout.clone().into_bytes(),
        ));
        self.0.push((
            format!("{label} stderr"),
            outcome.stderr.clone().into_bytes(),
        ));
    }

    /// Every file under `dir` except the Connection document.
    pub fn add_files(&mut self, dir: &Path) {
        for entry in std::fs::read_dir(dir).unwrap().flatten() {
            let path = entry.path();
            if path.is_dir() {
                self.add_files(&path);
            } else if !DOCUMENTS.contains(&entry.file_name().to_string_lossy().as_ref()) {
                self.0
                    .push((path.display().to_string(), std::fs::read(&path).unwrap()));
            }
        }
    }

    /// The objects of the fake GCS and the name of every object it was asked for.
    pub fn add_store(&mut self, scenario: &Scenario) {
        let Some(fake) = &scenario.gcs else {
            return;
        };
        for (name, (_, body)) in fake.objects(BUCKET) {
            self.0.push((format!("gcs object {name}"), body));
        }
        let log: Vec<String> = fake
            .log()
            .into_iter()
            .map(|entry| format!("{} {}", entry.method, entry.object))
            .collect();
        self.0
            .push(("gcs request log".to_owned(), log.join("\n").into_bytes()));
    }

    /// Whether some place holds `text`.
    pub fn holds(&self, text: &str) -> bool {
        self.0
            .iter()
            .any(|(_, bytes)| contains(bytes, text.as_bytes()))
    }

    /// No place holds one of `words`, in any letter case.
    #[track_caller]
    pub fn assert_names_none_of(&self, words: &[&str], context: &str) {
        assert!(!self.0.is_empty(), "{context}: nothing was examined");
        let mut hits = Vec::new();
        for (place, bytes) in &self.0 {
            let text = bytes.to_ascii_lowercase();
            for word in words {
                if contains(&text, word.to_ascii_lowercase().as_bytes()) {
                    hits.push(format!("{word} in {place}"));
                }
            }
        }
        assert!(hits.is_empty(), "{context}: {hits:#?}");
    }

    #[track_caller]
    pub fn assert_holds_none_of(&self, secrets: &[&str], context: &str) {
        assert!(!self.0.is_empty(), "{context}: nothing was examined");
        let mut hits = Vec::new();
        for (label, needle) in needles(secrets) {
            for (place, bytes) in &self.0 {
                if contains(bytes, &needle) {
                    hits.push(format!("{label} in {place}"));
                }
            }
        }
        assert!(hits.is_empty(), "{context}: {hits:#?}");
    }
}

/// The secrets scenario: for each authentication, destination and log level, four runs (success,
/// wrong credential with the source echoing the URL in its error body, source failure, death
/// after the upload). No credential is in the stored objects, the local files, stdout, stderr
/// or the request log of the store. The first harness used the `flat_parts` layout for the GCS half;
/// this battery uses `staging`, the layout its fake serves.
#[test]
fn no_credential_reaches_a_stored_object_or_an_output_of_a_run() {
    for (fixture, good) in [(Fixture::Bearer, BEARER_TOKEN), (Fixture::UrlKey, URL_KEY)] {
        for backend in BACKENDS {
            for level in ["info", "debug"] {
                let scenario = Scenario::new("s", backend, fixture);
                let context = format!("{fixture:?} {backend:?} {level}");
                let mut evidence = Evidence::default();

                let ok = scenario.run_env(&[("FASE1_SECRET", good)], &["--log-level", level]);
                ok.assert_succeeded(&context);
                assert_eq!(ok.records(), 25, "{context}");
                evidence.add_outcome("ok", &ok);

                let refused = scenario.run_env(&[("FASE1_SECRET", WRONG)], &["--log-level", level]);
                refused.assert_failed_with("execution_failed", &context);
                assert_eq!(refused.json()["http_error"]["status"], 401, "{context}");
                evidence.add_outcome("401", &refused);

                scenario.source.fault(Fault::Status {
                    page: 2,
                    code: 500,
                    times: 100,
                });
                let failed = scenario.run_env(
                    &[("FASE1_SECRET", good)],
                    &["--log-level", level, "--max-retries=1"],
                );
                failed.assert_failed_with("execution_failed", &context);
                evidence.add_outcome("500", &failed);
                scenario.source.fault(Fault::None);

                let aborted = scenario.run_env(
                    &[
                        ("FASE1_SECRET", good),
                        ("RUNNEL_TEST_ABORT_AT", "after_upload"),
                    ],
                    &["--log-level", level],
                );
                assert_eq!(aborted.exit, None, "{context}: the process aborts");
                evidence.add_outcome("abort", &aborted);

                evidence.add_files(&scenario.dir);
                evidence.add_store(&scenario);
                evidence.assert_holds_none_of(&[BEARER_TOKEN, URL_KEY, WRONG], &context);
            }
        }
    }
}

/// The command secrets probes: `run`, `check`, `read` and `dry-run`, plain and with `--json`, at `info`
/// and `debug`, with the right and a wrong credential, for both authentications: 64
/// invocations. With the right credential every command exits 0; with a wrong one `run` exits 3
/// and the others exit 2. The credential is in no output and in no file the command wrote.
#[test]
fn no_credential_reaches_stdout_stderr_or_storage_of_any_command() {
    let mut invocations = 0;
    for (fixture, kind, good) in [
        (Fixture::Bearer, "bearer", BEARER_TOKEN),
        (Fixture::UrlKey, "urlkey", URL_KEY),
    ] {
        let wrong = format!("ERRADO_{kind}_SEGREDO_9f3a");
        for (credential, right) in [(good, true), (wrong.as_str(), false)] {
            for level in ["info", "debug"] {
                for command in ["run", "check", "read", "dry-run"] {
                    let scenario = Scenario::new("probe", Backend::Local, fixture);
                    let context = format!("{kind} right={right} {level} {command}");
                    let connection = scenario.dir.join("connection.yaml");
                    let connection = connection.to_str().unwrap();
                    let mut evidence = Evidence::default();
                    let expected = match (right, command) {
                        (true, _) => 0,
                        (false, "run") => 3,
                        (false, _) => 2,
                    };
                    for json in [false, true] {
                        let mut args = Vec::new();
                        if json {
                            args.push("--json");
                        }
                        args.extend(["--log-level", level, command, "--connection", connection]);
                        let outcome = scenario.exec(&[("FASE1_SECRET", credential)], &args);
                        assert_eq!(
                            outcome.exit,
                            Some(expected),
                            "{context} json={json}: {outcome:?}"
                        );
                        evidence.add_outcome(if json { "json" } else { "plain" }, &outcome);
                        invocations += 1;
                    }
                    evidence.add_files(&scenario.dir);
                    evidence.assert_holds_none_of(&[credential], &context);
                }
            }
        }
    }
    assert_eq!(invocations, 64);
}

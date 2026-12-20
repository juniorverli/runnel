//! The emulator and server-backed scripts end by counting what ran. A test that finds no service
//! returns early and passes, and a filter that matches nothing passes an empty run, so each script
//! prints how many tests ran, were ignored or filtered out and skipped themselves, and fails when none
//! ran. This pins that every such script does, and that the counter fails in the cases it names.

use std::path::{Path, PathBuf};
use std::process::Command;

fn repository() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .ancestors()
        .nth(2)
        .expect("the repository root")
        .to_path_buf()
}

fn read(path: &str) -> String {
    std::fs::read_to_string(repository().join(path))
        .unwrap_or_else(|error| panic!("{path}: {error}"))
}

#[test]
fn every_emulator_and_server_script_counts_what_it_ran() {
    for script in [
        "dev/scripts/test-gcs-emulator.sh",
        "dev/scripts/test-s3-emulator.sh",
        "dev/scripts/test-azure-emulator.sh",
    ] {
        assert!(
            read(script).contains("dev/scripts/count-executed-tests.sh"),
            "{script} does not call the counter"
        );
    }
    for script in [
        "dev/scripts/test-postgres-local.sh",
        "dev/scripts/test-mysql-local.sh",
        "dev/scripts/test-mssql-local.sh",
        "dev/scripts/test-kafka-local.sh",
    ] {
        let text = read(script);
        assert!(
            text.contains("executed=$((executed + 1))"),
            "{script} does not count"
        );
        assert!(
            text.contains("((executed == 0))"),
            "{script} does not fail on zero"
        );
    }
    assert!(
        read(".github/workflows/gate.yml").contains("dev/scripts/count-executed-tests.sh"),
        "the Cloud Storage job of gate.yml does not call the counter"
    );
}

/// The scripts that start no service and run the ignored tests of a server the caller provides.
const SERVER_SCRIPTS: [&str; 4] = [
    "dev/scripts/test-postgres-local.sh",
    "dev/scripts/test-mysql-local.sh",
    "dev/scripts/test-mssql-local.sh",
    "dev/scripts/test-kafka-local.sh",
];

/// The files whose `#[ignore]`d tests need a database server or a broker, and are therefore run by
/// one of `SERVER_SCRIPTS` by name.
const SERVER_TEST_FILES: &[&str] = &[
    "adapters/postgres/tests/destination_db.rs",
    "adapters/postgres/tests/unit/tests.rs",
    "adapters/postgres/tests/unit/tests/json_contract.rs",
    "adapters/postgres/tests/unit/tests/publication.rs",
    "adapters/postgres/src/cdc.rs",
    "runnel/cli/tests/postgres_destination.rs",
    "adapters/mysql/tests/destination.rs",
    "adapters/mysql/src/tests.rs",
    "adapters/mysql/src/source.rs",
    "adapters/mysql/src/cdc.rs",
    "runnel/cli/tests/mysql_destination.rs",
    "adapters/mssql/tests/destination.rs",
    "adapters/mssql/src/staging_tests.rs",
    "runnel/cli/tests/mssql_destination.rs",
    "adapters/kafka/tests/broker.rs",
    "runnel/cli/tests/serve_every_destination.rs",
    "runnel/cli/tests/operator_control_stores.rs",
    "runnel/ops/tests/history_every_destination.rs",
    "transform/cli/tests/table_destinations.rs",
    "enrich/cli/tests/table_destinations.rs",
];

/// Ignored server tests that no script runs, each with the reason. A test goes here only with a
/// reason a reader can act on; the test below fails when a name here is run after all, or no longer
/// exists.
const NOT_RUN_BY_A_SCRIPT: &[(&str, &str)] = &[
    (
        "serve_reports_ready_for_live_postgres",
        "it connects as the role `postgres` to the database `postgres`; the hosted service container has the role and the database `runnel_test`",
    ),
    (
        "status_and_state_work_on_postgres_and_obey_lease",
        "it connects as the role `postgres` to the database `postgres`; the hosted service container has the role and the database `runnel_test`",
    ),
    (
        "history_audit_and_index_work_on_postgres",
        "it connects as the role `postgres` to the database `postgres`; the hosted service container has the role and the database `runnel_test`",
    ),
    (
        "a_stage_enriches_into_its_own_mysql_table",
        "it needs an empty database of its own, which the service container does not create, and the stage binary links DuckDB, which the MySQL job does not install",
    ),
    (
        "a_stage_writes_its_own_mysql_table_and_a_replay_adds_no_row",
        "it needs an empty database of its own, which the service container does not create, and the stage binary links DuckDB, which the MySQL job does not install",
    ),
];

/// The names of the tests a file marks `#[ignore]`, in order.
fn ignored_tests(path: &str) -> Vec<String> {
    let mut names = Vec::new();
    let mut pending = false;
    for line in read(path).lines() {
        let line = line.trim_start();
        if line.starts_with("#[ignore") {
            pending = true;
        } else if pending {
            if let Some(rest) = line
                .strip_prefix("fn ")
                .or_else(|| line.strip_prefix("pub fn "))
            {
                names.push(rest.split('(').next().unwrap().trim().to_owned());
                pending = false;
            } else if !(line.starts_with("#[") || line.starts_with("//") || line.is_empty()) {
                pending = false;
            }
        }
    }
    names
}

/// The words of a script, without the quotes, semicolons and line continuations around them.
fn script_words(script: &str) -> Vec<String> {
    read(script)
        .split_whitespace()
        .map(|word| {
            word.trim_matches(|c: char| matches!(c, '\'' | '"' | '\\' | ';'))
                .to_owned()
        })
        .collect()
}

/// Whether a script names the test: as the whole word, or as the last part of a module path.
fn runs_by_name(words: &[String], test: &str) -> bool {
    let tail = format!("::{test}");
    words
        .iter()
        .any(|word| word == test || word.ends_with(&tail))
}

/// A test that is `#[ignore]`d because it needs a server runs only when a script names it. The
/// scripts keep their own lists of names (one cargo run for each, so that the harness check counts
/// exactly one passing test), and a list that does not follow the tests is how tests came to exist
/// and run nowhere. This reads the ignored tests of every file above and fails for one that no
/// script names and that is not in `NOT_RUN_BY_A_SCRIPT` with its reason.
#[test]
fn every_ignored_server_test_has_a_script() {
    let words: Vec<String> = SERVER_SCRIPTS
        .iter()
        .flat_map(|script| script_words(script))
        .collect();
    let mut found = Vec::new();
    let mut missing = Vec::new();
    for file in SERVER_TEST_FILES {
        let tests = ignored_tests(file);
        assert!(
            !tests.is_empty(),
            "{file} has no ignored test: remove it from the list"
        );
        for test in tests {
            let excused = NOT_RUN_BY_A_SCRIPT
                .iter()
                .any(|(name, _)| *name == test.as_str());
            match (runs_by_name(&words, &test), excused) {
                (true, true) => {
                    panic!("{test} is run by a script: drop it from NOT_RUN_BY_A_SCRIPT")
                }
                (false, false) => missing.push(format!("{file}: {test}")),
                _ => {}
            }
            found.push(test);
        }
    }
    assert!(
        missing.is_empty(),
        "ignored server tests that no script runs (add each to its script, or to NOT_RUN_BY_A_SCRIPT with the reason): {missing:#?}"
    );
    for (name, reason) in NOT_RUN_BY_A_SCRIPT {
        assert!(
            found.iter().any(|test| test == name),
            "{name} is excused ({reason}) but no listed file has it"
        );
    }
}

/// The SQL Server job runs its script, and every job of a workflow that calls the counter gives it
/// the number of tests it must have run. A counter without a number fails only on zero, and a filter
/// that drops from thirteen tests to two would pass it.
#[test]
fn the_workflows_run_the_sql_server_script_and_pin_every_count() {
    assert!(
        read(".github/workflows/gate.yml").contains("dev/scripts/test-mssql-local.sh --external"),
        "the mssql job of gate.yml does not run the SQL Server script"
    );
    let mut calls = 0;
    for workflow in ["gate.yml", "full-sweep.yml"] {
        for line in read(&format!(".github/workflows/{workflow}")).lines() {
            let line = line.trim();
            if !line.starts_with("dev/scripts/count-executed-tests.sh ") {
                continue;
            }
            calls += 1;
            let last = line.split_whitespace().last().unwrap();
            assert!(
                last.trim_end_matches('+')
                    .parse::<u32>()
                    .is_ok_and(|n| n > 0),
                "{workflow}: the counter has no expected number: {line}"
            );
        }
    }
    assert!(calls >= 8, "the workflows call the counter {calls} times");
}

fn count(log: &str) -> (Option<i32>, String) {
    let dir =
        std::env::temp_dir().join(format!("runnel-count-{}-{}", std::process::id(), log.len()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("tests.log");
    std::fs::write(&path, log).unwrap();
    let output = Command::new("bash")
        .arg(repository().join("dev/scripts/count-executed-tests.sh"))
        .arg("label")
        .arg(&path)
        .output()
        .expect("run the counter");
    let text = String::from_utf8_lossy(&output.stdout).into_owned()
        + &String::from_utf8_lossy(&output.stderr);
    (output.status.code(), text)
}

#[test]
fn the_counter_fails_when_no_test_ran_or_one_skipped_itself_and_passes_otherwise() {
    let (code, text) = count(
        "test result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 12 filtered out; finished in 0.00s\n",
    );
    assert_eq!(code, Some(1), "{text}");
    assert!(text.contains("no test ran"), "{text}");

    let (code, text) = count(
        "test result: ok. 3 passed; 0 failed; 0 ignored; 0 measured; 2 filtered out; finished in 1.00s\n\
         test result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 9 filtered out; finished in 0.00s\n",
    );
    assert_eq!(code, Some(1), "a binary that ran none fails: {text}");

    let (code, text) = count(
        "test a ... ok\na: skipped, no emulator\ntest result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 1.00s\n",
    );
    assert_eq!(code, Some(1), "{text}");

    let (code, text) = count(
        "test result: ok. 4 passed; 0 failed; 1 ignored; 0 measured; 2 filtered out; finished in 1.00s\n",
    );
    assert_eq!(code, Some(0), "{text}");
    assert!(text.contains("4 tests ran"), "{text}");
}

#[test]
fn the_counter_pins_the_number_of_tests_that_ran() {
    let log = "test result: ok. 13 passed; 0 failed; 5 ignored; 0 measured; 2 filtered out; finished in 1.00s\n";
    let run = |expected: &str| {
        let dir = std::env::temp_dir().join(format!(
            "runnel-count-expected-{}-{}",
            std::process::id(),
            expected.len()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("tests.log");
        std::fs::write(&path, log).unwrap();
        let output = Command::new("bash")
            .arg(repository().join("dev/scripts/count-executed-tests.sh"))
            .args(["label"])
            .arg(&path)
            .arg(expected)
            .output()
            .expect("run the counter");
        let text = String::from_utf8_lossy(&output.stdout).into_owned()
            + &String::from_utf8_lossy(&output.stderr);
        (output.status.code(), text)
    };
    let (code, text) = run("13");
    assert_eq!(code, Some(0), "exactly the expected number passes: {text}");
    let (code, text) = run("14");
    assert_eq!(code, Some(1), "fewer than expected fails: {text}");
    assert!(text.contains("exactly 14"), "{text}");
    let (code, text) = run("12");
    assert_eq!(code, Some(1), "more than an exact number fails: {text}");
    let (code, text) = run("13+");
    assert_eq!(code, Some(0), "a floor that is met passes: {text}");
    let (code, text) = run("10+");
    assert_eq!(code, Some(0), "a floor under the count passes: {text}");
    let (code, text) = run("14+");
    assert_eq!(code, Some(1), "a floor that is not met fails: {text}");
    assert!(text.contains("at least 14"), "{text}");
    let (code, text) = run("0");
    assert_eq!(
        code,
        Some(64),
        "a bad expected number is a usage error: {text}"
    );
    let (code, text) = run("some");
    assert_eq!(code, Some(64), "{text}");
}

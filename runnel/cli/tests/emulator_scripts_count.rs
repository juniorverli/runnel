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

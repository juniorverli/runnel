//! T41 (runnel-enrich half): `runnel-enrich describe` over the repository's example, golden text and `--json`.
//!
//! Set `UPDATE_GOLDEN=1` to rewrite the golden files after an intended change.

use std::path::{Path, PathBuf};
use std::process::Command;

fn example() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../examples/herbarium-memos")
}

fn describe(args: &[&str]) -> (Option<i32>, String, String) {
    let output = Command::new(env!("CARGO_BIN_EXE_runnel-enrich"))
        .arg("describe")
        .args(args)
        .arg("--pipeline")
        .arg("pipelines/herbarium-memos-enriched.yaml")
        .env_remove("RUNNEL_ENRICH_LOG_LEVEL")
        .env_remove("RUNNEL_TOKEN_LIMIT")
        .env_remove("RUNNEL_TOKEN_LIMIT_PERIOD")
        .env_remove("RUNNEL_TOKEN_LEDGER")
        .current_dir(example())
        .output()
        .expect("run runnel-enrich describe");
    (
        output.status.code(),
        String::from_utf8(output.stdout).expect("UTF-8"),
        String::from_utf8(output.stderr).expect("UTF-8"),
    )
}

fn golden(name: &str, actual: &str) {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/golden")
        .join(name);
    if std::env::var_os("UPDATE_GOLDEN").is_some() {
        std::fs::write(&path, actual).expect("write the golden file");
    }
    let expected = std::fs::read_to_string(&path).expect("read the golden file");
    assert_eq!(
        actual, expected,
        "{name} differs: UPDATE_GOLDEN=1 rewrites it"
    );
}

#[test]
fn describe_text_matches_the_golden_file() {
    let (code, stdout, stderr) = describe(&[]);
    assert_eq!((code, stderr.as_str()), (Some(0), ""));
    golden("describe_herbarium_memos.txt", &stdout);
}

#[test]
fn describe_json_matches_the_golden_file() {
    let (code, stdout, stderr) = describe(&["--json"]);
    assert_eq!((code, stderr.as_str()), (Some(0), ""));
    let value: serde_json::Value = serde_json::from_str(&stdout).expect("JSON");
    assert_eq!(value["schema_version"], 1);
    golden("describe_herbarium_memos.json", &stdout);
}

#[test]
fn a_stage_that_is_not_in_the_pipeline_is_refused() {
    let (code, stdout, stderr) = describe(&["--stage", "nope"]);
    assert_eq!(code, Some(2), "{stderr}");
    assert_eq!(stdout, "");
    assert_eq!(
        stderr,
        "RNL-STAGE-NOT-FOUND [pipeline] --stage names a stage the pipeline does not hold. at /enrich (stage `nope`; the pipeline's stage is `herbarium-memos-enriched`)\n  Action: Name a stage the pipeline holds, or leave --stage out when it holds one; describe prints the stage ids.\nRun `runnel explain RNL-STAGE-NOT-FOUND` for what this code means.\n"
    );
}

#[test]
fn a_stage_that_is_not_in_the_pipeline_is_refused_as_json() {
    let (code, stdout, stderr) = describe(&["--stage", "nope", "--json"]);
    assert_eq!(code, Some(2), "{stderr}");
    assert_eq!(stdout, "");
    let value: serde_json::Value = serde_json::from_str(&stderr).expect("JSON");
    assert_eq!(value[0]["code"], "RNL-STAGE-NOT-FOUND");
    assert_eq!(value[0]["path"], "/enrich");
}

/// A copy of the example with a local destination, so `--with-usage` can read the stage's use. The
/// installation's total is set through the environment, with a ledger under the copy. Each test
/// names its own copy and the name carries the process id, because tests and test runs go in
/// parallel.
fn with_usage(test: &str, args: &[&str]) -> (Option<i32>, String, String) {
    with_usage_where(test, args, None)
}

/// [`with_usage`], with one location made unreadable: `broken` names `store` (the destination's
/// directory is a file) or `ledger` (the ledger's directory is a file).
fn with_usage_where(
    test: &str,
    args: &[&str],
    broken: Option<&str>,
) -> (Option<i32>, String, String) {
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!(
        "enrich-describe-usage-{test}-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    copy_dir(&example(), &dir);
    let store = dir.join("derived-store");
    let ledger = dir.join("ledger");
    for (name, path) in [("store", &store), ("ledger", &ledger)] {
        if broken == Some(name) {
            std::fs::write(path, b"not a directory").expect("write the file");
        } else {
            std::fs::create_dir_all(path).expect("create the directory");
        }
    }
    let pipeline = dir.join("pipelines/herbarium-memos-enriched.yaml");
    let text = std::fs::read_to_string(&pipeline).expect("read the pipeline");
    let example_destination = "destination:\n  manifest: gcs\n  config:\n    bucket: example-derived-bucket\n    format: parquet\n";
    assert!(text.contains(example_destination), "{text}");
    std::fs::write(
        &pipeline,
        text.replace(
            example_destination,
            &format!(
                "destination:\n  manifest: local\n  config:\n    path: {}\n    format: parquet\n",
                store.display()
            ),
        ),
    )
    .expect("write the destination");
    let output = Command::new(env!("CARGO_BIN_EXE_runnel-enrich"))
        .arg("describe")
        .args(args)
        .arg("--with-usage")
        .arg("--pipeline")
        .arg("pipelines/herbarium-memos-enriched.yaml")
        .env_remove("RUNNEL_ENRICH_LOG_LEVEL")
        .env("RUNNEL_TOKEN_LIMIT", "1000000")
        .env("RUNNEL_TOKEN_LIMIT_PERIOD", "month")
        .env("RUNNEL_TOKEN_LEDGER", &ledger)
        .current_dir(&dir)
        .output()
        .expect("run runnel-enrich describe");
    let _ = std::fs::remove_dir_all(&dir);
    let normalize = |bytes: Vec<u8>| {
        String::from_utf8(bytes)
            .expect("UTF-8")
            .replace(ledger.to_str().expect("UTF-8 path"), "<LEDGER>")
    };
    (
        output.status.code(),
        normalize(output.stdout),
        normalize(output.stderr),
    )
}

fn copy_dir(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).expect("create the directory");
    for entry in std::fs::read_dir(from).expect("read the directory") {
        let entry = entry.expect("directory entry");
        let target = to.join(entry.file_name());
        if entry.path().is_dir() {
            copy_dir(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).expect("copy the file");
        }
    }
}

#[test]
fn describe_with_usage_text_matches_the_golden_file() {
    let (code, stdout, stderr) = with_usage("text", &[]);
    assert_eq!((code, stderr.as_str()), (Some(0), ""));
    golden("describe_herbarium_memos_usage.txt", &stdout);
}

#[test]
fn describe_with_usage_json_carries_the_three_limits_and_what_is_spent() {
    let (code, stdout, stderr) = with_usage("json", &["--json"]);
    assert_eq!((code, stderr.as_str()), (Some(0), ""));
    let value: serde_json::Value = serde_json::from_str(&stdout).expect("JSON");
    let limits = &value["stages"][0]["limits"];
    assert_eq!(limits["pipeline"]["used"], 0);
    assert_eq!(limits["pipeline"]["remaining"], 50_000_000);
    assert_eq!(limits["global"]["limit"], 1_000_000);
    assert_eq!(limits["global"]["used"], 0);
    golden("describe_herbarium_memos_usage.json", &stdout);
}

#[test]
fn a_store_that_cannot_be_read_is_refused_with_a_registered_code() {
    let (code, stdout, stderr) = with_usage_where("store-text", &[], Some("store"));
    assert_eq!(code, Some(2), "{stderr}");
    assert_eq!(stdout, "");
    assert!(
        stderr.starts_with(
            "ENR-SPEND-STORE-FAILED [destination] The store that records billed model usage cannot be read, so the stage's use is unknown. at /enrich/herbarium-memos-enriched/budget ("
        ),
        "{stderr}"
    );
    let (code, _, stderr) = with_usage_where("store-json", &["--json"], Some("store"));
    assert_eq!(code, Some(2), "{stderr}");
    let value: serde_json::Value = serde_json::from_str(&stderr).expect("JSON");
    assert_eq!(value[0]["code"], "ENR-SPEND-STORE-FAILED");
    assert!(value[0]["hint"].is_string(), "{value}");
}

#[test]
fn a_ledger_that_cannot_be_read_is_refused_with_a_registered_code() {
    let (code, stdout, stderr) = with_usage_where("ledger-text", &[], Some("ledger"));
    assert_eq!(code, Some(2), "{stderr}");
    assert_eq!(stdout, "");
    assert!(
        stderr.starts_with(
            "ENR-TOKEN-LEDGER-UNREACHABLE [pipeline] The installation's token ledger cannot be read, so its use is unknown. at /environment/RUNNEL_TOKEN_LEDGER ("
        ),
        "{stderr}"
    );
}

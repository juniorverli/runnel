//! `runnel inspect --file` on a run record: what the record says the run moved.
use std::fs;
use std::path::PathBuf;
use std::process::Command;

fn record_file(name: &str, record: &serde_json::Value) -> PathBuf {
    let directory = std::env::temp_dir().join(format!("runnel-inspect-{}", uuid::Uuid::new_v4()));
    fs::create_dir(&directory).unwrap();
    let path = directory.join(name);
    fs::write(&path, serde_json::to_vec(record).unwrap()).unwrap();
    path
}

fn run_record(extra: serde_json::Value) -> serde_json::Value {
    let mut record = serde_json::json!({
        "schema_version": 1,
        "pipeline_id": "orders",
        "run_id": "run-1",
        "attempt_id": "attempt-1",
        "status": "succeeded",
        "counts": {"records": 0, "output_objects": 0},
    });
    for (key, value) in extra.as_object().unwrap() {
        record[key] = value.clone();
    }
    record
}

fn inspect(path: &std::path::Path, json: bool) -> String {
    let mut command = Command::new(env!("CARGO_BIN_EXE_runnel"));
    if json {
        command.arg("--json");
    }
    let output = command
        .args(["inspect", "--file"])
        .arg(path)
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(0));
    String::from_utf8(output.stdout).unwrap()
}

#[test]
fn a_run_record_shows_that_its_run_moved_nothing() {
    let path = record_file(
        "run.json",
        &run_record(serde_json::json!({
            "run_progress": {
                "progress": false,
                "streams": [{
                    "stream": "events",
                    "progress": false,
                    "cursor_advanced": false,
                    "reason": "stepped_window"
                }],
                "empty_streams": ["countries"]
            }
        })),
    );
    let text = inspect(&path, false);
    assert!(text.contains("progress: false"), "{text}");
    assert!(text.contains("events: stepped_window"), "{text}");
    assert!(text.contains("Empty at the source: countries"), "{text}");
    let json: serde_json::Value = serde_json::from_str(&inspect(&path, true)).unwrap();
    assert_eq!(json["run_progress"]["progress"], false);
    assert_eq!(
        json["run_progress"]["streams"][0]["reason"],
        "stepped_window"
    );
    assert_eq!(json["run_progress"]["empty_streams"][0], "countries");
}

#[test]
fn a_run_record_without_the_field_says_nothing_about_progress() {
    // Written before the field existed: its progress is unknown, not false.
    let path = record_file("old.json", &run_record(serde_json::json!({})));
    let text = inspect(&path, false);
    assert!(!text.contains("progress"), "{text}");
    let json: serde_json::Value = serde_json::from_str(&inspect(&path, true)).unwrap();
    assert!(json.get("run_progress").is_none(), "{json}");
}

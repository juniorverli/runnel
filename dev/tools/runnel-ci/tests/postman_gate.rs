mod common;
use common::*;
use serde_json::{Value, json};
use std::{fs, process::Output};
const PASS: &str = "running 1 test\ntest x ... ok\ntest result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 9 filtered out\n";
struct Fixture(Temp);
impl Fixture {
    fn new() -> Self {
        let f = Self(Temp::new());
        f.write("expected.json",json!({"cases":{"base":["a"],"followup":["b"],"operational":["c"]},"requests":{"a":[["GET","/items",200,20]]}}));
        for (n, c) in [("base", "a"), ("followup", "b"), ("operational", "c")] {
            fs::write(f.0.0.join(format!("{n}.log")), PASS).unwrap();
            f.write(
                &format!("{n}.json"),
                json!({"passed":true,"cases":[{"case":c}],"duckdb_durable_checks":true}),
            );
        }
        f.sim(vec![request("/a/n1/items")], true);
        f
    }
    fn write(&self, name: &str, v: Value) {
        fs::write(self.0.0.join(name), v.to_string()).unwrap();
    }
    fn sim(&self, mut events: Vec<Value>, summary: bool) {
        events.insert(0, json!({"event":"listening","port":1}));
        if summary {
            events.push(json!({"event":"summary","signal":"SIGINT"}));
        }
        fs::write(
            self.0.0.join("simulation.ndjson"),
            events
                .iter()
                .map(Value::to_string)
                .collect::<Vec<_>>()
                .join("\n"),
        )
        .unwrap();
    }
    fn run(&self) -> Output {
        cli()
            .args([
                "postman",
                self.0.0.to_str().unwrap(),
                self.0.0.join("expected.json").to_str().unwrap(),
            ])
            .output()
            .unwrap()
    }
    fn failed(&self, message: &str) {
        let r = self.run();
        code(&r, 1);
        contains(&r, message);
    }
}
fn request(path: &str) -> Value {
    json!({"event":"request","routeKey":"api","method":"GET","path":path,"statusCode":200,"responseSize":20,"error":null})
}
#[test]
fn complete_replay_passes() {
    let f = Fixture::new();
    let r = f.run();
    code(&r, 0);
    contains(&r, "verified 3 cases, 1 api request events");
}
#[test]
fn listening_alone_unclean_shutdown_extra_or_duplicate_requests_fail() {
    let f = Fixture::new();
    f.sim(vec![], true);
    f.failed("simulation: a requests [] != expected");
    f.sim(vec![request("/a/n1/items")], false);
    f.failed("no summary");
    f.sim(vec![request("/a/n1/items"), request("/z/n1/items")], true);
    f.failed("simulation: z requests");
    f.sim(vec![request("/a/n1/items"), request("/a/n2/items")], true);
    f.failed("simulation: a requests");
}
#[test]
fn request_contract_checks_method_status_size_member_error_and_query() {
    for (key, value, message) in [
        ("method", json!("POST"), "simulation: a requests"),
        ("statusCode", json!(501), "simulation: a requests"),
        ("responseSize", json!(21), "simulation: a requests"),
        ("routeKey", json!("other"), "unexpected member"),
        ("error", json!("boom"), "request error"),
        ("path", json!("/a/n1/items?q=1"), "simulation: a requests"),
    ] {
        let f = Fixture::new();
        let mut r = request("/a/n1/items");
        r[key] = value;
        f.sim(vec![r], true);
        f.failed(message);
    }
}
#[test]
fn skipped_or_zero_harness_and_missing_evidence_fail() {
    for log in [
        "running 0 tests\ntest result: ok. 0 passed; 0 failed; 0 ignored;",
        "running 1 test\ntest result: ok. 0 passed; 0 failed; 1 ignored;",
    ] {
        let f = Fixture::new();
        fs::write(f.0.0.join("followup.log"), log).unwrap();
        f.failed("followup: exactly one ignored harness");
    }
    let f = Fixture::new();
    fs::remove_file(f.0.0.join("operational.json")).unwrap();
    f.failed("operational: no evidence");
}
#[test]
fn failed_missing_case_durable_and_leaked_evidence_fail() {
    for (v, message) in [
        (
            json!({"passed":false,"cases":[{"case":"a"}]}),
            "does not say passed",
        ),
        (
            json!({"passed":true,"cases":[],"duckdb_durable_checks":true}),
            "base: cases",
        ),
        (
            json!({"passed":true,"cases":[{"case":"a"}],"duckdb_durable_checks":false}),
            "durable DuckDB",
        ),
        (
            json!({"passed":true,"cases":[{"case":"a","x":"HTTP-PROVIDER-SECRET-MUST-NOT-LEAK"}],"duckdb_durable_checks":true}),
            "fixture secret",
        ),
        (
            json!({"passed":true,"cases":[{"case":"a","x":"shared-session"}],"duckdb_durable_checks":true}),
            "fixture secret",
        ),
    ] {
        let f = Fixture::new();
        f.write("base.json", v);
        f.failed(message);
    }
}
#[test]
fn malformed_missing_json_events_paths_or_case_shapes_fail_cleanly() {
    for contents in ["not-json", "[]", "null", "{\"cases\":false}"] {
        let f = Fixture::new();
        fs::write(f.0.0.join("base.json"), contents).unwrap();
        code(&f.run(), 1);
    }
    for event in [
        json!(null),
        json!([]),
        json!({}),
        request("no/slash"),
        request("/a//items"),
        request("/a/n/"),
        json!({"event":"request","path":"/a/n/items"}),
    ] {
        let f = Fixture::new();
        f.sim(vec![event], true);
        code(&f.run(), 1);
    }
    let f = Fixture::new();
    fs::remove_file(f.0.0.join("simulation.ndjson")).unwrap();
    f.failed("no event evidence");
    fs::write(f.0.0.join("expected.json"), "{}").unwrap();
    code(&f.run(), 1);
}
#[test]
fn listening_readiness_tolerates_partial_line_but_validates_port() {
    let f = Fixture::new();
    let path = f.0.0.join("simulation.ndjson");
    let run = || {
        cli()
            .args(["postman-address", path.to_str().unwrap()])
            .output()
            .unwrap()
    };
    fs::write(
        &path,
        "{partial\n{\"event\":\"listening\",\"port\":12000}\n{unfinished",
    )
    .unwrap();
    let r = run();
    code(&r, 0);
    assert_eq!(String::from_utf8_lossy(&r.stdout).trim(), "127.0.0.1:12000");
    fs::write(&path, "{\"event\":\"listening\",\"port\":0}").unwrap();
    code(&run(), 1);
    fs::write(&path, "{partial").unwrap();
    let r = run();
    code(&r, 0);
    assert!(r.stdout.is_empty());
}

#[test]
fn shared_counted_harness_cli_rejects_missing_zero_ignored_and_failed_selections() {
    let t = Temp::new();
    let log = t.0.join("test.log");
    for (text, status) in [
        (PASS, 0),
        (
            "running 0 tests\ntest result: ok. 0 passed; 0 failed; 0 ignored;",
            1,
        ),
        (
            "running 1 test\ntest result: ok. 0 passed; 0 failed; 1 ignored;",
            1,
        ),
        (
            "running 1 test\ntest result: FAILED. 0 passed; 1 failed; 0 ignored;",
            1,
        ),
        ("test result: ok. 1 passed; 0 failed; 0 ignored;", 1),
    ] {
        fs::write(&log, text).unwrap();
        code(
            &cli()
                .args(["verify-harness", log.to_str().unwrap()])
                .output()
                .unwrap(),
            status,
        );
    }
    fs::remove_file(&log).unwrap();
    code(
        &cli()
            .args(["verify-harness", log.to_str().unwrap()])
            .output()
            .unwrap(),
        1,
    );
}

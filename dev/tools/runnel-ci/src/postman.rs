use crate::support::{Result, json, read};
use regex::Regex;
use serde::Deserialize;
use serde_json::Value;
use std::{collections::BTreeMap, path::Path, sync::LazyLock};

const HARNESSES: [&str; 3] = ["base", "followup", "operational"];
const CANARIES: [&str; 2] = ["HTTP-PROVIDER-SECRET-MUST-NOT-LEAK", "shared-session"];
static RUNNING: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"running 1 test\b").unwrap());
static PASSED: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"test result: ok\. 1 passed; 0 failed; 0 ignored").unwrap());
type Request = (String, String, u64, u64);
/// One selected test must run and pass, with no ignored/failed selection.
/// Shared by Postman evidence and disposable adapter orchestration.
pub fn exact_harness(log: &str) -> bool {
    RUNNING.is_match(log) && PASSED.is_match(log)
}
#[derive(Deserialize)]
struct Expected {
    cases: BTreeMap<String, Vec<String>>,
    requests: BTreeMap<String, Vec<Request>>,
}

/// Validate locally collected replay artifacts; request multiplicity is significant.
pub fn verify(out: &Path, expected: &Path) -> Result<bool> {
    let expected: Expected = serde_json::from_value(json(expected)?)
        .map_err(|e| format!("invalid expected-events contract: {e}"))?;
    if expected.cases.len() != 3
        || HARNESSES
            .iter()
            .any(|n| expected.cases.get(*n).is_none_or(Vec::is_empty))
        || expected.requests.is_empty()
    {
        return Err(
            "expected-events must name three nonempty harnesses and request scenarios".into(),
        );
    }
    let mut problems = Vec::new();
    let mut cases = 0;
    for name in HARNESSES {
        let log = read(&out.join(format!("{name}.log"))).unwrap_or_default();
        if !exact_harness(&log) {
            problems.push(format!(
                "{name}: exactly one ignored harness must run and pass"
            ));
        }
        let path = out.join(format!("{name}.json"));
        let raw = match read(&path) {
            Ok(raw) => raw,
            Err(_) => {
                problems.push(format!("{name}: no evidence file written"));
                continue;
            }
        };
        if CANARIES.iter().any(|secret| raw.contains(secret)) {
            problems.push(format!("{name}: fixture secret in evidence"));
        }
        let report: Value = match serde_json::from_str(&raw) {
            Ok(report) => report,
            Err(_) => {
                problems.push(format!("{name}: malformed evidence JSON"));
                continue;
            }
        };
        if report.get("passed") != Some(&Value::Bool(true)) {
            problems.push(format!("{name}: evidence does not say passed"));
        }
        match report.get("cases").and_then(Value::as_array) {
            None => problems.push(format!("{name}: cases must be an array")),
            Some(rows) => {
                let names: Option<Vec<_>> = rows
                    .iter()
                    .map(|row| row.get("case").and_then(Value::as_str).map(str::to_owned))
                    .collect();
                match names {
                    None => problems.push(format!("{name}: malformed case name")),
                    Some(mut names) => {
                        cases += names.len();
                        names.sort();
                        let mut want = expected.cases[name].clone();
                        want.sort();
                        if names != want {
                            problems.push(format!("{name}: cases differ from expected"));
                        }
                    }
                }
            }
        }
        if name == "base" && report.get("duckdb_durable_checks") != Some(&Value::Bool(true)) {
            problems.push("base: durable DuckDB async checks did not run".into());
        }
    }
    let mut summary = false;
    let mut total = 0;
    let mut observed = BTreeMap::<String, Vec<Request>>::new();
    match read(&out.join("simulation.ndjson")) {
        Err(error) => problems.push(format!("simulation: no event evidence: {error}")),
        Ok(input) => {
            for (index, line) in input.lines().enumerate() {
                let event: Value = match serde_json::from_str(line) {
                    Ok(Value::Object(event)) => Value::Object(event),
                    _ => {
                        problems.push(format!(
                            "simulation: non-JSON line or non-object at line {}",
                            index + 1
                        ));
                        continue;
                    }
                };
                match event.get("event").and_then(Value::as_str) {
                    Some("summary") => summary = true,
                    Some("request") => {
                        total += 1;
                        if event.get("routeKey").and_then(Value::as_str) != Some("api") {
                            problems.push("simulation: request on unexpected member".into());
                        }
                        if event
                            .get("error")
                            .is_some_and(|v| !v.is_null() && v != false && v != "")
                        {
                            problems.push("simulation: request error".into());
                        }
                        let request = || -> Option<(String, Request)> {
                            let path = event.get("path")?.as_str()?;
                            let mut parts = path.splitn(4, '/');
                            if !parts.next()?.is_empty() {
                                return None;
                            }
                            let scenario = parts.next()?.to_string();
                            let nonce = parts.next()?;
                            let rest = parts.next()?;
                            if scenario.is_empty() || nonce.is_empty() || rest.is_empty() {
                                return None;
                            }
                            Some((
                                scenario,
                                (
                                    event.get("method")?.as_str()?.into(),
                                    format!("/{rest}"),
                                    event.get("statusCode")?.as_u64()?,
                                    event.get("responseSize")?.as_u64()?,
                                ),
                            ))
                        };
                        match request() {
                            None => problems.push(format!(
                                "simulation: malformed request at line {}",
                                index + 1
                            )),
                            Some((scenario, request)) => {
                                observed.entry(scenario).or_default().push(request)
                            }
                        }
                    }
                    Some(_) => (),
                    None => problems.push(format!(
                        "simulation: missing event kind at line {}",
                        index + 1
                    )),
                }
            }
        }
    }
    if !summary {
        problems.push("simulation: no summary event; shutdown was not clean".into());
    }
    let mut wanted = expected.requests;
    for (scenario, got) in &mut observed {
        got.sort();
        let mut want = wanted.remove(scenario).unwrap_or_default();
        want.sort();
        if *got != want {
            problems.push(format!(
                "simulation: {scenario} requests {got:?} != expected {want:?}"
            ));
        }
    }
    for (scenario, want) in wanted {
        if !want.is_empty() {
            problems.push(format!(
                "simulation: {scenario} requests [] != expected {want:?}"
            ));
        }
    }
    if problems.is_empty() {
        eprintln!("verified {cases} cases, {total} api request events");
    }
    for problem in &problems {
        eprintln!("FAIL {problem}");
    }
    Ok(problems.is_empty())
}

/// Readiness is deliberately tolerant of an incomplete final NDJSON line.
/// Conformance validation after shutdown parses every line strictly.
pub fn address(path: &Path) -> Result<Option<String>> {
    for line in read(path)?.lines() {
        if let Ok(event) = serde_json::from_str::<Value>(line)
            && event["event"] == "listening"
        {
            let port = event["port"]
                .as_u64()
                .filter(|p| (1..=65535).contains(p))
                .ok_or("listening event has invalid port")?;
            return Ok(Some(format!("127.0.0.1:{port}")));
        }
    }
    Ok(None)
}

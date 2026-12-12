//! A baseline is a reviewed report, not an assertion of semantic parity.
use serde_json::Value;
use std::collections::BTreeMap;

fn valid_hash(value: &Value) -> bool {
    value
        .as_str()
        .is_some_and(runnel_core::digest::is_sha256_hex)
}

fn corpus_digest(rows: &BTreeMap<String, Value>) -> String {
    let identity: Vec<Value> = rows
        .iter()
        .map(|(name, row)| serde_json::json!([name, row["manifest_sha256"]]))
        .collect();
    runnel_core::digest::sha256_hex(serde_json::to_vec(&identity).expect("serializes"))
}

pub fn violations(baseline: &Value, current: &Value) -> Vec<String> {
    let mut problems = Vec::new();
    if baseline["format"] != "runnel-manifest-conformance/2" {
        problems.push("baseline must be a v2 report".into());
    }
    for field in ["manifest_policy", "smoke_mode", "cdk"] {
        if baseline[field] != current[field] {
            problems.push(format!("{field} differs from baseline"));
        }
    }
    for (label, report) in [("baseline", baseline), ("current", current)] {
        // Legacy v2 baselines have no independent suite. New reports carry it separately from
        // corpus rows; a fixed component replay never upgrades a connector's parity status.
        if let Some(suite) = report.get("independent_replays").filter(|v| !v.is_null())
            && (suite["format"] != "runnel-semantic-replay-results/1"
                || !valid_hash(&suite["fixture_sha256"])
                || suite["cdk_version"] != report["cdk"]["version"]
                || suite["cdk_commit"].as_str().is_none_or(|sha| {
                    sha.len() != 40 || !sha.bytes().all(|c| c.is_ascii_hexdigit())
                })
                || suite["passed"] != true
                || suite["cases"].as_array().is_none_or(|cases| {
                    cases.is_empty()
                        || cases.iter().any(|case| {
                            case["passed"] != true
                                || !case["error"].is_null()
                                || case["id"].as_str().is_none_or(str::is_empty)
                                || case["reads"].as_array().is_none_or(|reads| {
                                    reads.is_empty()
                                        || reads.iter().any(|read| {
                                            ["requests", "records", "checkpoints"]
                                                .iter()
                                                .any(|field| read[field].as_u64().is_none())
                                                || [
                                                    "requests_sha256",
                                                    "records_sha256",
                                                    "state_sha256",
                                                    "checkpoints_sha256",
                                                ]
                                                .iter()
                                                .any(|field| !valid_hash(&read[field]))
                                        })
                                })
                        })
                }))
        {
            problems.push(format!(
                "{label}: incomplete or failed independent semantic replays"
            ));
        }
        if !report["smoke_overrides"].is_null()
            && report["smoke_overrides"]
                .as_object()
                .is_none_or(|options| !options.is_empty())
        {
            problems.push(format!("{label}: smoke overrides cannot define a baseline"));
        }
        if !matches!(
            report["manifest_policy"].as_str(),
            Some("strict" | "allow_adaptations")
        ) || report["smoke_mode"] != "extract"
        {
            problems.push(format!("{label}: invalid policy or baseline smoke mode"));
        }
        if report["cdk"]["version"].as_str().is_none_or(str::is_empty)
            || !valid_hash(&report["cdk"]["schema_sha256"])
        {
            problems.push(format!("{label}: missing CDK schema identity"));
        }
    }
    if baseline["independent_replays"].is_object()
        && baseline["independent_replays"] != current["independent_replays"]
    {
        problems.push("independent semantic replay identity/results changed; review the exact fixture evidence".into());
    }
    let rows = |report: &Value| -> BTreeMap<String, Value> {
        report["connectors"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|row| {
                row["connector"]
                    .as_str()
                    .map(|name| (name.to_owned(), row.clone()))
            })
            .collect()
    };
    let expected = rows(baseline);
    let actual = rows(current);
    for (label, report, rows) in [
        ("baseline", baseline, &expected),
        ("current", current, &actual),
    ] {
        let count = report["connectors"].as_array().map_or(0, Vec::len);
        if rows.is_empty() || rows.len() != count || report["total"].as_u64() != Some(count as u64)
        {
            problems.push(format!("{label} corpus is empty, duplicated or incomplete"));
        }
        for executable in ["runnel_binary_sha256", "conformance_binary_sha256"] {
            if !valid_hash(&report["implementation"][executable]) {
                problems.push(format!(
                    "{label}: missing/invalid executable identity {executable}"
                ));
            }
        }
        if !valid_hash(&report["corpus"]["sha256"])
            || report["corpus"]["sha256"] != corpus_digest(rows)
        {
            problems.push(format!(
                "{label}: corpus digest does not identify its actual members"
            ));
        }
        for (name, row) in rows {
            if !valid_hash(&row["manifest_sha256"]) {
                problems.push(format!("{label} {name}: missing/invalid manifest SHA-256"));
            }
            if row["accepted"].as_bool().is_none()
                || (!row["accepted"].as_bool().unwrap_or(false) && row["code"].as_str().is_none())
            {
                problems.push(format!(
                    "{label} {name}: missing acceptance/refusal classification"
                ));
            }
            if row["accepted"] == true && row["smoke"]["status"].as_str().is_none() {
                problems.push(format!(
                    "{label} {name}: accepted manifest has no smoke evidence"
                ));
            }
            if row["accepted"] == true {
                if !valid_hash(&row["config_sha256"])
                    || row["selected_stream"].as_str().is_none_or(str::is_empty)
                {
                    problems.push(format!(
                        "{label} {name}: missing generated fixture identity"
                    ));
                }
                match row["smoke"]["status"].as_str() {
                    Some("ok") if !row["smoke"]["first_read"].is_object() => problems.push(
                        format!("{label} {name}: successful smoke has no first-read evidence"),
                    ),
                    Some("error") if row["smoke"]["error"].as_str().is_none() => problems.push(
                        format!("{label} {name}: failed smoke has no error classification"),
                    ),
                    Some("ok" | "error") => {}
                    _ => problems.push(format!("{label} {name}: invalid smoke status")),
                }
                for read in ["first_read", "second_read"] {
                    let evidence = &row["smoke"][read];
                    if !evidence.is_null() && !evidence.is_object() {
                        problems.push(format!("{label} {name}: invalid {read} evidence"));
                    }
                    if evidence.is_object()
                        && ([
                            "requests",
                            "pages",
                            "records",
                            "source_schema_matches",
                            "emitted_records",
                            "cursor_states",
                        ]
                        .iter()
                        .any(|field| evidence[field].as_u64().is_none())
                            || !valid_hash(&evidence["records_sha256"])
                            || !valid_hash(&evidence["state_sha256"]))
                    {
                        problems.push(format!("{label} {name}: incomplete {read} evidence"));
                    }
                }
            }
            if matches!(
                row["code"].as_str(),
                Some("TOOL-SPAWN" | "TOOL-WRITE" | "UNKNOWN")
            ) {
                problems.push(format!(
                    "{label} {name}: tool failure cannot define a support baseline"
                ));
            }
        }
    }
    for (name, before) in &expected {
        let Some(after) = actual.get(name) else {
            problems.push(format!("{name}: missing corpus member"));
            continue;
        };
        if before["manifest_sha256"] != after["manifest_sha256"] {
            problems.push(format!("{name}: manifest bytes changed"));
        }
        if before["config_sha256"] != after["config_sha256"]
            || before["selected_stream"] != after["selected_stream"]
        {
            problems.push(format!(
                "{name}: generated fixture/stream changed; review a new baseline"
            ));
        }
        if before["applied_overlay"] != after["applied_overlay"] {
            problems.push(format!(
                "{name}: applied overlay identity changed; review a new baseline"
            ));
        }
        if before["accepted"] == true && after["accepted"] != true {
            problems.push(format!("{name}: accepted -> refused ({})", after["code"]));
        } else if before["accepted"] == false
            && after["accepted"] == false
            && before["code"] != after["code"]
        {
            problems.push(format!("{name}: refusal classification changed"));
        }
        if before["smoke"]["status"] == "ok" && after["smoke"]["status"] != "ok" {
            problems.push(format!("{name}: successful smoke -> failed/missing smoke"));
        }
        if before["smoke"]["status"] == "ok" && after["smoke"]["status"] == "ok" {
            for read in ["first_read", "second_read"] {
                if before["smoke"][read] != after["smoke"][read] {
                    problems.push(format!("{name}: {read} execution evidence changed; review a new baseline (not a CDK parity judgment)"));
                }
            }
        }
        if before["smoke"]["second_read"].is_object() && !after["smoke"]["second_read"].is_object()
        {
            problems.push(format!("{name}: second read from state disappeared"));
        }
    }
    for name in actual.keys().filter(|name| !expected.contains_key(*name)) {
        problems.push(format!("{name}: extra corpus member"));
    }
    problems
}

#[cfg(test)]
#[path = "../tests/unit/gate/tests.rs"]
mod tests;

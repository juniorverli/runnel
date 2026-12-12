use super::*;
use serde_json::json;
fn report() -> Value {
    let read = json!({"requests":1,"pages":1,"records":1,"source_schema_matches":1,"emitted_records":1,"cursor_states":1,"records_sha256":"e".repeat(64),"state_sha256":"f".repeat(64)});
    let mut report = json!({"format":"runnel-manifest-conformance/2", "total":2,
        "manifest_policy":"strict", "smoke_mode":"extract", "cdk":{"version":runnel_core::PINNED_AIRBYTE_CDK_VERSION,"schema_sha256":"0".repeat(64)},
        "implementation":{"runnel_binary_sha256":"1".repeat(64),"conformance_binary_sha256":"2".repeat(64)},
    "connectors":[
            {"connector":"source-good", "manifest_sha256":"a".repeat(64), "config_sha256":"b".repeat(64), "selected_stream":"items", "accepted":true, "code":null, "smoke":{"status":"ok", "first_read":read,"second_read":read}},
        {"connector":"source-custom", "manifest_sha256":"c".repeat(64), "config_sha256":"d", "accepted":false, "code":"RNL-MANIFEST-UNSUPPORTED"}
    ]});
    let rows = report["connectors"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| (row["connector"].as_str().unwrap().to_owned(), row.clone()))
        .collect();
    report["corpus"] = json!({"sha256":corpus_digest(&rows)});
    report
}
#[test]
fn expected_refusals_pass_but_regressions_do_not() {
    let baseline = report();
    assert!(violations(&baseline, &baseline).is_empty());
    let mut current = baseline.clone();
    current["connectors"][0]["accepted"] = json!(false);
    current["connectors"][0]["code"] = json!("RNL-MANIFEST-UNSUPPORTED");
    current["connectors"][0]["smoke"] = Value::Null;
    let problems = violations(&baseline, &current).join("\n");
    assert!(problems.contains("accepted -> refused"));
    assert!(problems.contains("successful smoke -> failed/missing"));
    assert!(problems.contains("second read"));
}
#[test]
fn incomplete_empty_changed_and_extra_corpora_fail_closed() {
    let baseline = report();
    for change in [
        "missing",
        "empty",
        "hash",
        "extra",
        "duplicate",
        "refusal",
        "config",
    ] {
        let mut current = baseline.clone();
        match change {
            "missing" => {
                current["connectors"].as_array_mut().unwrap().pop();
            }
            "empty" => current["connectors"] = json!([]),
            "hash" => current["connectors"][0]["manifest_sha256"] = json!("d".repeat(64)),
            "extra" => {
                let mut extra = current["connectors"][1].clone();
                extra["connector"] = json!("source-extra");
                current["connectors"].as_array_mut().unwrap().push(extra);
            }
            "duplicate" => {
                current["connectors"][1] = current["connectors"][0].clone();
            }
            "refusal" => current["connectors"][1]["code"] = json!("TOOL-SPAWN"),
            "config" => current["connectors"][0]["config_sha256"] = json!("changed"),
            _ => unreachable!(),
        }
        assert!(!violations(&baseline, &current).is_empty(), "{change}");
    }
}

#[test]
fn successful_status_cannot_hide_changed_or_invalid_read_evidence() {
    let baseline = report();
    for read in ["first_read", "second_read"] {
        for (field, replacement) in [
            ("records", json!(0)),
            ("emitted_records", json!(0)),
            ("source_schema_matches", json!(0)),
            ("cursor_states", json!(0)),
            ("records_sha256", json!("3".repeat(64))),
            ("state_sha256", json!("4".repeat(64))),
        ] {
            let mut current = baseline.clone();
            current["connectors"][0]["smoke"][read][field] = replacement;
            assert!(
                violations(&baseline, &current)
                    .iter()
                    .any(|message| message.contains("execution evidence changed")),
                "{read}/{field}"
            );
        }
        for replacement in [json!(-1), json!(1.5), Value::Null] {
            let mut malformed = baseline.clone();
            malformed["connectors"][0]["smoke"][read]["records"] = replacement;
            assert!(!violations(&malformed, &malformed).is_empty());
        }
        for replacement in [json!("g".repeat(64)), json!("a".repeat(63)), Value::Null] {
            let mut malformed = baseline.clone();
            malformed["connectors"][0]["smoke"][read]["state_sha256"] = replacement;
            assert!(!violations(&malformed, &malformed).is_empty());
        }
    }
}

#[test]
fn executable_corpus_and_overlay_identities_are_enforced() {
    let baseline = report();
    for pointer in [
        "/implementation/runnel_binary_sha256",
        "/implementation/conformance_binary_sha256",
        "/corpus/sha256",
    ] {
        for replacement in [Value::Null, json!("z".repeat(64)), json!("a".repeat(63))] {
            let mut malformed = baseline.clone();
            *malformed.pointer_mut(pointer).unwrap() = replacement;
            assert!(!violations(&malformed, &malformed).is_empty(), "{pointer}");
        }
    }
    let mut incorrect_digest = baseline.clone();
    incorrect_digest["corpus"]["sha256"] = json!("0".repeat(64));
    assert!(!violations(&incorrect_digest, &incorrect_digest).is_empty());
    let mut changed = baseline.clone();
    changed["connectors"][0]["applied_overlay"] = json!({"overlay_sha256":"5".repeat(64)});
    assert!(
        violations(&baseline, &changed)
            .iter()
            .any(|message| message.contains("applied overlay identity changed"))
    );
}

#[test]
fn descriptive_reports_with_smoke_overrides_cannot_be_used_as_baselines() {
    let baseline = report();
    for option in ["SMOKE_MODE", "SMOKE_RECORDS", "SMOKE_SCHEMA"] {
        let mut overridden = baseline.clone();
        overridden["smoke_overrides"] = json!({option:"0"});
        assert!(
            violations(&overridden, &overridden)
                .iter()
                .any(|message| message.contains("smoke overrides")),
            "{option}"
        );
    }
}

#[test]
fn independent_replay_evidence_is_required_once_baselined_and_cannot_hide_regressions() {
    let mut baseline = report();
    baseline["independent_replays"] = serde_json::to_value(crate::replay::run()).unwrap();
    assert!(violations(&baseline, &baseline).is_empty());
    for pointer in [
        "/independent_replays",
        "/independent_replays/fixture_sha256",
        "/independent_replays/cases/0/reads/0/requests_sha256",
    ] {
        let mut changed = baseline.clone();
        *changed.pointer_mut(pointer).unwrap() = Value::Null;
        assert!(!violations(&baseline, &changed).is_empty(), "{pointer}");
    }
    let mut failed = baseline.clone();
    failed["independent_replays"]["passed"] = json!(false);
    failed["independent_replays"]["cases"][0]["passed"] = json!(false);
    assert!(!violations(&failed, &failed).is_empty());
    let mut mismatched = baseline.clone();
    mismatched["independent_replays"]["cdk_version"] = json!("7.32.0");
    assert!(!violations(&mismatched, &mismatched).is_empty());
}

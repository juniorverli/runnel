use super::*;
use serde_json::json;

fn entry(id: &str, name: &str) -> CatalogEntry {
    serde_json::from_value(json!({
        "role": "source",
        "definition_id": id,
        "name": name,
        "family": "source/api/http_unspecified",
        "family_evidence": "schema fixture",
        "registry_membership": ["oss"],
        "variants": {},
        "disposition": "planned",
        "disposition_reason_code": "RNL-CATALOG-NO-CONNECTOR-SPECIFIC-CONFORMANCE",
        "disposition_reason": "fixture remains planned",
        "evidence": []
    }))
    .unwrap()
}

fn registry_counts() -> BTreeMap<String, RegistryCounts> {
    BTreeMap::from([(
        "oss".into(),
        RegistryCounts {
            sources: 2,
            destinations: 0,
            sha256: "same-registry-hash".into(),
            byte_len: 1,
            observed_at: "2026-10-01T00:00:00Z".into(),
            url: "https://example.invalid/registry".into(),
        },
    )])
}

#[test]
fn baseline_diff_reports_sorted_added_removed_and_changed_definitions() {
    let previous = CatalogReport {
        format: REPORT_FORMAT.into(),
        counts: Counts {
            sources: 2,
            destinations: 0,
            by_registry: registry_counts(),
            by_family: BTreeMap::new(),
            by_disposition: BTreeMap::new(),
        },
        entries: vec![
            entry("changed-z", "Old Z"),
            entry("removed-z", "Removed Z"),
            entry("changed-id", "Old name"),
            entry("removed-a", "Removed A"),
        ],
        diff: None,
    };
    let path = std::env::temp_dir().join(format!(
        "airbyte-catalog-diff-test-{}-{}.json",
        std::process::id(),
        chrono::Utc::now().timestamp_nanos_opt().unwrap_or_default()
    ));
    fs::write(&path, serde_json::to_vec(&previous).unwrap()).unwrap();

    let result = make_diff(
        &path,
        &[
            entry("changed-z", "New Z"),
            entry("added-z", "Added Z"),
            entry("changed-id", "New name"),
            entry("added-a", "Added A"),
        ],
        &registry_counts(),
    );
    fs::remove_file(&path).unwrap();
    let diff = result.unwrap();
    assert_eq!(diff.added, vec!["source:added-a", "source:added-z"]);
    assert_eq!(diff.removed, vec!["source:removed-a", "source:removed-z"]);
    assert_eq!(diff.changed, vec!["source:changed-id", "source:changed-z"]);
    assert!(diff.registry_changes.is_empty());
}

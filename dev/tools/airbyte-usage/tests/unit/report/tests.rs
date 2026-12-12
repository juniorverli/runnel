use super::*;
use crate::count::{Limits, count_manifest};
use serde_json::json;

fn provenance() -> Provenance {
    Provenance {
        airbyte_commit: "a".repeat(40),
        registry_url: "https://registry.invalid/oss_registry.json".to_owned(),
        registry_sha256: "b".repeat(64),
        fetched_at: "2026-09-30T00:00:00Z".to_owned(),
        schema_cdk_version: SCHEMA_CDK_VERSION.to_owned(),
        schema_sha256: runnel_core::pinned_schema_sha256(),
    }
}

fn counted(manifest: Value) -> Outcome {
    Outcome::Counted(count_manifest(&manifest, &SchemaIndex::pinned(), Limits::default()).unwrap())
}

fn cursor_manifest() -> Value {
    json!({"streams": [{
        "type": "DeclarativeStream",
        "retriever": {"type": "SimpleRetriever", "paginator": {
            "type": "DefaultPaginator",
            "pagination_strategy": {"type": "CursorPagination"}
        }
    }}]})
}

fn matrix() -> BTreeMap<String, Disposition> {
    parse_matrix(include_str!(
        "../../../../../../docs/compatibility/airbyte-cdk-v7.45.0.md"
    ))
    .unwrap()
}

#[test]
fn current_matrix_covers_the_pinned_schema_and_new_components() {
    let rows = matrix();
    let schema = SchemaIndex::pinned();
    assert_eq!(rows.len(), 140);
    assert_eq!(
        rows.keys().cloned().collect::<BTreeSet<_>>(),
        *schema.definitions()
    );
    assert_eq!(rows["CombineMode"], Disposition::Approved);
    assert_eq!(rows["SyncTokenCursor"], Disposition::Approved);
    assert_eq!(rows["WaitTimeFromResponse"], Disposition::Approved);
    assert!(validate_matrix(&rows, &schema).is_ok());
    let mut incomplete = rows;
    incomplete.remove("CustomRetriever");
    assert!(validate_matrix(&incomplete, &schema).is_err());
}

#[test]
fn declared_usage_never_becomes_a_connector_acceptance_claim() {
    let input = ConnectorInput {
        name: "source-mixed".into(),
        tier: Tier::High,
        outcome: counted(json!({
            "concurrency_level": {"type": "ConcurrencyLevel", "default_concurrency": 2},
            "streams": [{"type": "DeclarativeStream", "retriever": {
                "type": "SimpleRetriever",
                "partition_router": {"type": "UnionPartitionRouter"},
                "record_selector": {"type": "RecordSelector", "extractor": {
                    "type": "CustomRecordExtractor", "class_name": "example"
                }},
                "paginator": {"type": "FuturePaginator"}
            }}]
        })),
    };
    let report = build_report(
        provenance(),
        &registry(&[]),
        &[input],
        &SchemaIndex::pinned(),
        &matrix(),
    );
    let usage = |name: &str| {
        report
            .components
            .iter()
            .find(|row| row.name == name)
            .unwrap()
    };
    assert_eq!(usage("UnionPartitionRouter").connectors, 1);
    assert_eq!(
        usage("CustomRecordExtractor").disposition.as_deref(),
        Some("Rejected (permanent)")
    );
    assert!(
        report
            .not_in_schema
            .iter()
            .any(|row| row.name == "FuturePaginator")
    );
    assert!(report.connectors_unblocked_order.is_empty());
    let json = serde_json::to_value(&report).unwrap();
    assert_eq!(json["connectors_unblocked_order"], json!([]));
    let markdown = render_markdown(&report);
    assert!(!markdown.contains("## Connectors unblocked"));
    assert!(markdown.contains("No connector-unblocked estimate is inferred"));
    assert!(markdown.contains("Root keys are presence observations"));
}

#[test]
fn rendered_schema_provenance_uses_the_report_version_and_row_count() {
    let mut report = build_report(
        provenance(),
        &registry(&[]),
        &[],
        &SchemaIndex::pinned(),
        &matrix(),
    );
    let unknown = report.components[0].clone();
    report.not_in_schema.push(unknown);
    let current = render_markdown(&report);
    assert!(current.contains(&format!("[matrix](airbyte-cdk-v{}.md)", SCHEMA_CDK_VERSION)));
    assert!(current.contains(&format!(
        "absent from the pinned CDK v{} schema",
        SCHEMA_CDK_VERSION
    )));

    report.provenance.schema_cdk_version = "7.32.0".into();
    report.components.truncate(138);
    let historical = render_markdown(&report);
    assert!(historical.contains("[matrix](airbyte-cdk-v7.32.0.md)"));
    assert!(historical.contains("absent from the pinned CDK v7.32.0 schema"));
    assert!(historical.contains("All 138 pinned-schema definitions"));
}

fn registry(names: &[(&str, Tier)]) -> Registry {
    Registry {
        in_scope: names.iter().map(|(n, t)| ((*n).to_owned(), *t)).collect(),
        refused: Vec::new(),
        invalid_in_scope: 0,
        out_of_scope: BTreeMap::from([("python".to_owned(), 2)]),
    }
}

#[test]
fn registry_scope_names_and_tiers_come_from_the_registry_entry() {
    let bytes = serde_json::to_vec(&json!({"sources": [
        {"dockerRepository": "airbyte/source-a", "language": "manifest-only", "license": "MIT",
         "generated": {"metrics": {"all": {"usage": "high"}}}},
        {"dockerRepository": "airbyte/source-b", "language": "manifest-only", "license": "MIT"},
        {"dockerRepository": "airbyte/../evil", "language": "manifest-only", "license": "MIT"},
        {"dockerRepository": "airbyte/source-py", "language": "python"},
        {"dockerRepository": "airbyte/source-java", "language": "java"}
    ]}))
    .unwrap();
    let parsed = parse_registry(&bytes).unwrap();
    assert_eq!(
        parsed.in_scope,
        BTreeMap::from([
            ("source-a".to_owned(), Tier::High),
            ("source-b".to_owned(), Tier::Unknown)
        ])
    );
    assert_eq!(parsed.invalid_in_scope, 1);
    assert_eq!(
        parsed.out_of_scope,
        BTreeMap::from([("java".to_owned(), 1), ("python".to_owned(), 1)])
    );
}

#[test]
fn usage_is_weighted_by_tier_and_failures_are_listed_without_stopping() {
    let inputs = vec![
        ConnectorInput {
            name: "source-a".into(),
            tier: Tier::High,
            outcome: counted(cursor_manifest()),
        },
        ConnectorInput {
            name: "source-b".into(),
            tier: Tier::Low,
            outcome: counted(cursor_manifest()),
        },
        ConnectorInput {
            name: "source-c".into(),
            tier: Tier::Unknown,
            outcome: Outcome::NotCounted("not-found".into()),
        },
    ];
    let report = build_report(
        provenance(),
        &registry(&[]),
        &inputs,
        &SchemaIndex::pinned(),
        &matrix(),
    );
    let row = report
        .components
        .iter()
        .find(|r| r.name == "CursorPagination")
        .unwrap();
    assert_eq!(row.connectors, 2);
    assert_eq!(
        row.tiers,
        TierCounts {
            high: 1,
            medium: 0,
            low: 1,
            unknown: 0
        }
    );
    assert_eq!(row.connector_names, ["source-a", "source-b"]);
    assert_eq!(row.disposition.as_deref(), Some("Approved"));
    assert_eq!(
        report.components.len(),
        runnel_core::pinned_schema_definition_count()
    );
    assert_eq!(report.components[0].connectors, 2, "sorted by connectors");
    assert_eq!(report.group_order[0].group, "7.1");
    assert_eq!(report.group_order[0].connectors, 2);
    assert_eq!(
        report.not_counted,
        [NotCounted {
            connector: "source-c".into(),
            reason: "not-found".into()
        }]
    );
    assert_eq!((report.scope.in_scope, report.scope.counted), (3, 2));
    assert!(
        report
            .deferred_until_requested
            .contains(&"UnionPartitionRouter".to_owned())
    );
    assert!(
        !report
            .deferred_until_requested
            .contains(&"CursorPagination".to_owned())
    );
    assert!(
        !report
            .deferred_until_requested
            .contains(&"CustomAuthenticator".to_owned()),
        "permanent rejections are never deferred"
    );
    assert!(
        !report
            .deferred_until_requested
            .contains(&"NoAuth".to_owned())
    );
    // One of three is 33% not counted.
    assert!(enforce_not_counted_gate(&report).is_err());
}

#[test]
fn dead_definitions_block_deferral_and_group_order_uses_roots_and_tiers() {
    let high = json!({
        "definitions": {"dead": {
            "type": "DeclarativeStream",
            "schema_loader": {"type": "JsonFileSchemaLoader"}
        }},
        "max_concurrent_async_job_count": 2,
        "streams": [{
            "type": "DeclarativeStream",
            "retriever": {
                "type": "SimpleRetriever",
                "paginator": {
                    "type": "DefaultPaginator",
                    "pagination_strategy": {"type": "CursorPagination"}
                },
                "pagination_reset": {"type": "PaginationReset"},
                "request_window_splitting": {"type": "RequestWindowSplitting"},
                "record_selector": {
                    "type": "RecordSelector",
                    "schema_normalization": "Default",
                    "extractor": {"type": "CustomRecordExtractor", "class_name": "x"}
                }
            }
        }]
    });
    let low = json!({
        "spec": {"type": "Spec"},
        "streams": [{
            "type": "DeclarativeStream",
            "retriever": {
                "type": "SimpleRetriever",
                "requester": {
                    "type": "HttpRequester",
                    "authenticator": {"type": "OAuthAuthenticator"}
                },
                "paginator": {
                    "type": "DefaultPaginator",
                    "pagination_strategy": {"type": "CursorPagination"}
                }
            }
        }]
    });
    let inputs = vec![
        ConnectorInput {
            name: "source-high".into(),
            tier: Tier::High,
            outcome: counted(high),
        },
        ConnectorInput {
            name: "source-low".into(),
            tier: Tier::Low,
            outcome: counted(low),
        },
    ];
    let report = build_report(
        provenance(),
        &registry(&[]),
        &inputs,
        &SchemaIndex::pinned(),
        &matrix(),
    );

    // Only in a dead definition: reported, and never deferred.
    assert_eq!(report.unreferenced_only.len(), 1);
    assert_eq!(report.unreferenced_only[0].name, "JsonFileSchemaLoader");
    assert_eq!(report.unreferenced_only[0].connector_names, ["source-high"]);
    let has = |list: &[String], name: &str| list.iter().any(|n| n == name);
    assert!(!has(
        &report.deferred_until_requested,
        "JsonFileSchemaLoader"
    ));
    assert!(has(
        &report.deferred_until_requested,
        "UnionPartitionRouter"
    ));

    // Uncovered: used, typed, non-group, non-permanent rejected components only.
    assert!(!has(&report.uncovered_with_usage, "PaginationReset"));
    assert!(!has(&report.uncovered_with_usage, "RequestWindowSplitting"));
    for excluded in [
        "CursorPagination",
        "CustomRecordExtractor",
        "SchemaNormalization",
        "Spec",
    ] {
        assert!(!has(&report.uncovered_with_usage, excluded), "{excluded}");
    }

    // 7.1 has both connectors; 7.9 (root key only, high) and 7.13 (high)
    // tie on one connector, then 7.2 (low); the rest keep group order.
    let order: Vec<&str> = report
        .group_order
        .iter()
        .map(|s| s.group.as_str())
        .collect();
    assert_eq!(
        order,
        [
            "7.1", "7.9", "7.13", "7.2", "7.3", "7.4", "7.5", "7.6", "7.7", "7.8", "7.10", "7.11",
            "7.12"
        ]
    );
    let async_jobs = &report.group_order[1];
    assert_eq!((async_jobs.rank, async_jobs.connectors), (2, 1));
    assert!(
        async_jobs.components_used.is_empty(),
        "reached through the root key alone"
    );
    assert_eq!(async_jobs.tiers.high, 1);
    assert_eq!(report.group_order[2].tiers.high, 1);
    assert_eq!(report.group_order[3].tiers.low, 1);

    let mut old_snapshot = report;
    old_snapshot
        .group_order
        .retain(|group| group.group != "7.13");
    refresh_group_ranking_from_snapshot(&mut old_snapshot).unwrap();
    assert_eq!(old_snapshot.group_order[2].group, "7.13");
    assert_eq!(old_snapshot.group_order[2].connectors, 1);
}

#[test]
fn groups_name_only_schema_definitions_and_root_behaviors() {
    let schema = SchemaIndex::pinned();
    for group in GROUPS {
        for name in group.components {
            assert!(schema.definitions().contains(*name), "{}: {name}", group.id);
        }
        for root in group.root_behaviors {
            assert!(
                crate::count::ROOT_BEHAVIORS.contains(root),
                "{}: {root}",
                group.id
            );
        }
    }
}

#[test]
fn committed_baseline_defers_only_rows_with_no_usage() {
    let baseline: Report = serde_json::from_str(include_str!(
        "../../../../../../docs/compatibility/airbyte-component-usage-cdk-v7.45.0.json"
    ))
    .unwrap();
    assert_eq!(baseline.format, FORMAT);
    let dead: BTreeSet<&str> = baseline
        .unreferenced_only
        .iter()
        .map(|row| row.name.as_str())
        .collect();
    let rows = parse_matrix(include_str!(
        "../../../../../../docs/compatibility/airbyte-cdk-v7.45.0.md"
    ))
    .unwrap();
    let deferred: Vec<&String> = rows
        .iter()
        .filter(|(_, d)| **d == Disposition::RejectedDeferred)
        .map(|(name, _)| name)
        .collect();
    assert!(!deferred.is_empty());
    for name in deferred {
        let row = baseline
            .components
            .iter()
            .find(|row| &row.name == name)
            .unwrap();
        assert_eq!(row.connectors, 0, "{name} is deferred but used");
        assert!(
            !dead.contains(name.as_str()),
            "{name} is deferred but left in a dead definition"
        );
    }
}

#[test]
fn an_empty_scope_fails_the_gate() {
    let report = build_report(
        provenance(),
        &registry(&[]),
        &[],
        &SchemaIndex::pinned(),
        &matrix(),
    );
    assert!(enforce_not_counted_gate(&report).is_err());
}

#[test]
fn not_counted_gate_allows_up_to_five_percent() {
    let inputs: Vec<ConnectorInput> = (0..20)
        .map(|i| ConnectorInput {
            name: format!("source-{i}"),
            tier: Tier::Low,
            outcome: if i == 0 {
                Outcome::NotCounted("timeout".into())
            } else {
                counted(cursor_manifest())
            },
        })
        .collect();
    let report = build_report(
        provenance(),
        &registry(&[]),
        &inputs,
        &SchemaIndex::pinned(),
        &matrix(),
    );
    assert!(enforce_not_counted_gate(&report).is_ok());
}

#[test]
fn matrix_updates_touch_only_non_permanent_rejected_rows() {
    // Start from the matrix with no deferral markers, whatever the last run wrote.
    let (text, _) = update_matrix(
        include_str!("../../../../../../docs/compatibility/airbyte-cdk-v7.45.0.md"),
        &BTreeSet::new(),
    );
    let text = text.as_str();
    assert!(
        parse_matrix(text)
            .unwrap()
            .values()
            .all(|d| *d != Disposition::RejectedDeferred)
    );
    let deferred: BTreeSet<String> = ["UnionPartitionRouter", "CustomDecoder", "NoAuth"]
        .into_iter()
        .map(str::to_owned)
        .collect();
    let (updated, changed) = update_matrix(text, &deferred);
    assert_eq!(changed, ["UnionPartitionRouter"]);
    let parsed = parse_matrix(&updated).unwrap();
    assert_eq!(
        parsed["UnionPartitionRouter"],
        Disposition::RejectedDeferred
    );
    assert_eq!(parsed["CustomDecoder"], Disposition::RejectedPermanent);
    assert_eq!(parsed["NoAuth"], Disposition::Approved);
    let before = parse_matrix(text).unwrap();
    for (name, disposition) in &before {
        assert_eq!(
            *disposition == Disposition::Approved,
            parsed[name] == Disposition::Approved,
            "{name}: approval never changes"
        );
    }
    assert_eq!(
        updated.lines().count(),
        text.lines().count(),
        "no lines are added or removed"
    );
    let row = updated
        .lines()
        .find(|l| l.contains("`UnionPartitionRouter`"))
        .unwrap();
    assert_eq!(
        row,
        "| ABM-DEF-112 | `UnionPartitionRouter` | Rejected (deferred until requested); union partition routing unsupported. | `RNL-MANIFEST-COMPONENT-UNSUPPORTED` | Planned: `ABM-DEF-112` |"
    );
    // Usage reappearing on a rerun reverts the deferral.
    let (reverted, changed) = update_matrix(&updated, &BTreeSet::new());
    assert!(changed.contains(&"UnionPartitionRouter".to_owned()));
    let reverted_rows = parse_matrix(&reverted).unwrap();
    assert_eq!(reverted_rows["UnionPartitionRouter"], Disposition::Rejected);
}

#[test]
fn rerun_diff_reports_changes_and_rejects_a_different_schema_baseline() {
    let schema = SchemaIndex::pinned();
    let one = |outcome| {
        vec![ConnectorInput {
            name: "source-a".into(),
            tier: Tier::Medium,
            outcome,
        }]
    };
    let before = build_report(
        provenance(),
        &registry(&[]),
        &one(counted(json!({"streams": []}))),
        &schema,
        &matrix(),
    );
    let after = build_report(
        provenance(),
        &registry(&[]),
        &one(counted(cursor_manifest())),
        &schema,
        &matrix(),
    );
    let diff = diff(&before, &after).unwrap();
    let cursor = diff
        .components
        .iter()
        .find(|d| d.name == "CursorPagination")
        .unwrap();
    assert_eq!((cursor.connectors_before, cursor.connectors_after), (0, 1));
    assert_eq!(cursor.added_connectors, ["source-a"]);
    assert!(
        diff.components
            .iter()
            .all(|d| d.name != "UnionPartitionRouter")
    );

    let mut other = before.clone();
    other.provenance.schema_sha256 = "0".repeat(64);
    let error = super::diff(&other, &after).unwrap_err();
    assert!(error.contains("schema baseline mismatch"), "{error}");
}

/// Registry entries as the registry publishes them, one for each licence case. The names are
/// fictional; the fields are the ones the tool reads.
const LICENCE_CASES: &str = include_str!("../../fixtures/registry-licences.json");

#[test]
fn only_a_registry_entry_that_states_the_mit_licence_is_in_scope() {
    let parsed = parse_registry(LICENCE_CASES.as_bytes()).unwrap();
    assert_eq!(
        parsed.in_scope.keys().collect::<Vec<_>>(),
        vec!["source-mit-example"]
    );
    assert_eq!(parsed.refused.len(), 3);
}

#[test]
fn a_refusal_names_the_connector_and_its_licence() {
    let parsed = parse_registry(LICENCE_CASES.as_bytes()).unwrap();
    let message = |name: &str| {
        parsed
            .refused
            .iter()
            .find(|message| message.contains(name))
            .unwrap_or_else(|| panic!("no refusal names {name}"))
            .as_str()
    };
    assert!(message("source-elv2-example").contains("its licence is ELv2, not MIT"));
    assert!(message("source-enterprise-example").contains("its licence is enterprise, not MIT"));
    assert!(message("source-unlicensed-example").contains("states no licence"));
    assert!(
        parsed
            .refused
            .iter()
            .all(|m| m.starts_with("refused source-"))
    );
}

#[test]
fn the_licence_check_has_no_override() {
    use crate::licence::refusal;
    assert!(refusal("source-x", Some("MIT")).is_none());
    assert!(refusal("source-x", Some("mit")).is_none());
    for licence in [
        Some("ELv2"),
        Some("enterprise"),
        Some("MIT-0 and more"),
        Some(""),
        None,
    ] {
        assert!(refusal("source-x", licence).is_some(), "{licence:?}");
    }
}

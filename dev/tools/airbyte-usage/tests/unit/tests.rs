use super::*;
use serde_json::{Value, json};
use std::collections::BTreeSet;
use std::sync::atomic::AtomicU32;

static NEXT: AtomicU32 = AtomicU32::new(0);

struct Fixture {
    root: PathBuf,
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

const CANARIES: &[&str] = &[
    "canary-url.invalid",
    "canary_stream_name",
    "canary_field_path",
    "canary_definition_key",
    "canary-grant-value",
    "canary_description_text",
    "canary_schema_property",
    "canary_header_value",
    "canary_body_value",
];

/// An independently authored manifest with a canary string in every
/// kind of free-text position.
fn canary_manifest() -> String {
    r##"
version: 6.0.0
type: DeclarativeSource
description: canary_description_text
definitions:
  canary_definition_key:
type: HttpRequester
url_base: https://canary-url.invalid/v1
request_headers:
  X-Canary: canary_header_value
request_body_json:
  canary_body_value: 1
authenticator:
  type: OAuthAuthenticator
  grant_type: canary-grant-value
  refresh_token_updater: {}
check:
  type: CheckStream
  stream_names: [canary_stream_name]
streams:
  - type: DeclarativeStream
name: canary_stream_name
primary_key: [canary_field_path]
schema_loader:
  type: InlineSchemaLoader
  schema:
    type: object
    properties:
      canary_schema_property: {type: string}
retriever:
  type: SimpleRetriever
  partition_router:
    type: UnionPartitionRouter
  requester:
    $ref: "#/definitions/canary_definition_key"
  record_selector:
    type: RecordSelector
    extractor:
      type: DpathExtractor
      field_path: [canary_field_path]
    record_filter:
      type: RecordFilter
      condition: "{{ record.canary_filter_value }}"
  paginator:
    type: DefaultPaginator
    pagination_strategy:
      type: CursorPagination
      cursor_value: "{{ response.canary_field_path }}"
transformations:
  - type: FutureCdkTransformation
"##
    .to_owned()
}

fn fixture(manifests: &[(&str, &str, Option<&str>)]) -> (Fixture, ReportPaths) {
    let root = std::env::temp_dir().join(format!(
        "airbyte-usage-test-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    let cache = root.join("cache");
    std::fs::create_dir_all(cache.join(MANIFEST_DIR)).unwrap();
    let sources: Vec<Value> = manifests
        .iter()
        .map(|(name, tier, _)| {
            json!({
                "dockerRepository": format!("airbyte/{name}"),
                "language": "manifest-only",
                "license": "MIT",
                "generated": {"metrics": {"all": {"usage": tier}}}
            })
        })
        .chain([json!({"dockerRepository": "airbyte/source-py", "language": "python"})])
        .collect();
    let registry = serde_json::to_vec(&json!({"sources": sources})).unwrap();
    std::fs::write(cache.join(REGISTRY_FILE), &registry).unwrap();
    let mut statuses = BTreeMap::new();
    for (name, _, manifest) in manifests {
        match manifest {
            Some(text) => {
                std::fs::write(cache.join(MANIFEST_DIR).join(format!("{name}.yaml")), text)
                    .unwrap();
                statuses.insert((*name).to_owned(), STATUS_OK.to_owned());
            }
            None => {
                statuses.insert((*name).to_owned(), "not-found".to_owned());
            }
        }
    }
    let record = FetchRecord {
        format: FETCH_FORMAT.to_owned(),
        airbyte_commit: "c".repeat(40),
        registry_url: REGISTRY_URL.to_owned(),
        registry_sha256: sha256_hex(&registry),
        fetched_at: "2026-09-30T00:00:00Z".to_owned(),
        manifests: statuses,
    };
    std::fs::write(
        cache.join(FETCH_RECORD),
        serde_json::to_vec(&record).unwrap(),
    )
    .unwrap();
    let matrix = root.join("matrix.md");
    std::fs::write(
        &matrix,
        include_str!("../../../../../docs/compatibility/airbyte-cdk-v7.45.0.md"),
    )
    .unwrap();
    let paths = ReportPaths {
        cache,
        out_md: root.join("usage.md"),
        out_json: root.join("usage.json"),
        matrix,
        previous: None,
    };
    (Fixture { root }, paths)
}

fn args() -> ReportArgs {
    ReportArgs {
        from_report: None,
        cache_dir: None,
        manifests_dir: None,
        out_md: None,
        out_json: None,
        matrix: None,
        previous: None,
        no_matrix_update: false,
        max_manifest_bytes: 1024 * 1024,
    }
}

#[test]
fn default_matrix_tracks_the_runtime_schema_version() {
    let paths = ReportPaths::from_args(&args());
    assert_eq!(
        paths.out_json,
        workspace_path(&format!(
            "docs/compatibility/airbyte-component-usage-cdk-v{}.json",
            runnel_core::PINNED_AIRBYTE_CDK_VERSION
        ))
    );
    assert_eq!(
        paths.matrix,
        workspace_path(&format!(
            "docs/compatibility/airbyte-cdk-v{}.md",
            runnel_core::PINNED_AIRBYTE_CDK_VERSION
        ))
    );
    assert!(paths.matrix.is_file());
    let mut override_args = args();
    override_args.matrix = Some(PathBuf::from("custom-matrix.md"));
    assert_eq!(
        ReportPaths::from_args(&override_args).matrix,
        PathBuf::from("custom-matrix.md")
    );
}

#[test]
fn snapshot_refresh_discards_legacy_unblocked_claims() {
    let (_guard, mut paths) = fixture(&[("source-a", "high", Some("streams: []\n"))]);
    let mut report_args = args();
    report_args.no_matrix_update = true;
    run_report(&paths, &report_args).unwrap();
    let previous = paths.cache.join("previous-v2.json");
    std::fs::copy(&paths.out_json, &previous).unwrap();
    paths.previous = Some(previous);
    let mut snapshot: Value =
        serde_json::from_slice(&std::fs::read(&paths.out_json).unwrap()).unwrap();
    snapshot["format"] = json!("runnel-airbyte-component-usage/v1");
    snapshot["connectors_unblocked_order"] = json!([{
        "rank": 1, "group": "7.1", "title": "legacy", "connectors_unblocked": 99
    }]);
    let path = paths.cache.join("legacy-snapshot.json");
    std::fs::write(&path, serde_json::to_vec(&snapshot).unwrap()).unwrap();
    report_args.from_report = Some(path);
    run_report(&paths, &report_args).unwrap();
    let refreshed: Value =
        serde_json::from_slice(&std::fs::read(&paths.out_json).unwrap()).unwrap();
    assert_eq!(refreshed["format"], report::FORMAT);
    assert!(refreshed["diff"].is_object());
    assert_eq!(refreshed["connectors_unblocked_order"], json!([]));
    assert!(
        !std::fs::read_to_string(&paths.out_md)
            .unwrap()
            .contains("## Connectors unblocked")
    );
}

fn string_leaves(value: &Value, out: &mut Vec<String>) {
    match value {
        Value::String(s) => out.push(s.clone()),
        Value::Array(items) => items.iter().for_each(|v| string_leaves(v, out)),
        Value::Object(map) => map.values().for_each(|v| string_leaves(v, out)),
        _ => {}
    }
}

#[test]
fn report_output_holds_only_names_and_counts_never_manifest_text() {
    let manifest = canary_manifest();
    let many: Vec<String> = (0..20).map(|i| format!("source-c{i:02}")).collect();
    let mut entries: Vec<(&str, &str, Option<&str>)> =
        vec![("source-canary", "high", Some(manifest.as_str()))];
    entries.extend(
        many.iter()
            .map(|n| (n.as_str(), "low", Some("streams: []\n"))),
    );
    let (_guard, paths) = fixture(&entries);
    run_report(&paths, &args()).unwrap();

    let json_text = std::fs::read_to_string(&paths.out_json).unwrap();
    let markdown = std::fs::read_to_string(&paths.out_md).unwrap();
    for canary in CANARIES {
        assert!(!json_text.contains(canary), "JSON leaked {canary}");
        assert!(!markdown.contains(canary), "Markdown leaked {canary}");
    }

    // Every string in the JSON is a name, a fixed label, or provenance.
    let report: Value = serde_json::from_str(&json_text).unwrap();
    let schema = SchemaIndex::pinned();
    let mut allowed: BTreeSet<String> = schema.definitions().clone();
    allowed.extend(schema.component_types());
    allowed.extend(entries.iter().map(|(n, _, _)| (*n).to_owned()));
    allowed.extend(count::ROOT_BEHAVIORS.iter().map(|s| (*s).to_owned()));
    allowed.extend(count::KNOWN_GRANT_TYPES.iter().map(|s| (*s).to_owned()));
    allowed.extend(
        [
            count::GRANT_DEFAULT,
            count::GRANT_INTERPOLATED,
            count::GRANT_OTHER,
            "refresh_token_updater",
            "FutureCdkTransformation",
            "Approved",
            "Rejected",
            "Rejected (permanent)",
            "Rejected (deferred until requested)",
            report::FORMAT,
            report::SCHEMA_CDK_VERSION,
            REGISTRY_URL,
            "2026-09-30T00:00:00Z",
            "python",
        ]
        .map(str::to_owned),
    );
    allowed.insert("c".repeat(40));
    allowed.insert(runnel_core::pinned_schema_sha256());
    allowed.insert(
        report["provenance"]["registry_sha256"]
            .as_str()
            .unwrap()
            .to_owned(),
    );
    for group in report::GROUPS {
        allowed.insert(group.id.to_owned());
        allowed.insert(group.title.to_owned());
    }
    let mut leaves = Vec::new();
    string_leaves(&report, &mut leaves);
    for leaf in leaves {
        assert!(
            allowed.contains(&leaf),
            "unexpected string in report: {leaf}"
        );
    }

    let components = report["components"].as_array().unwrap();
    let row = |name: &str| {
        components
            .iter()
            .find(|r| r["name"] == name)
            .unwrap()
            .clone()
    };
    assert_eq!(row("CursorPagination")["connectors"], 1);
    assert_eq!(row("CursorPagination")["tiers"]["high"], 1);
    assert_eq!(
        row("OAuthAuthenticator")["connector_names"],
        json!(["source-canary"])
    );
    assert_eq!(report["oauth_grant_types"][0]["name"], count::GRANT_OTHER);
    assert_eq!(report["oauth_refresh_token_updater"]["connectors"], 1);
    assert_eq!(
        report["not_in_schema"][0]["name"],
        "FutureCdkTransformation"
    );
    assert_eq!(report["scope"]["out_of_scope"]["python"], 1);
}

#[test]
fn failures_are_listed_the_gate_stops_the_run_and_reruns_diff() {
    let names: Vec<String> = (0..20).map(|i| format!("source-f{i:02}")).collect();
    let cursor = canary_manifest();
    let mut entries: Vec<(&str, &str, Option<&str>)> = names
        .iter()
        .map(|n| (n.as_str(), "medium", Some("streams: []\n")))
        .collect();
    entries[0].2 = None; // 404: 1 of 20 = 5%, allowed.
    let (_guard, mut paths) = fixture(&entries);
    run_report(&paths, &args()).unwrap();
    let first: report::Report =
        serde_json::from_str(&std::fs::read_to_string(&paths.out_json).unwrap()).unwrap();
    assert_eq!(first.not_counted.len(), 1);
    assert_eq!(first.not_counted[0].reason, "not-found");
    assert!(first.diff.is_none());
    let matrix = std::fs::read_to_string(&paths.matrix).unwrap();
    assert!(matrix.contains("| `UnionPartitionRouter` | Rejected (deferred until requested);"));
    assert!(matrix.contains("| `CustomDecoder` | Rejected (permanent);"));

    // Rerun against a changed cache with the first report as baseline.
    let baseline = paths.out_json.with_file_name("baseline.json");
    std::fs::copy(&paths.out_json, &baseline).unwrap();
    std::fs::write(
        paths.cache.join(MANIFEST_DIR).join("source-f01.yaml"),
        &cursor,
    )
    .unwrap();
    paths.previous = Some(baseline.clone());
    run_report(&paths, &args()).unwrap();
    let second: report::Report =
        serde_json::from_str(&std::fs::read_to_string(&paths.out_json).unwrap()).unwrap();
    let diff = second.diff.unwrap();
    let cursor_diff = diff
        .components
        .iter()
        .find(|d| d.name == "CursorPagination")
        .unwrap();
    assert_eq!(cursor_diff.added_connectors, ["source-f01"]);
    let matrix = std::fs::read_to_string(&paths.matrix).unwrap();
    assert!(
        matrix.contains("| `UnionPartitionRouter` | Rejected; union partition routing"),
        "renewed usage reverts the deferral"
    );
    assert!(
        std::fs::read_to_string(&paths.out_md)
            .unwrap()
            .contains("## Diff against previous run")
    );

    // A baseline measured against another schema cannot be diffed.
    let mut other: Value =
        serde_json::from_str(&std::fs::read_to_string(&baseline).unwrap()).unwrap();
    other["provenance"]["schema_sha256"] = json!("0".repeat(64));
    std::fs::write(&baseline, serde_json::to_vec(&other).unwrap()).unwrap();
    let error = run_report(&paths, &args()).unwrap_err();
    assert!(error.contains("schema baseline mismatch"), "{error}");

    // Two of twenty missing is over 5%: the run fails and writes nothing.
    std::fs::remove_file(paths.cache.join(MANIFEST_DIR).join("source-f02.yaml")).unwrap();
    paths.previous = None;
    std::fs::remove_file(&paths.out_json).unwrap();
    let error = run_report(&paths, &args()).unwrap_err();
    assert!(error.contains("not counted"), "{error}");
    assert!(!paths.out_json.exists());
}

#[test]
fn repeated_keys_keep_the_last_value_like_the_cdk() {
    let (guard, _) = fixture(&[]);
    let path = guard.root.join("duplicate.yaml");
    std::fs::write(
        &path,
        "streams:\n  - type: DeclarativeStream\n    retriever:\n      type: SimpleRetriever\n      paginator:\n        type: NoPagination\n        type: DefaultPaginator\n",
    )
    .unwrap();
    let counts = count_cached(&path, 1024, &SchemaIndex::pinned()).unwrap();
    assert_eq!(counts.components.get("DefaultPaginator"), Some(&1));
    assert!(!counts.components.contains_key("NoPagination"));
}

#[test]
fn downloads_are_capped_and_commits_must_be_full_shas() {
    assert_eq!(read_capped(&b"12345"[..], 5).unwrap(), b"12345");
    assert_eq!(read_capped(&b"123456"[..], 5), Err(FetchFailure::Oversize));
    assert!(valid_commit(&"a".repeat(40)));
    assert!(!valid_commit("master"));
    assert!(!valid_commit(&"g".repeat(40)));
    assert_eq!(
        manifest_url(&"a".repeat(40), "source-x"),
        format!(
            "https://raw.githubusercontent.com/airbytehq/airbyte/{}/airbyte-integrations/connectors/source-x/manifest.yaml",
            "a".repeat(40)
        )
    );
}

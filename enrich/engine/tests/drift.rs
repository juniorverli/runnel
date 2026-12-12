//! The run stats and the drift check of the engine (slice S8): the document of one run, the sum over a
//! window, the verdict and the draft that seeds the next version.

use std::collections::BTreeMap;

use runnel_enrich::drift::{Sums, Verdict, judge, seed_draft, spent, sum, window_days};
use runnel_enrich::stats::{OperationRunStats, day_prefix, stats_path};
use runnel_enrich::{
    Classification, Drift, EnrichedRow, Label, Operation, OperationKind, OperationStats, Source,
    TaxonomyRef, VersionChange, parse_taxonomy_yaml,
};
use serde_json::{Value, json};

const AT: &str = "2026-11-21T08:00:00Z";
const VERSION: &str = "growth-topic@3";

fn classification(multi_label: bool) -> Operation {
    Operation {
        name: "growth_topic".to_owned(),
        kind: OperationKind::Classification(Classification {
            taxonomy: TaxonomyRef::File {
                path: "taxonomies/growth-topic.yaml".to_owned(),
            },
            multi_label,
            on_version_change: VersionChange::NewItemsOnly,
            propose: None,
            drift: None,
        }),
        from: Source::Audio,
        prompt: None,
        model: None,
        metadata: None,
    }
}

fn row(key: &str, labels: &[&str], suggestion: Option<&str>) -> EnrichedRow {
    let mut columns: BTreeMap<String, Value> = BTreeMap::new();
    columns.insert("growth_topic".to_owned(), json!(labels[0]));
    columns.insert(
        "growth_topic_labels_json".to_owned(),
        json!(Value::from(labels.to_vec()).to_string()),
    );
    columns.insert("growth_topic_taxonomy_version".to_owned(), json!(VERSION));
    columns.insert(
        "growth_topic_other_suggestion".to_owned(),
        json!(suggestion),
    );
    EnrichedRow {
        key: key.to_owned(),
        columns,
    }
}

fn paid() -> OperationStats {
    OperationStats {
        provider_calls: 4,
        cache_hits: 1,
        cost_usd: 0.25,
        input_tokens: 4000,
        output_tokens: 400,
    }
}

fn stats_of(rows: &[EnrichedRow], run: &str) -> OperationRunStats {
    OperationRunStats::of_run("surveys", &classification(false), run, AT, &paid(), rows)
}

fn rows(labelled: usize, other: usize) -> Vec<EnrichedRow> {
    let mut rows = Vec::new();
    for i in 0..labelled {
        rows.push(row(&format!("a{i}"), &["permit_card"], None));
    }
    for i in 0..other {
        let suggestion = if i % 2 == 0 {
            "Waiting fee"
        } else {
            "Handling fee"
        };
        rows.push(row(&format!("o{i}"), &["other"], Some(suggestion)));
    }
    rows
}

#[test]
fn the_stats_of_a_run_count_labels_other_and_what_was_paid() {
    let stats = stats_of(&rows(6, 4), "run-1");
    let c = stats.classification.as_ref().expect("a classification");
    assert_eq!(c.taxonomy_version, VERSION);
    assert_eq!((c.classified, c.other), (10, 4));
    assert_eq!(c.labels["permit_card"], 6);
    assert_eq!(c.labels["other"], 4);
    assert_eq!(c.suggestions.len(), 2);
    assert_eq!(c.suggestions[0].count, 2);
    assert!(c.suggestions_digest.starts_with("sha256:"));
    assert_eq!(stats.day, "2026-11-21");
    assert_eq!(
        (
            stats.provider_calls,
            stats.input_tokens,
            stats.output_tokens
        ),
        (4, 4000, 400)
    );
    assert!((stats.cost_usd - 0.25).abs() < 1e-12);
}

#[test]
fn a_stats_object_reads_back_equal_and_a_foreign_text_is_skipped() {
    let stats = stats_of(&rows(2, 2), "run-1");
    assert_eq!(OperationRunStats::from_json(&stats.to_json()), Some(stats));
    assert_eq!(OperationRunStats::from_json("not json"), None);
    assert_eq!(OperationRunStats::from_json("{\"kind\":\"other\"}"), None);
    // The text is canonical: the same stats always give the same bytes.
    let again = stats_of(&rows(2, 2), "run-1");
    assert_eq!(
        again.to_json(),
        stats_of(&rows(2, 2), "run-1").to_json(),
        "stable"
    );
}

#[test]
fn a_multi_label_row_counts_once_for_each_label_and_other_only_when_alone() {
    let rows = vec![
        row("a", &["permit_card", "opening_hours"], None),
        row("b", &["other"], Some("Tire blowout")),
    ];
    let stats = OperationRunStats::of_run(
        "surveys",
        &classification(true),
        "run-1",
        AT,
        &paid(),
        &rows,
    );
    let c = stats.classification.expect("a classification");
    assert_eq!(c.classified, 2);
    assert_eq!(c.other, 1);
    assert_eq!((c.labels["permit_card"], c.labels["opening_hours"]), (1, 1));
}

#[test]
fn rows_without_a_label_are_not_classified() {
    let mut empty = row("a", &["permit_card"], None);
    empty.columns.insert("growth_topic".to_owned(), Value::Null);
    empty
        .columns
        .insert("growth_topic_taxonomy_version".to_owned(), Value::Null);
    let stats = stats_of(&[empty], "run-1");
    assert_eq!(stats.classification, None);
    assert_eq!(stats.items, 0);
}

#[test]
fn the_object_names_put_the_day_first_so_one_listing_finds_a_day() {
    assert_eq!(
        day_prefix("surveys", "2026-11-21"),
        "enrich/surveys/stats/dt=2026-11-21/"
    );
    assert_eq!(
        stats_path("surveys", "2026-11-21", "derived", "growth_topic", "run-1"),
        "enrich/surveys/stats/dt=2026-11-21/derived/growth_topic/run-1.json"
    );
}

#[test]
fn a_window_ends_today_and_runs_oldest_first() {
    assert_eq!(
        window_days("2026-11-01", 3).expect("a date"),
        ["2026-10-30", "2026-10-31", "2026-11-01"]
    );
    assert_eq!(window_days("2026-11-01", 1).expect("a date").len(), 1);
    assert_eq!(window_days("nope", 3), None);
}

#[test]
fn the_sum_counts_only_the_version_table_and_operation_asked_for() {
    let a = stats_of(&rows(6, 4), "run-1");
    let b = stats_of(&rows(10, 0), "run-2");
    let mut older = stats_of(&rows(0, 9), "run-0");
    older
        .classification
        .as_mut()
        .expect("a classification")
        .taxonomy_version = "growth-topic@2".to_owned();
    let mut elsewhere = stats_of(&rows(0, 9), "run-3");
    elsewhere.table = "enriched".to_owned();
    let sums = sum(
        &[a, b, older, elsewhere],
        "surveys",
        "growth_topic",
        VERSION,
    );
    assert_eq!((sums.runs, sums.classified, sums.other), (2, 20, 4));
    assert_eq!(sums.suggestions["Waiting fee"], 2);
    assert!((sums.other_rate() - 0.2).abs() < 1e-12);
}

#[test]
fn spent_adds_usd_and_input_and_output_tokens() {
    let a = stats_of(&rows(1, 0), "run-1");
    let b = stats_of(&rows(1, 0), "run-2");
    let (usd, tokens) = spent(&[a, b]);
    assert!((usd - 0.5).abs() < 1e-12);
    assert_eq!(tokens, 8800);
}

fn drift(threshold: f64, min_items: u32) -> Drift {
    Drift {
        other_threshold: threshold,
        window_days: 7,
        min_items,
    }
}

#[test]
fn the_check_does_nothing_below_min_items_and_acts_above_the_threshold_only() {
    let sums = sum(
        &[stats_of(&rows(6, 4), "run-1")],
        "surveys",
        "growth_topic",
        VERSION,
    );
    assert_eq!(
        judge(&sums, &drift(0.15, 11)),
        Verdict::TooFew { classified: 10 }
    );
    assert_eq!(judge(&sums, &drift(0.4, 10)), Verdict::Within { rate: 0.4 });
    assert_eq!(
        judge(&sums, &drift(0.39, 10)),
        Verdict::Drifted { rate: 0.4 }
    );
    let none = Sums::default();
    assert_eq!(judge(&none, &drift(0.0, 0)), Verdict::Within { rate: 0.0 });
}

fn current() -> runnel_enrich::Taxonomy {
    let text = "api_version: enrich/v1\nkind: taxonomy\nname: growth-topic\nversion: 3\nstatus: approved\napproved:\n  by: ana\n  at: 2026-11-01T00:00:00Z\nlabels:\n  - id: permit_card\n    description: Permit card questions.\n";
    parse_taxonomy_yaml(text).expect("a taxonomy")
}

#[test]
fn the_draft_keeps_the_current_labels_and_adds_the_suggestions_most_frequent_first() {
    let mut rows = rows(6, 0);
    for i in 0..5 {
        rows.push(row(&format!("d{i}"), &["other"], Some("Waiting fee")));
    }
    rows.push(row("l", &["other"], Some("Handling fee")));
    let sums = sum(
        &[stats_of(&rows, "run-1")],
        "surveys",
        "growth_topic",
        VERSION,
    );
    let draft = seed_draft(&current(), &sums, 20, AT).expect("a draft");
    assert_eq!((draft.name.as_str(), draft.version), ("growth-topic", 4));
    assert_eq!(draft.parent_version, Some(3));
    let ids: Vec<&str> = draft.labels.iter().map(|l: &Label| l.id.as_str()).collect();
    assert_eq!(ids, ["permit_card", "waiting_fee", "handling_fee"]);
    let proposed = draft.proposed.as_ref().expect("provenance");
    assert_eq!(proposed.reason, "drift");
    assert_eq!(proposed.other_rate, Some(6.0 / 12.0));
    assert_eq!(proposed.at.as_deref(), Some(AT));
    assert!(proposed.sample_digest.is_some());
    assert_eq!(draft.approved, None);
    // The text is a valid draft.
    assert_eq!(parse_taxonomy_yaml(&draft.to_yaml()).expect("valid"), draft);
}

#[test]
fn the_draft_stops_at_max_labels_and_skips_a_suggestion_that_is_a_label_already() {
    let mut rows = rows(6, 0);
    for (i, text) in ["Permit card", "Waiting fee", "Handling fee"]
        .iter()
        .enumerate()
    {
        rows.push(row(&format!("s{i}"), &["other"], Some(text)));
    }
    let sums = sum(
        &[stats_of(&rows, "run-1")],
        "surveys",
        "growth_topic",
        VERSION,
    );
    let draft = seed_draft(&current(), &sums, 2, AT).expect("a draft");
    let ids: Vec<&str> = draft.labels.iter().map(|l| l.id.as_str()).collect();
    // Suggestions of equal count go by text, so "Handling fee" comes before "Waiting fee".
    assert_eq!(ids, ["permit_card", "handling_fee"]);
}

//! The run stats, the drift check and the daily caps through the binary, offline. The fake Vertex
//! classifies from the memo's number: the first `OTHERS` memos are `other`, with a
//! suggestion, and the rest get the first label. Everything lands in a local destination.

#[path = "support/fake_vertex.rs"]
mod fake_vertex;
#[path = "support/fixture.rs"]
mod fixture;
#[path = "support/responder.rs"]
mod responder;

use runnel_core::destinations::DestinationStore;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use fake_vertex::{FakeVertex, Reply, Seen};
use fixture::{Memo, Ops, Settings, World, parsed};
use runnel_enrich::stats::OperationRunStats;
use runnel_enrich_cli::documents::LOCAL;
use runnel_enrich_cli::stats;
use runnel_enrich_cli::store::{ProcessStores, ResultStore};
use serde_json::{Value, json};

const PIPELINE: &str = "surveys-topic";
const TABLE: &str = "memo_enrichment";
const OPERATION: &str = "growth_topic";
const ROWS: usize = 10;
const OTHERS: usize = 4;
const DRIFT: &str = "{other_threshold: 0.15, window_days: 7, min_items: 10}";
const APPROVED: &str = "api_version: enrich/v1
kind: taxonomy
name: growth-topic
version: 2
status: approved
approved:
  by: owner
  at: 2026-11-01T00:00:00Z
labels:
  - id: permit_card
    description: Permit card questions.
  - id: opening_hours
    description: Questions about time at home.
";

/// What the fake does besides answering like the model.
#[derive(Clone)]
struct Behavior {
    /// The first this many memos are classified `other`.
    others: Arc<AtomicUsize>,
    /// Answers 503 to every `generateContent` call while set.
    down: Arc<AtomicBool>,
}

impl Behavior {
    fn new(others: usize) -> Self {
        Self {
            others: Arc::new(AtomicUsize::new(others)),
            down: Arc::new(AtomicBool::new(false)),
        }
    }
}

/// The number of the memo a text is about. The fake audio is `RIFF-audio-of-r<NN>`, sent inline
/// as base64, and each text a later operation reads ends with it.
fn memo_number(text: &str) -> Option<usize> {
    use base64::Engine as _;
    let encoded = text.split_whitespace().last()?;
    let audio = base64::engine::general_purpose::STANDARD
        .decode(encoded)
        .ok()?;
    let audio = String::from_utf8(audio).ok()?;
    audio.rsplit_once("-r")?.1.parse().ok()
}

fn fake(behavior: &Behavior) -> FakeVertex {
    let behavior = behavior.clone();
    FakeVertex::start_with(Box::new(move |seen: &Seen, _| {
        let generating = seen.path.ends_with(":generateContent");
        if generating && behavior.down.load(Ordering::SeqCst) {
            return Reply {
                status: 503,
                body: "{}".to_owned(),
                headers: Vec::new(),
            };
        }
        let label = &seen.body["generationConfig"]["responseSchema"]["properties"]["label"];
        if !generating || label.is_null() {
            return responder::answer(seen);
        }
        let text = seen.body["contents"][0]["parts"][0]["text"]
            .as_str()
            .unwrap_or("");
        let other =
            memo_number(text).is_some_and(|number| number < behavior.others.load(Ordering::SeqCst));
        let output = if other {
            json!({"label": "other", "confidence": 0.9, "rationale": "fits none",
                   "other_suggestion": if memo_number(text).unwrap_or(0).is_multiple_of(2) { "Waiting fee" } else { "Handling fee" }})
        } else {
            json!({"label": "permit_card", "confidence": 0.9, "rationale": "permit",
                   "other_suggestion": null})
        };
        Reply::json(json!({
            "candidates": [{"content": {"parts": [{"text": output.to_string()}]}, "finishReason": "STOP"}],
            "modelVersion": responder::MODEL_VERSION,
            "usageMetadata": {"promptTokenCount": responder::INPUT_TOKENS,
                "candidatesTokenCount": responder::OUTPUT_TOKENS,
                "promptTokensDetails": [{"modality": "TEXT", "tokenCount": responder::INPUT_TOKENS}]},
        }))
    }))
}

fn memos(from: usize, count: usize) -> Vec<Memo> {
    (from..from + count)
        .map(|i| Memo::stored(&format!("r{i:02}")))
        .collect()
}

struct Scenario {
    world: World,
    settings: Settings,
    behavior: Behavior,
    _fake: FakeVertex,
}

impl Scenario {
    /// A smart pipeline with the approved taxonomy `growth-topic@2` over `ROWS` memos.
    fn new(name: &str, others: usize, drift: Option<&'static str>) -> Self {
        Self::with_rows(name, ROWS, others, drift)
    }

    fn with_rows(name: &str, rows: usize, others: usize, drift: Option<&'static str>) -> Self {
        let world = World::new(name);
        world.publish_origin("origin-1", &memos(0, rows));
        std::fs::create_dir_all(world.dir.join("taxonomies")).unwrap();
        std::fs::write(world.dir.join("taxonomies/growth-topic.yaml"), APPROVED).unwrap();
        let behavior = Behavior::new(others);
        let fake = fake(&behavior);
        let mut settings = Settings::new(PIPELINE, &fake.endpoint);
        settings.ops = Ops::Smart;
        settings.drift = drift;
        Self {
            world,
            settings,
            behavior,
            _fake: fake,
        }
    }

    fn pipeline(&self) -> PathBuf {
        self.world.write_pipeline(&self.settings)
    }

    fn run(&self, key: &str) -> (Option<i32>, Value, String) {
        self.world.run(&self.pipeline(), key)
    }

    fn drift(&self, args: &[&str]) -> (Option<i32>, Value, String) {
        let mut all = vec!["taxonomy", "drift", "--json"];
        all.extend_from_slice(args);
        parsed(
            self.world
                .enrich(&all, &self.pipeline())
                .output()
                .expect("run runnel-enrich"),
        )
    }

    fn store(&self) -> ResultStore<DestinationStore> {
        let bucket = self.world.destination().display().to_string();
        ResultStore::for_process(
            ProcessStores::open_document(LOCAL, b"{}", &bucket, "").unwrap(),
            "",
        )
    }

    /// The stats of the days from `days_ago` back to today.
    fn stats(&self, days_back: i64) -> Vec<OperationRunStats> {
        let today = chrono::Utc::now().date_naive();
        let days: Vec<String> = (0..=days_back)
            .map(|back| {
                (today - chrono::Days::new(back as u64))
                    .format("%Y-%m-%d")
                    .to_string()
            })
            .collect();
        stats::read_days(&self.store(), PIPELINE, &days).unwrap()
    }

    /// The names of the taxonomy objects of the pipeline, relative to `enrich/<pipeline>/`.
    fn taxonomy_objects(&self) -> Vec<String> {
        self.store()
            .list_objects(&format!("enrich/{PIPELINE}/taxonomies/"))
            .unwrap()
            .into_iter()
            .filter_map(|name| {
                name.strip_prefix(&format!("enrich/{PIPELINE}/taxonomies/growth-topic/"))
                    .map(str::to_owned)
            })
            .collect()
    }

    fn draft(&self, version: u32) -> Option<Value> {
        let text = self
            .store()
            .read_object(&format!(
                "enrich/{PIPELINE}/taxonomies/growth-topic/v{version}.draft.yaml"
            ))
            .unwrap()?;
        Some(serde_saphyr::from_str(&text).expect("a YAML draft"))
    }

    fn approved_file(&self) -> PathBuf {
        self.world.dir.join("taxonomies/growth-topic.yaml")
    }
}

fn topic_stats(all: &[OperationRunStats]) -> Vec<&OperationRunStats> {
    all.iter().filter(|s| s.operation == OPERATION).collect()
}

fn read(path: &Path) -> String {
    std::fs::read_to_string(path).unwrap()
}

#[test]
fn a_committed_run_writes_one_stats_object_for_each_operation_with_what_it_paid_and_how_it_labelled()
 {
    let s = Scenario::new("drift-stats", OTHERS, None);
    let (code, result, stderr) = s.run("key-1");
    assert_eq!(code, Some(0), "{result} {stderr}");
    assert_eq!(result["items"], ROWS, "{result}");

    let all = s.stats(0);
    let mut operations: Vec<&str> = all.iter().map(|x| x.operation.as_str()).collect();
    operations.sort_unstable();
    assert_eq!(operations, [OPERATION, "summary", "transcript"]);
    assert!(all.iter().all(|x| x.table == TABLE));
    assert_eq!(
        all.iter()
            .map(|x| x.run_id.clone())
            .collect::<Vec<_>>()
            .len(),
        3
    );

    let topic = topic_stats(&all)[0];
    let classification = topic.classification.as_ref().expect("a classification");
    assert_eq!(classification.taxonomy_version, "growth-topic@2");
    assert_eq!(classification.classified, ROWS as u64);
    assert_eq!(classification.other, OTHERS as u64);
    assert_eq!(classification.labels["permit_card"], (ROWS - OTHERS) as u64);
    assert_eq!(classification.suggestions.len(), 2);
    assert!(classification.suggestions_digest.starts_with("sha256:"));
    assert_eq!(topic.provider_calls, ROWS as u64);
    assert_eq!(topic.input_tokens, ROWS as u64 * responder::INPUT_TOKENS);
    assert_eq!(topic.output_tokens, ROWS as u64 * responder::OUTPUT_TOKENS);
    assert!(topic.cost_usd > 0.0);

    // What the stats say the run paid is what the run reported.
    let total: f64 = all.iter().map(|x| x.cost_usd).sum();
    assert!(
        (total - result["cost_usd"].as_f64().unwrap()).abs() < 1e-9,
        "{result}"
    );
}

#[test]
fn a_reused_an_idle_and_a_failed_run_write_no_stats() {
    let s = Scenario::new("drift-stats-none", OTHERS, None);
    assert_eq!(s.run("key-1").0, Some(0));
    let before = s.stats(0).len();
    assert_eq!(before, 3);

    // The same key finds its stored outcome; a new key finds nothing new to read.
    let (code, reused, _) = s.run("key-1");
    assert_eq!(
        (code, &reused["reused"]),
        (Some(0), &json!(true)),
        "{reused}"
    );
    assert_eq!(s.run("key-2").0, Some(0));
    assert_eq!(s.stats(0).len(), before);

    // New rows, and a model that is down: the run fails, commits nothing, and records nothing.
    s.world.publish_origin("origin-2", &memos(ROWS, 2));
    s.behavior.down.store(true, Ordering::SeqCst);
    let (code, result, stderr) = s.run("key-3");
    assert_eq!(code, Some(3), "{result} {stderr}");
    assert_eq!(s.stats(0).len(), before, "a failed run leaves no stats");

    // The same rows once the model is back: one more run of stats.
    s.behavior.down.store(false, Ordering::SeqCst);
    assert_eq!(s.run("key-4").0, Some(0));
    assert_eq!(s.stats(0).len(), before + 3);
}

#[test]
fn below_min_items_the_check_does_nothing() {
    let s = Scenario::new("drift-min", OTHERS, None);
    assert_eq!(s.run("key-1").0, Some(0));

    let (code, result, stderr) = s.drift(&["--min-items", "11", "--threshold", "0.15"]);
    assert_eq!(code, Some(0), "{result} {stderr}");
    assert_eq!(result["status"], "below_min_items", "{result}");
    assert_eq!(result["classified"], ROWS, "{result}");
    assert_eq!(s.taxonomy_objects(), ["v2.lock.json"], "no draft");
}

#[test]
fn within_the_threshold_the_check_does_nothing() {
    let s = Scenario::new("drift-within", OTHERS, None);
    assert_eq!(s.run("key-1").0, Some(0));
    let (code, result, _) = s.drift(&["--min-items", "10", "--threshold", "0.4"]);
    assert_eq!(code, Some(0));
    assert_eq!(result["status"], "within_threshold", "{result}");
    assert_eq!(result["other"], OTHERS);
    assert_eq!(s.taxonomy_objects(), ["v2.lock.json"]);
}

#[test]
fn above_the_threshold_it_writes_exactly_one_draft_and_never_activates_it() {
    let s = Scenario::new("drift-draft", OTHERS, None);
    assert_eq!(s.run("key-1").0, Some(0));
    let approved_before = read(&s.approved_file());

    let (code, result, stderr) = s.drift(&["--min-items", "10", "--threshold", "0.15"]);
    assert_eq!(code, Some(0), "{result} {stderr}");
    assert_eq!(result["status"], "proposed", "{result}");
    assert_eq!(
        (result["version"].as_u64(), result["next_version"].as_u64()),
        (Some(2), Some(3))
    );
    assert_eq!(result["event"], "not_configured", "{result}");
    assert!((result["other_rate"].as_f64().unwrap() - 0.4).abs() < 1e-9);

    // The draft: the current labels, the suggestions, the provenance, and a valid taxonomy document.
    assert_eq!(s.taxonomy_objects(), ["v2.lock.json", "v3.draft.yaml"]);
    let draft = s.draft(3).expect("the draft");
    assert_eq!(draft["status"], "draft");
    assert_eq!(draft["name"], "growth-topic");
    assert_eq!(draft["version"], 3);
    assert_eq!(draft["parent_version"], 2);
    assert_eq!(draft["proposed"]["reason"], "drift");
    assert!((draft["proposed"]["other_rate"].as_f64().unwrap() - 0.4).abs() < 1e-9);
    assert!(
        draft["proposed"]["sample_digest"]
            .as_str()
            .unwrap()
            .starts_with("sha256:")
    );
    let ids: Vec<&str> = draft["labels"]
        .as_array()
        .unwrap()
        .iter()
        .map(|l| l["id"].as_str().unwrap())
        .collect();
    assert_eq!(
        ids,
        [
            "permit_card",
            "opening_hours",
            "handling_fee",
            "waiting_fee"
        ]
    );
    let schema_path =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../schemas/enrich-taxonomy.schema.json");
    let schema: Value = serde_json::from_str(&read(&schema_path)).unwrap();
    let errors: Vec<String> = jsonschema::validator_for(&schema)
        .unwrap()
        .iter_errors(&draft)
        .map(|e| e.to_string())
        .collect();
    assert!(errors.is_empty(), "{errors:?}");

    // A rerun is a no-op: the draft is the same bytes and no other version appears.
    let text = s
        .store()
        .read_object(&format!(
            "enrich/{PIPELINE}/taxonomies/growth-topic/v3.draft.yaml"
        ))
        .unwrap();
    let (code, again, _) = s.drift(&["--min-items", "10", "--threshold", "0.15"]);
    assert_eq!(code, Some(0));
    assert_eq!(again["status"], "exists", "{again}");
    assert_eq!(s.taxonomy_objects(), ["v2.lock.json", "v3.draft.yaml"]);
    assert_eq!(
        s.store()
            .read_object(&format!(
                "enrich/{PIPELINE}/taxonomies/growth-topic/v3.draft.yaml"
            ))
            .unwrap(),
        text
    );

    // Nothing was activated: the approved file is untouched, and the next run still writes the old
    // version into its rows (and into its stats).
    assert_eq!(read(&s.approved_file()), approved_before);
    s.world.publish_origin("origin-2", &memos(ROWS, 2));
    assert_eq!(s.run("key-2").0, Some(0));
    let versions: Vec<String> = topic_stats(&s.stats(0))
        .iter()
        .map(|x| x.classification.as_ref().unwrap().taxonomy_version.clone())
        .collect();
    assert_eq!(versions, ["growth-topic@2", "growth-topic@2"]);
}

#[test]
fn a_run_with_drift_settings_makes_the_check_itself_once_it_commits() {
    let s = Scenario::new("drift-run-end", OTHERS, Some(DRIFT));
    let (code, result, stderr) = s.run("key-1");
    assert_eq!(code, Some(0), "{result} {stderr}");
    assert!(stderr.contains("runnel_enrich_warning"), "{stderr}");
    assert!(
        stderr.contains("\"reason\":\"taxonomy_drifted\""),
        "{stderr}"
    );
    assert_eq!(s.taxonomy_objects(), ["v2.lock.json", "v3.draft.yaml"]);
    assert_eq!(s.draft(3).unwrap()["proposed"]["reason"], "drift");

    // Another committed run does not write a second draft.
    s.world.publish_origin("origin-2", &memos(ROWS, 2));
    assert_eq!(s.run("key-2").0, Some(0));
    assert_eq!(s.taxonomy_objects(), ["v2.lock.json", "v3.draft.yaml"]);
}

#[test]
fn a_run_without_drift_settings_makes_no_check() {
    let s = Scenario::new("drift-run-none", OTHERS, None);
    assert_eq!(s.run("key-1").0, Some(0));
    assert_eq!(s.taxonomy_objects(), ["v2.lock.json"]);
}

#[test]
fn the_window_leaves_out_older_days_and_only_the_active_version_counts() {
    let s = Scenario::new("drift-window", 0, None);
    assert_eq!(s.run("key-1").0, Some(0));
    let all_other = |version: &str, days_back: u64| {
        let day = (chrono::Utc::now().date_naive() - chrono::Days::new(days_back))
            .format("%Y-%m-%d")
            .to_string();
        let mut stat = topic_stats(&s.stats(0))[0].clone();
        stat.run_id = format!("old-{version}-{days_back}");
        stat.day = day.clone();
        stat.at = format!("{day}T08:00:00Z");
        let c = stat.classification.as_mut().unwrap();
        c.taxonomy_version = version.to_owned();
        c.classified = 100;
        c.other = 100;
        c.labels = [("other".to_owned(), 100)].into();
        c.suggestions = vec![runnel_enrich::stats::Suggestion {
            text: "Tire blowout".to_owned(),
            count: 100,
        }];
        stat
    };
    // Ten days ago, all `other` under the active version; yesterday, all `other` under another one.
    stats::write_run(
        &s.store(),
        PIPELINE,
        &[
            all_other("growth-topic@2", 10),
            all_other("growth-topic@1", 1),
        ],
    )
    .unwrap();

    let (code, result, stderr) = s.drift(&["--min-items", "10", "--threshold", "0.15"]);
    assert_eq!(code, Some(0), "{result} {stderr}");
    assert_eq!(result["status"], "within_threshold", "{result}");
    assert_eq!(
        (result["classified"].as_u64(), result["other"].as_u64()),
        (Some(10), Some(0))
    );

    // A window long enough to reach the old day counts it.
    let (code, wide, _) = s.drift(&[
        "--min-items",
        "10",
        "--threshold",
        "0.15",
        "--window-days",
        "30",
    ]);
    assert_eq!(code, Some(0));
    assert_eq!(wide["status"], "proposed", "{wide}");
    assert_eq!(wide["classified"], 110);
    assert!(
        s.draft(3).unwrap()["labels"]
            .to_string()
            .contains("tire_blowout")
    );
}

#[test]
fn drift_refuses_before_reading_anything_when_there_is_no_approved_taxonomy() {
    let s = Scenario::new("drift-none", OTHERS, None);
    std::fs::remove_file(s.approved_file()).unwrap();
    let (code, _, stderr) = s.drift(&[]);
    assert_eq!(code, Some(2), "{stderr}");
    assert!(stderr.contains("ENR-TAXONOMY-NOT-APPROVED-YET"), "{stderr}");
}

#[test]
fn the_daily_total_counts_the_spend_of_the_day_and_not_only_the_current_run() {
    let mut s = Scenario::new("cap-tokens", OTHERS, None);
    assert_eq!(s.run("key-1").0, Some(0));
    let (_, tokens) =
        runnel_enrich_cli::spend::spent_on(&s.store(), PIPELINE, today().parse().unwrap()).unwrap();
    assert_eq!(
        tokens,
        ROWS as u64 * 3 * (responder::INPUT_TOKENS + responder::OUTPUT_TOKENS)
    );

    // One call reserves its input and the most it may return (9192 tokens). A run of one row passes
    // this cap on its own (the control below), and fails once the day's 33,000 tokens count.
    s.settings.max_tokens = Some(20_000);
    s.world.publish_origin("origin-2", &memos(ROWS, 1));
    let (code, result, stderr) = s.run("key-2");
    assert_eq!(code, Some(0), "{result} {stderr}");
    assert_eq!(result["status"], "limit_reached", "{result}");
    assert!(stderr.contains("max_tokens"), "{stderr}");

    let mut fresh = Scenario::with_rows("cap-tokens-fresh", 1, OTHERS, None);
    fresh.settings.max_tokens = Some(20_000);
    let (code, result, stderr) = fresh.run("key-1");
    assert_eq!(code, Some(0), "{result} {stderr}");
}

#[test]
fn spend_of_another_day_does_not_count_against_today() {
    let mut s = Scenario::with_rows("cap-yesterday", 1, OTHERS, None);
    // Yesterday's stats are huge; today's cap sees none of them.
    let yesterday = (chrono::Utc::now().date_naive() - chrono::Days::new(1))
        .format("%Y-%m-%d")
        .to_string();
    let stat = OperationRunStats {
        table: TABLE.to_owned(),
        operation: "transcript".to_owned(),
        run_id: "old".to_owned(),
        day: yesterday.clone(),
        at: format!("{yesterday}T08:00:00Z"),
        provider_calls: 1,
        cache_hits: 0,
        input_tokens: 9_000_000,
        output_tokens: 1,
        cost_usd: 1000.0,
        items: 1,
        classification: None,
    };
    stats::write_run(&s.store(), PIPELINE, &[stat]).unwrap();
    s.settings.max_tokens = Some(20_000);
    let (code, result, stderr) = s.run("key-1");
    assert_eq!(code, Some(0), "{result} {stderr}");
}

fn today() -> String {
    chrono::Utc::now().format("%Y-%m-%d").to_string()
}

#[test]
fn drift_drafts_from_the_recorded_stats_and_calls_no_model_so_it_spends_no_tokens() {
    let s = Scenario::new("drift-no-spend", OTHERS, None);
    assert_eq!(s.run("key-1").0, Some(0));
    let calls_before = s._fake.seen().len();
    let (_, spent_before) =
        runnel_enrich_cli::spend::spent_on(&s.store(), PIPELINE, today().parse().unwrap()).unwrap();

    // Even with an installation total that nothing could be paid from, the draft is written.
    let ledger = s.world.dir.join("ledger");
    let mut command = s.world.enrich(
        &[
            "taxonomy",
            "drift",
            "--json",
            "--min-items",
            "10",
            "--threshold",
            "0.15",
        ],
        &s.pipeline(),
    );
    command
        .env("RUNNEL_TOKEN_LIMIT", "1")
        .env("RUNNEL_TOKEN_LEDGER", &ledger);
    let (code, result, stderr) = parsed(command.output().expect("run runnel-enrich"));
    assert_eq!(code, Some(0), "{result} {stderr}");
    assert_eq!(result["status"], "proposed", "{result}");
    assert_eq!(s._fake.seen().len(), calls_before, "drift called no model");
    let (_, spent_after) =
        runnel_enrich_cli::spend::spent_on(&s.store(), PIPELINE, today().parse().unwrap()).unwrap();
    assert_eq!(spent_after, spent_before, "drift spent no tokens");
}

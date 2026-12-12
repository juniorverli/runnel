//! `runnel-enrich taxonomy propose` and `runnel-enrich taxonomy approve` through the binary, offline. A first run
//! with the standard fake Vertex fills the result cache (transcripts and summaries); the smart
//! connection that reads those summaries has no taxonomy yet;
//! a second fake answers the proposal calls, counts tokens by the characters of the text it is
//! sent, and records what it saw.

#[path = "support/fake_vertex.rs"]
mod fake_vertex;
#[path = "support/fixture.rs"]
mod fixture;
#[path = "support/responder.rs"]
mod responder;

use runnel_core::destinations::DestinationStore;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use fake_vertex::{FakeVertex, Reply, Seen};
use fixture::{Memo, Ops, Settings, World, parsed};
use responder::{MODEL_VERSION, Script};
use serde_json::{Value, json};

const MEMOS: usize = 40;
const CHUNK_TOKENS: &str = "500";

/// What the proposal fake saw: the kind of each call and the tokens of its text.
#[derive(Clone, Default)]
struct Calls(Arc<Mutex<Vec<(&'static str, u64)>>>);

impl Calls {
    fn of(&self, kind: &str) -> Vec<u64> {
        self.0
            .lock()
            .unwrap()
            .iter()
            .filter(|(k, _)| *k == kind)
            .map(|(_, tokens)| *tokens)
            .collect()
    }
}

fn labels(ids: &[&str]) -> Value {
    json!({"labels": ids.iter().map(|id| json!({
        "id": id,
        "description": format!("Calls about {id}."),
        "examples": [format!("an example of {id}")],
    })).collect::<Vec<_>>()})
}

fn text_tokens(body: &Value) -> u64 {
    let text = body["contents"][0]["parts"][0]["text"]
        .as_str()
        .unwrap_or("");
    text.chars().count() as u64 / 4 + 1
}

/// A fake that answers the proposal's map, reduce and countTokens calls.
fn proposal_fake() -> (FakeVertex, Calls) {
    let calls = Calls::default();
    let record = calls.clone();
    let fake = FakeVertex::start_with(Box::new(move |seen: &Seen, _| {
        let tokens = text_tokens(&seen.body);
        if seen.path.ends_with(":countTokens") {
            return Reply::json(json!({
                "totalTokens": tokens,
                "promptTokensDetails": [{"modality": "TEXT", "tokenCount": tokens}],
            }));
        }
        let instruction = seen.body.to_string();
        let (kind, output) = if instruction.contains("merge candidate label lists") {
            (
                "reduce",
                labels(&["permit_card", "opening_hours", "catalogue_entry"]),
            )
        } else if instruction.contains("design the label set") {
            ("map", labels(&["permit_card", "opening_hours"]))
        } else {
            ("other", json!({}))
        };
        record.0.lock().unwrap().push((kind, tokens));
        Reply::json(json!({
            "candidates": [{"content": {"parts": [{"text": output.to_string()}]}, "finishReason": "STOP"}],
            "modelVersion": MODEL_VERSION,
            "usageMetadata": {
                "promptTokenCount": tokens,
                "candidatesTokenCount": 50,
                "promptTokensDetails": [{"modality": "TEXT", "tokenCount": tokens}],
            },
        }))
    }));
    (fake, calls)
}

fn generate_calls(fake: &FakeVertex) -> usize {
    fake.seen()
        .iter()
        .filter(|seen| seen.path.ends_with(":generateContent"))
        .count()
}

/// A world whose first run cached the transcripts and summaries of `MEMOS` memos.
struct Cached {
    world: World,
    settings: Settings,
    _runner: FakeVertex,
}

fn cached(name: &str, on_version_change: &'static str) -> Cached {
    let world = World::new(name);
    let memos: Vec<Memo> = (0..MEMOS)
        .map(|i| Memo::stored(&format!("r{i:02}")))
        .collect();
    world.publish_origin("origin-1", &memos);
    let (runner, _) = responder::start(Script::default());
    let mut settings = Settings::new("surveys-topic", &runner.endpoint);
    settings.ops = Ops::Summaries;
    let connection = world.write_connection(&settings);
    let (code, result, stderr) = world.run(&connection, "key-1");
    assert_eq!(code, Some(0), "{result} {stderr}");
    assert_eq!(result["items"], MEMOS, "{result}");
    // From here on the connection is the smart one: its transcripts and summaries are cached.
    settings.ops = Ops::Smart;
    settings.on_version_change = on_version_change;
    Cached {
        world,
        settings,
        _runner: runner,
    }
}

impl Cached {
    /// The connection file, pointed at `endpoint`.
    fn connection(&self, endpoint: &str) -> PathBuf {
        let mut settings = self.settings.clone();
        settings.endpoint = endpoint.to_owned();
        self.world.write_connection(&settings)
    }

    fn taxonomy(&self, connection: &Path, args: &[&str]) -> (Option<i32>, Value, String) {
        let mut all = vec!["taxonomy"];
        all.extend_from_slice(args);
        all.push("--json");
        parsed(
            self.world
                .enrich(&all, connection)
                .output()
                .expect("run runnel-enrich"),
        )
    }

    fn dir(&self, name: &str) -> PathBuf {
        self.world.dir.join(name)
    }
}

fn read_yaml(path: &Path) -> Value {
    let text = std::fs::read_to_string(path).unwrap_or_else(|e| panic!("{}: {e}", path.display()));
    serde_saphyr::from_str(&text).expect("YAML")
}

fn taxonomy_schema() -> jsonschema::Validator {
    let path =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../schemas/enrich-taxonomy.schema.json");
    let schema: Value = serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    jsonschema::validator_for(&schema).unwrap()
}

fn proposed(world: &Cached, fake: &FakeVertex, extra: &[&str]) -> (Option<i32>, Value, String) {
    let connection = world.connection(&fake.endpoint);
    let mut args = vec![
        "propose",
        "--sample-size",
        "40",
        "--chunk-tokens",
        CHUNK_TOKENS,
    ];
    args.extend_from_slice(extra);
    world.taxonomy(&connection, &args)
}

#[test]
fn propose_samples_chunks_merges_and_writes_a_valid_create_only_draft() {
    let world = cached("tax-propose", "new_items_only");
    let (fake, calls) = proposal_fake();
    let out = world.dir("drafts");
    let out_arg = out.display().to_string();

    let (code, result, stderr) = proposed(&world, &fake, &["--out-dir", &out_arg]);
    assert_eq!(code, Some(0), "{result} {stderr}");
    assert_eq!(result["status"], "proposed", "{result}");
    assert_eq!(result["version"], 1);
    assert_eq!(result["sample"]["size"], MEMOS, "{result}");
    assert_eq!(result["sample"]["texts_found"], MEMOS);

    // Chunks fit the limit, and one reduce call merges them.
    let chunks = result["chunks"].as_u64().unwrap() as usize;
    assert!(chunks >= 2, "{result}");
    let maps = calls.of("map");
    assert_eq!(maps.len(), chunks);
    assert!(maps.iter().all(|tokens| *tokens <= 500), "{maps:?}");
    assert_eq!(calls.of("reduce").len(), 1);
    assert_eq!(generate_calls(&fake), chunks + 1);
    assert_eq!(result["calls"].as_u64().unwrap() as usize, chunks + 1);

    // The draft is valid against the schema and carries its provenance.
    let draft = read_yaml(&out.join("v1.draft.yaml"));
    let errors: Vec<String> = taxonomy_schema()
        .iter_errors(&draft)
        .map(|e| e.to_string())
        .collect();
    assert!(errors.is_empty(), "{errors:?}");
    assert_eq!(draft["status"], "draft");
    assert_eq!(draft["name"], "growth-topic");
    assert_eq!(draft["labels"].as_array().unwrap().len(), 3);
    assert_eq!(draft["proposed"]["reason"], "initial");
    assert_eq!(draft["proposed"]["model"], MODEL_VERSION);
    assert_eq!(
        draft["proposed"]["sample_digest"],
        result["sample"]["digest"]
    );
    let cost = draft["proposed"]["cost_usd"].as_f64().unwrap();
    assert!(cost > 0.0 && (cost - result["cost_usd"].as_f64().unwrap()).abs() < 1e-12);

    // Create-only: the same version again changes nothing and calls nobody.
    let before = std::fs::read_to_string(out.join("v1.draft.yaml")).unwrap();
    let (code, again, stderr) = proposed(&world, &fake, &["--out-dir", &out_arg]);
    assert_eq!(code, Some(0), "{again} {stderr}");
    assert_eq!(again["status"], "exists", "{again}");
    assert_eq!(generate_calls(&fake), chunks + 1, "no new call");
    assert_eq!(
        std::fs::read_to_string(out.join("v1.draft.yaml")).unwrap(),
        before
    );
}

#[test]
fn the_sample_is_the_same_for_the_same_seed_and_cache_and_differs_for_another_seed() {
    let world = cached("tax-seed", "new_items_only");
    let (fake, _) = proposal_fake();
    let digest = |version: &str, seed: &str, size: &str| {
        let connection = world.connection(&fake.endpoint);
        let (code, result, stderr) = world.taxonomy(
            &connection,
            &[
                "propose",
                "--version",
                version,
                "--seed",
                seed,
                "--sample-size",
                size,
            ],
        );
        assert_eq!(code, Some(0), "{result} {stderr}");
        result["sample"]["digest"].as_str().unwrap().to_owned()
    };
    let first = digest("1", "7", "10");
    assert_eq!(first, digest("2", "7", "10"), "same seed, same cache");
    assert_ne!(first, digest("3", "8", "10"), "another seed");
}

#[test]
fn nothing_cached_and_no_input_text_is_refused_before_any_call() {
    // The origin is read, but no run has cached a summary: there is nothing to sample.
    let world = World::new("tax-empty");
    world.publish_origin("origin-1", &[Memo::stored("r1")]);
    let (fake, _) = proposal_fake();
    let mut settings = Settings::new("surveys-topic", &fake.endpoint);
    settings.ops = Ops::Smart;
    let connection = world.write_connection(&settings);
    let (code, _, stderr) = parsed(
        world
            .enrich(&["taxonomy", "propose", "--json"], &connection)
            .output()
            .unwrap(),
    );
    assert_eq!(code, Some(2), "{stderr}");
    assert!(stderr.contains("ENR-TAXONOMY-SAMPLE-EMPTY"), "{stderr}");
    assert_eq!(generate_calls(&fake), 0);
}

fn draft_of(world: &Cached, fake: &FakeVertex) -> PathBuf {
    let out = world.dir("drafts");
    let (code, result, stderr) = proposed(world, fake, &["--out-dir", &out.display().to_string()]);
    assert_eq!(code, Some(0), "{result} {stderr}");
    out.join("v1.draft.yaml")
}

#[test]
fn approve_refuses_invalid_edits_and_changes_nothing() {
    let world = cached("tax-refuse", "new_items_only");
    let (fake, _) = proposal_fake();
    let draft = draft_of(&world, &fake);
    let connection = world.connection(&fake.endpoint);
    let target = world.world.dir.join("taxonomies/growth-topic.yaml");
    let approve = |file: &Path| {
        world.taxonomy(
            &connection,
            &[
                "approve",
                "--draft",
                &file.display().to_string(),
                "--by",
                "owner",
            ],
        )
    };

    // An edit that breaks the label rules.
    let edited = world.dir("edited.draft.yaml");
    let text = std::fs::read_to_string(&draft).unwrap();
    std::fs::write(&edited, text.replace("id: permit_card", "id: other")).unwrap();
    let (code, _, stderr) = approve(&edited);
    assert_eq!(code, Some(2), "{stderr}");
    assert!(stderr.contains("ENR-LABEL-INVALID"), "{stderr}");

    // An edit that is not YAML, and a draft that does not exist.
    std::fs::write(&edited, "labels: [").unwrap();
    assert_eq!(approve(&edited).0, Some(2));
    assert_eq!(approve(&world.dir("missing.yaml")).0, Some(2));

    // A blank approver.
    let (code, _, stderr) = world.taxonomy(
        &connection,
        &[
            "approve",
            "--draft",
            &draft.display().to_string(),
            "--by",
            " ",
        ],
    );
    assert_eq!(code, Some(2), "{stderr}");
    assert!(!target.exists(), "a refusal writes nothing");
}

#[test]
fn approve_stamps_and_writes_the_file_once_and_validate_then_accepts_it() {
    let world = cached("tax-approve", "new_items_only");
    let (fake, _) = proposal_fake();
    let draft = draft_of(&world, &fake);
    let connection = world.connection(&fake.endpoint);
    let target = world.world.dir.join("taxonomies/growth-topic.yaml");
    let args = [
        "approve",
        "--draft",
        &draft.display().to_string(),
        "--by",
        "owner",
    ];

    let (code, result, stderr) = world.taxonomy(&connection, &args);
    assert_eq!(code, Some(0), "{result} {stderr}");
    assert_eq!(result["status"], "approved");
    assert!(
        result["backfill"].is_null(),
        "new_items_only writes no stub: {result}"
    );
    let approved = read_yaml(&target);
    assert_eq!(approved["status"], "approved");
    assert_eq!(approved["approved"]["by"], "owner");
    assert!(approved["approved"]["at"].as_str().unwrap().ends_with('Z'));
    assert_eq!(approved["proposed"], read_yaml(&draft)["proposed"]);
    assert_eq!(approved["labels"], read_yaml(&draft)["labels"]);
    assert!(taxonomy_schema().is_valid(&approved));

    // The connection validates with the approved file, and Runnel Enrich takes the labels from it.
    let (code, report, stderr) = parsed(
        world
            .world
            .enrich(&["validate", "--json"], &connection)
            .output()
            .unwrap(),
    );
    assert_eq!(code, Some(0), "{report} {stderr}");
    assert!(
        !report.to_string().contains("ENR-TAXONOMY-NOT-APPROVED-YET"),
        "{report}"
    );

    // The same version is approved once; an approved file is not a draft.
    let before = std::fs::read_to_string(&target).unwrap();
    let (code, _, stderr) = world.taxonomy(&connection, &args);
    assert_eq!(code, Some(2), "{stderr}");
    assert!(
        stderr.contains("ENR-TAXONOMY-VERSION-NOT-NEWER"),
        "{stderr}"
    );
    let again = [
        "approve",
        "--draft",
        &target.display().to_string(),
        "--by",
        "owner",
    ];
    let (code, _, stderr) = world.taxonomy(&connection, &again);
    assert_eq!(code, Some(2), "{stderr}");
    assert!(stderr.contains("ENR-TAXONOMY-ALREADY-APPROVED"), "{stderr}");
    assert_eq!(std::fs::read_to_string(&target).unwrap(), before);

    // The next proposal is version 2, derived from the approved file.
    let (code, next, stderr) = proposed(&world, &fake, &[]);
    assert_eq!(code, Some(0), "{next} {stderr}");
    assert_eq!(next["version"], 2, "{next}");
    assert_eq!(next["parent_version"], 1);
}

#[test]
fn approve_writes_the_backfill_stub_when_the_classification_reclassifies() {
    let world = cached("tax-backfill", "reclassify");
    let (fake, _) = proposal_fake();
    let draft = draft_of(&world, &fake);
    let connection = world.connection(&fake.endpoint);
    let (code, result, stderr) = world.taxonomy(
        &connection,
        &[
            "approve",
            "--draft",
            &draft.display().to_string(),
            "--by",
            "owner",
        ],
    );
    assert_eq!(code, Some(0), "{result} {stderr}");
    let id = "surveys-topic-reclassify-growth_topic-v1";
    assert_eq!(result["backfill"]["connection_id"], id, "{result}");
    let manifest = world
        .world
        .dir
        .join("../manifests")
        .join(id)
        .join("manifest.yaml");
    assert!(world.world.dir.join(format!("{id}.yaml")).exists());
    assert!(manifest.exists());
    // The stub is a connection runnel-enrich accepts, over the main table's view, with its own table.
    let stub = world.world.dir.join(format!("{id}.yaml"));
    let (code, report, stderr) = parsed(
        world
            .world
            .enrich(&["validate", "--json"], &stub)
            .output()
            .unwrap(),
    );
    assert_eq!(code, Some(0), "{report} {stderr}");
    let stub_text = std::fs::read_to_string(&stub).unwrap();
    assert!(stub_text.contains("growth_topic_v1"), "{stub_text}");
    assert!(stub_text.contains("input.summary"), "{stub_text}");
    let view = read_yaml(&manifest);
    assert_eq!(
        view["origin"]["connection_id"],
        "surveys-topic--memo_enrichment"
    );

    // A second approve cannot overwrite the stub: it is create-only.
    std::fs::write(&stub, "edited by a person\n").unwrap();
    let again = world.dir("again.draft.yaml");
    let text = std::fs::read_to_string(&draft)
        .unwrap()
        .replace("version: 1", "version: 2");
    std::fs::write(&again, text).unwrap();
    let (code, result, stderr) = world.taxonomy(
        &connection,
        &[
            "approve",
            "--draft",
            &again.display().to_string(),
            "--by",
            "owner",
        ],
    );
    assert_eq!(code, Some(0), "{result} {stderr}");
    assert_eq!(
        result["backfill"]["connection_id"],
        "surveys-topic-reclassify-growth_topic-v2"
    );
    assert_eq!(
        std::fs::read_to_string(&stub).unwrap(),
        "edited by a person\n"
    );
}

/// What the proposal paid: every map and reduce call bills its input and 50 output tokens.
fn paid_by(calls: &Calls) -> u64 {
    ["map", "reduce"]
        .iter()
        .flat_map(|kind| calls.of(kind))
        .map(|tokens| tokens + 50)
        .sum()
}

fn spent(world: &Cached) -> u64 {
    let store = runnel_local::LocalObjectStore::open_existing(world.world.destination()).unwrap();
    let results = runnel_enrich_cli::store::ResultStore::for_process(
        DestinationStore::new(store).in_directory(world.world.destination()),
        "",
    );
    runnel_enrich_cli::spend::spent_in(
        &results,
        "surveys-topic",
        None,
        chrono::Utc::now().date_naive(),
    )
    .unwrap()
    .1
}

#[test]
fn a_proposal_counts_against_the_stage_total_and_is_refused_before_a_call_that_would_pass_it() {
    let mut world = cached("tax-limit-stage", "new_items_only");
    let before = spent(&world);

    // A total that the first call would pass: nothing is called, nothing is written.
    let (fake, calls) = proposal_fake();
    world.settings.max_tokens = Some(before + 100);
    let (code, result, stderr) = proposed(&world, &fake, &[]);
    assert_ne!(code, Some(0), "{result} {stderr}");
    let text = format!("{result} {stderr}");
    assert!(text.contains("ENR-TOKEN-LIMIT-REACHED"), "{text}");
    assert!(text.contains("enrich.budget.max_tokens"), "{text}");
    assert_eq!(generate_calls(&fake), 0, "no call was made");
    assert_eq!(spent(&world), before);

    // A total that holds the proposal: it is paid, and its tokens join the stage's total.
    world.settings.max_tokens = Some(before + 100_000_000);
    let (code, result, stderr) = proposed(&world, &fake, &[]);
    assert_eq!(code, Some(0), "{result} {stderr}");
    assert_eq!(result["status"], "proposed", "{result}");
    assert!(paid_by(&calls) > 0);
    assert_eq!(spent(&world) - before, paid_by(&calls));

    // The next proposal sees them: a total that held only the first one refuses the second.
    world.settings.max_tokens = Some(before + paid_by(&calls) + 100);
    let (code, result, stderr) = proposed(&world, &fake, &["--name", "second-topic"]);
    let text = format!("{result} {stderr}");
    assert_ne!(code, Some(0), "{text}");
    assert!(text.contains("ENR-TOKEN-LIMIT-REACHED"), "{text}");
}

#[test]
fn a_proposal_counts_against_the_installation_total_in_the_ledger() {
    let world = cached("tax-limit-global", "new_items_only");
    let ledger = world.world.dir.join("ledger");
    let ledger_text = ledger.display().to_string();
    let with = |limit: &str, fake: &FakeVertex| {
        let connection = world.connection(&fake.endpoint);
        let mut command = world.world.enrich(
            &[
                "taxonomy",
                "propose",
                "--sample-size",
                "40",
                "--chunk-tokens",
                CHUNK_TOKENS,
                "--json",
            ],
            &connection,
        );
        command
            .env("RUNNEL_TOKEN_LIMIT", limit)
            .env("RUNNEL_TOKEN_LEDGER", &ledger_text);
        parsed(command.output().expect("run runnel-enrich"))
    };

    let (fake, calls) = proposal_fake();
    let (code, result, stderr) = with("1000", &fake);
    let text = format!("{result} {stderr}");
    assert_ne!(code, Some(0), "{text}");
    assert!(text.contains("ENR-TOKEN-LIMIT-REACHED"), "{text}");
    assert!(text.contains("global"), "{text}");
    assert_eq!(generate_calls(&fake), 0, "no call was made");

    let (code, result, stderr) = with("1000000000", &fake);
    assert_eq!(code, Some(0), "{result} {stderr}");
    let config = runnel_enrich_cli::ledger::GlobalConfig::from_env(|name| match name {
        "RUNNEL_TOKEN_LIMIT" => Some("1000000000".to_owned()),
        "RUNNEL_TOKEN_LEDGER" => Some(ledger_text.clone()),
        _ => None,
    })
    .unwrap()
    .unwrap();
    let usage = runnel_enrich_cli::ledger::usage(&config, chrono::Utc::now()).unwrap();
    assert_eq!(usage.used, paid_by(&calls), "the proposal is in the ledger");
}

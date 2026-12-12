//! Taxonomy proposal: the sample, the chunks, the reduce call, the draft and its approval, over a
//! scripted model that counts tokens as the executor's estimate does (four characters to a token).

use std::sync::Mutex;

use runnel_enrich::{
    Candidate, Model, ModelError, ModelErrorKind, ModelPart, ModelRequest, ModelResponse,
    ProposeRequest, Reason, TaxonomyStatus, TokenCount, Usage, approve_taxonomy, parse_taxonomy,
    parse_taxonomy_yaml, propose, sample,
};
use serde_json::{Value, json};

const MODEL_VERSION: &str = "fake-model-001";
const AT: &str = "2026-11-21T09:00:00Z";
const COST_PER_CALL: f64 = 0.001;

/// What the model saw, and what it answers: the labels it was told to answer for each kind of call.
#[derive(Default)]
struct Script {
    maps: Mutex<Vec<ModelRequest>>,
    reduces: Mutex<Vec<ModelRequest>>,
    counted: Mutex<Vec<u64>>,
    fail_with: Mutex<Option<ModelErrorKind>>,
}

struct Fake<'a> {
    script: &'a Script,
    map_labels: Value,
    reduce_labels: Value,
}

fn text_of(request: &ModelRequest) -> String {
    request
        .parts
        .iter()
        .filter_map(|part| match part {
            ModelPart::Text(text) => Some(text.as_str()),
            ModelPart::Audio { .. } => None,
        })
        .collect()
}

impl Model for Fake<'_> {
    fn generate(&mut self, request: &ModelRequest) -> Result<ModelResponse, ModelError> {
        if let Some(kind) = *self.script.fail_with.lock().unwrap() {
            return Err(ModelError::new(kind));
        }
        let reduce = request.system_instruction.contains("merge candidate");
        let labels = if reduce {
            self.script.reduces.lock().unwrap().push(request.clone());
            self.reduce_labels.clone()
        } else {
            self.script.maps.lock().unwrap().push(request.clone());
            self.map_labels.clone()
        };
        Ok(ModelResponse {
            output: json!({ "labels": labels }),
            model_version: MODEL_VERSION.to_owned(),
            usage: Usage::default(),
            cost_usd: COST_PER_CALL,
        })
    }

    fn count_tokens(&mut self, request: &ModelRequest) -> Result<TokenCount, ModelError> {
        let total = (text_of(request).chars().count() / 4 + 1) as u64;
        self.script.counted.lock().unwrap().push(total);
        Ok(TokenCount {
            total_tokens: total,
            audio_tokens: 0,
        })
    }
}

fn labels(ids: &[&str]) -> Value {
    Value::Array(
        ids.iter()
            .map(|id| json!({"id": id, "description": format!("About {id}."), "examples": [format!("an {id} text")]}))
            .collect(),
    )
}

fn candidates(count: usize, chars: usize) -> Vec<Candidate> {
    (0..count)
        .map(|i| Candidate {
            key: format!("k{i:03}"),
            text: format!("{i:03} {}", "x".repeat(chars)),
        })
        .collect()
}

fn request(chunk_tokens: u64) -> ProposeRequest<'static> {
    ProposeRequest {
        model: "example-model",
        name: "growth-topic",
        version: 1,
        parent_version: None,
        reason: Reason::Initial,
        max_labels: 5,
        chunk_tokens,
        connection: "example-connection",
        thinking_budget: 0,
        at: AT,
    }
}

fn fake<'a>(script: &'a Script, map: Value, reduce: Value) -> Fake<'a> {
    Fake {
        script,
        map_labels: map,
        reduce_labels: reduce,
    }
}

fn keys(sample: &runnel_enrich::Sample) -> Vec<String> {
    sample.items.iter().map(|c| c.key.clone()).collect()
}

#[test]
fn the_sample_depends_on_the_seed_and_the_set_not_on_the_order() {
    let all = candidates(50, 10);
    let mut shuffled = all.clone();
    shuffled.reverse();
    shuffled.rotate_left(17);
    let a = sample(all.clone(), 7, 10);
    let b = sample(shuffled, 7, 10);
    assert_eq!(a, b, "same seed, same set");
    assert_eq!(a.items.len(), 10);
    let mut sorted = keys(&a);
    sorted.sort();
    assert_eq!(keys(&a), sorted, "the items are in key order");
    assert_ne!(keys(&a), keys(&sample(all.clone(), 8, 10)), "another seed");
    assert!(a.digest.starts_with("sha256:"));
    let mut changed = all;
    changed[0].text = "another text".to_owned();
    let all_in = sample(changed.clone(), 7, 50);
    assert_ne!(all_in.digest, sample(candidates(50, 10), 7, 50).digest);
}

#[test]
fn a_sample_larger_than_the_set_takes_all_and_skips_blanks_and_repeated_keys() {
    let mut all = candidates(3, 5);
    all.push(Candidate {
        key: "blank".to_owned(),
        text: "  \n".to_owned(),
    });
    all.push(Candidate {
        key: "k000".to_owned(),
        text: "a repeated key".to_owned(),
    });
    let taken = sample(all, 1, 100);
    assert_eq!(keys(&taken), ["k000", "k001", "k002"]);
    assert!(
        taken.items[0].text.starts_with("000"),
        "the first one is kept"
    );
}

#[test]
fn chunks_fit_the_limit_and_one_reduce_call_merges_them() {
    let script = Script::default();
    let mut model = fake(
        &script,
        labels(&["permit_card", "opening_hours"]),
        labels(&["permit_card", "opening_hours", "catalogue"]),
    );
    // 40 texts of about 100 tokens against a limit of 1000 tokens: several chunks.
    let taken = sample(candidates(40, 400), 3, 40);
    let draft = propose(&mut model, &taken, &request(1000)).expect("a draft");
    assert!(draft.chunks > 1, "{} chunks", draft.chunks);
    assert_eq!(script.maps.lock().unwrap().len(), draft.chunks);
    assert_eq!(script.reduces.lock().unwrap().len(), 1, "one reduce call");
    assert_eq!(draft.calls as usize, draft.chunks + 1);
    for request in script.maps.lock().unwrap().iter() {
        assert!(
            (text_of(request).chars().count() / 4 + 1) as u64 <= 1000,
            "a chunk is over the limit"
        );
    }
    let in_chunks: usize = script
        .maps
        .lock()
        .unwrap()
        .iter()
        .map(|r| text_of(r).matches("Text ").count())
        .sum();
    assert_eq!(in_chunks, 40, "every text of the sample is in one chunk");
    let ids: Vec<&str> = draft
        .taxonomy
        .labels
        .iter()
        .map(|l| l.id.as_str())
        .collect();
    assert_eq!(
        ids,
        ["permit_card", "opening_hours", "catalogue"],
        "the reduce answer wins"
    );
    let cost = draft.cost_usd;
    assert!((cost - COST_PER_CALL * (draft.chunks + 1) as f64).abs() < 1e-12);
}

#[test]
fn a_sample_that_fits_one_chunk_needs_no_reduce_call() {
    let script = Script::default();
    let mut model = fake(&script, labels(&["a_label", "b_label"]), labels(&["never"]));
    let taken = sample(candidates(5, 40), 3, 5);
    let draft = propose(&mut model, &taken, &request(30_000)).expect("a draft");
    assert_eq!(draft.chunks, 1);
    assert_eq!(draft.calls, 1);
    assert!(script.reduces.lock().unwrap().is_empty());
    assert_eq!(draft.taxonomy.labels.len(), 2);
}

#[test]
fn a_text_over_the_limit_alone_is_cut_to_fit() {
    let script = Script::default();
    let mut model = fake(&script, labels(&["a_label"]), labels(&["a_label"]));
    let taken = sample(candidates(1, 7000), 1, 1);
    let draft = propose(&mut model, &taken, &request(600)).expect("a draft");
    assert_eq!(draft.chunks, 1);
    let sent = text_of(&script.maps.lock().unwrap()[0]);
    assert!(sent.chars().count() / 4 < 600, "the text was cut");
}

#[test]
fn the_draft_is_valid_and_carries_its_provenance() {
    let script = Script::default();
    let mut model = fake(
        &script,
        labels(&["permit_card", "opening_hours"]),
        labels(&[]),
    );
    let taken = sample(candidates(6, 30), 9, 6);
    let draft = propose(&mut model, &taken, &request(30_000)).expect("a draft");
    let yaml = draft.taxonomy.to_yaml();
    // The engine's parser reads it back to the same taxonomy.
    assert_eq!(parse_taxonomy_yaml(&yaml).expect("valid"), draft.taxonomy);
    // The published schema accepts it.
    let document: Value = serde_saphyr::from_str(&yaml).expect("YAML");
    let schema: Value = serde_json::from_str(
        &std::fs::read_to_string(
            std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../../schemas/enrich-taxonomy.schema.json"),
        )
        .unwrap(),
    )
    .unwrap();
    let validator = jsonschema::validator_for(&schema).unwrap();
    let errors: Vec<String> = validator
        .iter_errors(&document)
        .map(|e| e.to_string())
        .collect();
    assert!(errors.is_empty(), "{errors:?}\n{yaml}");
    assert_eq!(document["status"], "draft");
    assert!(document.get("approved").is_none());
    let proposed = &document["proposed"];
    assert_eq!(proposed["reason"], "initial");
    assert_eq!(proposed["model"], MODEL_VERSION);
    assert_eq!(proposed["sample_digest"], taken.digest);
    assert_eq!(proposed["at"], AT);
    assert!((proposed["cost_usd"].as_f64().unwrap() - COST_PER_CALL).abs() < 1e-12);
    // A drift draft names its reason and its parent.
    let mut drift = request(30_000);
    drift.reason = Reason::Drift;
    drift.version = 2;
    drift.parent_version = Some(1);
    let again = propose(&mut model, &taken, &drift).expect("a draft");
    let value: Value = serde_saphyr::from_str(&again.taxonomy.to_yaml()).unwrap();
    assert_eq!(value["proposed"]["reason"], "drift");
    assert_eq!(value["parent_version"], 1);
    assert!(validator.is_valid(&value));
}

#[test]
fn labels_are_made_valid_and_capped() {
    let script = Script::default();
    let messy = json!([
        {"id": "Permit Card!", "description": "  Permit cards.  ", "examples": ["ok", "", "  "]},
        {"id": "permit-card", "description": "", "examples": []},
        {"id": "Other", "description": "never a label"},
        {"id": "9lives", "description": "starts with a digit"},
        {"id": "!!!", "description": "nothing left"},
        {"id": "e", "description": "e"},
        {"id": "f", "description": "f"},
        {"id": "g", "description": "g"},
    ]);
    let mut model = fake(&script, messy, labels(&[]));
    let taken = sample(candidates(3, 20), 1, 3);
    let draft = propose(&mut model, &taken, &request(30_000)).expect("a draft");
    let ids: Vec<&str> = draft
        .taxonomy
        .labels
        .iter()
        .map(|l| l.id.as_str())
        .collect();
    assert_eq!(
        ids,
        ["permit_card", "permit_card_2", "l_9lives", "e", "f"],
        "five at most"
    );
    assert_eq!(draft.taxonomy.labels[0].description, "Permit cards.");
    assert_eq!(draft.taxonomy.labels[0].examples, ["ok"]);
    assert_eq!(
        draft.taxonomy.labels[1].description, "permit card 2",
        "an empty description"
    );
    parse_taxonomy_yaml(&draft.taxonomy.to_yaml()).expect("valid");
}

#[test]
fn an_empty_sample_a_model_failure_and_an_empty_answer_are_refused() {
    let script = Script::default();
    let mut model = fake(&script, labels(&["a_label"]), labels(&[]));
    let empty = sample(Vec::new(), 1, 10);
    let found = propose(&mut model, &empty, &request(30_000)).expect_err("empty");
    assert_eq!(found.code, "ENR-TAXONOMY-SAMPLE-EMPTY");

    let taken = sample(candidates(3, 20), 1, 3);
    *script.fail_with.lock().unwrap() = Some(ModelErrorKind::Blocked);
    let found = propose(&mut model, &taken, &request(30_000)).expect_err("blocked");
    assert_eq!(found.code, "ENR-TAXONOMY-PROPOSE-FAILED");
    assert!(found.detail.as_deref().unwrap().contains("blocked"));

    *script.fail_with.lock().unwrap() = None;
    let mut nothing = fake(
        &script,
        json!([{"id": "other", "description": "x"}]),
        labels(&[]),
    );
    let found = propose(&mut nothing, &taken, &request(30_000)).expect_err("no label");
    assert_eq!(found.code, "ENR-TAXONOMY-PROPOSE-FAILED");
}

fn draft_taxonomy() -> runnel_enrich::Taxonomy {
    let script = Script::default();
    let mut model = fake(
        &script,
        labels(&["permit_card", "opening_hours"]),
        labels(&[]),
    );
    let taken = sample(candidates(4, 20), 1, 4);
    propose(&mut model, &taken, &request(30_000))
        .expect("a draft")
        .taxonomy
}

#[test]
fn approval_stamps_the_draft_and_keeps_its_labels_and_provenance() {
    let draft = draft_taxonomy();
    let approved = approve_taxonomy(&draft, " owner ", "2026-11-21T10:00:00Z").expect("approved");
    assert_eq!(approved.status, TaxonomyStatus::Approved);
    assert_eq!(approved.approved.as_ref().unwrap().by, "owner");
    assert_eq!(
        approved.approved.as_ref().unwrap().at,
        "2026-11-21T10:00:00Z"
    );
    assert_eq!(approved.labels, draft.labels);
    assert_eq!(approved.proposed, draft.proposed);
    // The approved text is a valid taxonomy that Runnel Enrich may classify with.
    let value: Value = serde_saphyr::from_str(&approved.to_yaml()).unwrap();
    assert_eq!(parse_taxonomy(&value).expect("valid"), approved);
}

#[test]
fn approval_refuses_an_approved_taxonomy_a_blank_name_and_a_bad_time() {
    let draft = draft_taxonomy();
    let approved = approve_taxonomy(&draft, "owner", AT).unwrap();
    let again = approve_taxonomy(&approved, "owner", AT).expect_err("already approved");
    assert_eq!(again[0].code, "ENR-TAXONOMY-ALREADY-APPROVED");
    let found = approve_taxonomy(&draft, "  ", "yesterday").expect_err("both bad");
    let paths: Vec<&str> = found.iter().map(|d| d.path.as_str()).collect();
    assert_eq!(paths, ["/approved/by", "/approved/at"]);
}

#[test]
fn text_with_yaml_syntax_in_it_reads_back_unchanged() {
    let mut taxonomy = draft_taxonomy();
    taxonomy.labels[0].description = "Yes: it's \"quoted\" # not a comment, [a] {b} - c".to_owned();
    taxonomy.labels[0].examples = vec![
        "true".to_owned(),
        "12".to_owned(),
        "line one\nline two".to_owned(),
        "caf\u{e9} \u{2014} na\u{ef}ve".to_owned(),
        "- starts with a dash".to_owned(),
        "null".to_owned(),
    ];
    taxonomy.labels[1].description = "Plain words, with a comma.".to_owned();
    let read = parse_taxonomy_yaml(&taxonomy.to_yaml()).expect("valid");
    assert_eq!(read, taxonomy);
}

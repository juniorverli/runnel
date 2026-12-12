//! The classifier, manual and smart mode: prompt and response schema goldens, the verdict a model
//! answer becomes, and the columns of a classified row.

mod common;

use std::collections::BTreeSet;

use common::{connection, enrich_of, yaml_file};
use runnel_enrich::{
    Classifier, ClassifierPlan, EnrichBlock, Model, ModelError, ModelErrorKind, ModelPart,
    ModelRequest, ModelResponse, Operation, TaxonomyStatus, TokenCount, Usage, operation_columns,
    parse_enrich, parse_taxonomy,
};
use serde_json::{Value, json};

fn block() -> EnrichBlock {
    let connection = connection();
    parse_enrich(enrich_of(&connection), &connection, None).expect("valid")
}

fn operation(block: &EnrichBlock, name: &str) -> Operation {
    block.outputs[0].operation(name).unwrap().clone()
}

fn manual(multi_label: bool) -> Classifier {
    let block = block();
    let mut operation = operation(&block, "visit_reason");
    if let runnel_enrich::OperationKind::Classification(c) = &mut operation.kind {
        c.multi_label = multi_label;
    }
    match Classifier::plan(&operation, None, None).expect("plans") {
        ClassifierPlan::Ready(classifier) => classifier,
        ClassifierPlan::WaitingForTaxonomy => panic!("manual mode never waits"),
    }
}

fn golden(name: &str) -> String {
    let path = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/golden")
        .join(name);
    std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("{}: {e}", path.display()))
}

fn golden_json(name: &str) -> Value {
    serde_json::from_str(&golden(name)).unwrap()
}

#[test]
fn the_prompt_matches_its_golden() {
    assert_eq!(
        manual(false).system_instruction(),
        golden("classify_single.prompt.txt")
    );
    assert_eq!(
        manual(true).system_instruction(),
        golden("classify_multi.prompt.txt")
    );
}

#[test]
fn the_response_schema_enum_is_the_labels_plus_other() {
    assert_eq!(
        manual(false).response_schema(),
        golden_json("classify_single.schema.json")
    );
    assert_eq!(
        manual(true).response_schema(),
        golden_json("classify_multi.schema.json")
    );
}

#[test]
fn the_request_carries_input_schema_seed_and_billing_labels() {
    let classifier = manual(false);
    let part = ModelPart::Text("why is my pay short".to_owned());
    let request = classifier.request(
        part.clone(),
        "herbarium-memos-enriched",
        "example-model",
        Some(0),
    );
    assert_eq!(request.parts, vec![part]);
    assert_eq!(request.system_instruction, classifier.system_instruction());
    assert_eq!(request.response_schema, classifier.response_schema());
    assert_eq!(request.seed, runnel_enrich::GENERATION_SEED);
    assert_eq!(request.connection, "herbarium-memos-enriched");
    assert_eq!(request.operation, "visit_reason");
    assert_eq!(request.thinking_budget, 0);
}

fn verdict(classifier: &Classifier, output: Value) -> Result<runnel_enrich::Verdict, ModelError> {
    classifier.interpret(&output)
}

fn invalid(result: Result<runnel_enrich::Verdict, ModelError>) {
    assert_eq!(
        result.expect_err("refused").kind,
        ModelErrorKind::InvalidOutput
    );
}

#[test]
fn a_label_in_the_enum_is_a_verdict_with_the_taxonomy_version() {
    let v = verdict(
        &manual(false),
        json!({"label": "loan_request", "confidence": 0.9, "rationale": "Asks for a loan.", "other_suggestion": null}),
    )
    .unwrap();
    assert_eq!(v.labels, ["loan_request"]);
    assert_eq!(v.confidence, 0.9);
    assert_eq!(v.other_suggestion, None);
    assert_eq!(v.taxonomy_version, "survey-reason@2");
}

#[test]
fn a_label_outside_the_enum_is_invalid_output() {
    let c = manual(false);
    invalid(verdict(
        &c,
        json!({"label": "billing", "confidence": 0.5, "rationale": "x"}),
    ));
    invalid(verdict(
        &c,
        json!({"label": "Loan_Request", "confidence": 0.5, "rationale": "x"}),
    ));
    let m = manual(true);
    invalid(verdict(
        &m,
        json!({"labels": ["loan_request", "billing"], "confidence": 0.5, "rationale": "x"}),
    ));
}

#[test]
fn other_carries_a_suggestion_and_a_label_does_not() {
    let c = manual(false);
    let v = verdict(
        &c,
        json!({"label": "other", "confidence": 0.4, "rationale": "None fit.", "other_suggestion": "permit_card_decline"}),
    )
    .unwrap();
    assert_eq!(v.labels, ["other"]);
    assert_eq!(v.other_suggestion.as_deref(), Some("permit_card_decline"));
    invalid(verdict(
        &c,
        json!({"label": "other", "confidence": 0.4, "rationale": "x"}),
    ));
    invalid(verdict(
        &c,
        json!({"label": "other", "confidence": 0.4, "rationale": "x", "other_suggestion": "  "}),
    ));
    // A suggestion next to a real label is dropped, not stored.
    let v = verdict(
        &c,
        json!({"label": "cabinet_issue", "confidence": 0.8, "rationale": "x", "other_suggestion": "stray"}),
    )
    .unwrap();
    assert_eq!(v.other_suggestion, None);
}

#[test]
fn multi_label_keeps_every_label_in_order_and_other_stands_alone() {
    let m = manual(true);
    let v = verdict(
        &m,
        json!({"labels": ["cabinet_issue", "loan_request"], "confidence": 0.7, "rationale": "Both."}),
    )
    .unwrap();
    assert_eq!(v.labels, ["cabinet_issue", "loan_request"]);
    invalid(verdict(
        &m,
        json!({"labels": ["other", "loan_request"], "confidence": 0.7, "rationale": "x", "other_suggestion": "s"}),
    ));
    invalid(verdict(
        &m,
        json!({"labels": ["loan_request", "loan_request"], "confidence": 0.7, "rationale": "x"}),
    ));
    invalid(verdict(
        &m,
        json!({"labels": [], "confidence": 0.7, "rationale": "x"}),
    ));
    invalid(verdict(
        &m,
        json!({"label": "loan_request", "confidence": 0.7, "rationale": "x"}),
    ));
    let v = verdict(
        &m,
        json!({"labels": ["other"], "confidence": 0.3, "rationale": "x", "other_suggestion": "new_thing"}),
    )
    .unwrap();
    assert_eq!(v.other_suggestion.as_deref(), Some("new_thing"));
}

#[test]
fn malformed_answers_are_invalid_output() {
    let c = manual(false);
    invalid(verdict(&c, json!("loan_request")));
    invalid(verdict(&c, json!({"confidence": 0.5, "rationale": "x"})));
    invalid(verdict(
        &c,
        json!({"label": "loan_request", "rationale": "x"}),
    ));
    invalid(verdict(
        &c,
        json!({"label": "loan_request", "confidence": 1.5, "rationale": "x"}),
    ));
    invalid(verdict(
        &c,
        json!({"label": "loan_request", "confidence": -0.1, "rationale": "x"}),
    ));
    invalid(verdict(
        &c,
        json!({"label": "loan_request", "confidence": "high", "rationale": "x"}),
    ));
    invalid(verdict(
        &c,
        json!({"label": "loan_request", "confidence": 0.5}),
    ));
    invalid(verdict(
        &c,
        json!({"label": 7, "confidence": 0.5, "rationale": "x"}),
    ));
}

#[test]
fn long_text_is_cut_at_a_character_boundary() {
    let long = "é".repeat(2000);
    let v = verdict(
        &manual(false),
        json!({"label": "other", "confidence": 0.4, "rationale": long, "other_suggestion": long}),
    )
    .unwrap();
    assert!(v.rationale.len() <= 1000 && v.rationale.chars().all(|c| c == 'é'));
    assert!(v.other_suggestion.unwrap().len() <= 200);
}

#[test]
fn the_columns_are_exactly_the_operation_columns() {
    for multi in [false, true] {
        let block = block();
        let mut op = operation(&block, "visit_reason");
        if let runnel_enrich::OperationKind::Classification(c) = &mut op.kind {
            c.multi_label = multi;
        }
        let expected: BTreeSet<String> =
            operation_columns(&op).into_iter().map(|c| c.name).collect();
        let classifier = manual(multi);
        let output = if multi {
            json!({"labels": ["cabinet_issue", "loan_request"], "confidence": 0.7, "rationale": "r"})
        } else {
            json!({"label": "other", "confidence": 0.7, "rationale": "r", "other_suggestion": "s"})
        };
        let columns = classifier.columns(&classifier.interpret(&output).unwrap());
        let got: BTreeSet<String> = columns.keys().cloned().collect();
        assert_eq!(got, expected);
        assert_eq!(
            columns["visit_reason_taxonomy_version"],
            json!("survey-reason@2")
        );
        assert_eq!(columns["visit_reason_confidence"], json!(0.7));
        if multi {
            assert_eq!(columns["visit_reason"], json!("cabinet_issue"));
            assert_eq!(
                columns["visit_reason_labels_json"],
                json!("[\"cabinet_issue\",\"loan_request\"]")
            );
        } else {
            assert_eq!(columns["visit_reason"], json!("other"));
            assert_eq!(columns["visit_reason_other_suggestion"], json!("s"));
        }
    }
}

#[test]
fn null_columns_hold_no_label_and_no_version() {
    let block = block();
    let op = operation(&block, "visit_reason");
    let columns = runnel_enrich::null_classification_columns(&op);
    assert_eq!(columns.len(), operation_columns(&op).len());
    assert!(columns.values().all(Value::is_null));
}

/// A model that answers with a canned output and records the request.
struct Canned {
    output: Value,
    seen: Vec<ModelRequest>,
}

impl Model for Canned {
    fn generate(&mut self, request: &ModelRequest) -> Result<ModelResponse, ModelError> {
        self.seen.push(request.clone());
        Ok(ModelResponse {
            output: self.output.clone(),
            model_version: "gemini-x-001".to_owned(),
            usage: Usage {
                input_tokens: 100,
                output_tokens: 20,
                ..Usage::default()
            },
            cost_usd: 0.01,
        })
    }
    fn count_tokens(&mut self, _: &ModelRequest) -> Result<TokenCount, ModelError> {
        Ok(TokenCount {
            total_tokens: 100,
            audio_tokens: 0,
        })
    }
}

#[test]
fn classify_makes_one_call_and_returns_the_verdict_with_usage() {
    let classifier = manual(false);
    let mut model = Canned {
        output: json!({"label": "cabinet_issue", "confidence": 0.8, "rationale": "r"}),
        seen: Vec::new(),
    };
    let classified = classifier
        .classify(
            &mut model,
            ModelPart::Text("my drawer broke".into()),
            "c",
            "example-model",
            None,
        )
        .unwrap();
    assert_eq!(model.seen.len(), 1);
    assert_eq!(classified.verdict.labels, ["cabinet_issue"]);
    assert_eq!(classified.model_version, "gemini-x-001");
    assert_eq!(classified.usage.input_tokens, 100);
    assert_eq!(classified.cost_usd, 0.01);
}

#[test]
fn classify_turns_a_label_outside_the_enum_into_invalid_output() {
    let classifier = manual(false);
    let mut model = Canned {
        output: json!({"label": "billing", "confidence": 0.8, "rationale": "r"}),
        seen: Vec::new(),
    };
    let error = classifier
        .classify(
            &mut model,
            ModelPart::Text("x".into()),
            "c",
            "example-model",
            None,
        )
        .expect_err("refused");
    assert_eq!(error.kind, ModelErrorKind::InvalidOutput);
}

fn smart_operation() -> Operation {
    operation(&block(), "growth_topic")
}

fn taxonomy(status: &str) -> runnel_enrich::Taxonomy {
    let mut document = yaml_file("taxonomies/growth-topic.yaml");
    document["status"] = json!(status);
    if status == "draft" {
        document.as_object_mut().unwrap().remove("approved");
    }
    parse_taxonomy(&document).expect("valid")
}

#[test]
fn smart_mode_classifies_with_an_approved_file() {
    let approved = taxonomy("approved");
    assert_eq!(approved.status, TaxonomyStatus::Approved);
    let plan = Classifier::plan(&smart_operation(), Some(&approved), None).unwrap();
    let ClassifierPlan::Ready(classifier) = plan else {
        panic!("ready")
    };
    assert_eq!(classifier.identity().to_string(), "growth-topic@3");
    assert_eq!(
        classifier.response_schema()["properties"]["label"]["enum"],
        json!(["permit_card", "opening_hours", "other"])
    );
}

#[test]
fn smart_mode_refuses_a_draft_file() {
    let draft = taxonomy("draft");
    let found = Classifier::plan(&smart_operation(), Some(&draft), None).expect_err("refused");
    assert_eq!(found.len(), 1);
    assert_eq!(found[0].code, "ENR-TAXONOMY-DRAFT");
}

#[test]
fn smart_mode_without_an_approved_file_waits_for_a_taxonomy() {
    let plan = Classifier::plan(&smart_operation(), None, None).unwrap();
    assert!(matches!(plan, ClassifierPlan::WaitingForTaxonomy));
    assert_eq!(plan.run_status(), Some("waiting_for_taxonomy"));
    let columns = runnel_enrich::null_classification_columns(&smart_operation());
    assert!(columns["growth_topic"].is_null());
    assert!(columns["growth_topic_taxonomy_version"].is_null());
}

#[test]
fn a_ready_plan_has_no_run_status() {
    assert_eq!(ClassifierPlan::Ready(manual(false)).run_status(), None);
}

#[test]
fn a_prompt_template_replaces_the_built_in_prompt() {
    let block = block();
    let op = operation(&block, "visit_reason");
    let template = "Taxonomy {{ taxonomy_name }} v{{ taxonomy_version }}{% for l in labels %}\n{{ l.id }}={{ l.description }}{% endfor %}";
    let ClassifierPlan::Ready(c) = Classifier::plan(&op, None, Some(template)).unwrap() else {
        panic!()
    };
    assert!(
        c.system_instruction()
            .starts_with("Taxonomy survey-reason v2\ncatalogue_question=Questions")
    );
    let found = Classifier::plan(&op, None, Some("{{ nope }}")).expect_err("undefined variable");
    assert_eq!(found[0].code, "ENR-PROMPT-FILE-UNREADABLE");
    let found = Classifier::plan(&op, None, Some("{% if %}")).expect_err("syntax");
    assert_eq!(found[0].code, "ENR-PROMPT-FILE-UNREADABLE");
}

#[test]
fn a_non_classification_operation_is_refused() {
    let block = block();
    let found = Classifier::plan(&operation(&block, "summary"), None, None).expect_err("refused");
    assert_eq!(found[0].code, "ENR-OPERATION-KIND-INVALID");
}

//! The `structured` operation kind and the `metadata` template: the parser, the column naming, the
//! digest and the schema.

mod common;

use common::{edited, enrich_of, found, pipeline};
use runnel_enrich::{
    EnrichBlock, Operation, OperationKind, operation_columns, operation_digest, parse_enrich,
};
use serde_json::{Value, json};

const OPS: &str = "/enrich/outputs/memo_enrichment/operations";

fn structured() -> Value {
    json!({
        "kind": "structured",
        "from": "transcript",
        "instructions": ["../prompts/analysis-a.md", "../prompts/analysis-b.md"],
        "response_schema": {
            "type": "object",
            "properties": {
                "curator_greeted": {"type": "boolean"},
                "empathy_score": {"type": "integer"},
                "resolution": {"type": ["string", "null"]},
                "topics": {"type": "array", "items": {"type": "string"}},
                "details": {"type": "object", "properties": {"note": {"type": "string"}}}
            },
            "required": ["curator_greeted", "empathy_score"]
        },
        "version_field": "prompt_version"
    })
}

fn with(op: Value) -> Value {
    edited(|c| {
        c.pointer_mut(OPS).unwrap()["analysis"] = op;
    })
}

fn parse(pipeline: &Value) -> Result<EnrichBlock, Vec<runnel_enrich::Diagnostic>> {
    parse_enrich(enrich_of(pipeline), pipeline, None)
}

fn analysis(block: &EnrichBlock) -> &Operation {
    block.outputs[0].operation("analysis").unwrap()
}

#[test]
fn a_structured_operation_parses_with_its_schema_and_instructions() {
    let block = parse(&with(structured())).expect("valid");
    let op = analysis(&block);
    let OperationKind::Structured {
        instructions,
        response_schema,
        version_field,
    } = &op.kind
    else {
        panic!("not structured: {:?}", op.kind);
    };
    assert_eq!(
        instructions,
        &["../prompts/analysis-a.md", "../prompts/analysis-b.md"]
    );
    assert_eq!(
        response_schema["properties"]["empathy_score"]["type"],
        "integer"
    );
    assert_eq!(version_field.as_deref(), Some("prompt_version"));
    assert_eq!(op.kind.name(), "structured");
    assert!(!op.kind.produces_text());
}

#[test]
fn structured_columns_come_from_the_schema_in_property_order_of_name() {
    let block = parse(&with(structured())).expect("valid");
    let columns = operation_columns(analysis(&block));
    let names: Vec<&str> = columns.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(
        names,
        [
            "analysis_curator_greeted",
            "analysis_details_json",
            "analysis_empathy_score",
            "analysis_resolution",
            "analysis_topics_json",
            "analysis_prompt_version",
        ]
    );
    assert_eq!(columns[0].schema["type"], "boolean");
    assert_eq!(columns[1].schema["type"], "string");
    assert_eq!(columns[2].schema["type"], "integer");
    assert_eq!(columns[3].schema["type"], "string");
}

#[test]
fn structured_refusals_are_registered_codes_at_pointers() {
    let at = format!("{OPS}/analysis");
    let cases: Vec<(Value, &str, String)> = vec![
        (
            {
                let mut op = structured();
                op.as_object_mut().unwrap().remove("response_schema");
                op
            },
            "ENR-FIELD-REQUIRED",
            format!("{at}/response_schema"),
        ),
        (
            {
                let mut op = structured();
                op.as_object_mut().unwrap().remove("instructions");
                op
            },
            "ENR-FIELD-REQUIRED",
            format!("{at}/instructions"),
        ),
        (
            {
                let mut op = structured();
                op["response_schema"]["type"] = json!("array");
                op
            },
            "ENR-FIELD-INVALID",
            format!("{at}/response_schema/type"),
        ),
        (
            {
                let mut op = structured();
                op["response_schema"]["properties"]["bad"] = json!({"type": "date"});
                op
            },
            "ENR-FIELD-INVALID",
            format!("{at}/response_schema/properties/bad/type"),
        ),
        (
            {
                let mut op = structured();
                op["response_schema"]["properties"]["Bad-Name"] = json!({"type": "string"});
                op
            },
            "ENR-FIELD-INVALID",
            format!("{at}/response_schema/properties/Bad-Name"),
        ),
        (
            {
                let mut op = structured();
                op["version_field"] = json!("empathy_score");
                op
            },
            "ENR-FIELD-INVALID",
            format!("{at}/version_field"),
        ),
        (
            {
                let mut op = structured();
                op["instructions"] = json!([]);
                op
            },
            "ENR-FIELD-INVALID",
            format!("{at}/instructions"),
        ),
        (
            {
                let mut op = structured();
                op["instructions"] = json!(["/etc/passwd"]);
                op
            },
            "ENR-FIELD-INVALID",
            format!("{at}/instructions/0"),
        ),
        (
            {
                let mut op = structured();
                op["zzz"] = json!(1);
                op
            },
            "ENR-UNKNOWN-KEY",
            format!("{at}/zzz"),
        ),
    ];
    for (op, code, path) in cases {
        let errors = found(&parse(&with(op.clone())).expect_err("refused"));
        assert!(
            errors.contains(&(code, path.clone())),
            "{op}: {code} at {path} not in {errors:?}"
        );
    }
}

#[test]
fn the_structured_keys_belong_to_the_structured_kind() {
    let pipeline = edited(|c| {
        c.pointer_mut(OPS).unwrap()["summary"]["instructions"] = json!(["../prompts/a.md"]);
    });
    let errors = found(&parse(&pipeline).expect_err("refused"));
    assert!(errors.contains(&("ENR-UNKNOWN-KEY", format!("{OPS}/summary/instructions"))));
}

#[test]
fn a_structured_column_may_not_collide_with_another_operation() {
    let pipeline = edited(|c| {
        let ops = c.pointer_mut(OPS).unwrap();
        ops["analysis"] = structured();
        ops["analysis"]["response_schema"]["properties"]["x"] = json!({"type": "string"});
        ops["analysis_x"] = json!({"kind": "summary", "from": "transcript"});
    });
    let errors = found(&parse(&pipeline).expect_err("refused"));
    assert!(
        errors
            .iter()
            .any(|(code, _)| *code == "ENR-OPERATION-COLUMN-COLLISION")
    );
}

#[test]
fn metadata_is_a_template_over_input_columns_on_any_kind() {
    let pipeline = edited(|c| {
        let ops = c.pointer_mut(OPS).unwrap();
        ops["summary"]["metadata"] = json!("Visitor {{ visitor_name }} called on {{ call_date }}.");
        ops["analysis"] = structured();
        ops["analysis"]["metadata"] = json!("Queue {{ queue }}");
    });
    let block = parse(&pipeline).expect("valid");
    assert_eq!(
        block.outputs[0]
            .operation("summary")
            .unwrap()
            .metadata
            .as_deref(),
        Some("Visitor {{ visitor_name }} called on {{ call_date }}.")
    );
    assert_eq!(
        analysis(&block).metadata.as_deref(),
        Some("Queue {{ queue }}")
    );
    assert_eq!(
        block.outputs[0].operation("sentiment").unwrap().metadata,
        None
    );
}

#[test]
fn a_metadata_template_that_does_not_parse_is_refused() {
    let pipeline = edited(|c| {
        c.pointer_mut(OPS).unwrap()["summary"]["metadata"] = json!("{{ unclosed");
    });
    let errors = found(&parse(&pipeline).expect_err("refused"));
    assert!(errors.contains(&("ENR-FIELD-INVALID", format!("{OPS}/summary/metadata"))));
}

#[test]
fn metadata_and_structured_settings_change_the_digest_and_nothing_else_does() {
    let digest = |pipeline: &Value, prompt: Option<&str>| {
        let block = parse(pipeline).unwrap();
        let op = block.outputs[0]
            .operation(if pipeline.pointer(&format!("{OPS}/analysis")).is_some() {
                "analysis"
            } else {
                "summary"
            })
            .unwrap();
        operation_digest(&block.model, op, prompt, None)
    };
    let base = digest(&pipeline(), None);
    let with_meta = digest(
        &edited(|c| c.pointer_mut(OPS).unwrap()["summary"]["metadata"] = json!("a {{ b }}")),
        None,
    );
    assert_ne!(base, with_meta);

    let a = digest(&with(structured()), Some("text"));
    assert_eq!(a, digest(&with(structured()), Some("text")));
    assert_ne!(a, digest(&with(structured()), Some("other text")));
    let mut changed = structured();
    changed["response_schema"]["properties"]["extra"] = json!({"type": "string"});
    assert_ne!(a, digest(&with(changed), Some("text")));
    let mut renamed = structured();
    renamed["version_field"] = json!("v");
    assert_ne!(a, digest(&with(renamed), Some("text")));
    // Key order in the document does not change it.
    let mut reordered = structured();
    let schema = reordered["response_schema"].as_object_mut().unwrap();
    let properties = schema.remove("properties").unwrap();
    let required = schema.remove("required").unwrap();
    schema.insert("required".to_owned(), required);
    schema.insert("properties".to_owned(), properties);
    assert_eq!(a, digest(&with(reordered), Some("text")));
}

fn enrich_schema() -> jsonschema::Validator {
    let path = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../schemas/enrich.schema.json");
    let schema: Value = serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    jsonschema::validator_for(&schema).expect("the schema compiles")
}

#[test]
fn the_json_schema_accepts_structured_and_metadata_and_rejects_a_misplaced_key() {
    let validator = enrich_schema();
    let stage_ops = format!(
        "/enrich/{}/outputs/memo_enrichment/operations",
        common::STAGE
    );
    let good = common::edited_document(|c| {
        let ops = c.pointer_mut(&stage_ops).unwrap();
        ops["analysis"] = structured();
        ops["summary"]["metadata"] = json!("Visitor {{ visitor_name }}");
    });
    let errors: Vec<String> = validator
        .iter_errors(&good["enrich"])
        .map(|e| e.to_string())
        .collect();
    assert!(errors.is_empty(), "{errors:?}");
    for edit in [
        |ops: &mut Value| {
            ops["analysis"]
                .as_object_mut()
                .unwrap()
                .remove("instructions")
                .map(drop)
                .unwrap()
        },
        |ops: &mut Value| ops["analysis"]["response_schema"]["type"] = json!("array"),
        |ops: &mut Value| ops["analysis"]["zzz"] = json!(1),
        |ops: &mut Value| ops["summary"]["instructions"] = json!(["a.md"]),
    ] {
        let bad = common::edited_document(|c| {
            let ops = c.pointer_mut(&stage_ops).unwrap();
            ops["analysis"] = structured();
            edit(ops);
        });
        assert!(!validator.is_valid(&bad["enrich"]));
    }
}

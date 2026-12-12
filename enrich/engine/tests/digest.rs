//! Digests: a golden value per operation, and no dependence on YAML key order.

mod common;

use common::{connection, edited, enrich_of, yaml_file};
use runnel_enrich::{
    EnrichBlock, ModelPart, ModelRequest, call_key, canonical_json, operation_digest,
    output_digest, parse_enrich, parse_taxonomy,
};
use serde_json::{Value, json};

fn block_of(connection: &Value) -> EnrichBlock {
    parse_enrich(enrich_of(connection), connection, None).expect("valid")
}

/// The digest of every operation of the example, with the prompt text and the taxonomy file the
/// example names.
fn digests(block: &EnrichBlock) -> Vec<(String, String)> {
    let taxonomy = parse_taxonomy(&yaml_file("taxonomies/growth-topic.yaml")).unwrap();
    let prompt =
        std::fs::read_to_string(common::example_dir().join("prompts/memo_summary.j2")).unwrap();
    block.outputs[0]
        .operations
        .iter()
        .map(|op| {
            let prompt_text = (op.name == "summary").then_some(prompt.as_str());
            let identity = (op.name == "growth_topic").then(|| taxonomy.identity());
            (
                op.name.clone(),
                operation_digest(&block.model, op, prompt_text, identity.as_ref()),
            )
        })
        .collect()
}

#[test]
fn each_operation_has_a_golden_digest() {
    let block = block_of(&connection());
    let got = digests(&block);
    let golden = [
        (
            "growth_topic",
            "686267bd52963286c55afcb1281aedc165171491a061abeb685a4bfa5794de87",
        ),
        (
            "sentiment",
            "9d0132ef5b8db9e2598944fa298da3ff0c8fa316b9f707cc421766b1818ca7af",
        ),
        (
            "summary",
            "1b307d148a3a4780cadea6c267b84af63ea25bb68ed260c688aa895989356742",
        ),
        (
            "transcript",
            "83ff2118b7542d2be4349fa98751bd0e474a6f9c524088598bd6922542dcd68e",
        ),
        (
            "visit_reason",
            "c83f20eb0508fd54ce4b7d16dae1a6fbc3832d176b41a20a953afb4d6dc37925",
        ),
    ];
    let got: Vec<(&str, &str)> = got.iter().map(|(n, d)| (n.as_str(), d.as_str())).collect();
    assert_eq!(got, golden, "{got:#?}");
}

#[test]
fn reordering_yaml_keys_does_not_change_a_digest() {
    let original = digests(&block_of(&connection()));
    // The same document with every object's keys in reverse order.
    fn reversed(value: &Value) -> Value {
        match value {
            Value::Object(map) => {
                let mut out = serde_json::Map::new();
                for (key, value) in map.iter().rev() {
                    out.insert(key.clone(), reversed(value));
                }
                Value::Object(out)
            }
            Value::Array(items) => Value::Array(items.iter().map(reversed).collect()),
            other => other.clone(),
        }
    }
    let connection = reversed(&connection());
    assert_eq!(digests(&block_of(&connection)), original);
}

#[test]
fn canonical_json_sorts_keys_at_every_level() {
    let a = json!({"b": [{"y": 1, "x": 2}], "a": null});
    assert_eq!(canonical_json(&a), r#"{"a":null,"b":[{"x":2,"y":1}]}"#);
}

#[test]
fn what_changes_the_result_changes_the_digest() {
    let base = digests(&block_of(&connection()));
    let digest_of = |digests: &[(String, String)], name: &str| {
        digests.iter().find(|(n, _)| n == name).unwrap().1.clone()
    };
    // Another model changes every operation.
    let other_model = digests(&block_of(&edited(|c| {
        c["enrich"]["model"]["name"] = json!("gemini-3-flash");
    })));
    for (name, digest) in &base {
        assert_ne!(&digest_of(&other_model, name), digest, "{name}");
    }
    // Another label description changes only that classification.
    let other_label = digests(&block_of(&edited(|c| {
        c["enrich"]["outputs"]["memo_enrichment"]["operations"]["visit_reason"]["labels"][0]["description"] =
            json!("Catalogue questions.");
    })));
    for (name, digest) in &base {
        assert_eq!(
            digest_of(&other_label, name) != *digest,
            name == "visit_reason",
            "{name}"
        );
    }
    // Pricing, rate and budget do not change what a model returns.
    let other_money = digests(&block_of(&edited(|c| {
        c["enrich"]["model"]["pricing"]["output"] = json!(9.0);
        c["enrich"]["rate"]["max_concurrency"] = json!(1);
        c["enrich"]["budget"]["max_tokens"] = json!(1);
    })));
    assert_eq!(other_money, base);
    // An operation's own model overrides the shared one.
    let own_model = digests(&block_of(&edited(|c| {
        c["enrich"]["outputs"]["memo_enrichment"]["operations"]["sentiment"]["model"] =
            json!("gemini-3-flash");
    })));
    for (name, digest) in &base {
        assert_eq!(
            digest_of(&own_model, name) != *digest,
            name == "sentiment",
            "{name}"
        );
    }
    // A diarization flag changes the transcript.
    let no_diarization = digests(&block_of(&edited(|c| {
        c["enrich"]["outputs"]["memo_enrichment"]["operations"]["transcript"]["diarization"] =
            json!(false);
    })));
    assert_ne!(
        digest_of(&no_diarization, "transcript"),
        digest_of(&base, "transcript")
    );
    // The identity of a request, which batch mode names a job's requests by: equal requests share
    // it, and another instruction or another response schema makes another one.
    let request = ModelRequest {
        model: "model".to_owned(),
        parts: vec![ModelPart::Text("input".to_owned())],
        system_instruction: "instruction".to_owned(),
        response_schema: json!({"type": "OBJECT", "properties": {"a": {"type": "STRING"}}}),
        seed: 1,
        max_output_tokens: 8192,
        thinking_budget: 0,
        connection: "connection".to_owned(),
        operation: "operation".to_owned(),
    };
    let key = call_key(&request);
    assert_eq!(key.len(), 32);
    assert_eq!(call_key(&request.clone()), key);
    let mut other_instruction = request.clone();
    other_instruction.system_instruction = "another instruction".to_owned();
    assert_ne!(call_key(&other_instruction), key);
    let mut other_schema = request.clone();
    other_schema.response_schema =
        json!({"type": "OBJECT", "properties": {"b": {"type": "STRING"}}});
    assert_ne!(call_key(&other_schema), key);
}

#[test]
fn the_digest_follows_the_prompt_text_and_the_taxonomy_identity() {
    let block = block_of(&connection());
    let summary = block.outputs[0]
        .operations
        .iter()
        .find(|o| o.name == "summary")
        .unwrap();
    let a = operation_digest(&block.model, summary, Some("one"), None);
    let b = operation_digest(&block.model, summary, Some("two"), None);
    let builtin = operation_digest(&block.model, summary, None, None);
    assert_ne!(a, b);
    assert_ne!(a, builtin);
    assert_eq!(a.len(), 64);
}

#[test]
fn the_output_digest_follows_its_operations() {
    let block = block_of(&connection());
    let base = output_digest(&block, &block.outputs[0], &|_| None, &|_| None);
    let changed = block_of(&edited(|c| {
        c["enrich"]["model"]["name"] = json!("gemini-3-flash");
    }));
    assert_ne!(
        base,
        output_digest(&changed, &changed.outputs[0], &|_| None, &|_| None)
    );
    assert_eq!(base.len(), 64);
}

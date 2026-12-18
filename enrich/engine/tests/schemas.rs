//! The JSON Schemas under `schemas/` accept the example documents and reject what the parsers
//! reject for shape.

mod common;

use common::{STAGE, document, edited_document as edited, yaml_file};
use serde_json::{Value, json};
use std::path::PathBuf;

fn schema(name: &str) -> Value {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../schemas")
        .join(name);
    let text = std::fs::read_to_string(&path)
        .unwrap_or_else(|error| panic!("{}: {error}", path.display()));
    serde_json::from_str(&text).unwrap_or_else(|error| panic!("{}: {error}", path.display()))
}

fn validator(name: &str) -> jsonschema::Validator {
    jsonschema::validator_for(&schema(name))
        .unwrap_or_else(|error| panic!("{name} does not compile: {error}"))
}

#[test]
fn the_enrich_schema_accepts_the_example_block() {
    let validator = validator("enrich.schema.json");
    let pipeline = document();
    let errors: Vec<String> = validator
        .iter_errors(&pipeline["enrich"])
        .map(|e| e.to_string())
        .collect();
    assert!(errors.is_empty(), "{errors:?}");
}

#[test]
fn the_enrich_schema_rejects_an_unknown_key_at_each_level() {
    let validator = validator("enrich.schema.json");
    for pointer in [
        "/enrich/zzz",
        "/enrich/STAGE/zzz",
        "/enrich/STAGE/model/zzz",
        "/enrich/STAGE/audio/zzz",
        "/enrich/STAGE/rate/zzz",
        "/enrich/STAGE/budget/zzz",
        "/enrich/STAGE/input/zzz",
        "/enrich/STAGE/outputs/memo_enrichment/zzz",
        "/enrich/STAGE/outputs/memo_enrichment/operations/transcript/zzz",
    ] {
        let pointer = pointer.replace("STAGE", STAGE);
        let (parent, key) = pointer.rsplit_once('/').unwrap();
        let pipeline = edited(|c| {
            c.pointer_mut(parent).unwrap()[key] = json!(1);
        });
        assert!(!validator.is_valid(&pipeline["enrich"]), "{pointer}");
    }
}

#[test]
fn the_enrich_schema_rejects_a_bad_kind_and_a_bad_operation_name() {
    let validator = validator("enrich.schema.json");
    let pipeline = edited(|c| {
        c["enrich"][STAGE]["outputs"]["memo_enrichment"]["operations"]["sentiment"]["kind"] =
            json!("translation");
    });
    assert!(!validator.is_valid(&pipeline["enrich"]));
    let pipeline = edited(|c| {
        let operations = c["enrich"][STAGE]["outputs"]["memo_enrichment"]["operations"]
            .as_object_mut()
            .unwrap();
        let sentiment = operations.remove("sentiment").unwrap();
        operations.insert("Sentiment".to_owned(), sentiment);
    });
    assert!(!validator.is_valid(&pipeline["enrich"]));
}

#[test]
fn the_taxonomy_schema_accepts_the_example_and_rejects_bad_ones() {
    let validator = validator("enrich-taxonomy.schema.json");
    let example = yaml_file("taxonomies/growth-topic.yaml");
    assert!(validator.is_valid(&example));
    for edit in [
        |v: &mut Value| v["zzz"] = json!(1),
        |v: &mut Value| v["version"] = json!(0),
        |v: &mut Value| v["status"] = json!("final"),
        |v: &mut Value| v["labels"] = json!([]),
        |v: &mut Value| v["labels"][0]["id"] = json!("other"),
        |v: &mut Value| v["api_version"] = json!("enrich/v2"),
    ] {
        let mut value = example.clone();
        edit(&mut value);
        assert!(!validator.is_valid(&value), "{value}");
    }
}

#[test]
fn the_enrich_schema_takes_mode_and_the_token_limits() {
    let validator = validator("enrich.schema.json");
    let pipeline = edited(|c| {
        c["enrich"][STAGE]["mode"] = json!("batch");
        c["enrich"][STAGE]["budget"]["max_input_tokens_per_item"] = json!(200000);
        c["enrich"][STAGE]["budget"]["max_output_tokens_per_item"] = json!(8192);
        c["enrich"][STAGE]["budget"]["max_tokens"] = json!(200000000);
        c["enrich"][STAGE]["budget"]["period"] = json!("day");
        c["enrich"][STAGE]["limits"] = json!({"max_calls_per_run": 500});
    });
    assert!(validator.is_valid(&pipeline["enrich"]));
    let bad = edited(|c| c["enrich"][STAGE]["mode"] = json!("turbo"));
    assert!(!validator.is_valid(&bad["enrich"]));
    let bad = edited(|c| c["enrich"][STAGE]["budget"]["max_tokens"] = json!(0));
    assert!(!validator.is_valid(&bad["enrich"]));
}

#[test]
fn the_enrich_schema_requires_opt_in_for_a_custom_https_origin() {
    let validator = validator("enrich.schema.json");
    let enrich = |endpoint, opt_in| {
        edited(|c| {
            c["enrich"][STAGE]["model"]["endpoint"] = json!(endpoint);
            if opt_in {
                c["enrich"][STAGE]["model"]["allow_custom_endpoint"] = json!(true);
            }
        })["enrich"]
            .clone()
    };
    assert!(validator.is_valid(&enrich(
        "https://us-central1-aiplatform.googleapis.com:443/",
        false
    )));
    assert!(!validator.is_valid(&enrich(
        "https://aiplatform.googleapis.com.proxy.invalid",
        false
    )));
    assert!(validator.is_valid(&enrich("https://proxy.invalid:4443", true)));
}

#[test]
fn the_enrich_schema_takes_the_batch_block_with_batch_mode_only() {
    let validator = validator("enrich.schema.json");
    let ok = edited(|c| {
        c["enrich"][STAGE]["mode"] = json!("batch");
        c["enrich"][STAGE]["batch"] = json!({
            "submit_interval_seconds": 900,
            "poll_interval_seconds": 30,
            "min_items": 500,
            "max_wait_seconds": 7200,
            "max_open_jobs": 3
        });
    });
    assert!(validator.is_valid(&ok["enrich"]));
    let online = edited(|c| c["enrich"][STAGE]["batch"] = json!({"poll_interval_seconds": 30}));
    assert!(
        !validator.is_valid(&online["enrich"]),
        "batch needs mode: batch"
    );
    for (key, value) in [
        ("poll_interval_seconds", 9),
        ("submit_interval_seconds", 59),
        ("min_items", 0),
        ("max_open_jobs", 0),
    ] {
        let bad = edited(|c| {
            c["enrich"][STAGE]["mode"] = json!("batch");
            c["enrich"][STAGE]["batch"] = json!({ key: value });
        });
        assert!(!validator.is_valid(&bad["enrich"]), "{key} = {value}");
    }
    let unknown = edited(|c| {
        c["enrich"][STAGE]["mode"] = json!("batch");
        c["enrich"][STAGE]["batch"] = json!({"zzz": 1});
    });
    assert!(!validator.is_valid(&unknown["enrich"]));
}

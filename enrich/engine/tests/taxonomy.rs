//! The taxonomy document.

mod common;

use common::{found, yaml_file};
use runnel_enrich::{TaxonomyStatus, label_set_digest, parse_taxonomy, parse_taxonomy_yaml};
use serde_json::{Value, json};

fn example() -> Value {
    yaml_file("taxonomies/growth-topic.yaml")
}

fn edited(edit: impl FnOnce(&mut Value)) -> Value {
    let mut value = example();
    edit(&mut value);
    value
}

fn refused(value: &Value) -> Vec<(&'static str, String)> {
    found(&parse_taxonomy(value).expect_err("the document must be refused"))
}

#[test]
fn the_example_parses() {
    let taxonomy = parse_taxonomy(&example()).expect("valid");
    assert_eq!(taxonomy.name, "growth-topic");
    assert_eq!(taxonomy.version, 3);
    assert_eq!(taxonomy.status, TaxonomyStatus::Approved);
    assert_eq!(taxonomy.parent_version, Some(2));
    assert_eq!(taxonomy.labels.len(), 2);
    assert_eq!(taxonomy.labels[0].id, "permit_card");
    assert_eq!(taxonomy.approved.as_ref().unwrap().by, "owner");
    assert_eq!(taxonomy.proposed.as_ref().unwrap().reason, "drift");
    assert_eq!(taxonomy.identity().to_string(), "growth-topic@3");
}

#[test]
fn a_yaml_text_parses_and_a_draft_has_no_approval() {
    let text = "api_version: enrich/v1\nkind: taxonomy\nname: growth-topic\nversion: 4\nstatus: draft\nlabels:\n  - id: a\n    description: A.\n";
    let taxonomy = parse_taxonomy_yaml(text).expect("valid");
    assert_eq!(taxonomy.status, TaxonomyStatus::Draft);
    assert!(taxonomy.approved.is_none());
}

#[test]
fn a_text_that_is_not_yaml_is_refused() {
    let diagnostics = parse_taxonomy_yaml("a: [").expect_err("not YAML");
    assert_eq!(found(&diagnostics), [("ENR-FIELD-INVALID", String::new())]);
    assert_eq!(diagnostics[0].document, "taxonomy");
}

#[test]
fn the_refusals_name_their_pointer() {
    let cases: Vec<(Value, (&str, &str))> = vec![
        (edited(|v| v["zzz"] = json!(1)), ("ENR-UNKNOWN-KEY", "/zzz")),
        (
            edited(|v| v["api_version"] = json!("enrich/v2")),
            ("ENR-FIELD-INVALID", "/api_version"),
        ),
        (
            edited(|v| v["kind"] = json!("source")),
            ("ENR-FIELD-INVALID", "/kind"),
        ),
        (
            edited(|v| v["version"] = json!(0)),
            ("ENR-FIELD-INVALID", "/version"),
        ),
        (
            edited(|v| v["name"] = json!("Growth Topic")),
            ("ENR-FIELD-INVALID", "/name"),
        ),
        (
            edited(|v| v["status"] = json!("final")),
            ("ENR-FIELD-INVALID", "/status"),
        ),
        (
            edited(|v| {
                v.as_object_mut().unwrap().remove("approved");
            }),
            ("ENR-FIELD-REQUIRED", "/approved"),
        ),
        (
            edited(|v| v["approved"]["at"] = json!("tomorrow")),
            ("ENR-FIELD-INVALID", "/approved/at"),
        ),
        (
            edited(|v| v["labels"] = json!([])),
            ("ENR-FIELD-INVALID", "/labels"),
        ),
        (
            edited(|v| v["labels"][0]["id"] = json!("other")),
            ("ENR-LABEL-INVALID", "/labels/0/id"),
        ),
        (
            edited(|v| v["labels"][1]["id"] = json!("permit_card")),
            ("ENR-LABEL-INVALID", "/labels/1/id"),
        ),
        (
            edited(|v| v["labels"][1]["zzz"] = json!(1)),
            ("ENR-UNKNOWN-KEY", "/labels/1/zzz"),
        ),
        (
            edited(|v| v["parent_version"] = json!(3)),
            ("ENR-FIELD-INVALID", "/parent_version"),
        ),
    ];
    for (value, (code, pointer)) in cases {
        assert_eq!(refused(&value), [(code, pointer.to_owned())], "{pointer}");
    }
}

#[test]
fn every_refusal_belongs_to_the_taxonomy_document() {
    let diagnostics = parse_taxonomy(&edited(|v| v["zzz"] = json!(1))).unwrap_err();
    assert_eq!(diagnostics[0].document, "taxonomy");
}

#[test]
fn the_label_set_digest_ignores_order_and_follows_the_content() {
    let taxonomy = parse_taxonomy(&example()).unwrap();
    let mut reversed = taxonomy.labels.clone();
    reversed.reverse();
    assert_eq!(
        label_set_digest(&taxonomy.labels),
        label_set_digest(&reversed)
    );
    let mut edited = taxonomy.labels.clone();
    edited[0].description.push('!');
    assert_ne!(
        label_set_digest(&taxonomy.labels),
        label_set_digest(&edited)
    );
    assert_eq!(label_set_digest(&taxonomy.labels).len(), 64);
}

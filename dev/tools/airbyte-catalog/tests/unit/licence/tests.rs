use super::*;

/// Registry entries as the registry publishes them, one for each licence case. The names are
/// fictional; the fields are the ones the tool reads.
const LICENCE_CASES: &str = include_str!("../../fixtures/registry-licences.json");

#[test]
fn only_an_entry_that_states_the_mit_licence_stays_in_the_catalog() {
    let mut registry: Value = serde_json::from_str(LICENCE_CASES).unwrap();
    let refused = keep_mit(&mut registry);
    let kept: Vec<&str> = registry["sources"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| row["dockerRepository"].as_str().unwrap())
        .collect();
    assert_eq!(kept, vec!["airbyte/source-mit-example"]);
    assert!(registry["destinations"].as_array().unwrap().is_empty());
    assert_eq!(refused.len(), 4);
}

#[test]
fn a_refusal_names_the_connector_and_its_licence() {
    let mut registry: Value = serde_json::from_str(LICENCE_CASES).unwrap();
    let refused = keep_mit(&mut registry);
    let message = |name: &str| {
        refused
            .iter()
            .find(|message| message.contains(name))
            .unwrap_or_else(|| panic!("no refusal names {name}"))
            .as_str()
    };
    assert!(message("source-elv2-example").contains("its licence is ELv2, not MIT"));
    assert!(message("source-enterprise-example").contains("its licence is enterprise, not MIT"));
    assert!(message("source-unlicensed-example").contains("states no licence"));
    assert!(message("destination-enterprise-example").contains("not MIT"));
}

#[test]
fn the_licence_check_has_no_override() {
    assert!(refusal("source-x", Some("MIT")).is_none());
    for licence in [Some("ELv2"), Some("enterprise"), Some(""), None] {
        assert!(refusal("source-x", licence).is_some(), "{licence:?}");
    }
}

use super::*;
use serde_json::json;

#[test]
fn a_mapping_value_may_extend_a_list_with_a_conditional_expression() {
    let components = json!({"name":"report","dimensions":["country"]});
    let values = components.as_object().unwrap();
    let (slice, config, secrets) = (Map::new(), Map::new(), BTreeSet::new());
    let template = "{{ components_values['dimensions'] + (['date'] if 'date' not in components_values['dimensions'] else []) + ['site_url', 'search_type'] }}";
    assert_eq!(
        parameter_mapping_value(template, values, &slice, &config, &secrets),
        Some(json!(["country", "date", "site_url", "search_type"]))
    );
    let with_date = json!({"dimensions":["date"]});
    assert_eq!(
        parameter_mapping_value(
            template,
            with_date.as_object().unwrap(),
            &slice,
            &config,
            &secrets
        ),
        Some(json!(["date", "site_url", "search_type"]))
    );
}

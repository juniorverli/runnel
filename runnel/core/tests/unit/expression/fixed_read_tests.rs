//! Which `response` reads a cursor template makes, as `Template::fixed_response_paths` reports
//! them: object-key paths only, or `None`.
use super::*;

fn keys(paths: &[&[&str]]) -> Option<Vec<Vec<String>>> {
    Some(
        paths
            .iter()
            .map(|path| path.iter().map(|key| (*key).to_owned()).collect())
            .collect(),
    )
}

#[test]
fn a_cursor_reads_fixed_response_keys_or_refuses_the_read() {
    for (template, expected) in [
        ("{{ config['a'] }}", keys(&[])),
        ("{{ last_record['id'] }}", keys(&[])),
        ("{{ response.get('next', '') }}", keys(&[&["next"]])),
        ("{{ response['meta']['next'] }}", keys(&[&["meta", "next"]])),
        ("{{ response['next'] is defined }}", keys(&[&["next"]])),
        // A bare `response` is the whole document, which no probe holds.
        ("{{ response }}", None),
        ("{{ response['items'][0] }}", None),
        ("{{ response['items'][-1] }}", None),
    ] {
        let parsed = Template::parse_page(template).unwrap_or_else(|_| panic!("{template}"));
        assert_eq!(parsed.fixed_response_paths(), expected, "{template}");
    }
}

#[test]
fn an_engine_template_that_names_response_is_refused() {
    let parsed = Template::parse_response_predicate("{{ response.items() | length > 0 }}")
        .unwrap_or_else(|_| panic!("engine template"));
    assert!(parsed.uses_engine());
    assert_eq!(parsed.fixed_response_paths(), None);
}

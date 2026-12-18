use super::*;
use serde_json::json;

fn cursor(value: &str, stop: Option<&str>) -> Pagination {
    Pagination {
        size: None,
        size_option: None,
        strategy: Strategy::Cursor {
            value: Template::parse_page_value(value).unwrap(),
            stop: stop.map(|stop| Template::parse_page(stop).unwrap()),
            parameters: json!({}),
            token: TokenOption::Unsent,
        },
        reduction: None,
    }
}

fn keys(paths: &[&[&str]]) -> Option<ProbeSet> {
    Some(ProbeSet::new(
        paths
            .iter()
            .map(|path| path.iter().map(|key| (*key).to_owned()).collect())
            .collect(),
    ))
}

#[test]
fn a_paginator_probes_the_response_paths_its_cursor_reads() {
    let increment = Pagination {
        size: None,
        size_option: None,
        strategy: Strategy::Increment {
            start: 0,
            offset: false,
            first: false,
            token: None,
            stop: None,
        },
        reduction: None,
    };
    assert_eq!(increment.response_probe_paths(), keys(&[]));
    assert_eq!(
        cursor("{{ last_record['id'] }}", None).response_probe_paths(),
        keys(&[])
    );
    assert_eq!(
        cursor("{{ response.get('next', '') }}", None).response_probe_paths(),
        keys(&[&["next"]])
    );
    assert_eq!(
        cursor(
            "{{ response.get('next', '') }}",
            Some("{{ response['meta']['done'] }}")
        )
        .response_probe_paths(),
        keys(&[&["meta", "done"], &["next"]])
    );
    assert_eq!(cursor("{{ response }}", None).response_probe_paths(), None);
    assert_eq!(
        cursor("{{ response['items'][0] }}", None).response_probe_paths(),
        None
    );
}

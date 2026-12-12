use super::join_request_path;

fn joined(base: &str, path: &str) -> String {
    join_request_path(&url::Url::parse(base).unwrap(), path)
        .unwrap()
        .to_string()
}

#[test]
fn a_base_path_survives_with_or_without_a_trailing_slash_and_a_leading_slash() {
    for base in ["https://h.example/api/v1", "https://h.example/api/v1/"] {
        for path in ["items", "/items"] {
            assert_eq!(joined(base, path), "https://h.example/api/v1/items");
        }
    }
}

#[test]
fn a_host_only_base_and_nested_or_queried_paths_join_as_the_cdk_does() {
    assert_eq!(
        joined("https://h.example", "items"),
        "https://h.example/items"
    );
    assert_eq!(
        joined("https://h.example/", "/items"),
        "https://h.example/items"
    );
    assert_eq!(
        joined("https://h.example/api", "a/b?x=1"),
        "https://h.example/api/a/b?x=1"
    );
}

#[test]
fn a_path_cannot_leave_the_base_origin_by_being_an_absolute_url() {
    let url = joined("https://h.example/api", "//evil.example/x");
    assert!(url.starts_with("https://h.example/"), "{url}");
    assert_eq!(url::Url::parse(&url).unwrap().host_str(), Some("h.example"));
}

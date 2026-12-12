use super::violation;

#[test]
fn preserves_valid_general_bucket_names_without_extra_dns_restrictions() {
    for name in [
        "abc",
        "my-travel-maps",
        "0f75d593-8e7b-4418-a5ba-cb2970f0b91e",
        "test.example.com",
        "data_archive",
        "a_b",
        "a..b",
        "a-.b",
        "a.-b",
        "1.2.3",
        "1.2.3.4.5",
        "256.1.2.3",
        "123",
        "my-goog-bucket",
    ] {
        assert_eq!(violation(name), None, "{name}");
    }
    for name in [
        "a".repeat(63),
        format!("{}.b", "a".repeat(63)),
        format!(
            "{}.{}.{}.{}",
            "a".repeat(63),
            "b".repeat(63),
            "c".repeat(63),
            "d".repeat(30)
        ),
    ] {
        assert_eq!(violation(&name), None, "length {}", name.len());
    }
}

#[test]
fn rejects_invalid_syntax_boundaries_and_published_reserved_patterns() {
    for name in [
        "",
        "ab",
        "My-Travel-Maps",
        "test bucket",
        " data",
        "data ",
        "gs://data",
        "data/path",
        "data\\path",
        "data?query",
        "data\n",
        "data\0",
        "dátá",
        "-data",
        "data-",
        "_data",
        "data_",
        ".data",
        "data.",
        "192.168.5.4",
        "0.0.0.0",
        "255.255.255.255",
        "192.168.005.004",
        "goog-data",
        "my_google_bucket",
        "my-g00gle-data",
    ] {
        assert!(violation(name).is_some(), "{name:?}");
    }
    for name in [
        "a".repeat(64),
        format!("{}.b", "a".repeat(64)),
        format!(
            "{}.{}.{}.{}",
            "a".repeat(63),
            "b".repeat(63),
            "c".repeat(63),
            "d".repeat(31)
        ),
    ] {
        assert!(violation(&name).is_some(), "length {}", name.len());
    }
}

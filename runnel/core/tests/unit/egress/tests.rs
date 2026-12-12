use super::*;
use serde_json::json;

#[test]
fn egress_accepts_the_documented_host_forms() {
    for (text, expected) in [
        ("example.com", "example.com"),
        ("Example.COM", "example.com"),
        ("a.b-c.example.com", "a.b-c.example.com"),
        ("10.0.0.5", "10.0.0.5"),
        ("::1", "::1"),
        ("2001:db8::1", "2001:db8::1"),
        ("2001:0DB8:0000::0001", "2001:db8::1"),
        ("localhost", "localhost"),
    ] {
        assert_eq!(parse_egress_host(text).as_deref(), Some(expected), "{text}");
    }
}

#[test]
fn egress_refuses_every_other_form() {
    let label_63 = format!("{}.example.com", "a".repeat(63));
    let label_64 = format!("{}.example.com", "a".repeat(64));
    let name_253 = format!(
        "{}.{}.{}.{}",
        "a".repeat(63),
        "b".repeat(63),
        "c".repeat(63),
        "d".repeat(61)
    );
    let name_254 = format!(
        "{}.{}.{}.{}",
        "a".repeat(63),
        "b".repeat(63),
        "c".repeat(63),
        "d".repeat(62)
    );
    assert_eq!(
        parse_egress_host(&label_63).as_deref(),
        Some(label_63.as_str())
    );
    assert_eq!(
        parse_egress_host(&name_253).as_deref(),
        Some(name_253.as_str())
    );
    assert!(parse_egress_host(&label_64).is_none());
    assert!(parse_egress_host(&name_254).is_none());
    for text in [
        "",
        "https://example.com",
        "example.com:8080",
        "example.com/x",
        "*.example.com",
        "user@example.com",
        "-a.example.com",
        "a-.example.com",
        "a..b",
        "exa mple.com",
        " example.com",
        "example.com ",
        "example.com.",
        "münchen.example",
        "[::1]",
        "fe80::1%eth0",
        "300.1.1.1",
        "1.2.3",
    ] {
        assert!(
            parse_egress_host(text).is_none(),
            "{text:?} must be refused"
        );
    }
}

#[test]
fn the_connection_list_is_normalized_and_bounded() {
    assert_eq!(connection_egress_allow_hosts(&json!({})), Ok(vec![]));
    assert_eq!(
        connection_egress_allow_hosts(
            &json!({"network": {"allow_hosts": ["B.example.com", "b.example.com"]}})
        ),
        Ok(vec!["b.example.com".to_owned()])
    );
    let sixteen: Vec<String> = (0..16).map(|n| format!("h{n}.example.com")).collect();
    assert_eq!(
        connection_egress_allow_hosts(&json!({"network": {"allow_hosts": sixteen}}))
            .map(|hosts| hosts.len()),
        Ok(16)
    );
    let seventeen: Vec<String> = (0..17).map(|n| format!("h{n}.example.com")).collect();
    for refused in [
        json!(seventeen),
        json!("example.com"),
        json!([7]),
        json!(["https://x"]),
    ] {
        assert_eq!(
            connection_egress_allow_hosts(&json!({"network": {"allow_hosts": refused.clone()}})),
            Err(()),
            "{refused}"
        );
    }
}

#[test]
fn the_validator_reports_each_bad_shape_at_its_path() {
    let report = |value: Value| {
        let mut errors = Vec::new();
        validate_egress_allow_hosts(&json!({"network": {"allow_hosts": value}}), &mut errors);
        errors
            .iter()
            .map(|error| (error.code, error.document, error.path.clone()))
            .collect::<Vec<_>>()
    };
    let mut none = Vec::new();
    validate_egress_allow_hosts(&json!({}), &mut none);
    assert!(none.is_empty());
    assert!(report(json!(["intranet.example.com"])).is_empty());
    assert_eq!(
        report(json!(["intranet.example.com", "https://x"])),
        [(INVALID, "connection", "/network/allow_hosts/1".to_owned())]
    );
    assert_eq!(
        report(json!("example.com")),
        [(INVALID, "connection", "/network/allow_hosts".to_owned())]
    );
    let seventeen: Vec<String> = (0..17).map(|n| format!("h{n}.example.com")).collect();
    assert_eq!(
        report(json!(seventeen)),
        [(INVALID, "connection", "/network/allow_hosts".to_owned())]
    );
}

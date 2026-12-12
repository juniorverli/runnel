use super::*;
use serde_json::json;
use std::net::Ipv6Addr;

#[cfg(windows)]
const ABSOLUTE_CA_FILE: &str = r"C:\certs\private.pem";
#[cfg(not(windows))]
const ABSOLUTE_CA_FILE: &str = "/etc/ca/private.pem";

/// The IPv6 form an entry normalizes to.
fn v6(text: &str) -> String {
    text.parse::<Ipv6Addr>().unwrap().to_string()
}

fn url(text: &str) -> url::Url {
    url::Url::parse(text).unwrap()
}

fn hosts(entries: &[&str]) -> InsecureHttpHosts {
    InsecureHttpHosts::parse(entries.iter().copied()).unwrap()
}

#[test]
fn the_default_allows_no_plain_http_and_never_restricts_https() {
    let none = InsecureHttpHosts::none();
    assert!(none.is_empty());
    assert!(!none.permits(&url("http://assets.example.internal/api")));
    assert!(none.permits(&url("https://assets.example.internal/api")));
    assert!(!none.permits(&url("ftp://assets.example.internal/")));
}

#[test]
fn an_entry_allows_exactly_its_host_and_port() {
    let list = hosts(&["Assets.Example.Internal", "10.0.0.5:8080", "[::1]:9000"]);
    assert!(list.permits(&url("http://assets.example.internal/a")));
    assert!(list.permits(&url("http://assets.example.internal:8000/a")));
    assert!(!list.permits(&url("http://api.assets.example.internal/a")));
    assert!(!list.permits(&url("http://assets.example.internal.evil.net/a")));
    assert!(list.permits(&url("http://10.0.0.5:8080/a")));
    assert!(!list.permits(&url("http://10.0.0.5/a")));
    assert!(!list.permits(&url("http://10.0.0.5:8081/a")));
    assert!(list.permits(&url("http://[::1]:9000/a")));
    assert!(!list.permits(&url("http://[::1]:9001/a")));
    assert!(!list.permits(&url("http://[::2]:9000/a")));
}

#[test]
fn a_trailing_dot_url_host_does_not_match_a_listed_host() {
    let list = hosts(&["assets.example.internal", "10.0.0.5"]);
    assert!(list.permits(&url("http://assets.example.internal/a")));
    assert!(!list.permits(&url("http://assets.example.internal./a")));
    assert!(!list.permits(&url("http://ASSETS.example.internal.:80/a")));
    // An entry cannot be written with the dot either.
    assert!(InsecureHttpHosts::parse(["assets.example.internal."]).is_err());
}

#[test]
fn entries_are_normalized_sorted_and_deduplicated() {
    let list = hosts(&[
        "B.example.com",
        "b.example.com",
        "10.0.0.5:80",
        "[::1]:9000",
    ]);
    assert_eq!(
        list.entries(),
        ["10.0.0.5:80", "[::1]:9000", "b.example.com"]
    );
    assert_eq!(hosts(&["::1"]).entries(), [v6("::1")]);
    assert_eq!(hosts(&["[::1]"]).entries(), [v6("::1")]);
}

#[test]
fn every_other_entry_form_is_refused() {
    for text in [
        "",
        "http://assets.example.internal",
        "https://assets.example.internal",
        "assets.example.internal/api",
        "*.example.com",
        "assets.example.internal:",
        "assets.example.internal:0",
        "assets.example.internal:65536",
        "assets.example.internal:+80",
        "assets.example.internal:8 0",
        "assets.example.internal:80:80x",
        "[assets.example.internal]:80",
        "[::1",
        "::1]:80",
        "user@assets.example",
        " assets.example.internal",
        "fe80::1%eth0",
        "1.2.3",
    ] {
        assert!(InsecureHttpHosts::parse([text]).is_err(), "{text:?}");
    }
    let seventeen: Vec<String> = (0..17).map(|n| format!("h{n}.example.com")).collect();
    assert!(InsecureHttpHosts::parse(seventeen.iter().map(String::as_str)).is_err());
    let sixteen: Vec<String> = (0..16).map(|n| format!("h{n}.example.com")).collect();
    assert!(InsecureHttpHosts::parse(sixteen.iter().map(String::as_str)).is_ok());
}

#[test]
fn only_an_empty_tail_or_a_port_may_follow_a_bracketed_address() {
    for text in [
        "[::1]80",
        "[::1]junk",
        "[::1]:",
        "[::1]:0",
        "[::1]:65536",
        "[::1]x:80",
    ] {
        assert!(InsecureHttpHosts::parse([text]).is_err(), "{text:?}");
    }
    assert_eq!(hosts(&["[::1]"]).entries(), [v6("::1")]);
    assert_eq!(hosts(&["[::1]:80"]).entries(), ["[::1]:80"]);
}

#[test]
fn the_pre_load_read_reports_the_digest_of_the_bytes_the_settings_came_from() {
    let root = std::env::temp_dir().join(format!("runnel-transport-digest-{}", std::process::id()));
    std::fs::create_dir_all(&root).unwrap();
    let path = root.join("connection.json");
    let bytes =
        br#"{"source": {"manifest": "assets", "network": {"insecure_http_hosts": ["assets.example.internal"]}}}"#;
    std::fs::write(&path, bytes).unwrap();
    let settings = read_connection_transport(Some(&path));
    let _ = std::fs::remove_dir_all(&root);
    assert_eq!(
        settings.insecure_http_hosts.entries(),
        ["assets.example.internal"]
    );
    assert_eq!(
        settings.connection_sha256,
        Some(crate::digest::sha256_hex(bytes))
    );
    assert_eq!(
        read_connection_transport(Some(&root.join("missing.json"))).connection_sha256,
        None
    );
}

#[test]
fn a_cloud_metadata_name_or_address_is_not_a_valid_entry() {
    for text in [
        "metadata.google.internal",
        "Metadata.Google.Internal",
        "metadata",
        "instance-data",
        "instance-data.ec2.internal",
        "metadata.google.internal:80",
        "169.254.169.254",
        "169.254.169.254:80",
        "169.254.170.2",
        "fd00:ec2::254",
        "[fd00:ec2::254]:80",
        "::ffff:169.254.169.254",
    ] {
        assert!(InsecureHttpHosts::parse([text]).is_err(), "{text:?}");
    }
    let mut errors = Vec::new();
    validate_insecure_http_hosts(
        &json!({"network": {"insecure_http_hosts": ["assets.example.internal", "169.254.169.254"]}}),
        &mut errors,
    );
    assert_eq!(errors.len(), 1);
    assert_eq!(errors[0].code, HOSTS_INVALID);
    assert_eq!(errors[0].path, "/network/insecure_http_hosts/1");
}

#[test]
fn the_connection_field_is_read_with_its_strict_default() {
    assert_eq!(
        InsecureHttpHosts::from_connection(&json!({})),
        Ok(InsecureHttpHosts::none())
    );
    assert_eq!(
        InsecureHttpHosts::from_connection(
            &json!({"network": {"insecure_http_hosts": ["a.example"]}})
        )
        .map(|list| list.entries()),
        Ok(vec!["a.example".to_owned()])
    );
    for bad in [json!("a.example"), json!([7]), json!(["https://a.example"])] {
        assert_eq!(
            InsecureHttpHosts::from_connection(&json!({"network": {"insecure_http_hosts": bad}})),
            Err(())
        );
    }
    // A bad field gives the strict default, and the other fields still apply.
    let settings = TransportSettings::from_connection(&json!({
        "network": {
            "insecure_http_hosts": "a.example",
            "allow_hosts": ["10.0.0.5"],
            "extra_ca_file": ABSOLUTE_CA_FILE
        }
    }));
    assert!(settings.insecure_http_hosts.is_empty());
    assert_eq!(settings.egress_allow_hosts, ["10.0.0.5"]);
    assert_eq!(
        settings.extra_ca_file,
        Some(PathBuf::from(ABSOLUTE_CA_FILE))
    );
    let relative =
        TransportSettings::from_connection(&json!({"network": {"extra_ca_file": "ca.pem"}}));
    assert_eq!(relative.extra_ca_file, None);
}

#[test]
fn the_validators_report_each_bad_shape_at_its_path() {
    let hosts_report = |value: Value| {
        let mut errors = Vec::new();
        validate_insecure_http_hosts(
            &json!({"network": {"insecure_http_hosts": value}}),
            &mut errors,
        );
        errors
            .iter()
            .map(|error| (error.code, error.document, error.path.clone()))
            .collect::<Vec<_>>()
    };
    assert!(hosts_report(json!(["assets.example.internal", "10.0.0.5:8080"])).is_empty());
    assert_eq!(
        hosts_report(json!(["assets.example.internal", "http://x"])),
        [(
            HOSTS_INVALID,
            "connection",
            "/network/insecure_http_hosts/1".to_owned()
        )]
    );
    assert_eq!(
        hosts_report(json!("assets.example.internal")),
        [(
            HOSTS_INVALID,
            "connection",
            "/network/insecure_http_hosts".to_owned()
        )]
    );
    let mut none = Vec::new();
    validate_insecure_http_hosts(&json!({}), &mut none);
    validate_extra_ca_file(&json!({}), &mut none);
    assert!(none.is_empty());
    for bad in [json!("ca.pem"), json!(""), json!(7), json!("/a\nb")] {
        let mut errors = Vec::new();
        validate_extra_ca_file(&json!({"network": {"extra_ca_file": bad}}), &mut errors);
        assert_eq!(errors.len(), 1, "{bad}");
        assert_eq!(errors[0].code, CA_INVALID);
    }
    let mut ok = Vec::new();
    validate_extra_ca_file(
        &json!({"network": {"extra_ca_file": ABSOLUTE_CA_FILE}}),
        &mut ok,
    );
    assert!(ok.is_empty());
}

#[cfg(windows)]
#[test]
fn ca_file_on_windows_requires_a_drive_root_or_unc_share() {
    assert!(valid_ca_path(r"\\server\share\certs\private.pem"));
    assert!(!valid_ca_path(r"C:certs\private.pem"));
    assert!(!valid_ca_path(r"\certs\private.pem"));
}

fn manifest(url_base: &str) -> Value {
    json!({
        "type": "DeclarativeSource",
        "spec": {"connection_specification": {"$schema": "http://json-schema.org/draft-07/schema#"}},
        "streams": [{
            "retriever": {"requester": {"url_base": url_base, "path": "items"}},
            "schema_loader": {"schema": {"$schema": "http://json-schema.org/draft-07/schema#"}}
        }]
    })
}

fn refused(source: &Value, connection: &Value) -> Vec<String> {
    let mut errors = Vec::new();
    validate_insecure_http_urls(source, connection, &mut errors);
    assert!(errors.iter().all(|error| error.code == NOT_LISTED));
    errors.into_iter().map(|error| error.path).collect()
}

#[test]
fn a_plain_http_url_for_an_unlisted_host_is_refused_at_its_path() {
    assert_eq!(
        refused(&manifest("http://assets.example.internal/api"), &json!({})),
        ["/streams/0/retriever/requester/url_base"]
    );
    let listed = json!({"network": {"insecure_http_hosts": ["assets.example.internal"]}});
    assert!(refused(&manifest("http://assets.example.internal/api"), &listed).is_empty());
    assert_eq!(
        refused(&manifest("http://other.internal/api"), &listed),
        ["/streams/0/retriever/requester/url_base"]
    );
    // HTTPS is never touched, and the JSON Schema URI of a spec or schema is data.
    assert!(refused(&manifest("https://assets.example.internal/api"), &json!({})).is_empty());
}

#[test]
fn a_field_named_url_in_a_body_or_a_parameter_is_data_not_a_request_url() {
    let mut source = manifest("https://assets.example.internal/api");
    source["streams"][0]["retriever"]["requester"]["request_body_json"] =
        json!({"url": "http://callback.example/hook"});
    source["streams"][0]["retriever"]["requester"]["request_parameters"] =
        json!({"url": "http://callback.example/hook"});
    assert!(refused(&source, &json!({})).is_empty());
}

#[test]
fn a_templated_url_is_checked_through_the_connection_config() {
    let source = manifest("{{ config['base_url'] }}/api");
    let connection = |base: &str, hosts: Value| json!({"config": {"base_url": base}, "network": {"insecure_http_hosts": hosts}});
    assert!(
        refused(
            &source,
            &connection("https://assets.example.internal", json!([]))
        )
        .is_empty()
    );
    assert_eq!(
        refused(
            &source,
            &connection("http://assets.example.internal", json!([]))
        ),
        ["/streams/0/retriever/requester/url_base"]
    );
    assert!(
        refused(
            &source,
            &connection(
                "http://assets.example.internal",
                json!(["assets.example.internal"])
            )
        )
        .is_empty()
    );
    // A URL that only a request can render is left to the request-time check.
    let partition = manifest("{{ stream_partition['base'] }}/api");
    assert!(refused(&partition, &json!({})).is_empty());
}

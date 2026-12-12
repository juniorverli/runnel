use super::*;

#[test]
fn an_origin_entry_is_a_bare_https_origin() {
    assert_eq!(
        parse_origin("https://files.example.com").as_deref(),
        Some("https://files.example.com")
    );
    assert_eq!(
        parse_origin("https://files.example.com/").as_deref(),
        Some("https://files.example.com")
    );
    assert_eq!(
        parse_origin("https://files.example.com:8443").as_deref(),
        Some("https://files.example.com:8443")
    );
    // The default port is the same origin.
    assert_eq!(
        parse_origin("https://files.example.com:443").as_deref(),
        Some("https://files.example.com")
    );
    for refused in [
        "http://files.example.com",
        "https://files.example.com/path",
        "https://files.example.com/?x=1",
        "https://user:pw@files.example.com",
        "https://files.example.com/#frag",
        "files.example.com",
        "",
    ] {
        assert!(parse_origin(refused).is_none(), "{refused}");
    }
}

#[test]
fn credential_names_are_recognized() {
    for name in [
        "Authorization",
        "x-api-key",
        "X-Auth-Token",
        "Cookie",
        "api_key",
    ] {
        assert!(credential_name(name), "{name}");
    }
    for name in ["x-download-mode", "accept", "user-agent", "x-profile-id"] {
        assert!(!credential_name(name), "{name}");
    }
}

#[test]
fn a_bare_host_url_names_its_origin_but_a_templated_host_does_not() {
    for (url, origin) in [
        ("https://api.example.com", Some("https://api.example.com")),
        (
            "https://api.example.com/v1/{{ x }}",
            Some("https://api.example.com"),
        ),
        (
            "https://api.example.com:8443/files",
            Some("https://api.example.com:8443"),
        ),
        ("{{ download_target }}", None),
        ("https://{{ config['host'] }}/files", None),
        (
            "http://api.example.com/files",
            Some("http://api.example.com"),
        ),
        ("ftp://api.example.com/files", None),
    ] {
        assert_eq!(configured_origin(url).as_deref(), origin, "{url}");
    }
}

#[test]
fn a_credentialed_download_stays_at_a_trusted_origin() {
    let policy = DownloadOrigins {
        credentialed: true,
        configured: Some("https://api.example.com".into()),
        extra: vec!["https://files.example.com".into()],
    };
    assert!(policy.check("https://api.example.com/a/b?c=1").is_ok());
    assert!(policy.check("https://files.example.com/x").is_ok());
    for refused in [
        "https://evil.example.net/x",
        "https://api.example.com:8443/x",
        "https://api.example.com.evil.net/x",
        "http://api.example.com/x",
    ] {
        assert_eq!(
            policy.check(refused),
            Err(ExecutionError::DownloadOriginRefused),
            "{refused}"
        );
    }
}

#[test]
fn a_download_without_credentials_may_go_anywhere_safe() {
    let policy = DownloadOrigins {
        credentialed: false,
        configured: None,
        extra: Vec::new(),
    };
    assert!(
        policy
            .check("https://bucket.s3.example.com/f?sig=1")
            .is_ok()
    );
}

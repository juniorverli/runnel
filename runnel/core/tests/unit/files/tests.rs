use super::*;
use serde_json::json;

fn files() -> Value {
    json!({
        "allowed_origins": ["https://media.example.com"],
        "content_types": ["audio/ogg", "audio/mpeg"],
        "max_file_bytes": 268_435_456_u64,
        "max_run_bytes": 4_294_967_296_u64,
        "max_files_per_run": 2000,
        "concurrency": 2,
        "upload_chunk_bytes": 4_194_304,
        "timeouts": {"first_byte_seconds": 30, "idle_seconds": 30, "file_seconds": 300}
    })
}

fn uploader() -> Value {
    json!({
        "type": "FileUploader",
        "requester": {"type": "HttpRequester", "url_base": "{{ download_target }}", "http_method": "GET"},
        "download_target_extractor": {"type": "DpathExtractor", "field_path": ["memoUris", "S", "memoUri"]},
        "filename_extractor": "{{ record.surveyId }}/{{ record.id }}.opus"
    })
}

fn codes(result: Result<impl std::fmt::Debug, Vec<Diagnostic>>) -> Vec<(&'static str, String)> {
    result
        .expect_err("a refusal")
        .into_iter()
        .map(|d| (d.code, d.path))
        .collect()
}

#[test]
fn the_design_files_block_parses_and_defaults_fill_the_rest() {
    let config = FilesConfig::parse(&files(), "/streams/0/files").unwrap();
    assert_eq!(config.allowed_origins, ["https://media.example.com"]);
    assert_eq!(config.concurrency, 2);
    assert_eq!(config.timeouts.file_seconds, 300);
    let mut minimal = files();
    for key in ["concurrency", "upload_chunk_bytes", "timeouts"] {
        minimal.as_object_mut().unwrap().remove(key);
    }
    let defaulted = FilesConfig::parse(&minimal, "/streams/0/files").unwrap();
    assert_eq!(defaulted, config);
}

#[test]
fn a_files_block_names_each_violation_at_its_field() {
    let mut bad = files();
    bad["allowed_origins"] = json!(["http://media.example.com", "https://h.example.com/path"]);
    bad["content_types"] = json!(["audio/*"]);
    bad["max_file_bytes"] = json!(0);
    bad["upload_chunk_bytes"] = json!(300_000);
    bad["concurrency"] = json!(17);
    bad["timeouts"] = json!({"file_seconds": 10, "idle_seconds": 30});
    bad["extra"] = json!(1);
    let found = codes(FilesConfig::parse(&bad, "/streams/0/files"));
    let paths: Vec<&str> = found.iter().map(|(_, path)| path.as_str()).collect();
    for expected in [
        "/streams/0/files/allowed_origins/0",
        "/streams/0/files/allowed_origins/1",
        "/streams/0/files/content_types/0",
        "/streams/0/files/max_file_bytes",
        "/streams/0/files/upload_chunk_bytes",
        "/streams/0/files/concurrency",
        "/streams/0/files/timeouts/file_seconds",
        "/streams/0/files/extra",
    ] {
        assert!(
            paths.contains(&expected),
            "{expected} missing from {paths:?}"
        );
    }
    assert!(found.iter().all(|(code, _)| *code == CODE_CONFIG));
}

#[test]
fn required_fields_and_cross_field_rules_hold() {
    for key in [
        "allowed_origins",
        "content_types",
        "max_file_bytes",
        "max_run_bytes",
        "max_files_per_run",
    ] {
        let mut bad = files();
        bad.as_object_mut().unwrap().remove(key);
        assert!(FilesConfig::parse(&bad, "/f").is_err(), "{key} is required");
    }
    let mut bad = files();
    bad["max_file_bytes"] = json!(8_589_934_592_u64);
    assert!(
        FilesConfig::parse(&bad, "/f").is_err(),
        "a file may not exceed the run cap"
    );
    assert!(FilesConfig::parse(&json!([]), "/f").is_err());
    let mut repeated = files();
    repeated["content_types"] = json!(["audio/ogg", "audio/ogg"]);
    assert!(FilesConfig::parse(&repeated, "/f").is_err());
}

#[test]
fn the_design_uploader_parses() {
    let parsed = FileUploader::parse(&uploader(), "/streams/0/file_uploader").unwrap();
    assert_eq!(
        parsed.download_target_path,
        Some(vec![
            "memoUris".to_owned(),
            "S".to_owned(),
            "memoUri".to_owned()
        ])
    );
    assert_eq!(parsed.url_template, None);
    assert!(!parsed.authenticated());
    let mut with_auth = uploader();
    with_auth["requester"]["authenticator"] =
        json!({"type": "BearerAuthenticator", "api_token": "{{ config['t'] }}"});
    assert!(
        FileUploader::parse(&with_auth, "/u")
            .unwrap()
            .authenticated()
    );
}

/// A requester that builds the URL from the record: a template, with parameters and headers.
fn templated() -> Value {
    json!({
        "type": "FileUploader",
        "requester": {
            "type": "HttpRequester",
            "url_base": "https://media.example.com/files/{{ record.id }}.opus",
            "http_method": "GET",
            "request_parameters": {"tenant": "{{ config['tenant'] }}", "fmt": "opus"},
            "request_headers": {"X-Tenant": "{{ config['tenant'] }}"}
        },
        "filename_extractor": "{{ record.id }}.opus"
    })
}

#[test]
fn a_templated_url_parses_with_its_parameters_and_headers() {
    let parsed = FileUploader::parse(&templated(), "/u").unwrap();
    assert_eq!(parsed.download_target_path, None);
    assert_eq!(
        parsed.url_template.as_deref(),
        Some("https://media.example.com/files/{{ record.id }}.opus")
    );
    assert_eq!(parsed.parameters.len(), 2);
    assert_eq!(parsed.headers["X-Tenant"], "{{ config['tenant'] }}");
    assert!(!parsed.authenticated());
}

#[test]
fn a_templated_url_is_refused_unless_its_host_is_literal_and_it_reads_the_record() {
    let edit = |url: &str| {
        let mut value = templated();
        value["requester"]["url_base"] = json!(url);
        codes(FileUploader::parse(&value, "/u"))
    };
    for url in [
        "https://{{ record.host }}/a.opus",
        "https://media.example.com{{ record.path }}",
        "https://user@media.example.com/{{ record.id }}",
        "https://*.example.com/{{ record.id }}",
        "ftp://media.example.com/{{ record.id }}",
        "https://media.example.com/fixed.opus",
    ] {
        assert_eq!(
            edit(url),
            [(CODE_UPLOADER, "/u/requester/url_base".to_owned())],
            "{url}"
        );
    }
}

#[test]
fn a_request_value_reads_only_record_and_config_and_no_secret() {
    let edit = |field: &str, value: Value| {
        let mut file = templated();
        file["requester"][field] = value;
        codes(FileUploader::parse(&file, "/u"))
    };
    assert_eq!(
        edit("request_parameters", json!({"k": "{{ stream_slice.id }}"})),
        [(
            CODE_UPLOADER,
            "/u/requester/request_parameters/k".to_owned()
        )]
    );
    assert_eq!(
        edit(
            "request_headers",
            json!({"X-Key": "{{ config['api_token'] }}"})
        ),
        [(
            CODE_UPLOADER,
            "/u/requester/request_headers/X-Key".to_owned()
        )]
    );
    assert_eq!(
        edit("request_headers", json!({"Authorization": "Bearer x"})),
        [(
            CODE_UPLOADER,
            "/u/requester/request_headers/Authorization".to_owned()
        )]
    );
    assert_eq!(
        edit("request_headers", json!({"Bad Name": "x"})),
        [(
            CODE_UPLOADER,
            "/u/requester/request_headers/Bad Name".to_owned()
        )]
    );
}

#[test]
fn a_url_template_and_a_download_target_extractor_are_not_both_given() {
    let mut both = templated();
    both["download_target_extractor"] = json!({"type": "DpathExtractor", "field_path": ["url"]});
    assert_eq!(
        codes(FileUploader::parse(&both, "/u")),
        [(CODE_UPLOADER, "/u/download_target_extractor".to_owned())]
    );
}

#[test]
fn an_authenticator_is_a_static_credential_or_it_is_refused_by_name() {
    let with = |auth: Value| {
        let mut file = templated();
        file["requester"]["authenticator"] = auth;
        FileUploader::parse(&file, "/u")
    };
    let bearer = json!({"type": "BearerAuthenticator", "api_token": "{{ config['t'] }}"});
    assert_eq!(with(bearer.clone()).unwrap().authenticator, Some(bearer));
    let header_key =
        json!({"type": "ApiKeyAuthenticator", "api_token": "{{ config['k'] }}", "header": "X-Key"});
    assert!(with(header_key).unwrap().authenticated());
    // The native manifest writes the canonical option, and a header is the only place it may go.
    let canonical = json!({"type": "ApiKeyAuthenticator", "api_token": "{{ config['k'] }}", "inject_into": {"type": "RequestOption", "inject_into": "header", "field_name": "X-Key"}});
    assert_eq!(
        with(canonical.clone()).unwrap().authenticator,
        Some(canonical)
    );
    assert!(!with(json!({"type": "NoAuth"})).unwrap().authenticated());
    for refused in [
        json!({"type": "OAuthAuthenticator", "client_id": "a"}),
        json!({"type": "SessionTokenAuthenticator"}),
        json!({"type": "ApiKeyAuthenticator", "api_token": "{{ config['k'] }}", "inject_into": {"type": "RequestOption", "inject_into": "request_parameter", "field_name": "k"}}),
    ] {
        assert_eq!(
            codes(with(refused.clone())),
            [(CODE_UPLOADER, "/u/requester/authenticator".to_owned())],
            "{refused}"
        );
    }
}

#[test]
fn an_uploader_is_refused_for_each_rule() {
    let edit = |change: &dyn Fn(&mut Value)| {
        let mut value = uploader();
        change(&mut value);
        codes(FileUploader::parse(&value, "/u"))
    };
    assert_eq!(
        edit(&|v| v["requester"]["http_method"] = json!("POST")),
        [(CODE_UPLOADER, "/u/requester/http_method".to_owned())]
    );
    assert_eq!(
        edit(&|v| {
            // A requester that builds its URL takes no download_target_extractor, so the extractor
            // goes too and the URL is the only thing refused.
            v["requester"]["url_base"] = json!("https://fixed.example.com/");
            v.as_object_mut()
                .unwrap()
                .remove("download_target_extractor");
        }),
        [(CODE_UPLOADER, "/u/requester/url_base".to_owned())]
    );
    assert_eq!(
        edit(&|v| v["file_extractor"] = json!({"type": "DpathExtractor", "field_path": ["file"]})),
        [(CODE_UPLOADER, "/u/file_extractor".to_owned())]
    );
    assert_eq!(
        edit(&|v| {
            v.as_object_mut().unwrap().remove("filename_extractor");
        }),
        [(CODE_FILENAME, "/u/filename_extractor".to_owned())]
    );
    assert_eq!(
        edit(&|v| v["download_target_extractor"]["type"] = json!("CustomRecordExtractor")),
        [(CODE_UPLOADER, "/u/download_target_extractor".to_owned())]
    );
    assert_eq!(
        edit(&|v| v["requester"]["request_body_json"] = json!({"a": 1})),
        [(CODE_UPLOADER, "/u/requester".to_owned())]
    );
}

#[test]
fn a_filename_reads_only_record_and_config() {
    let ok = [
        "{{ record.id }}.opus",
        "{{ config['tenant'] }}/{{ record.surveyId }}/{{ record.id }}",
    ];
    for template in ok {
        assert_eq!(filename_problem(template), None, "{template}");
    }
    for template in [
        "constant.opus",
        "{{ stream_slice.id }}",
        "{{ parameters.x }}",
        "{{ record.id }}-{{ now_utc() }}",
        "{{ config['api_token'] }}/{{ record.id }}",
        "{% include 'x' %}",
    ] {
        assert!(
            filename_problem(template).is_some(),
            "{template} must be refused"
        );
    }
}

#[test]
fn a_file_timeout_that_cannot_fit_in_the_run_deadline_is_refused() {
    // A download starts only while at least file_seconds of the run remain, so a file timeout as
    // long as the deadline would defer every file of every run.
    let connection = |limits: Value, timeouts: Value| {
        let mut block = files();
        block["timeouts"] = timeouts;
        json!({"limits": limits, "streams": [{"name": "plain"}, {"name": "survey_memos", "files": block}]})
    };
    let check = |connection: &Value| {
        let mut errors = Vec::new();
        check_file_timeouts_fit_deadline(connection, &mut errors);
        errors
            .into_iter()
            .map(|d| (d.code, d.path))
            .collect::<Vec<_>>()
    };
    let at = "/streams/1/files/timeouts/file_seconds".to_owned();
    let short = json!({"first_byte_seconds": 10, "idle_seconds": 10, "file_seconds": 30});
    assert_eq!(
        check(&connection(json!({"deadline_seconds": 55}), json!({}))),
        [(CODE_CONFIG, at.clone())],
        "the default 300 s does not fit a 55 s run"
    );
    assert_eq!(
        check(&connection(
            json!({"deadline_seconds": 55}),
            json!({"first_byte_seconds": 10, "idle_seconds": 10, "file_seconds": 55})
        )),
        [(CODE_CONFIG, at)]
    );
    assert!(check(&connection(json!({"deadline_seconds": 55}), short)).is_empty());
    assert!(
        check(&connection(json!({}), json!({}))).is_empty(),
        "the default 300 s fits the default run deadline"
    );
}

#[test]
fn reuse_existing_is_size_match_unless_the_block_says_any() {
    let config = FilesConfig::parse(&files(), "/streams/0/files").unwrap();
    assert_eq!(config.reuse_existing, ReuseExisting::SizeMatch);
    let mut any = files();
    any["reuse_existing"] = json!("any");
    let config = FilesConfig::parse(&any, "/streams/0/files").unwrap();
    assert_eq!(config.reuse_existing, ReuseExisting::Any);
    let mut explicit = files();
    explicit["reuse_existing"] = json!("size_match");
    assert_eq!(
        FilesConfig::parse(&explicit, "/streams/0/files").unwrap(),
        FilesConfig::parse(&files(), "/streams/0/files").unwrap()
    );
}

#[test]
fn a_reuse_existing_value_other_than_size_match_or_any_is_refused_at_its_field() {
    for bad in [json!("always"), json!("Any"), json!(true), json!(null)] {
        let mut block = files();
        block["reuse_existing"] = bad.clone();
        let found = codes(FilesConfig::parse(&block, "/streams/0/files"));
        assert_eq!(
            found,
            [(CODE_CONFIG, "/streams/0/files/reuse_existing".to_owned())],
            "{bad}"
        );
    }
}

use super::*;
use serde_json::json;
use std::path::Path;

#[test]
fn extension_class_in_a_published_manifest_is_forbidden() {
    // The raw `custom` authenticator is the one place a native manifest carries a component object
    // of the pinned CDK, so it is where a published manifest could name a Runnel extension class.
    let mut manifest = json!({
        "api_version": "runnel/v1", "kind": "manifest", "id": "items", "version": "1.0.0",
        "base_url": "https://example.com/",
        "streams": [{"name": "items", "path": "items", "auth": {"type": "custom", "raw": {
            "type": "CustomAuthenticator", "class_name": "runnel.ext.object_values"}}}]
    });
    let stream_level = serde_json::to_vec(&manifest).unwrap();
    let auth = manifest["streams"][0]["auth"].take();
    manifest["streams"][0]
        .as_object_mut()
        .unwrap()
        .remove("auth");
    manifest["auth"] = auth;
    let manifest_level = serde_json::to_vec(&manifest).unwrap();
    for (bytes, path) in [
        (stream_level, "/streams/0/auth/raw"),
        (manifest_level, "/auth/raw"),
    ] {
        for policy in [ManifestPolicy::Strict, ManifestPolicy::AllowAdaptations] {
            let failure = match prepare_source_documents(
                &bytes,
                Path::new("manifest.yaml"),
                policy,
                &json!({}),
            ) {
                Err(failure) => failure,
                Ok(_) => panic!("a published manifest named a Runnel extension ({policy})"),
            };
            assert_eq!(failure.0.len(), 1, "{failure}");
            assert_eq!(failure.0[0].code, "RNL-EXTENSION-FORBIDDEN");
            assert_eq!(failure.0[0].path, path);
        }
    }
}

fn page_size_manifest() -> Value {
    json!({
        "api_version": "runnel/v1", "kind": "manifest", "id": "items", "version": "1.0.0",
        "base_url": "https://example.com/",
        "config_schema": {"required": ["page_size"], "properties": {
            "page_size": {"type": "integer", "default": 10}
        }},
        "streams": [{"name": "items", "path": "items", "pagination": {"type": "offset",
            "offset_param": "offset", "limit_param": "limit", "page_size": "{{ config.page_size }}"}}]
    })
}

#[derive(Default)]
struct EmptyPage(Vec<String>);

impl execution::HttpPort for EmptyPage {
    fn send(
        &mut self,
        request: &execution::HttpRequest,
        _: usize,
        _: std::time::Duration,
    ) -> Result<execution::HttpResponse, execution::ExecutionError> {
        self.0.push(request.url.clone());
        Ok(execution::HttpResponse {
            status: 200,
            headers: Default::default(),
            body: b"[]".to_vec(),
        })
    }
}

impl execution::SecretPort for EmptyPage {
    fn access(
        &mut self,
        _: &str,
        _: std::time::Duration,
    ) -> Result<execution::SecretValue, execution::ExecutionError> {
        panic!("anonymous manifest requested a secret")
    }
}

#[test]
fn page_size_defaults_before_pagination_compiles() {
    let manifest = serde_json::to_vec(&page_size_manifest()).unwrap();
    for (config, expected) in [(json!({}), 10), (json!({"page_size": 7}), 7)] {
        let connection = json!({"id": "items", "config": config,
            "streams": [{"name": "items", "sync_mode": "full_refresh"}]});
        let (original, source, _) = prepare_source_documents(
            &manifest,
            Path::new("manifest.yaml"),
            ManifestPolicy::Strict,
            &connection,
        )
        .unwrap();
        let loaded =
            compile_source_execution_documents(original, source, connection, None, None).unwrap();
        let mut http = EmptyPage::default();
        loaded
            .plan
            .execute(
                &mut http,
                &mut EmptyPage::default(),
                &mut execution::SystemClock::default(),
                &mut execution::DiscardSink,
                &execution::Limits::default(),
                execution::Mode::Extract,
                &Default::default(),
            )
            .unwrap();
        assert_eq!(http.0.len(), 1);
        let url = url::Url::parse(&http.0[0]).unwrap();
        assert!(
            url.query_pairs()
                .any(|(key, value)| key == "limit" && value == expected.to_string()),
            "{url}"
        );
    }
}

#[test]
fn missing_and_pattern_invalid_config_name_the_source_field() {
    let mut manifest = page_size_manifest();
    manifest["config_schema"]["required"] = json!(["start_date"]);
    manifest["config_schema"]["properties"]["start_date"] =
        json!({"type": "string", "pattern": "^[0-9]{4}-"});
    let bytes = serde_json::to_vec(&manifest).unwrap();
    for config in [json!({}), json!({"start_date": "sensitive-invalid-value"})] {
        let error = prepare_source_documents(
            &bytes,
            Path::new("manifest.yaml"),
            ManifestPolicy::Strict,
            &json!({"config": config}),
        )
        .err()
        .unwrap();
        assert_eq!(error.0[0].path, "/config/start_date");
        assert_eq!(error.0[0].code, "RNL-SOURCE-CONFIG-INVALID");
        assert!(!error.to_string().contains("sensitive-invalid-value"));
    }
}

#[test]
fn native_configuration_checks_the_adopted_string_formats() {
    for (format, valid) in [
        ("date", "2026-12-05"),
        ("date-time", "2026-12-05T00:00:00Z"),
        ("uri", "https://example.test/items"),
    ] {
        let mut manifest = page_size_manifest();
        manifest["config_schema"]["properties"]["value"] =
            json!({"type": "string", "format": format});
        let bytes = serde_json::to_vec(&manifest).unwrap();
        let prepare = |value| {
            prepare_source_documents(
                &bytes,
                Path::new("manifest.json"),
                ManifestPolicy::Strict,
                &json!({"config": {"value": value}}),
            )
        };
        let error = prepare("invalid format").err().expect(format);
        assert_eq!(error.0[0].code, "RNL-SOURCE-CONFIG-INVALID");
        assert_eq!(error.0[0].path, "/config/value");
        assert!(prepare(valid).is_ok(), "{format}");
    }
}

#[test]
fn native_configuration_checks_resolved_secret_formats_before_requesting() {
    struct Credential;
    impl execution::SecretPort for Credential {
        fn access(
            &mut self,
            reference: &str,
            _: std::time::Duration,
        ) -> Result<execution::SecretValue, execution::ExecutionError> {
            Ok(execution::SecretValue {
                version: reference.to_owned(),
                value: "invalid date".into(),
            })
        }
    }

    let mut manifest = page_size_manifest();
    manifest["config_schema"]["properties"]["credential"] =
        json!({"type": "string", "format": "date", "secret": true});
    manifest["streams"][0]["auth"] = json!({"type": "bearer", "token": "{{ config.credential }}"});
    let connection = json!({
        "id": "items",
        "secrets": {"credential": "projects/test/secrets/credential/versions/7"},
        "streams": [{"name": "items", "sync_mode": "full_refresh"}]
    });
    let (original, graph, _) = prepare_source_documents(
        &serde_json::to_vec(&manifest).unwrap(),
        Path::new("manifest.json"),
        ManifestPolicy::Strict,
        &connection,
    )
    .unwrap();
    let loaded =
        compile_source_execution_documents(original, graph, connection, None, None).unwrap();
    let mut http = EmptyPage::default();
    let result = loaded.plan.execute(
        &mut http,
        &mut Credential,
        &mut execution::SystemClock::default(),
        &mut execution::DiscardSink,
        &execution::Limits::default(),
        execution::Mode::Extract,
        &Default::default(),
    );
    assert!(matches!(
        result,
        Err(execution::ExecutionError::Configuration)
    ));
    assert!(http.0.is_empty());
}

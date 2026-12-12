use super::*;

fn config() -> VertexConfig {
    VertexConfig {
        project: "example-project".into(),
        location: "global".into(),
        pricing: Pricing {
            input_text: 0.30,
            input_audio: 1.0,
            output: 2.50,
        },
        request_timeout: Duration::from_secs(5),
        allow_inline_audio: false,
    }
}

fn request() -> ModelRequest {
    ModelRequest {
        model: "example-model".into(),
        parts: vec![ModelPart::Audio {
            uri: "gs://example-bucket/audio.wav".into(),
            mime_type: "audio/wav".into(),
        }],
        system_instruction: "Transcribe.".into(),
        response_schema: json!({"type":"OBJECT","properties":{"transcript":{"type":"STRING","enum":["hello"]}},"required":["transcript"]}),
        seed: 7,
        max_output_tokens: 8192,
        thinking_budget: 0,
        connection: "example-connection".into(),
        operation: "transcript".into(),
    }
}

fn response() -> Value {
    json!({"candidates":[{"finishReason":"STOP","content":{"parts":[{"text":"{\"transcript\":\"hello\"}"}]}}],
        "modelVersion":"example-model-001","usageMetadata":{"promptTokenCount":1000,"candidatesTokenCount":100,
        "thoughtsTokenCount":20,"promptTokensDetails":[{"modality":"TEXT","tokenCount":200},{"modality":"AUDIO","tokenCount":800}]}})
}

fn parse(value: &Value) -> Result<ModelResponse, ModelError> {
    parse_generation(
        value,
        &response_validator(&request().response_schema).unwrap(),
        config().pricing,
    )
}

#[test]
fn endpoints_use_google_hosts_and_only_checked_loopback_overrides() {
    for (location, host) in [
        ("global", "aiplatform.googleapis.com"),
        ("us-central1", "us-central1-aiplatform.googleapis.com"),
    ] {
        let mut cfg = config();
        cfg.location = location.into();
        let model = VertexModel::production(cfg).unwrap();
        assert_eq!(
            model.endpoint("example-model", "generateContent"),
            format!(
                "https://{host}/v1/projects/example-project/locations/{location}/publishers/google/models/example-model:generateContent"
            )
        );
    }
    for endpoint in [
        "http://api.example.com:8080",
        "https://api.example.com",
        "http://user:password@127.0.0.1:8080",
        "http://127.0.0.1:8080/path",
    ] {
        assert_eq!(
            VertexModel::loopback(endpoint, config(), GoogleAdcTokenProvider::default())
                .unwrap_err()
                .kind,
            ModelErrorKind::InvalidRequest
        );
    }
}

#[test]
fn the_configured_https_endpoint_requires_a_vertex_host_or_explicit_opt_in() {
    let path = "/v1/projects/example-project/locations/global/publishers/google/models/example-model:countTokens";
    for (endpoint, allow_custom, expected) in [
        (None, false, "https://aiplatform.googleapis.com"),
        (
            Some("https://us-central1-aiplatform.googleapis.com:443/"),
            false,
            "https://us-central1-aiplatform.googleapis.com:443",
        ),
        (
            Some("https://proxy.example.com/"),
            true,
            "https://proxy.example.com",
        ),
    ] {
        let model = VertexModel::with_endpoint(config(), endpoint, allow_custom).unwrap();
        assert_eq!(
            model.endpoint("example-model", "countTokens"),
            format!("{expected}{path}")
        );
    }
    for (endpoint, allow_custom) in [
        ("https://proxy.example.com", false),
        ("https://aiplatform.googleapis.com.example.com", false),
        ("https://aiplatform.googleapis.com:444", false),
        ("https://user@proxy.example.com", true),
        ("http://127.0.0.1:8080", true),
        ("http://api.example.com:8080", true),
        ("ftp://proxy.example.com", true),
    ] {
        assert_eq!(
            VertexModel::with_endpoint(config(), Some(endpoint), allow_custom)
                .unwrap_err()
                .kind,
            ModelErrorKind::InvalidRequest,
            "{endpoint}"
        );
    }
}

#[test]
fn credentials_and_provider_errors_never_appear_in_debug() {
    #[derive(Debug)]
    struct Auth(&'static str, GoogleAuthError);
    impl GoogleTokenPort for Auth {
        fn access_token(
            &mut self,
            _: Duration,
        ) -> Result<runnel_gcp_auth::BigQueryAccessToken, GoogleAuthError> {
            assert_eq!(self.0, "example-private-token");
            Err(self.1)
        }
    }
    for (failure, kind) in [
        (GoogleAuthError::Credentials, ModelErrorKind::Auth),
        (GoogleAuthError::Deadline, ModelErrorKind::Transport),
    ] {
        let auth = Auth("example-private-token", failure);
        assert!(format!("{auth:?}").contains("example-private-token"));
        let mut model = VertexModel::loopback("http://127.0.0.1:8080", config(), auth).unwrap();
        let error = model.generate(&request()).unwrap_err();
        assert_eq!(error.kind, kind);
        assert!(!format!("{model:?} {error:?}").contains("example-private-token"));
    }
}

#[test]
fn generation_body_and_schema_match_the_vertex_contract() {
    let client = VertexModel::production(config()).unwrap();
    assert_eq!(
        client.generate_body(&request()).unwrap(),
        json!({
            "contents":[{"role":"user","parts":[{"fileData":{"fileUri":"gs://example-bucket/audio.wav","mimeType":"audio/wav"}}]}],
            "systemInstruction":{"parts":[{"text":"Transcribe."}]},
            "generationConfig":{"responseMimeType":"application/json","responseSchema":request().response_schema,
                "temperature":0,"seed":7,"maxOutputTokens":8192,"thinkingConfig":{"thinkingBudget":0}},
            "labels":{"enrich_connection":"example-connection","enrich_op":"transcript"}
        })
    );
}

#[test]
fn gemini_3_models_take_a_thinking_level_and_refuse_a_budget() {
    // The provider answers `thinkingBudget` on a Gemini 3 model with 400 "Thinking budget is not
    // supported for this model."; budget 0 maps to the lowest level the model accepts.
    let mut gemini_3 = request();
    gemini_3.model = "gemini-3.5-flash".into();
    let client = VertexModel::production(config()).unwrap();
    let body = client.generate_body(&gemini_3).unwrap();
    assert_eq!(
        body["generationConfig"]["thinkingConfig"],
        json!({"thinkingLevel": "MINIMAL"})
    );
    let mut budgeted = gemini_3;
    budgeted.thinking_budget = 1024;
    assert_eq!(
        client.generate_body(&budgeted).unwrap_err().kind,
        ModelErrorKind::InvalidRequest
    );
}

#[test]
fn count_body_and_text_parts_have_no_generation_options() {
    let client = VertexModel::production(config()).unwrap();
    let mut req = request();
    req.parts = vec![ModelPart::Text("hello".into())];
    assert_eq!(
        client.contents(&req).unwrap(),
        json!({"contents":[{"role":"user","parts":[{"text":"hello"}]}],
        "systemInstruction":{"parts":[{"text":"Transcribe."}]}})
    );
}

#[test]
fn explicit_inline_opt_in_reads_a_bounded_local_file() {
    let mut cfg = config();
    cfg.allow_inline_audio = true;
    let client = VertexModel::production(cfg).unwrap();
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../target/example-unit-audio.wav");
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(&path, b"RIFF").unwrap();
    let mut req = request();
    req.parts = vec![ModelPart::Audio {
        uri: reqwest::Url::from_file_path(&path).unwrap().to_string(),
        mime_type: "audio/wav".into(),
    }];
    let body = client.contents(&req).unwrap();
    assert_eq!(
        body["contents"][0]["parts"][0],
        json!({"inlineData":{"mimeType":"audio/wav","data":"UklGRg=="}})
    );
    let file = std::fs::File::create(&path).unwrap();
    file.set_len(MAX_INLINE_AUDIO_BYTES as u64 + 1).unwrap();
    let error = client.contents(&req).unwrap_err();
    std::fs::remove_file(path).unwrap();
    assert_eq!(error.kind, ModelErrorKind::InvalidRequest);
}

#[test]
fn inline_audio_and_non_gcs_remote_parts_are_refused_by_default() {
    let client = VertexModel::production(config()).unwrap();
    for uri in [
        "file:///example-audio.wav",
        "https://api.example.com/audio.wav",
        "gs://example-bucket",
        "gs:///audio.wav",
    ] {
        assert_eq!(
            client
                .part(&ModelPart::Audio {
                    uri: uri.into(),
                    mime_type: "audio/wav".into()
                })
                .unwrap_err()
                .kind,
            ModelErrorKind::InvalidRequest
        );
    }
}

#[test]
fn usage_and_configured_cost_count_audio_once_and_bill_thoughts_as_output() {
    let result = parse(&response()).unwrap();
    assert_eq!(result.output, json!({"transcript":"hello"}));
    assert_eq!(result.model_version, "example-model-001");
    assert_eq!(
        result.usage,
        Usage {
            input_tokens: 1000,
            input_audio_tokens: 800,
            output_tokens: 100,
            thoughts_tokens: 20
        }
    );
    assert!((result.cost_usd - 0.00116).abs() < 1e-12);
}

#[test]
fn optional_usage_is_zero_but_missing_or_invalid_totals_are_refused() {
    let mut value = response();
    value["usageMetadata"] = json!({"promptTokenCount":1000,"candidatesTokenCount":100});
    assert!((parse(&value).unwrap().cost_usd - 0.00055).abs() < 1e-12);
    for metadata in [
        json!({}),
        json!({"promptTokenCount":-1}),
        json!({"promptTokenCount":1,"thoughtsTokenCount":"wrong"}),
        json!({"promptTokenCount":1,"promptTokensDetails":[{"modality":"AUDIO","tokenCount":2}]}),
        json!({"promptTokenCount":1,"candidatesTokenCount":u64::MAX,"thoughtsTokenCount":1}),
    ] {
        value["usageMetadata"] = metadata;
        assert_eq!(
            parse(&value).unwrap_err().kind,
            ModelErrorKind::InvalidOutput
        );
    }
}

#[test]
fn statuses_and_retry_hints_do_not_retry_auth_or_permanent_failures() {
    for (status, kind, retryable) in [
        (429, ModelErrorKind::RateLimited, true),
        (503, ModelErrorKind::Unavailable, true),
        (500, ModelErrorKind::Unavailable, true),
        (504, ModelErrorKind::Unavailable, true),
        (400, ModelErrorKind::Permanent, false),
        (403, ModelErrorKind::Auth, false),
        (401, ModelErrorKind::Auth, false),
        (302, ModelErrorKind::Permanent, false),
    ] {
        let error = http_error(status, Some("17"), SystemTime::UNIX_EPOCH).unwrap();
        assert_eq!(error.kind, kind);
        assert_eq!(error.status, Some(status));
        assert_eq!(error.retryable(), retryable);
        assert_eq!(
            error.retry_after,
            retryable.then_some(Duration::from_secs(17))
        );
    }
}

#[test]
fn retry_after_parses_dates_delta_seconds_and_invalid_values() {
    let now = SystemTime::UNIX_EPOCH + Duration::from_secs(1_000_000);
    let date = httpdate::fmt_http_date(now + Duration::from_secs(120));
    for (value, expected) in [
        (date.as_str(), Some(120)),
        ("17", Some(17)),
        ("-1", None),
        ("invalid", None),
        ("Thu, 01 Jan 1970 00:00:00 GMT", Some(0)),
    ] {
        assert_eq!(
            http_error(503, Some(value), now).unwrap().retry_after,
            expected.map(Duration::from_secs)
        );
    }
}

#[test]
fn blocked_and_truncated_finishes_take_precedence_over_partial_json() {
    for (reason, kind) in [
        ("SAFETY", ModelErrorKind::Blocked),
        ("PROHIBITED_CONTENT", ModelErrorKind::Blocked),
        ("RECITATION", ModelErrorKind::Recitation),
        ("MAX_TOKENS", ModelErrorKind::OutputTruncated),
        ("UNKNOWN", ModelErrorKind::InvalidOutput),
    ] {
        let value = json!({"candidates":[{"finishReason":reason}]});
        let error = parse(&value).unwrap_err();
        assert_eq!(error.kind, kind);
        assert!(!error.retryable());
    }
    assert_eq!(
        parse(&json!({"promptFeedback":{"blockReason":"SAFETY"}}))
            .unwrap_err()
            .code(),
        "blocked"
    );
    assert_eq!(
        ModelError::new(ModelErrorKind::OutputTruncated).code(),
        "output_truncated"
    );
}

#[test]
fn malformed_json_schema_mismatches_and_missing_candidates_are_invalid_output() {
    for output in [
        "not JSON",
        "{}",
        "{\"transcript\":42}",
        "{\"transcript\":\"goodbye\"}",
    ] {
        let mut value = response();
        value["candidates"][0]["content"]["parts"][0]["text"] = json!(output);
        assert_eq!(parse(&value).unwrap_err().code(), "invalid_output");
    }
    assert_eq!(
        parse(&json!({})).unwrap_err().kind,
        ModelErrorKind::InvalidOutput
    );
}

#[test]
fn text_is_joined_without_thought_parts() {
    let mut value = response();
    value["candidates"][0]["content"]["parts"] = json!([
        {"text":"reasoning","thought":true},{"text":"{\"transcript\":"},{"text":"\"hello\"}"}]);
    assert_eq!(parse(&value).unwrap().output, json!({"transcript":"hello"}));
}

#[test]
fn schema_conversion_preserves_property_names_and_supports_nullable_arrays() {
    let schema = json!({"type":"OBJECT","properties":{"type":{"type":"STRING","enum":["OBJECT"]},
        "segments":{"type":"ARRAY","items":{"type":"NUMBER"},"nullable":true}},"required":["type","segments"]});
    let validator = response_validator(&schema).unwrap();
    assert!(validator.is_valid(&json!({"type":"OBJECT","segments":null})));
    assert!(validator.is_valid(&json!({"type":"OBJECT","segments":[1.0]})));
    assert!(!validator.is_valid(&json!({"type":"object","segments":[1.0]})));
    assert!(response_validator(&json!({"type":"BAD"})).is_err());
}

#[test]
fn nullable_enum_and_constrained_fields_accept_null_and_valid_values() {
    let schema = json!({
        "type": "OBJECT",
        "properties": {
            "reason": {"type": "STRING", "enum": ["silence_only", "recorded_message"], "nullable": true},
            "score": {"type": "NUMBER", "minimum": -1, "maximum": 1, "nullable": true}
        },
        "required": ["reason", "score"]
    });
    let validator = response_validator(&schema).unwrap();
    assert!(validator.is_valid(&json!({"reason": null, "score": null})));
    assert!(validator.is_valid(&json!({"reason": "silence_only", "score": 0.5})));
    assert!(!validator.is_valid(&json!({"reason": "other", "score": 0.5})));
    assert!(!validator.is_valid(&json!({"reason": null, "score": 2.0})));
}

#[test]
fn token_count_requires_valid_totals_and_audio_cannot_exceed_total() {
    assert_eq!(parse_token_count(&json!({"totalTokens":1000,"promptTokensDetails":[{"modality":"AUDIO","tokenCount":800}]})).unwrap(),
        TokenCount{total_tokens:1000,audio_tokens:800});
    assert_eq!(
        parse_token_count(&json!({"totalTokens":0})).unwrap(),
        TokenCount {
            total_tokens: 0,
            audio_tokens: 0
        }
    );
    for value in [
        json!({}),
        json!({"totalTokens":-1}),
        json!({"totalTokens":1,"promptTokensDetails":[{"modality":"AUDIO","tokenCount":2}]}),
    ] {
        assert_eq!(
            parse_token_count(&value).unwrap_err().kind,
            ModelErrorKind::InvalidOutput
        );
    }
}

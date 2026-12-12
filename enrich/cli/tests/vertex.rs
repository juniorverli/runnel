#[path = "support/fake_vertex.rs"]
mod fake_vertex;

use fake_vertex::{FakeVertex, Reply, TOKEN};
use runnel_enrich::{Model, ModelErrorKind, ModelPart, ModelRequest, Pricing, TokenCount, Usage};
use runnel_enrich_cli::vertex::*;
use runnel_gcp_auth::{BigQueryAccessToken, GoogleAuthError, GoogleTokenPort};
use serde_json::{Value, json};
use std::time::{Duration, SystemTime};

struct Token;
impl GoogleTokenPort for Token {
    fn access_token(&mut self, _: Duration) -> Result<BigQueryAccessToken, GoogleAuthError> {
        BigQueryAccessToken::from_value(TOKEN)
    }
}

fn config() -> VertexConfig {
    VertexConfig {
        project: "example-project".into(),
        location: "us-central1".into(),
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
        system_instruction: "Transcribe the audio.".into(),
        response_schema: json!({"type":"OBJECT","properties":{"transcript":{"type":"STRING"}},"required":["transcript"]}),
        seed: 7,
        max_output_tokens: 8192,
        thinking_budget: 0,
        connection: "example-connection".into(),
        operation: "transcript".into(),
    }
}

fn success() -> Value {
    json!({
        "candidates":[{"content":{"parts":[{"text":"{\"transcript\":\"hello\"}"}]},"finishReason":"STOP"}],
        "modelVersion":"example-model-001",
        "usageMetadata":{"promptTokenCount":1000,"candidatesTokenCount":100,"thoughtsTokenCount":20,
            "promptTokensDetails":[{"modality":"TEXT","tokenCount":200},{"modality":"AUDIO","tokenCount":800}]}
    })
}

fn model(fake: &FakeVertex) -> VertexModel<Token> {
    VertexModel::loopback(&fake.endpoint, config(), Token).expect("loopback model")
}

fn golden(part: Value) -> Value {
    json!({
        "contents":[{"role":"user","parts":[part]}],
        "systemInstruction":{"parts":[{"text":"Transcribe the audio."}]},
        "generationConfig":{"responseMimeType":"application/json",
            "responseSchema":{"type":"OBJECT","properties":{"transcript":{"type":"STRING"}},"required":["transcript"]},
            "temperature":0,"seed":7,"maxOutputTokens":8192,"thinkingConfig":{"thinkingBudget":0}},
        "labels":{"enrich_connection":"example-connection","enrich_op":"transcript"}
    })
}

#[test]
fn gs_file_request_matches_golden_and_authorization_is_sent() {
    let fake = FakeVertex::start(vec![Reply::json(success())]);
    model(&fake).generate(&request()).unwrap();
    let seen = fake.seen();
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0].method, "POST");
    assert_eq!(
        seen[0].path,
        "/v1/projects/example-project/locations/us-central1/publishers/google/models/example-model:generateContent"
    );
    assert!(seen[0].authorized);
    assert_eq!(seen[0].content_type.as_deref(), Some("application/json"));
    assert_eq!(
        seen[0].body,
        golden(
            json!({"fileData":{"fileUri":"gs://example-bucket/audio.wav","mimeType":"audio/wav"}})
        )
    );
}

#[test]
fn inline_audio_request_matches_golden() {
    let fake = FakeVertex::start(vec![Reply::json(success())]);
    let path =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/example-audio.wav");
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(&path, b"RIFF").unwrap();
    let mut req = request();
    req.parts = vec![ModelPart::Audio {
        uri: reqwest::Url::from_file_path(&path).unwrap().to_string(),
        mime_type: "audio/wav".into(),
    }];
    let result = model(&fake).generate(&req);
    std::fs::remove_file(path).unwrap();
    result.unwrap();
    assert_eq!(
        fake.seen()[0].body,
        golden(json!({"inlineData":{"data":"UklGRg==","mimeType":"audio/wav"}}))
    );
}

#[test]
fn text_request_matches_golden() {
    let fake = FakeVertex::start(vec![Reply::json(success())]);
    let mut req = request();
    req.parts = vec![ModelPart::Text("hello".into())];
    model(&fake).generate(&req).unwrap();
    assert_eq!(fake.seen()[0].body, golden(json!({"text":"hello"})));
}

#[test]
fn usage_and_cost_include_audio_and_thoughts_without_double_counting() {
    let fake = FakeVertex::start(vec![Reply::json(success())]);
    let result = model(&fake).generate(&request()).unwrap();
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
fn http_failures_are_typed_and_sent_once_without_automatic_retries() {
    for (status, kind, retryable) in [
        (429, ModelErrorKind::RateLimited, true),
        (500, ModelErrorKind::Unavailable, true),
        (503, ModelErrorKind::Unavailable, true),
        (504, ModelErrorKind::Unavailable, true),
        (400, ModelErrorKind::Permanent, false),
        (401, ModelErrorKind::Auth, false),
        (403, ModelErrorKind::Auth, false),
    ] {
        let fake = FakeVertex::start(vec![Reply {
            status,
            body: format!("echo {TOKEN}"),
            headers: vec![("Retry-After", "17".into())],
        }]);
        let error = model(&fake).generate(&request()).unwrap_err();
        assert_eq!(error.kind, kind);
        assert_eq!(error.status, Some(status));
        assert_eq!(error.retryable(), retryable);
        assert_eq!(
            error.retry_after,
            retryable.then_some(Duration::from_secs(17))
        );
        assert!(!format!("{error:?}").contains(TOKEN));
        assert_eq!(fake.seen().len(), 1);
    }
}

#[test]
fn retry_after_accepts_http_date_and_ignores_invalid_values() {
    for (value, expected) in [
        (
            httpdate::fmt_http_date(SystemTime::now() + Duration::from_secs(120)),
            Some(120u64),
        ),
        ("invalid".into(), None),
        ("-1".into(), None),
        ("Wed, 21 Oct 2015 07:28:00 GMT".into(), Some(0)),
    ] {
        let fake = FakeVertex::start(vec![Reply {
            status: 503,
            body: "{}".into(),
            headers: vec![("Retry-After", value)],
        }]);
        let error = model(&fake).generate(&request()).unwrap_err();
        match expected {
            Some(seconds) => assert!(
                (seconds.saturating_sub(2)..=seconds)
                    .contains(&error.retry_after.unwrap().as_secs())
            ),
            None => assert_eq!(error.retry_after, None),
        }
    }
}

#[test]
fn finish_reasons_and_prompt_blocks_are_typed() {
    for (reason, kind) in [
        ("SAFETY", ModelErrorKind::Blocked),
        ("PROHIBITED_CONTENT", ModelErrorKind::Blocked),
        ("RECITATION", ModelErrorKind::Recitation),
        ("MAX_TOKENS", ModelErrorKind::OutputTruncated),
        ("UNKNOWN", ModelErrorKind::InvalidOutput),
    ] {
        let mut response = success();
        response["candidates"][0]["finishReason"] = json!(reason);
        let fake = FakeVertex::start(vec![Reply::json(response)]);
        assert_eq!(model(&fake).generate(&request()).unwrap_err().kind, kind);
    }
    let fake = FakeVertex::start(vec![Reply::json(
        json!({"promptFeedback":{"blockReason":"SAFETY"}}),
    )]);
    assert_eq!(
        model(&fake).generate(&request()).unwrap_err().kind,
        ModelErrorKind::Blocked
    );
}

#[test]
fn malformed_envelope_json_and_model_json_are_invalid_output() {
    for body in ["not JSON".to_owned(), "{}".to_owned(), {
        let mut response = success();
        response["candidates"][0]["content"]["parts"][0]["text"] = json!("not JSON");
        response.to_string()
    }] {
        let fake = FakeVertex::start(vec![Reply {
            status: 200,
            body,
            headers: vec![],
        }]);
        assert_eq!(
            model(&fake).generate(&request()).unwrap_err().kind,
            ModelErrorKind::InvalidOutput
        );
    }
}

#[test]
fn output_must_match_response_schema_including_enum() {
    let fake = FakeVertex::start(vec![Reply::json(success()), Reply::json(success())]);
    let mut req = request();
    req.response_schema["properties"]["transcript"]["enum"] = json!(["goodbye"]);
    assert_eq!(
        model(&fake).generate(&req).unwrap_err().kind,
        ModelErrorKind::InvalidOutput
    );
    req.response_schema = json!({"type":"OBJECT","required":["summary"]});
    assert_eq!(
        model(&fake).generate(&req).unwrap_err().kind,
        ModelErrorKind::InvalidOutput
    );
}

#[test]
fn response_text_parts_are_joined_and_thought_parts_are_ignored() {
    let mut response = success();
    response["candidates"][0]["content"]["parts"] = json!([
        {"text":"private reasoning","thought":true},{"text":"{\"transcript\":"},{"text":"\"hello\"}"}]);
    let fake = FakeVertex::start(vec![Reply::json(response)]);
    assert_eq!(
        model(&fake).generate(&request()).unwrap().output,
        json!({"transcript":"hello"})
    );
}

#[test]
fn count_tokens_round_trip_uses_contents_and_system_instruction() {
    let fake = FakeVertex::start(vec![Reply::json(
        json!({"totalTokens":1000,"promptTokensDetails":[{"modality":"AUDIO","tokenCount":800}]}),
    )]);
    assert_eq!(
        model(&fake).count_tokens(&request()).unwrap(),
        TokenCount {
            total_tokens: 1000,
            audio_tokens: 800
        }
    );
    let seen = fake.seen();
    assert!(seen[0].path.ends_with(":countTokens"));
    assert_eq!(
        seen[0].body,
        json!({
            "contents":[{"role":"user","parts":[{"fileData":{"fileUri":"gs://example-bucket/audio.wav","mimeType":"audio/wav"}}]}],
            "systemInstruction":{"parts":[{"text":"Transcribe the audio."}]}
        })
    );
    assert!(seen[0].authorized);
}

#[test]
fn count_tokens_uses_the_same_failure_mapping_and_validates_counts() {
    for (status, body, kind) in [
        (429, "{}", ModelErrorKind::RateLimited),
        (403, "{}", ModelErrorKind::Auth),
        (200, "{\"totalTokens\":-1}", ModelErrorKind::InvalidOutput),
        (200, "{}", ModelErrorKind::InvalidOutput),
    ] {
        let fake = FakeVertex::start(vec![Reply {
            status,
            body: body.into(),
            headers: vec![],
        }]);
        assert_eq!(
            model(&fake).count_tokens(&request()).unwrap_err().kind,
            kind
        );
    }
}

#[test]
fn public_http_and_unsafe_endpoint_overrides_are_refused_before_auth() {
    for endpoint in [
        "http://api.example.com:8080",
        "https://api.example.com",
        "http://127.0.0.1:8080/path",
        "http://user:password@127.0.0.1:8080",
        "http://127.0.0.1:8080/?query=1",
    ] {
        assert_eq!(
            VertexModel::loopback(endpoint, config(), Token)
                .unwrap_err()
                .kind,
            ModelErrorKind::InvalidRequest
        );
    }
}

#[test]
fn production_endpoint_uses_regional_or_global_host_and_has_redacted_debug() {
    for (location, host) in [
        ("us-central1", "us-central1-aiplatform.googleapis.com"),
        ("global", "aiplatform.googleapis.com"),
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
    let fake = FakeVertex::start(vec![Reply::json(success())]);
    let mut client = model(&fake);
    client.generate(&request()).unwrap();
    assert!(!format!("{client:?}").contains(TOKEN));
    assert!(!format!("{:?}", fake.seen()).contains(TOKEN));
    assert!(!format!("{:?}", BigQueryAccessToken::from_value(TOKEN).unwrap()).contains(TOKEN));
}

#[test]
fn invalid_config_and_path_components_are_refused() {
    for cfg in [
        VertexConfig {
            project: "../example-project".into(),
            ..config()
        },
        VertexConfig {
            location: "global?x=1".into(),
            ..config()
        },
    ] {
        assert_eq!(
            VertexModel::production(cfg).unwrap_err().kind,
            ModelErrorKind::InvalidRequest
        );
    }
    let fake = FakeVertex::start(vec![]);
    let mut invalid = request();
    invalid.model = "example-model:countTokens".into();
    assert_eq!(
        model(&fake).generate(&invalid).unwrap_err().kind,
        ModelErrorKind::InvalidRequest
    );
    assert!(fake.seen().is_empty());
    for price in [-1.0, f64::INFINITY, f64::NAN] {
        let mut cfg = config();
        cfg.pricing.input_audio = price;
        assert_eq!(
            VertexModel::production(cfg).unwrap_err().kind,
            ModelErrorKind::InvalidRequest
        );
    }
}

#[test]
fn inline_audio_requires_loopback_or_explicit_opt_in_and_is_bounded() {
    let mut client = VertexModel::production(config()).unwrap();
    let mut req = request();
    req.parts = vec![ModelPart::Audio {
        uri: "file:///does-not-exist.wav".into(),
        mime_type: "audio/wav".into(),
    }];
    assert_eq!(
        client.generate(&req).unwrap_err().kind,
        ModelErrorKind::InvalidRequest
    );
    let fake = FakeVertex::start(vec![]);
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../target/example-large-audio.wav");
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    let file = std::fs::File::create(&path).unwrap();
    file.set_len(MAX_INLINE_AUDIO_BYTES as u64 + 1).unwrap();
    req.parts = vec![ModelPart::Audio {
        uri: reqwest::Url::from_file_path(&path).unwrap().to_string(),
        mime_type: "audio/wav".into(),
    }];
    let result = model(&fake).generate(&req);
    std::fs::remove_file(path).unwrap();
    assert_eq!(result.unwrap_err().kind, ModelErrorKind::InvalidRequest);
    assert!(fake.seen().is_empty());
}

#[test]
fn invalid_parts_and_schemas_are_refused_without_sending_a_request() {
    let fake = FakeVertex::start(vec![]);
    for uri in [
        "https://api.example.com/audio.wav",
        "gs:///audio.wav",
        "gs://example-bucket",
        "file://api.example.com/audio.wav",
    ] {
        let mut req = request();
        req.parts = vec![ModelPart::Audio {
            uri: uri.into(),
            mime_type: "audio/wav".into(),
        }];
        assert_eq!(
            model(&fake).generate(&req).unwrap_err().kind,
            ModelErrorKind::InvalidRequest
        );
    }
    let mut req = request();
    req.parts.clear();
    assert_eq!(
        model(&fake).generate(&req).unwrap_err().kind,
        ModelErrorKind::InvalidRequest
    );
    req = request();
    req.response_schema = json!({"type":"BAD"});
    assert_eq!(
        model(&fake).generate(&req).unwrap_err().kind,
        ModelErrorKind::InvalidRequest
    );
    assert!(fake.seen().is_empty());
}

#[test]
fn missing_optional_usage_counts_are_zero_and_audio_totals_are_checked() {
    let mut response = success();
    response["usageMetadata"] = json!({"promptTokenCount":1000,"candidatesTokenCount":100});
    let fake = FakeVertex::start(vec![Reply::json(response)]);
    let result = model(&fake).generate(&request()).unwrap();
    assert_eq!(result.usage.input_audio_tokens, 0);
    assert_eq!(result.usage.thoughts_tokens, 0);
    assert!((result.cost_usd - 0.00055).abs() < 1e-12);
    for metadata in [
        json!({"promptTokenCount":1,"promptTokensDetails":[{"modality":"AUDIO","tokenCount":2}]}),
        json!({"promptTokenCount":-1}),
        json!({"promptTokenCount":1,"thoughtsTokenCount":"invalid"}),
    ] {
        let mut response = success();
        response["usageMetadata"] = metadata;
        let fake = FakeVertex::start(vec![Reply::json(response)]);
        assert_eq!(
            model(&fake).generate(&request()).unwrap_err().kind,
            ModelErrorKind::InvalidOutput
        );
    }
}

#[test]
fn authentication_failures_are_redacted_and_never_send_http() {
    struct BadToken(GoogleAuthError);
    impl GoogleTokenPort for BadToken {
        fn access_token(&mut self, _: Duration) -> Result<BigQueryAccessToken, GoogleAuthError> {
            Err(self.0)
        }
    }
    let fake = FakeVertex::start(vec![]);
    for (failure, expected) in [
        (GoogleAuthError::Credentials, ModelErrorKind::Auth),
        (GoogleAuthError::Deadline, ModelErrorKind::Transport),
    ] {
        let mut client =
            VertexModel::loopback(&fake.endpoint, config(), BadToken(failure)).unwrap();
        let error = client.generate(&request()).unwrap_err();
        assert_eq!(error.kind, expected);
        assert!(!format!("{client:?} {error:?}").contains(TOKEN));
    }
    assert!(fake.seen().is_empty());
}

#[test]
fn transport_failure_is_retryable_and_large_responses_are_bounded() {
    let fake = FakeVertex::start(vec![]);
    let mut client = model(&fake);
    drop(fake);
    let error = client.generate(&request()).unwrap_err();
    assert_eq!(error.kind, ModelErrorKind::Transport);
    assert!(error.retryable());
    let fake = FakeVertex::start(vec![Reply {
        status: 200,
        body: "x".repeat(1024 * 1024 + 1),
        headers: vec![],
    }]);
    assert_eq!(
        model(&fake).generate(&request()).unwrap_err().kind,
        ModelErrorKind::InvalidOutput
    );
}

// The batch prediction job API: same token, same hardened client, same bounded answers.
mod batch {
    use super::*;
    use runnel_enrich_cli::batch::port::{BatchPort, JobHandle, JobSpec, JobState};

    const JOB: &str = "projects/example-project/locations/us-central1/batchPredictionJobs/42";

    fn spec() -> JobSpec<'static> {
        JobSpec {
            display_name: "enrich-surveys-0123456789abcdef",
            model: "example-model",
            input_uri: "gs://example-bucket/_runnel/control/enrich/surveys/batch/input/a.jsonl",
            output_prefix: "gs://example-bucket/_runnel/control/enrich/surveys/batch/output/a/",
        }
    }

    #[test]
    fn a_job_is_created_with_the_token_the_model_and_gcs_input_and_output() {
        let fake = FakeVertex::start(vec![Reply::json(
            json!({"name": JOB, "state": "JOB_STATE_PENDING"}),
        )]);
        let handle = BatchPort::create(&mut model(&fake), &spec()).unwrap();
        assert_eq!(
            handle,
            JobHandle {
                name: JOB.to_owned()
            }
        );
        let seen = &fake.seen()[0];
        assert!(seen.authorized);
        assert_eq!(seen.method, "POST");
        assert_eq!(
            seen.path,
            "/v1/projects/example-project/locations/us-central1/batchPredictionJobs"
        );
        assert_eq!(
            seen.body,
            json!({
                "displayName": "enrich-surveys-0123456789abcdef",
                "model": "publishers/google/models/example-model",
                "inputConfig": {"instancesFormat": "jsonl", "gcsSource": {"uris": [spec().input_uri]}},
                "outputConfig": {"predictionsFormat": "jsonl",
                    "gcsDestination": {"outputUriPrefix": spec().output_prefix}},
            })
        );
    }

    #[test]
    fn a_file_uri_is_refused_unless_the_endpoint_is_loopback_and_a_job_of_another_project_is_not_taken()
     {
        // A production model never takes a file URI, so a token never goes with a local path.
        let mut production = VertexModel::production(config()).unwrap();
        let local = JobSpec {
            input_uri: "file:///tmp/in.jsonl",
            ..spec()
        };
        let error = BatchPort::create(&mut production, &local).unwrap_err();
        assert_eq!(error.kind, ModelErrorKind::InvalidRequest);
        let fake = FakeVertex::start(vec![Reply::json(
            json!({"name": "projects/other/locations/us-central1/batchPredictionJobs/1"}),
        )]);
        let error = BatchPort::create(&mut model(&fake), &spec()).unwrap_err();
        assert_eq!(error.kind, ModelErrorKind::InvalidOutput);
    }

    #[test]
    fn a_job_named_with_the_project_number_is_taken() {
        // The provider names a job with the project number as often as with the project ID; a job
        // of another project name is still refused (the test above).
        // Built at run time: the repository hygiene test refuses a literal project number.
        let number = "7".repeat(12);
        let named = format!("projects/{number}/locations/us-central1/batchPredictionJobs/42");
        let named = named.as_str();
        let fake = FakeVertex::start(vec![Reply::json(
            json!({"name": named, "state": "JOB_STATE_PENDING"}),
        )]);
        let handle = BatchPort::create(&mut model(&fake), &spec()).unwrap();
        assert_eq!(
            handle,
            JobHandle {
                name: named.to_owned()
            }
        );
    }

    #[test]
    fn a_job_is_searched_by_its_fixed_name() {
        let fake = FakeVertex::start(vec![
            Reply::json(json!({"batchPredictionJobs": [
                {"name": JOB, "displayName": "other"},
                {"name": JOB, "displayName": "enrich-surveys-0123456789abcdef"}]})),
            Reply::json(json!({})),
        ]);
        let mut model = model(&fake);
        let found = BatchPort::find(&mut model, "enrich-surveys-0123456789abcdef").unwrap();
        assert_eq!(
            found,
            Some(JobHandle {
                name: JOB.to_owned()
            })
        );
        assert!(
            fake.seen()[0]
                .path
                .contains("filter=display_name%3D%22enrich-surveys-0123456789abcdef%22")
        );
        assert_eq!(
            BatchPort::find(&mut model, "enrich-surveys-fedcba9876543210").unwrap(),
            None
        );
        // A name with a quote or a space never reaches the filter.
        assert!(BatchPort::find(&mut model, "a\" OR \"b").is_err());
    }

    #[test]
    fn the_states_of_a_job_map_to_four() {
        let status = |state: &str| {
            let fake = FakeVertex::start(vec![Reply::json(json!({"name": JOB, "state": state,
                "outputInfo": {"gcsOutputDirectory": "gs://example-bucket/out/prediction-1"}}))]);
            let result = BatchPort::status(
                &mut model(&fake),
                &JobHandle {
                    name: JOB.to_owned(),
                },
            );
            assert_eq!(fake.seen()[0].method, "GET");
            assert_eq!(fake.seen()[0].path, format!("/v1/{JOB}"));
            result
        };
        for (state, expected) in [
            ("JOB_STATE_QUEUED", JobState::Running),
            ("JOB_STATE_PENDING", JobState::Running),
            ("JOB_STATE_RUNNING", JobState::Running),
            ("JOB_STATE_SUCCEEDED", JobState::Succeeded),
            ("JOB_STATE_PARTIALLY_SUCCEEDED", JobState::Succeeded),
            ("JOB_STATE_FAILED", JobState::Failed),
            ("JOB_STATE_CANCELLED", JobState::Failed),
            ("JOB_STATE_EXPIRED", JobState::Expired),
        ] {
            let found = status(state).unwrap();
            assert_eq!(found.state, expected, "{state}");
            assert_eq!(
                found.output_dir.as_deref(),
                Some("gs://example-bucket/out/prediction-1")
            );
        }
        assert_eq!(
            status("JOB_STATE_SOMETHING_NEW").unwrap_err().kind,
            ModelErrorKind::InvalidOutput
        );
    }

    #[test]
    fn an_http_error_of_the_job_api_is_classified_like_a_model_error() {
        let fake = FakeVertex::start(vec![Reply {
            status: 403,
            body: "{}".into(),
            headers: vec![],
        }]);
        let error = BatchPort::status(
            &mut model(&fake),
            &JobHandle {
                name: JOB.to_owned(),
            },
        )
        .unwrap_err();
        assert_eq!(error.kind, ModelErrorKind::Auth);
        let fake = FakeVertex::start(vec![Reply {
            status: 503,
            body: "{}".into(),
            headers: vec![],
        }]);
        let error = BatchPort::create(&mut model(&fake), &spec()).unwrap_err();
        assert!(error.retryable());
    }

    #[test]
    fn a_request_line_carries_its_call_key_and_an_answer_is_read_by_it() {
        let fake = FakeVertex::start(vec![]);
        let model = model(&fake);
        let line =
            BatchPort::input_line(&model, &request(), "0123456789abcdef0123456789abcdef").unwrap();
        let line: Value = serde_json::from_str(&line).unwrap();
        let mut expected = golden(
            json!({"fileData":{"fileUri":"gs://example-bucket/audio.wav","mimeType":"audio/wav"}}),
        );
        expected["labels"]["enrich_call"] = json!("0123456789abcdef0123456789abcdef");
        assert_eq!(line, json!({ "request": expected }));
        // The output echoes the request: the key names it, wherever the line is.
        let output = json!({"status": "", "request": line["request"], "response": success()});
        assert_eq!(
            BatchPort::line_key(&model, &output).as_deref(),
            Some("0123456789abcdef0123456789abcdef")
        );
        assert_eq!(BatchPort::line_key(&model, &json!({"request": {}})), None);
        let answer = BatchPort::answer(&model, &output, &request().response_schema).unwrap();
        assert_eq!(answer.output, json!({"transcript": "hello"}));
        // Priced from the price list of the configuration, as an online answer is.
        assert!(
            (answer.cost_usd - (200.0 * 0.30 + 800.0 * 1.0 + 120.0 * 2.50) / 1e6).abs() < 1e-12
        );
        let failed = json!({"status": "internal error", "request": line["request"]});
        assert_eq!(
            BatchPort::answer(&model, &failed, &request().response_schema)
                .unwrap_err()
                .kind,
            ModelErrorKind::Permanent
        );
        let truncated =
            json!({"status": "", "response": {"candidates":[{"finishReason":"MAX_TOKENS"}]}});
        assert_eq!(
            BatchPort::answer(&model, &truncated, &request().response_schema)
                .unwrap_err()
                .kind,
            ModelErrorKind::OutputTruncated
        );
    }
}

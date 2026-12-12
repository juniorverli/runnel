//! Blocking Vertex adapter for the `runnel_enrich::Model` port. `VertexConfig` and all IO stay here: the
//! port and its request, response, usage, pricing and error types live in `runnel-enrich-engine`.

use base64::Engine as _;
use runnel_enrich::{
    Charge, Model, ModelError, ModelErrorKind, ModelPart, ModelRequest, ModelResponse, Pricing,
    TokenCount, Usage,
};
use runnel_gcp_auth::{GoogleAdcTokenProvider, GoogleAuthError, GoogleTokenPort};
use runnel_http::{HardenedOptions, hardened_blocking_client};
use serde_json::{Value, json};
use std::io::Read;
use std::time::{Duration, Instant, SystemTime};

pub const MAX_INLINE_AUDIO_BYTES: usize = 15 * 1024 * 1024;
/// The model names that take a thinking level instead of a thinking budget.
const GEMINI_3_MODEL_PREFIX: &str = "gemini-3";
/// The lowest thinking level a Gemini 3 model accepts; it stands for a thinking budget of 0.
const LOWEST_THINKING_LEVEL: &str = "MINIMAL";

#[derive(Clone, Debug)]
pub struct VertexConfig {
    pub project: String,
    pub location: String,
    pub pricing: Pricing,
    pub request_timeout: Duration,
    pub allow_inline_audio: bool,
}

pub struct VertexModel<A = GoogleAdcTokenProvider> {
    auth: A,
    config: VertexConfig,
    root: String,
    loopback: bool,
    client: Option<reqwest::blocking::Client>,
}

impl<A> std::fmt::Debug for VertexModel<A> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("VertexModel").finish_non_exhaustive()
    }
}

impl VertexModel {
    /// ADC and the cloud-platform scope, with a regional or global Vertex endpoint.
    pub fn production(config: VertexConfig) -> Result<Self, ModelError> {
        validate_config(&config)?;
        let host = if config.location == "global" {
            "aiplatform.googleapis.com".to_owned()
        } else {
            format!("{}-aiplatform.googleapis.com", config.location)
        };
        Ok(Self {
            auth: GoogleAdcTokenProvider::with_scopes(&[
                "https://www.googleapis.com/auth/cloud-platform",
            ]),
            config,
            root: format!("https://{host}/v1"),
            loopback: false,
            client: None,
        })
    }
}

impl VertexModel {
    /// ADC like [`Self::production`], with the origin of `enrich.model.endpoint` when one is set.
    /// Loopback HTTP uses [`Self::loopback`] with a placeholder token instead of ADC.
    pub fn with_endpoint(
        config: VertexConfig,
        endpoint: Option<&str>,
        allow_custom_endpoint: bool,
    ) -> Result<Self, ModelError> {
        let Some(endpoint) = endpoint else {
            return Self::production(config);
        };
        if !endpoint.starts_with("https://")
            || !runnel_enrich::is_acceptable_model_endpoint(endpoint, allow_custom_endpoint)
        {
            return Err(ModelError::new(ModelErrorKind::InvalidRequest));
        }
        let mut model = Self::production(config)?;
        model.root = format!("{}/v1", endpoint.trim_end_matches('/'));
        Ok(model)
    }
}

impl<A: GoogleTokenPort> VertexModel<A> {
    /// Only a checked loopback origin may override the production endpoint.
    pub fn loopback(endpoint: &str, config: VertexConfig, auth: A) -> Result<Self, ModelError> {
        let endpoint = runnel_gcp_auth::loopback_endpoint(endpoint)
            .ok_or_else(|| ModelError::new(ModelErrorKind::InvalidRequest))?;
        validate_config(&config)?;
        Ok(Self {
            auth,
            config,
            root: format!("{endpoint}/v1"),
            loopback: true,
            client: None,
        })
    }

    pub fn endpoint(&self, model: &str, method: &str) -> String {
        format!(
            "{}/projects/{}/locations/{}/publishers/google/models/{model}:{method}",
            self.root, self.config.project, self.config.location
        )
    }

    fn contents(&self, request: &ModelRequest) -> Result<Value, ModelError> {
        if request.parts.is_empty() || !valid_component(&request.model) {
            return Err(ModelError::new(ModelErrorKind::InvalidRequest));
        }
        let parts = request
            .parts
            .iter()
            .map(|part| self.part(part))
            .collect::<Result<Vec<_>, _>>()?;
        Ok(json!({"contents":[{"role":"user","parts":parts}],
            "systemInstruction":{"parts":[{"text":request.system_instruction}]}}))
    }

    fn part(&self, part: &ModelPart) -> Result<Value, ModelError> {
        let invalid = || ModelError::new(ModelErrorKind::InvalidRequest);
        let (uri, mime_type) = match part {
            ModelPart::Text(text) => return Ok(json!({"text":text})),
            ModelPart::Audio { uri, mime_type } => (uri, mime_type),
        };
        if mime_type.is_empty() || mime_type.chars().any(char::is_control) {
            return Err(invalid());
        }
        let url = reqwest::Url::parse(uri).map_err(|_| invalid())?;
        if !url.username().is_empty()
            || url.password().is_some()
            || url.query().is_some()
            || url.fragment().is_some()
        {
            return Err(invalid());
        }
        match url.scheme() {
            "gs" if url.host_str().is_some_and(|host| !host.is_empty()) && url.path().len() > 1 => {
                Ok(json!({"fileData":{"fileUri":uri,"mimeType":mime_type}}))
            }
            "file" if self.loopback || self.config.allow_inline_audio => {
                let path = url.to_file_path().map_err(|_| invalid())?;
                let file = std::fs::File::open(path).map_err(|_| invalid())?;
                if !file.metadata().map_err(|_| invalid())?.is_file() {
                    return Err(invalid());
                }
                let mut bytes = Vec::new();
                file.take((MAX_INLINE_AUDIO_BYTES + 1) as u64)
                    .read_to_end(&mut bytes)
                    .map_err(|_| invalid())?;
                if bytes.len() > MAX_INLINE_AUDIO_BYTES {
                    return Err(invalid());
                }
                Ok(
                    json!({"inlineData":{"mimeType":mime_type,"data":base64::engine::general_purpose::STANDARD.encode(bytes)}}),
                )
            }
            _ => Err(invalid()),
        }
    }

    pub(crate) fn generate_body(&self, request: &ModelRequest) -> Result<Value, ModelError> {
        if request.max_output_tokens == 0 {
            return Err(ModelError::new(ModelErrorKind::InvalidRequest));
        }
        let mut body = self.contents(request)?;
        body["generationConfig"] = json!({"responseMimeType":"application/json","responseSchema":request.response_schema,
            "temperature":0,"seed":request.seed,"maxOutputTokens":request.max_output_tokens,
            "thinkingConfig":thinking_config(&request.model, request.thinking_budget)?});
        body["labels"] =
            json!({"enrich_connection":request.connection,"enrich_op":request.operation});
        Ok(body)
    }

    /// A model call: `POST` of `body` to the model's `method` endpoint.
    fn post(&mut self, model: &str, method: &str, body: &Value) -> Result<Value, ModelError> {
        let url = self.endpoint(model, method);
        self.send(reqwest::Method::POST, url, Some(body))
    }

    /// One request with the ADC token and the hardened client. No raw HTTP, credential or provider
    /// errors escape this boundary. The model calls and the batch job calls both go through it.
    fn send(
        &mut self,
        method: reqwest::Method,
        url: String,
        body: Option<&Value>,
    ) -> Result<Value, ModelError> {
        let started = Instant::now();
        let token = self
            .auth
            .access_token(self.config.request_timeout)
            .map_err(|error| {
                ModelError::new(match error {
                    GoogleAuthError::Credentials => ModelErrorKind::Auth,
                    GoogleAuthError::Deadline => ModelErrorKind::Transport,
                })
            })?;
        let transport = || ModelError::new(ModelErrorKind::Transport);
        if self.client.is_none() {
            self.client = Some(
                hardened_blocking_client(&HardenedOptions {
                    https_only: !self.loopback,
                    never_retry: true,
                    ..HardenedOptions::https()
                })
                .map_err(|_| transport())?,
            );
        }
        let timeout = self
            .config
            .request_timeout
            .checked_sub(started.elapsed())
            .filter(|remaining| !remaining.is_zero())
            .ok_or_else(transport)?;
        let mut authorization = reqwest::header::HeaderValue::from_str(&format!(
            "Bearer {}",
            token.expose_to_authorization_header()
        ))
        .map_err(|_| ModelError::new(ModelErrorKind::Auth))?;
        authorization.set_sensitive(true);
        let mut request = self
            .client
            .as_ref()
            .ok_or_else(transport)?
            .request(method, url)
            .timeout(timeout)
            .header(reqwest::header::AUTHORIZATION, authorization);
        if let Some(body) = body {
            request = request
                .header(reqwest::header::CONTENT_TYPE, "application/json")
                .body(
                    serde_json::to_vec(body)
                        .map_err(|_| ModelError::new(ModelErrorKind::InvalidRequest))?,
                );
        }
        let mut response = request.send().map_err(|_| transport())?;
        let status = response.status().as_u16();
        let retry_after = response
            .headers()
            .get(reqwest::header::RETRY_AFTER)
            .and_then(|value| value.to_str().ok());
        if let Some(error) = http_error(status, retry_after, SystemTime::now()) {
            return Err(error);
        }
        const MAX_RESPONSE_BYTES: u64 = 1024 * 1024;
        if response
            .content_length()
            .is_some_and(|length| length > MAX_RESPONSE_BYTES)
            || response
                .headers()
                .get_all(reqwest::header::CONTENT_ENCODING)
                .iter()
                .any(|value| value != "identity")
        {
            return Err(ModelError::new(ModelErrorKind::InvalidOutput));
        }
        let mut bytes = Vec::new();
        response
            .by_ref()
            .take(MAX_RESPONSE_BYTES + 1)
            .read_to_end(&mut bytes)
            .map_err(|_| transport())?;
        if bytes.len() as u64 > MAX_RESPONSE_BYTES {
            return Err(ModelError::new(ModelErrorKind::InvalidOutput));
        }
        serde_json::from_slice(&bytes).map_err(|_| ModelError::new(ModelErrorKind::InvalidOutput))
    }
}

impl<A: GoogleTokenPort + Send> Model for VertexModel<A> {
    fn generate(&mut self, request: &ModelRequest) -> Result<ModelResponse, ModelError> {
        let validator = response_validator(&request.response_schema)?;
        let body = self.generate_body(request)?;
        let response = self.post(&request.model, "generateContent", &body)?;
        parse_generation(&response, &validator, self.config.pricing)
    }

    fn count_tokens(&mut self, request: &ModelRequest) -> Result<TokenCount, ModelError> {
        let body = self.contents(request)?;
        parse_token_count(&self.post(&request.model, "countTokens", &body)?)
    }
}

/// Gemini 3 models accept a thinking level. A zero budget maps to the lowest level.
fn thinking_config(model: &str, thinking_budget: u32) -> Result<Value, ModelError> {
    if !model.starts_with(GEMINI_3_MODEL_PREFIX) {
        return Ok(json!({"thinkingBudget": thinking_budget}));
    }
    if thinking_budget != 0 {
        return Err(ModelError::new(ModelErrorKind::InvalidRequest));
    }
    Ok(json!({"thinkingLevel": LOWEST_THINKING_LEVEL}))
}

fn valid_component(text: &str) -> bool {
    !text.is_empty()
        && text != "."
        && text != ".."
        && text
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"-_.".contains(&byte))
}

pub(crate) fn validate_config(config: &VertexConfig) -> Result<(), ModelError> {
    if !valid_component(&config.project)
        || !valid_component(&config.location)
        || config.request_timeout.is_zero()
        || [
            config.pricing.input_text,
            config.pricing.input_audio,
            config.pricing.output,
        ]
        .iter()
        .any(|price| !price.is_finite() || *price < 0.0)
    {
        return Err(ModelError::new(ModelErrorKind::InvalidRequest));
    }
    Ok(())
}

fn http_error(status: u16, retry_after: Option<&str>, now: SystemTime) -> Option<ModelError> {
    let kind = match status {
        200 => return None,
        401 | 403 => ModelErrorKind::Auth,
        429 => ModelErrorKind::RateLimited,
        500 | 502 | 503 | 504 => ModelErrorKind::Unavailable,
        _ => ModelErrorKind::Permanent,
    };
    let mut error = ModelError {
        kind,
        status: Some(status),
        retry_after: None,
        charge: None,
    };
    if error.retryable() {
        error.retry_after = retry_after.and_then(|value| {
            let value = value.trim();
            value
                .parse::<u64>()
                .ok()
                .map(Duration::from_secs)
                .or_else(|| {
                    httpdate::parse_http_date(value)
                        .ok()
                        .map(|date| date.duration_since(now).unwrap_or_default())
                })
        });
    }
    Some(error)
}

/// Only schema positions are converted. A property named `type` and enum values stay intact.
pub(crate) fn response_validator(schema: &Value) -> Result<jsonschema::Validator, ModelError> {
    fn normalize(schema: &Value) -> Value {
        let mut schema = schema.clone();
        if let Some(object) = schema.as_object_mut() {
            if object.remove("nullable") == Some(Value::Bool(true)) {
                // Wrap the whole non-null schema in `anyOf` rather than turning `type` into
                // `[T, "null"]`: keywords such as `enum` reject `null` unless they sit on the
                // non-null branch.
                return json!({"anyOf": [normalize(&schema), {"type": "null"}]});
            }
            if let Some(Value::String(kind)) = object.get_mut("type") {
                *kind = kind.to_ascii_lowercase();
            }
            if let Some(properties) = object.get_mut("properties").and_then(Value::as_object_mut) {
                for property in properties.values_mut() {
                    *property = normalize(property);
                }
            }
            for key in ["items", "additionalProperties"] {
                if let Some(value) = object.get_mut(key) {
                    *value = normalize(value);
                }
            }
            for key in ["anyOf", "allOf", "oneOf"] {
                if let Some(values) = object.get_mut(key).and_then(Value::as_array_mut) {
                    for value in values {
                        *value = normalize(value);
                    }
                }
            }
        }
        schema
    }
    jsonschema::validator_for(&normalize(schema))
        .map_err(|_| ModelError::new(ModelErrorKind::InvalidRequest))
}

fn required_count(object: &Value, key: &str) -> Result<u64, ModelError> {
    object
        .get(key)
        .and_then(Value::as_u64)
        .ok_or_else(|| ModelError::new(ModelErrorKind::InvalidOutput))
}

fn optional_count(object: &Value, key: &str) -> Result<u64, ModelError> {
    if object.get(key).is_none() {
        Ok(0)
    } else {
        required_count(object, key)
    }
}

fn audio_tokens(object: &Value) -> Result<u64, ModelError> {
    let Some(details) = object.get("promptTokensDetails") else {
        return Ok(0);
    };
    let details = details
        .as_array()
        .ok_or_else(|| ModelError::new(ModelErrorKind::InvalidOutput))?;
    let mut audio = 0u64;
    for detail in details {
        let count = required_count(detail, "tokenCount")?;
        if detail["modality"] == "AUDIO" {
            audio = audio
                .checked_add(count)
                .ok_or_else(|| ModelError::new(ModelErrorKind::InvalidOutput))?;
        }
    }
    Ok(audio)
}

fn parse_token_count(response: &Value) -> Result<TokenCount, ModelError> {
    let total_tokens = required_count(response, "totalTokens")?;
    let audio_tokens = audio_tokens(response)?;
    if audio_tokens > total_tokens {
        return Err(ModelError::new(ModelErrorKind::InvalidOutput));
    }
    Ok(TokenCount {
        total_tokens,
        audio_tokens,
    })
}

pub(crate) fn parse_generation(
    response: &Value,
    validator: &jsonschema::Validator,
    pricing: Pricing,
) -> Result<ModelResponse, ModelError> {
    let charge = generation_charge(response, pricing);
    let (output, model_version) = generation_output(response, validator).map_err(|mut error| {
        error.charge = charge;
        error
    })?;
    let charge = charge.ok_or_else(|| ModelError::new(ModelErrorKind::InvalidOutput))?;
    Ok(ModelResponse {
        output,
        model_version,
        usage: charge.usage,
        cost_usd: charge.cost_usd,
    })
}

fn generation_charge(response: &Value, pricing: Pricing) -> Option<Charge> {
    let metadata = &response["usageMetadata"];
    let usage = Usage {
        input_tokens: required_count(metadata, "promptTokenCount").ok()?,
        input_audio_tokens: audio_tokens(metadata).ok()?,
        output_tokens: optional_count(metadata, "candidatesTokenCount").ok()?,
        thoughts_tokens: optional_count(metadata, "thoughtsTokenCount").ok()?,
    };
    Some(Charge {
        usage,
        cost_usd: usage.cost_usd(&pricing)?,
    })
}

fn generation_output(
    response: &Value,
    validator: &jsonschema::Validator,
) -> Result<(Value, String), ModelError> {
    let invalid = || ModelError::new(ModelErrorKind::InvalidOutput);
    if response["promptFeedback"]["blockReason"]
        .as_str()
        .is_some_and(|reason| reason != "BLOCK_REASON_UNSPECIFIED")
    {
        return Err(ModelError::new(ModelErrorKind::Blocked));
    }
    let candidate = &response["candidates"][0];
    match candidate["finishReason"].as_str() {
        Some("STOP") => {}
        Some("MAX_TOKENS") => return Err(ModelError::new(ModelErrorKind::OutputTruncated)),
        Some("RECITATION") => return Err(ModelError::new(ModelErrorKind::Recitation)),
        Some("SAFETY" | "PROHIBITED_CONTENT" | "BLOCKLIST" | "SPII" | "IMAGE_SAFETY") => {
            return Err(ModelError::new(ModelErrorKind::Blocked));
        }
        _ => return Err(invalid()),
    }
    let parts = candidate["content"]["parts"]
        .as_array()
        .ok_or_else(invalid)?;
    let mut text = String::new();
    for part in parts {
        if part["thought"] != true {
            text.push_str(part["text"].as_str().ok_or_else(invalid)?);
        }
    }
    let output = serde_json::from_str(&text).map_err(|_| invalid())?;
    if !validator.is_valid(&output) {
        return Err(invalid());
    }
    let model_version = response["modelVersion"]
        .as_str()
        .filter(|version| !version.is_empty())
        .ok_or_else(invalid)?
        .to_owned();
    Ok((output, model_version))
}

mod batch;

#[cfg(test)]
#[path = "../tests/unit/vertex/tests.rs"]
mod tests;

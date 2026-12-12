//! The model a run calls: the Vertex adapter for the block's model settings.

use std::sync::Arc;
use std::time::Duration;

use runnel_enrich::{
    EnrichBlock, Model, ModelError, ModelErrorKind, ModelRequest, ModelResponse, Pricing,
    TokenCount,
};
use runnel_gcp_auth::{BigQueryAccessToken, GoogleAuthError, GoogleTokenPort};

use crate::batch::port::BatchPort;
use crate::vertex::{VertexConfig, VertexModel};

/// What a loopback endpoint gets as its bearer token. A loopback endpoint is a fake server or a
/// local proxy: it never receives an Application Default Credentials token, and the placeholder
/// is no credential.
const LOOPBACK_TOKEN: &str = "enrich-loopback-placeholder";

/// Makes the model of one worker thread.
pub type ModelFactory = dyn Fn() -> Box<dyn Model> + Send + Sync;

struct Placeholder;

impl GoogleTokenPort for Placeholder {
    fn access_token(&mut self, _: Duration) -> Result<BigQueryAccessToken, GoogleAuthError> {
        BigQueryAccessToken::from_value(LOOPBACK_TOKEN)
    }
}

/// A model that refuses every call, for a worker whose model could not be built. The model was
/// built once before the run, so this is not reached unless the settings changed under it.
struct Unavailable;

impl Model for Unavailable {
    fn generate(&mut self, _: &ModelRequest) -> Result<ModelResponse, ModelError> {
        Err(ModelError::new(ModelErrorKind::InvalidRequest))
    }

    fn count_tokens(&mut self, _: &ModelRequest) -> Result<TokenCount, ModelError> {
        Err(ModelError::new(ModelErrorKind::InvalidRequest))
    }
}

fn config(block: &EnrichBlock) -> VertexConfig {
    VertexConfig {
        project: block.model.project.clone(),
        location: block.model.location.clone(),
        pricing: block.model.pricing.unwrap_or(Pricing {
            input_text: 0.0,
            input_audio: 0.0,
            output: 0.0,
        }),
        request_timeout: Duration::from_secs(u64::from(block.rate.request_timeout_seconds)),
        allow_inline_audio: block.audio.allow_inline_audio,
    }
}

fn build(block: &EnrichBlock) -> Result<Box<dyn Model>, ModelError> {
    let config = config(block);
    let endpoint = block.model.endpoint.as_deref();
    match endpoint.filter(|endpoint| runnel_gcp_auth::loopback_endpoint(endpoint).is_some()) {
        Some(endpoint) => {
            VertexModel::loopback(endpoint, config, Placeholder).map(|m| Box::new(m) as _)
        }
        None => VertexModel::with_endpoint(config, endpoint, block.model.allow_custom_endpoint)
            .map(|m| Box::new(m) as _),
    }
}

/// The factory of the block's model, after one model was built to check the settings.
pub fn factory(block: &EnrichBlock) -> Result<Arc<ModelFactory>, ModelError> {
    build(block)?;
    let block = block.clone();
    Ok(Arc::new(move || {
        build(&block).unwrap_or_else(|_| Box::new(Unavailable))
    }))
}

/// The batch job API of the block's model: the same Vertex settings, token and client as the model.
pub fn batch_port(block: &EnrichBlock) -> Result<Box<dyn BatchPort>, ModelError> {
    let config = config(block);
    let endpoint = block.model.endpoint.as_deref();
    match endpoint.filter(|endpoint| runnel_gcp_auth::loopback_endpoint(endpoint).is_some()) {
        Some(endpoint) => {
            VertexModel::loopback(endpoint, config, Placeholder).map(|m| Box::new(m) as _)
        }
        None => VertexModel::with_endpoint(config, endpoint, block.model.allow_custom_endpoint)
            .map(|m| Box::new(m) as _),
    }
}

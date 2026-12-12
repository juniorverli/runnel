//! The model of the last step of a batch window: it answers from what the batch recorded and never
//! calls a provider.
//!
//! When every answer of a window is in the result cache or recorded as a failure, the executor runs
//! over the window to build the rows. Every call it makes is a cache hit except the calls the job
//! could not answer: for those it asks this model, which gives back the failure the batch recorded.

use std::sync::Arc;

use runnel_enrich::{
    Model, ModelError, ModelErrorKind, ModelRequest, ModelResponse, TokenCount, call_key,
};

use super::records::BatchStore;

/// A model that replays the failures of a batch.
pub struct ReplayModel {
    store: Arc<BatchStore>,
}

impl ReplayModel {
    pub fn new(store: Arc<BatchStore>) -> Self {
        Self { store }
    }
}

impl Model for ReplayModel {
    fn generate(&mut self, request: &ModelRequest) -> Result<ModelResponse, ModelError> {
        match self.store.failure(&call_key(request)) {
            Ok(Some(code)) => Err(ModelError::new(kind_of_code(&code))),
            // Not answered and not failed: the stage checks before it runs the executor, so this is
            // a store that failed or changed under the run. Retryable, so the window is not
            // committed with a failure that is not the provider's.
            Ok(None) | Err(_) => Err(ModelError::new(ModelErrorKind::Unavailable)),
        }
    }

    fn count_tokens(&mut self, _: &ModelRequest) -> Result<TokenCount, ModelError> {
        Err(ModelError::new(ModelErrorKind::Unavailable))
    }
}

/// The kind of error a recorded code stands for. A code this version does not know is permanent.
pub fn kind_of_code(code: &str) -> ModelErrorKind {
    match code {
        "invalid_request" => ModelErrorKind::InvalidRequest,
        "blocked" => ModelErrorKind::Blocked,
        "recitation" => ModelErrorKind::Recitation,
        "output_truncated" => ModelErrorKind::OutputTruncated,
        "invalid_output" => ModelErrorKind::InvalidOutput,
        _ => ModelErrorKind::Permanent,
    }
}

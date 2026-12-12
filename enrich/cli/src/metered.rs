//! A model that counts its calls against the three token limits, for the commands that call the model
//! outside the executor (`runnel-enrich taxonomy propose`). Before each call it measures the input, reserves
//! the call's worst case against the per-call limits, the stage total and the installation total, and
//! after the call it records what the call cost with the stage's other spend, so the totals the next
//! `runnel-enrich run` reads include it.

use std::sync::{Arc, Mutex, PoisonError};

use runnel_enrich::{
    Charge, Meter, MeterStop, Model, ModelError, ModelErrorKind, ModelRequest, ModelResponse,
    SpendRecorder, TokenCount,
};

use crate::spend::Spend;

/// What stopped a call, for the command to report once the model has returned its refusal.
pub type StopSlot = Arc<Mutex<Option<MeterStop>>>;

/// The model of a command, with its calls counted.
pub struct Metered {
    inner: Box<dyn Model>,
    meter: Arc<Meter>,
    recorder: Box<dyn SpendRecorder + Send>,
    stop: StopSlot,
}

impl Metered {
    pub fn new(
        inner: Box<dyn Model>,
        meter: Arc<Meter>,
        recorder: Box<dyn SpendRecorder + Send>,
        stop: StopSlot,
    ) -> Self {
        Self {
            inner,
            meter,
            recorder,
            stop,
        }
    }

    fn refuse(&self, stop: MeterStop) -> ModelError {
        *self.stop.lock().unwrap_or_else(PoisonError::into_inner) = Some(stop);
        // Not retryable: the caller gives up at once.
        ModelError::new(ModelErrorKind::Permanent)
    }

    fn pay(&self, reserved: u64, charge: Option<Charge>) -> Result<(), ModelError> {
        let used = charge.map_or(0, |charge| Spend::from(charge).tokens);
        if let Some(charge) = charge {
            self.recorder
                .record(charge)
                .map_err(|_| ModelError::new(ModelErrorKind::Permanent))?;
        }
        self.meter
            .settle(reserved, used)
            .map_err(|_| ModelError::new(ModelErrorKind::Permanent))
    }
}

impl Model for Metered {
    fn generate(&mut self, request: &ModelRequest) -> Result<ModelResponse, ModelError> {
        let input = self.inner.count_tokens(request)?.total_tokens;
        let reserved = self
            .meter
            .reserve(input, u64::from(request.max_output_tokens))
            .map_err(|stop| self.refuse(stop))?;
        match self.inner.generate(request) {
            Ok(response) => {
                self.pay(reserved, Some(response.charge()))?;
                Ok(response)
            }
            Err(error) => {
                self.pay(reserved, error.charge)?;
                Err(error)
            }
        }
    }

    fn count_tokens(&mut self, request: &ModelRequest) -> Result<TokenCount, ModelError> {
        self.inner.count_tokens(request)
    }
}

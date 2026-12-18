//! The credential events of a token pool, said in the run's log: a credential the API rate limits
//! rests until its reset, and one it refuses is out for the run. The event names the credential by
//! the config key that holds it, never by its value. Every other observation goes on to the observer
//! the run already had.
use std::sync::Arc;
use std::time::Duration;

use runnel_core::execution::{
    RequestObserver, RequestPurpose, RetryAttempt, RetryReason, RotationStage, SecretClass,
    StatusClass, TransportCause,
};
use runnel_core::file_download::{FileLandingEvent, FileSignal, FileStage, StorageClass};
use serde_json::json;

use super::log;

pub(crate) struct CredentialLog {
    inner: Option<Arc<dyn RequestObserver>>,
    run_id: String,
    pipeline_id: String,
}

impl CredentialLog {
    pub(crate) fn new(
        inner: Option<Arc<dyn RequestObserver>>,
        run_id: &str,
        pipeline_id: &str,
    ) -> Self {
        Self {
            inner,
            run_id: run_id.to_owned(),
            pipeline_id: pipeline_id.to_owned(),
        }
    }

    fn say(&self, message: &str, stream: &str, credential: &str) {
        log::emit(&json!({
            "severity": "WARNING",
            "message": message,
            "run_id": self.run_id,
            "pipeline_id": self.pipeline_id,
            "stream": stream,
            "credential": credential,
        }));
    }
}

impl CredentialLog {
    /// The line for a step of a refresh-token rotation that failed. `stage` is the closed step
    /// and `reason` the closed class of the failure; no secret name, reference, version or value
    /// is in it. A failed claim or write fails the run, and the write also means the provider
    /// already spent the old token, so those are ERROR; a failed release only leaves the claim
    /// held for the next run to find, so it is WARNING.
    fn secret_rotation_line(&self, stage: RotationStage, class: SecretClass) -> serde_json::Value {
        let severity = if stage == RotationStage::Release {
            "WARNING"
        } else {
            "ERROR"
        };
        json!({
            "severity": severity,
            "message": "runnel_secret_rotation_failed",
            "run_id": self.run_id,
            "pipeline_id": self.pipeline_id,
            "stage": stage.as_str(),
            "reason": class.as_str(),
        })
    }

    /// The WARNING line for a call to the file sink that is tried again, with the closed labels of
    /// the stage and of the store's answer, and the key of the object when the event carries one.
    fn file_retry_line(
        &self,
        event: &FileLandingEvent<'_>,
        (stage, class): (FileStage, StorageClass),
        (attempt, max_attempts): (u32, u32),
    ) -> serde_json::Value {
        let reason = if class == StorageClass::Timeout {
            "sink_deadline"
        } else {
            "sink_storage"
        };
        let mut line = json!({
            "severity": "WARNING",
            "message": "runnel_file_retry",
            "run_id": self.run_id,
            "pipeline_id": self.pipeline_id,
            "stream": event.stream,
            "stage": stage.as_str(),
            "storage_class": class.as_str(),
            "reason": reason,
            "attempt": attempt,
            "max_attempts": max_attempts,
        });
        if let Some(key) = event.file_key {
            line["file_key"] = json!(key);
        }
        line
    }
}

impl RequestObserver for CredentialLog {
    fn attempt_finished(&self, stream: &str, status: StatusClass, duration: Duration) {
        if let Some(inner) = &self.inner {
            inner.attempt_finished(stream, status, duration);
        }
    }

    fn attempt_failed(&self, stream: &str, cause: TransportCause, duration: Duration) {
        if let Some(inner) = &self.inner {
            inner.attempt_failed(stream, cause, duration);
        }
    }

    fn retry_scheduled(&self, stream: &str, reason: RetryReason, attempt: RetryAttempt) {
        if let Some(inner) = &self.inner {
            inner.retry_scheduled(stream, reason, attempt);
        }
    }

    fn backoff_waited(&self, stream: &str, duration: Duration) {
        if let Some(inner) = &self.inner {
            inner.backoff_waited(stream, duration);
        }
    }

    fn auxiliary_attempt_finished(
        &self,
        purpose: RequestPurpose,
        stream: Option<&str>,
        status: StatusClass,
        duration: Duration,
    ) {
        if let Some(inner) = &self.inner {
            inner.auxiliary_attempt_finished(purpose, stream, status, duration);
        }
    }

    fn files_landed(&self, stream: &str, status: &'static str, count: u64) {
        if let Some(inner) = &self.inner {
            inner.files_landed(stream, status, count);
        }
    }

    fn pages_read(&self, stream: &str, count: u64) {
        if let Some(inner) = &self.inner {
            inner.pages_read(stream, count);
        }
    }

    fn file_bytes_stored(&self, stream: &str, bytes: u64) {
        if let Some(inner) = &self.inner {
            inner.file_bytes_stored(stream, bytes);
        }
    }

    fn file_landing(&self, event: &FileLandingEvent<'_>) {
        if let FileSignal::Retry {
            stage,
            class,
            attempt,
            max_attempts,
        } = event.signal
        {
            log::emit(&self.file_retry_line(event, (stage, class), (attempt, max_attempts)));
        }
        // The run is known here, so its pipeline joins the signal on its way to the metrics.
        if let Some(inner) = &self.inner {
            inner.file_landing(&FileLandingEvent {
                pipeline_id: &self.pipeline_id,
                ..*event
            });
        }
    }

    fn partition_retries(&self, stream: &str, outcome: &'static str, count: u64) {
        if let Some(inner) = &self.inner {
            inner.partition_retries(stream, outcome, count);
        }
    }

    fn budget_group_request(&self, group: &str) {
        if let Some(inner) = &self.inner {
            inner.budget_group_request(group);
        }
    }

    fn budget_group_waited(&self, group: &str, duration: Duration) {
        if let Some(inner) = &self.inner {
            inner.budget_group_waited(group, duration);
        }
    }

    fn credential_rested(&self, stream: &str, credential: &str) {
        self.say("runnel_credential_rested", stream, credential);
        if let Some(inner) = &self.inner {
            inner.credential_rested(stream, credential);
        }
    }

    fn credential_removed(&self, stream: &str, credential: &str) {
        self.say("runnel_credential_removed", stream, credential);
        if let Some(inner) = &self.inner {
            inner.credential_removed(stream, credential);
        }
    }

    fn secret_rotation_failed(&self, stage: RotationStage, class: SecretClass) {
        log::emit(&self.secret_rotation_line(stage, class));
        if let Some(inner) = &self.inner {
            inner.secret_rotation_failed(stage, class);
        }
    }
}

#[cfg(test)]
#[path = "../../tests/unit/commands/credential_log.rs"]
mod tests;

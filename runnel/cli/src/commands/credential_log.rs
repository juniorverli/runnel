//! The credential events of a token pool, said in the run's log: a credential the API rate limits
//! rests until its reset, and one it refuses is out for the run. The event names the credential by
//! the config key that holds it, never by its value. Every other observation goes on to the observer
//! the run already had.
use std::sync::Arc;
use std::time::Duration;

use runnel_core::execution::{RequestObserver, RetryAttempt, RetryReason, StatusClass};
use serde_json::json;

use super::log;

pub(crate) struct CredentialLog {
    inner: Option<Arc<dyn RequestObserver>>,
    run_id: String,
    connection_id: String,
}

impl CredentialLog {
    pub(crate) fn new(
        inner: Option<Arc<dyn RequestObserver>>,
        run_id: &str,
        connection_id: &str,
    ) -> Self {
        Self {
            inner,
            run_id: run_id.to_owned(),
            connection_id: connection_id.to_owned(),
        }
    }

    fn say(&self, message: &str, stream: &str, credential: &str) {
        log::emit(&json!({
            "severity": "WARNING",
            "message": message,
            "run_id": self.run_id,
            "connection_id": self.connection_id,
            "stream": stream,
            "credential": credential,
        }));
    }
}

impl RequestObserver for CredentialLog {
    fn attempt_finished(&self, stream: &str, status: StatusClass, duration: Duration) {
        if let Some(inner) = &self.inner {
            inner.attempt_finished(stream, status, duration);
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

    fn files_landed(&self, stream: &str, status: &'static str, count: u64) {
        if let Some(inner) = &self.inner {
            inner.files_landed(stream, status, count);
        }
    }

    fn file_bytes_stored(&self, stream: &str, bytes: u64) {
        if let Some(inner) = &self.inner {
            inner.file_bytes_stored(stream, bytes);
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
}

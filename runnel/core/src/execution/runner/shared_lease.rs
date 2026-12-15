//! The run's lease supervisor, shared by the workers of a parallel pool behind one lock.
use super::super::{LeaseSupervisor, Result};
use chrono::{DateTime, Utc};
use std::{collections::BTreeMap, sync::Mutex, time::Duration};

pub(super) struct SharedLease<'a, 'lease> {
    pub(super) inner: &'a Mutex<&'lease mut (dyn LeaseSupervisor + 'lease)>,
    pub(super) run_id: Option<String>,
}

impl LeaseSupervisor for SharedLease<'_, '_> {
    fn take_cursor_boundary(&mut self, index: usize) -> BTreeMap<String, u32> {
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take_cursor_boundary(index)
    }

    fn take_http_validators(&mut self, index: usize) -> Option<crate::commit::HttpValidators> {
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take_http_validators(index)
    }

    fn record_context(
        &mut self,
        stream: &str,
        now: DateTime<Utc>,
    ) -> Result<Option<crate::mapping::RecordContext>> {
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .record_context(stream, now)
    }

    fn adopt_pointer_generation(&mut self, generation: u64) {
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .adopt_pointer_generation(generation);
    }

    fn pointer_generation(&self) -> Option<u64> {
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .pointer_generation()
    }

    fn commit_checkpoint(
        &mut self,
        stream: &str,
        identity: &crate::mapping::OutputIdentity,
        objects: Vec<crate::commit::ObjectRef>,
        checkpoint: &crate::commit::CursorCheckpoint,
        clock: &dyn Fn() -> DateTime<Utc>,
        work_left: &dyn Fn() -> Option<Duration>,
    ) -> Result<Option<u64>> {
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .commit_checkpoint(stream, identity, objects, checkpoint, clock, work_left)
    }

    #[allow(clippy::too_many_arguments)]
    fn commit_checkpoint_with_observation(
        &mut self,
        stream: &str,
        identity: &crate::mapping::OutputIdentity,
        objects: Vec<crate::commit::ObjectRef>,
        checkpoint: &crate::commit::CursorCheckpoint,
        observation: Option<crate::execution::SourceSchemaObservation>,
        clock: &dyn Fn() -> DateTime<Utc>,
        work_left: &dyn Fn() -> Option<Duration>,
    ) -> Result<Option<u64>> {
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .commit_checkpoint_with_observation(
                stream,
                identity,
                objects,
                checkpoint,
                observation,
                clock,
                work_left,
            )
    }

    fn with_checkpoint_control(
        &mut self,
        now: DateTime<Utc>,
        work_left: Duration,
        publish: &mut dyn FnMut(&mut dyn crate::commit::CommitControlPort, Duration),
    ) {
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .with_checkpoint_control(now, work_left, publish);
    }

    fn before_effect(&mut self, now: DateTime<Utc>) -> Result<()> {
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .before_effect(now)
    }

    fn bound_timeout(&self, now: DateTime<Utc>, timeout: Duration) -> Result<Duration> {
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .bound_timeout(now, timeout)
    }

    fn bound_effect_timeout(&self, now: DateTime<Utc>, timeout: Duration) -> Result<Duration> {
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .bound_effect_timeout(now, timeout)
    }

    fn record_secret_versions(
        &mut self,
        pins: &BTreeMap<String, String>,
        now: DateTime<Utc>,
    ) -> Result<()> {
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .record_secret_versions(pins, now)
    }

    fn source_job_run_id(&self) -> Option<&str> {
        self.run_id.as_deref()
    }

    fn read_source_job_record(
        &mut self,
        key: &str,
        now: DateTime<Utc>,
        timeout: Duration,
    ) -> Result<Option<(u64, Vec<u8>)>> {
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .read_source_job_record(key, now, timeout)
    }

    fn compare_and_swap_source_job_record(
        &mut self,
        key: &str,
        expected_generation: Option<u64>,
        bytes: Vec<u8>,
        now: DateTime<Utc>,
        timeout: Duration,
    ) -> Result<u64> {
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .compare_and_swap_source_job_record(key, expected_generation, bytes, now, timeout)
    }
}

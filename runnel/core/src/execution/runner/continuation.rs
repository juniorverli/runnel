//! Continuing an interrupted full refresh: the stream's pagination position and the pages it
//! staged are saved after each complete page, and a later attempt starts after the last one.
//!
//! Nothing here decides what is safe to carry: [`crate::commit`] does. This only asks the lease
//! supervisor to start or continue the generation, restores the position it returns, and saves
//! the next one once the sink has handed over the page's objects.
use super::read_window::Window;
use super::{super as execution, Runner};
use crate::commit::{ContinuationHandle, ContinuationPosition, ObjectRef, Start};
use execution::pagination::PageState;
use execution::{
    Clock, ContinuationStreamReport, ExecutionError, HttpPort, Mode, RecordSink, Result,
};

/// Pages are confirmed at least this often while any are waiting, however small the sink's
/// open object is: a crash then repeats at most this much reading.
const CONFIRM_INTERVAL: std::time::Duration = std::time::Duration::from_secs(60);

/// The generation one full-refresh stream holds in this run.
pub(in crate::execution) struct StreamContinuation {
    handle: ContinuationHandle,
    /// The run's elapsed time at the last confirmation (or the start).
    last_confirmed: std::time::Duration,
    /// Every confirmed object in page order: earlier attempts' and this attempt's own.
    pub(super) objects: Vec<ObjectRef>,
    pub(super) report: ContinuationStreamReport,
}

impl<H: HttpPort + ?Sized, C: Clock + ?Sized, S: RecordSink + ?Sized> Runner<'_, '_, '_, H, C, S> {
    fn continues(&self, window: &Window<'_>) -> bool {
        matches!(self.mode, Mode::Extract)
            && !window.parent
            && !window.auxiliary
            && !window.schema_sample
            && self.plan.continues_stream(window.index)
    }

    /// Start or continue the stream's generation, once, before its first request. Returns the
    /// pagination state to read from when a saved position was restored.
    pub(super) fn continuation_begin(&mut self, window: &Window<'_>) -> Result<Option<PageState>> {
        let index = window.index;
        if !self.continues(window) || self.continuations.contains_key(&index) {
            return Ok(None);
        }
        let policy = self
            .plan
            .continuation_policy()
            .ok_or(ExecutionError::Configuration)?;
        if !self.sink.confirms_pages() {
            return Err(ExecutionError::Configuration);
        }
        self.before_effect()?;
        let clock = &*self.clock;
        let supervisor = self
            .lease_supervisor
            .as_deref_mut()
            .ok_or(ExecutionError::Configuration)?;
        let identity = supervisor
            .connection_id()
            .and_then(|connection| self.plan.continuation_identity(connection, index))
            .ok_or(ExecutionError::Configuration)?;
        let begun = supervisor.continuation_begin(&identity, policy.max_age, &|| clock.now())?;
        let mut report = ContinuationStreamReport::default();
        let (state, objects) = match begun.start {
            Start::Resume(resumed) => {
                let state = PageState::restore(&resumed.position.page)?;
                report.resumed = true;
                report.carried_pages = resumed.pages;
                report.carried_records = resumed.records;
                report.attempts = u32::try_from(resumed.attempts).unwrap_or(u32::MAX);
                self.mapped_record_ordinals.insert(
                    index,
                    usize::try_from(resumed.position.mapped_ordinal)
                        .map_err(|_| ExecutionError::SourceJobControl)?,
                );
                if let Some(observation) = resumed.position.observation {
                    self.report
                        .source_schema_observations
                        .insert(index, observation);
                }
                (Some(state), resumed.objects)
            }
            Start::Fresh { restart } => {
                report.restart_reason = restart;
                report.attempts = 1;
                (None, Vec::new())
            }
        };
        self.continuations.insert(
            index,
            StreamContinuation {
                handle: begun.handle,
                last_confirmed: self.clock.elapsed(),
                objects,
                report,
            },
        );
        Ok(state)
    }

    /// A page is complete and another follows: take the objects the sink staged for it and save
    /// them with the position of the next page, before that page is requested. Past the bound a
    /// generation keeps, pages stop being confirmed and accumulate in the sink as in any run.
    pub(super) fn continuation_confirm(
        &mut self,
        window: &Window<'_>,
        state: &PageState,
    ) -> Result<()> {
        let index = window.index;
        let Some(mut continuation) = self.continuations.remove(&index) else {
            return Ok(());
        };
        let confirmed = continuation.confirm_into(self, index, state);
        self.continuations.insert(index, continuation);
        confirmed
    }

    /// What every stream's continuation did, and the objects each carries to the final commit.
    pub(super) fn continuation_outcome(
        &mut self,
    ) -> (
        execution::ContinuationReport,
        std::collections::BTreeMap<usize, Vec<ObjectRef>>,
    ) {
        let mut report = execution::ContinuationReport::default();
        let mut carried = std::collections::BTreeMap::new();
        for (index, continuation) in std::mem::take(&mut self.continuations) {
            if let Some(key) = self
                .plan
                .selected
                .iter()
                .position(|selected| *selected == index)
                .and_then(|position| self.plan.selected_stream_keys.get(position))
            {
                report.streams.insert(key.clone(), continuation.report);
            }
            carried.insert(index, continuation.objects);
        }
        (report, carried)
    }
}

impl StreamContinuation {
    fn confirm_into<H: HttpPort + ?Sized, C: Clock + ?Sized, S: RecordSink + ?Sized>(
        &mut self,
        runner: &mut Runner<'_, '_, '_, H, C, S>,
        index: usize,
        state: &PageState,
    ) -> Result<()> {
        if !self
            .handle
            .has_room(crate::commit::MAX_CONTINUATION_PAGE_OBJECTS)
        {
            return Ok(());
        }
        let now = runner.clock.elapsed();
        if !runner.sink.page_confirmation_due(index)
            && now.saturating_sub(self.last_confirmed) < CONFIRM_INTERVAL
        {
            return Ok(());
        }
        let Some(page) = state.snapshot() else {
            return Ok(());
        };
        runner.before_effect()?;
        let objects = runner
            .sink
            .take_confirmed_page_objects(index)
            .map_err(|_| ExecutionError::Sink)?
            .ok_or(ExecutionError::Configuration)?;
        let position = ContinuationPosition {
            page,
            mapped_ordinal: runner
                .mapped_record_ordinals
                .get(&index)
                .copied()
                .unwrap_or(0) as u64,
            observation: runner
                .report
                .source_schema_observations
                .get(&index)
                .copied(),
        };
        let clock = &*runner.clock;
        runner
            .lease_supervisor
            .as_deref_mut()
            .ok_or(ExecutionError::Configuration)?
            .continuation_confirm(&mut self.handle, objects.clone(), position, &|| clock.now())?;
        self.objects.extend(objects);
        self.last_confirmed = now;
        self.report.confirmed_pages += 1;
        Ok(())
    }
}

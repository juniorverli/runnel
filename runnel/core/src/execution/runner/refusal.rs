//! Telling the sink which budget ended a run: the run's outcome code is `execution_failed` whatever
//! stopped it, so the limit, its remedy and the run's settings go to the sink as the run ends.
use super::super as execution;
use super::Runner;
use super::read_window::{Window, WindowRead};
use execution::{Clock, ExecutionError, HttpPort, RecordSink, Result};
use serde_json::{Map, Value};
use std::{collections::VecDeque, sync::Arc};

impl<H: HttpPort + ?Sized, C: Clock + ?Sized, S: RecordSink + ?Sized> Runner<'_, '_, '_, H, C, S> {
    /// Read one window to its last page (see `read_window_pages`), and when a budget ended it, tell
    /// the sink which limit it was.
    pub(super) fn read_window(
        &mut self,
        window: &Window<'_>,
        interval: &mut Map<String, Value>,
        split_depth: usize,
        intervals: &mut VecDeque<(Map<String, Value>, usize)>,
        collected: &mut super::parent_rows::ParentRows,
    ) -> Result<WindowRead> {
        let memory = Arc::clone(self.usage.memory());
        let rejections = memory.metrics().rejections;
        let parent_refusals = self.usage.parent_refusals();
        let result = self.read_window_pages(window, interval, split_depth, intervals, collected);
        if result
            .as_ref()
            .err()
            .is_some_and(|error| matches!(error.primary_error(), ExecutionError::Budget))
        {
            let metrics = memory.metrics();
            // The limit the run was at: a memory refusal the budget counted during this window,
            // else a parent-row refusal, else a quota at its ceiling. Other budget errors do not identify their cause.
            let limit = if metrics.rejections > rejections {
                execution::BudgetLimit::Memory
            } else if self.usage.parent_refusals() > parent_refusals {
                execution::BudgetLimit::ParentRows
            } else if self.report.records >= self.limits.records {
                execution::BudgetLimit::Records
            } else if self.report.pages >= self.limits.pages {
                execution::BudgetLimit::Pages
            } else if self.report.requests >= self.limits.requests {
                execution::BudgetLimit::Requests
            } else if self.report.partitions >= self.limits.partitions {
                execution::BudgetLimit::Partitions
            } else {
                execution::BudgetLimit::Unknown
            };
            let refusal = execution::BudgetRefusal {
                limit,
                memory_limit_bytes: metrics.limit_bytes,
                memory_held_bytes: memory.used(),
                memory_peak_bytes: metrics.peak_bytes,
                batch_bytes: self.plan.resources.batch_bytes,
                record_bytes: self.plan.resources.record_bytes,
                page_size: window
                    .stream
                    .pagination
                    .as_ref()
                    .and_then(super::super::pagination::Pagination::configured_size),
                records: self.report.records,
                pages: self.report.pages,
                requests: self.report.requests,
            };
            self.sink.budget_refused(window.index, &refusal);
        }
        result
    }
}

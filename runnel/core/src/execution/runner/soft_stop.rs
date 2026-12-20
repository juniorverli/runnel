//! The soft stop: a stream that has used the share of the run's deadline `limits.soft_stop` names
//! opens no new request window. The run keeps the windows it read in full, ends the stream at the
//! end of the last of them (as a stream does that holds no more windows than its partition limit
//! allows), and reports `windows_remaining`, so the next run, or the next of a `--max-runs`
//! chain, continues from there instead of this one failing at its deadline with nothing committed.
use super::super as execution;
use super::Runner;
use super::read_window::Window;
use execution::cursor::{CursorKind, parse_cursor_datetime};
use execution::{Clock, HttpPort, Mode, RecordSink, Result};
use serde_json::Value;

impl<H: HttpPort + ?Sized, C: Clock + ?Sized, S: RecordSink + ?Sized> Runner<'_, '_, '_, H, C, S> {
    /// Whether a soft stop may end the windows of this stream: an unpartitioned stream with a
    /// stepped datetime cursor that the run extracts (a parent, a sample and a data feed read
    /// differently), in a pipeline whose `limits.soft_stop` is below 1.
    fn soft_stop_applies(&self, window: &Window<'_>) -> bool {
        self.plan.soft_stop < 1.0
            && matches!(self.mode, Mode::Extract)
            && !window.parent
            && !window.auxiliary
            && !window.schema_sample
            && self.sample_max_records.is_none()
            && window.stream.partition.is_none()
            && window.partition.is_empty()
            && window.stream.cursor.as_ref().is_some_and(|cursor| {
                cursor.kind == CursorKind::Datetime && cursor.step.is_some() && !cursor.data_feed
            })
    }

    /// Whether the run has used its soft share of the time it may work.
    pub(super) fn soft_stop_reached(&self) -> bool {
        let used = self.clock.elapsed().saturating_sub(self.start);
        used >= self.limits.elapsed.mul_f64(self.plan.soft_stop)
    }

    /// Stop this stream's windows now, when the soft stop calls for it: `completed_end` is the end
    /// of the last window read in full (the windows before it were read in full too) and
    /// `windows_left` how many are still queued. Returns whether the stream ended.
    ///
    /// Two things keep a run from stopping where it would repeat itself: a stream with no window
    /// read in full yet never stops, and neither does one whose last complete window ends at or
    /// before the cursor it began from (a lookback window), so the cursor of a run that stops
    /// always moves forward.
    pub(super) fn soft_stop_before(
        &mut self,
        window: &Window<'_>,
        completed_end: Option<&Value>,
        windows_left: usize,
    ) -> Result<bool> {
        let Some(end) = completed_end else {
            return Ok(false);
        };
        if !self.soft_stop_applies(window) || !self.soft_stop_reached() {
            return Ok(false);
        }
        let Some(cursor) = window.stream.cursor.as_ref() else {
            return Ok(false);
        };
        let Ok(end_at) = parse_cursor_datetime(cursor, end) else {
            return Ok(false);
        };
        if let Some(committed) = window.state.get(&cursor.field) {
            match parse_cursor_datetime(cursor, committed) {
                Ok(committed) if end_at > committed => {}
                _ => return Ok(false),
            }
        }
        self.end_before_windows_left(window.index, window.stream, Some(end.clone()))?;
        self.report.soft_stops.insert(window.index, windows_left);
        Ok(true)
    }
}

//! End-of-pass sync-token observation after the terminal page is delivered.
use super::Runner;
use super::read_window::Window;
use crate::execution::{Clock, ExecutionError, HttpPort, Mode, RecordSink, Result, SyncMode};
use crate::expression::Context;
use serde_json::{Map, Value};
use std::collections::BTreeMap;

impl<H: HttpPort + ?Sized, C: Clock + ?Sized, S: RecordSink + ?Sized> Runner<'_, '_, '_, H, C, S> {
    pub(super) fn observe_terminal_sync_token(
        &mut self,
        window: &Window<'_>,
        interval: &Map<String, Value>,
        response: &Value,
        headers: &BTreeMap<String, String>,
    ) -> Result<()> {
        let index = window.index;
        if window.parent
            || window.auxiliary
            || !matches!(self.mode, Mode::Extract | Mode::Read)
            || !self
                .plan
                .selected
                .iter()
                .zip(&self.plan.selected_modes)
                .any(|(&selected, mode)| selected == index && *mode == SyncMode::Incremental)
        {
            return Ok(());
        }
        let Some(token) = window
            .stream
            .cursor
            .as_ref()
            .and_then(|cursor| cursor.sync_token.as_ref())
        else {
            return Ok(());
        };
        let context = Context {
            config: &self.config,
            partition: window.partition,
            interval,
            state: window.state,
            now: self.now,
        };
        let headers = serde_json::to_value(headers).map_err(|_| ExecutionError::Response)?;
        let candidate = token.candidate(&context, response, &headers, self.usage.memory())?;
        let value = if let Some(token) = candidate {
            serde_json::json!({
                "state_type": "sync_token",
                "token": token,
                "committed_at": self.clock.now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
            })
        } else {
            self.cursor_states
                .get(&index)
                .cloned()
                .unwrap_or_else(|| serde_json::json!({"state_type": "sync_token"}))
        };
        self.cursor_candidates.insert(index, value);
        Ok(())
    }
}

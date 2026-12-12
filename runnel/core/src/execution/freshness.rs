//! Freshness computed from successfully committed datetime checkpoints.
use super::{Clock, ExecutionPlan, SyncMode};
use crate::commit::{CursorCheckpoint, CursorStateKind, PARTITIONED_CURSOR_STATE_SCHEMA_VERSION};
use chrono::{DateTime, Utc};
use serde_json::Value;
use std::{collections::BTreeMap, sync::Arc, time::Duration};

/// Only identifiers and a computed duration cross the freshness metrics port.
pub trait FreshnessObserver: Send + Sync {
    fn freshness_lag(&self, connection_id: &str, stream: &str, lag: Duration);
}

impl ExecutionPlan {
    /// Set the optional freshness observer in the plan's runtime context.
    pub fn set_freshness_observer(&mut self, observer: Option<Arc<dyn FreshnessObserver>>) {
        self.freshness_observer = observer;
    }

    /// Called after publication succeeds, with final checkpoints including retained prior state.
    /// Cursor boundaries on a manifest are digests, so freshness is computed before discarding
    /// the actual checkpoint values. Those values never leave core through the observer.
    pub(super) fn record_freshness(
        &self,
        connection_id: &str,
        checkpoints: &BTreeMap<usize, CursorCheckpoint>,
        clock: &(impl Clock + ?Sized),
    ) {
        let Some(observer) = &self.freshness_observer else {
            return;
        };
        let now = clock.now();
        for (index, mode) in self.selected.iter().zip(&self.selected_modes) {
            if *mode != SyncMode::Incremental {
                continue;
            }
            let Some(checkpoint) = checkpoints.get(index).filter(|checkpoint| {
                checkpoint.kind == CursorStateKind::Datetime
                    && checkpoint.sync_mode == SyncMode::Incremental
            }) else {
                continue;
            };
            let parse = |value: &Value| -> Option<DateTime<Utc>> {
                if self.source_document_plan.is_some() {
                    DateTime::parse_from_rfc3339(value.as_str()?)
                        .ok()
                        .map(|value| value.to_utc())
                } else {
                    let stream = self.execution_stream(*index, &BTreeMap::new(), now);
                    super::cursor::parse_cursor_datetime(stream.cursor.as_ref()?, value).ok()
                }
            };
            let newest = if checkpoint.schema_version == PARTITIONED_CURSOR_STATE_SCHEMA_VERSION {
                checkpoint
                    .value
                    .as_object()
                    .and_then(|states| states.values().filter_map(parse).max())
            } else {
                parse(&checkpoint.value)
            };
            if let Some(newest) = newest {
                let lag = now
                    .signed_duration_since(newest)
                    .to_std()
                    .unwrap_or(Duration::ZERO);
                let name = self
                    .source_document_plan
                    .as_ref()
                    .and_then(|plan| plan.streams.get(*index))
                    .map(|stream| stream.name.as_str())
                    .or_else(|| {
                        self.streams
                            .get(*index)
                            .map(|stream| stream.metric_stream.as_str())
                    });
                if let Some(name) = name {
                    observer.freshness_lag(connection_id, name, lag);
                }
            }
        }
    }
}

//! Durable full-refresh continuation in the interpreter: the opt-in policy, which streams may
//! use it, the identity of a stream's generation, which failures let the next attempt continue,
//! and the plain-data report of what a run did. The protocol itself is [`crate::commit`]'s.
use super::plan::Stream;
use super::{ExecutionError, ExecutionPlan, SourceHttpFailureCategory, SyncMode};
use serde_json::Value;
use std::{collections::BTreeMap, time::Duration};

/// The largest page token Runnel sends, in bytes.
pub(super) const MAX_TOKEN_BYTES: usize = 16_384;

/// Token digests a saved position keeps.
pub(super) const TRAIL_DIGESTS: usize = 32;

/// Where a full-refresh stream's pagination stood after a complete page, saved so a later
/// attempt can ask for the next one. The token is opaque and never shown: `Debug` redacts it.
#[derive(Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PageSnapshot {
    pub(super) page: usize,
    pub(super) offset: usize,
    pub(super) token: Value,
    /// Hex digests of the last tokens, oldest first.
    pub(super) trail: Vec<String>,
}

impl std::fmt::Debug for PageSnapshot {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PageSnapshot")
            .field("page", &self.page)
            .field("offset", &self.offset)
            .field("token", &"<redacted>")
            .field("trail", &self.trail.len())
            .finish()
    }
}

impl PageSnapshot {
    /// Whether the snapshot could have been taken by [`PageState::snapshot`].
    pub fn is_valid(&self) -> bool {
        let token = match &self.token {
            Value::String(text) => !text.is_empty() && text.len() <= MAX_TOKEN_BYTES,
            Value::Number(_) => true,
            _ => false,
        };
        self.page >= 1
            && token
            && self.trail.len() <= TRAIL_DIGESTS
            && self
                .trail
                .iter()
                .all(|digest| digest.len() == 64 && digest.bytes().all(|b| b.is_ascii_hexdigit()))
    }
}

/// Shortest and longest saved-position age a connection may ask for, in seconds.
pub const MIN_RESUME_MAX_AGE_SECONDS: u64 = 60;
pub const MAX_RESUME_MAX_AGE_SECONDS: u64 = 604_800;
pub const DEFAULT_RESUME_MAX_AGE_SECONDS: u64 = 3_600;

/// A connection's opt-in (`resume_full_refresh`): complete pages are kept so an interrupted full
/// refresh continues, and a position older than `max_age` is discarded.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ContinuationPolicy {
    pub max_age: Duration,
}

impl ContinuationPolicy {
    pub fn from_seconds(seconds: u64) -> Option<Self> {
        (MIN_RESUME_MAX_AGE_SECONDS..=MAX_RESUME_MAX_AGE_SECONDS)
            .contains(&seconds)
            .then(|| Self {
                max_age: Duration::from_secs(seconds),
            })
    }
}

/// What one stream's continuation did in a run (see [`crate::commit::ContinuationSummary`]).
pub type ContinuationStreamReport = crate::commit::ContinuationSummary;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ContinuationReport {
    /// By stream key.
    pub streams: BTreeMap<String, ContinuationStreamReport>,
}

/// What is wrong with a GCS destination's `resume_full_refresh` settings that the documents alone
/// show (a pointer and a message); the compiled streams are checked when the plan is built.
pub(crate) fn resume_violation(
    destination: &serde_json::Value,
    incremental_selected: bool,
) -> Option<(&'static str, &'static str)> {
    const FLAG: &str = "/resume_full_refresh";
    const AGE: &str = "/resume_max_age_seconds";
    let flag = destination.get("resume_full_refresh");
    if flag.is_some_and(|value| !value.is_boolean()) {
        return Some((FLAG, "resume_full_refresh must be a boolean."));
    }
    let enabled = flag == Some(&serde_json::Value::Bool(true));
    if let Some(age) = destination.get("resume_max_age_seconds") {
        if !enabled {
            return Some((
                AGE,
                "resume_max_age_seconds needs resume_full_refresh: true.",
            ));
        }
        if age.as_u64().is_none_or(|seconds| {
            !(MIN_RESUME_MAX_AGE_SECONDS..=MAX_RESUME_MAX_AGE_SECONDS).contains(&seconds)
        }) {
            return Some((
                AGE,
                "resume_max_age_seconds must be a whole number from 60 to 604800.",
            ));
        }
    }
    if enabled
        && destination
            .get("stream_overrides")
            .and_then(serde_json::Value::as_object)
            .is_none_or(|overrides| overrides.is_empty())
        && destination
            .get("write_mode")
            .and_then(serde_json::Value::as_str)
            .is_some_and(|mode| !matches!(mode, "append" | "overwrite"))
    {
        return Some((
            FLAG,
            "resume_full_refresh needs write_mode append or overwrite.",
        ));
    }
    if enabled && incremental_selected {
        return Some((
            FLAG,
            "resume_full_refresh applies to full-refresh streams; an incremental stream is selected.",
        ));
    }
    None
}

impl ExecutionError {
    /// Whether an attempt that ended with this error lets the next one continue its saved pages:
    /// a stop that says nothing about the data or the credentials (cancellation, the run's
    /// deadline, a lost lease, a rate-limit or budget-group wait too long to take, a transport failure, or a
    /// source that kept answering 408, 429 or 5xx). Authentication, configuration, mapping,
    /// budget, schema and sink failures would repeat, so the next attempt starts over.
    pub fn allows_continuation(&self) -> bool {
        match self.primary_error() {
            Self::Cancelled
            | Self::Deadline
            | Self::WaitExceedsBudget
            | Self::WaitExceedsMaximum
            | Self::BudgetGroupWaitExceeded
            | Self::Lease
            | Self::Http
            // The record is fenced by its own generation; the next attempt checks it again.
            | Self::SourceJobControl => true,
            Self::SourceHttp(diagnostic) => {
                diagnostic.stop_reason.is_none()
                    && (diagnostic.category == SourceHttpFailureCategory::TransientError
                        || diagnostic.status.is_some_and(|status| status >= 500))
            }
            _ => false,
        }
    }
}

/// Why `stream` cannot continue a saved position, if it cannot: the full-refresh scope is one
/// unpartitioned request window read page by page with a cursor token.
fn stream_violation(stream: &Stream) -> Option<&'static str> {
    if stream.partition.is_some() || stream.cursor.is_some() {
        Some(
            "resume_full_refresh does not support a partitioned stream or one with an incremental cursor.",
        )
    } else if stream.async_retriever.is_some()
        || stream.dynamic_schema.is_some()
        || stream.json_rpc
        || stream.query.iter().any(|(_, parameter)| {
            matches!(
                parameter,
                super::request::QueryParameter::DynamicProperties { .. }
            )
        })
        || stream
            .property_chunks()
            .is_some_and(|(chunks, _)| chunks.len() > 1)
    {
        Some(
            "resume_full_refresh does not support an asynchronous, dynamic, JSON-RPC or property-chunked stream.",
        )
    } else if stream.pagination_reset.is_some() || stream.request_window_splitting.is_some() {
        Some(
            "resume_full_refresh does not support a stream with pagination reset or window splitting.",
        )
    } else if !stream
        .pagination
        .as_ref()
        .is_some_and(super::pagination::Pagination::resumable)
    {
        Some(
            "resume_full_refresh needs cursor-token pagination (not a page or offset count or a RequestPath token).",
        )
    } else {
        None
    }
}

impl ExecutionPlan {
    /// The opt-in policy, when the connection asked for continuation.
    pub fn continuation_policy(&self) -> Option<ContinuationPolicy> {
        self.continuation
    }

    /// Whether the plan keeps complete pages of its full-refresh streams so an interrupted run
    /// continues. The sink must confirm pages too (`RecordSink::confirms_pages`).
    pub fn resumes_full_refresh(&self) -> bool {
        self.continuation.is_some()
    }

    /// Set or clear the opt-in. A plan whose selection is outside the supported scope is refused
    /// before anything runs.
    ///
    /// # Errors
    /// The part of the selection [`continuation_scope_violation`](Self::continuation_scope_violation)
    /// names; the plan keeps its previous setting.
    pub fn set_continuation(
        &mut self,
        policy: Option<ContinuationPolicy>,
    ) -> std::result::Result<(), &'static str> {
        let previous = std::mem::replace(&mut self.continuation, policy);
        // A plan whose streams are still stand-ins for HTTP-resolved ones is checked when it is
        // resolved, and again before a run's first effect.
        match self
            .continuation_scope_violation()
            .filter(|_| !self.requires_dynamic_resolution)
        {
            Some(reason) => {
                self.continuation = previous;
                Err(reason)
            }
            None => Ok(()),
        }
    }

    /// What keeps the selection from continuing, if anything: checked offline and again before a
    /// run's first effect.
    pub fn continuation_scope_violation(&self) -> Option<&'static str> {
        self.continuation?;
        if self.source_document_plan.is_some() {
            return Some(
                "resume_full_refresh does not support a source compiled by a registered source family.",
            );
        }
        if self.selected.len() != 1 {
            return Some("resume_full_refresh needs exactly one selected stream.");
        }
        let Some(destination) = &self.destination else {
            return Some("resume_full_refresh needs the GCS destination.");
        };
        if destination
            .write_mode_of(self.selected[0])
            .is_deduplicated()
        {
            return Some("resume_full_refresh needs write_mode append or overwrite.");
        }
        for (position, index) in self.selected.iter().copied().enumerate() {
            if self.selected_modes.get(position) != Some(&SyncMode::FullRefresh) {
                return Some(
                    "resume_full_refresh applies to full-refresh streams; an incremental stream is selected.",
                );
            }
            if self.delegated_incremental.contains_key(&index) {
                return Some(
                    "resume_full_refresh does not support a stream that delegates to an incremental branch.",
                );
            }
            if let Some(reason) = self.streams.get(index).and_then(stream_violation) {
                return Some(reason);
            }
        }
        None
    }

    /// The identity of the generation a selected stream's continuation keeps.
    pub(super) fn continuation_identity(
        &self,
        connection_id: &str,
        index: usize,
    ) -> Option<crate::commit::ContinuationIdentity> {
        let position = self.selected.iter().position(|item| *item == index)?;
        Some(crate::commit::ContinuationIdentity {
            connection_id: connection_id.to_owned(),
            stream: self.selected_stream_keys.get(position)?.clone(),
            source_semantic_sha256: self.manifest_inputs.source_semantic_sha256.clone(),
            connection_semantic_sha256: self.manifest_inputs.connection_semantic_sha256.clone(),
            destination_semantic_sha256: self.manifest_inputs.destination_semantic_sha256.clone(),
            write_mode: self.destination_write_modes.get(position).copied()?,
            output: self.output_identity_of(index)?.clone(),
            maintenance_sha256: None,
        })
    }

    /// End the generations of the streams that continue: the attempt failed in a way the next
    /// one must not continue from. Best effort: a generation that stays open is only re-checked.
    pub(super) fn close_continuations(
        &self,
        store: &mut impl crate::commit::CommitControlPort,
        holder: &crate::commit::Holder<'_>,
        clock: &dyn Fn() -> chrono::DateTime<chrono::Utc>,
        timeout: Duration,
    ) {
        for &index in &self.selected {
            if let Some(identity) = self
                .continues_stream(index)
                .then(|| self.continuation_identity(holder.connection_id, index))
                .flatten()
            {
                let _ = crate::commit::close_continuation(store, holder, &identity, clock, timeout);
            }
        }
    }

    /// Whether the selected stream `index` is read under a continuation.
    pub(super) fn continues_stream(&self, index: usize) -> bool {
        self.continuation.is_some() && self.selected.contains(&index)
    }
}

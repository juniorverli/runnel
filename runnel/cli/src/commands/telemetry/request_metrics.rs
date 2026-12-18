//! OpenTelemetry adapter for the core's source request metrics port.
use opentelemetry::KeyValue;
use opentelemetry::metrics::{Counter, Gauge, Histogram, Meter};
use runnel_core::execution::{
    RequestObserver, RequestPurpose, RetryAttempt, RetryReason, StatusClass, TransportCause,
};
use runnel_core::file_download::{FileLandingEvent, FileSignal};
use runnel_core::sources::failure::is_safe_token;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::Duration;

/// The most `stream` labels one pipeline reports; later streams of that pipeline report as `other`.
/// Above the 36 streams of the largest known run, so none of them collapses.
const MAX_STREAMS_PER_PIPELINE: usize = 64;
/// The hard maximum of `stream` labels over every pipeline of the process, so a project with many
/// pipelines cannot grow the series without bound; streams past it report as `other`.
const MAX_STREAM_LABELS_TOTAL: usize = 512;
/// The most `budget_group` labels the process reports; later groups report as `other`.
const MAX_GROUP_LABELS: usize = 32;
const BACKOFF_BOUNDARIES: &[f64] = &[0.1, 0.5, 1.0, 2.0, 4.0, 8.0, 16.0, 32.0, 60.0];

/// The stream labels each pipeline has used, with the two caps that bound them. A pipeline's
/// streams count against its own cap, so one wide pipeline cannot push another's into `other`; the
/// total cap is the hard maximum over all of them.
pub(super) struct StreamRegistry {
    per_pipeline: usize,
    total_max: usize,
    total: usize,
    seen: BTreeMap<String, BTreeSet<String>>,
}

impl Default for StreamRegistry {
    fn default() -> Self {
        Self::with_limits(MAX_STREAMS_PER_PIPELINE, MAX_STREAM_LABELS_TOTAL)
    }
}

impl StreamRegistry {
    pub(super) fn with_limits(per_pipeline: usize, total_max: usize) -> Self {
        Self {
            per_pipeline,
            total_max,
            total: 0,
            seen: BTreeMap::new(),
        }
    }

    /// Whether `stream` of `pipeline` may be a label: it already is one, or both caps have room.
    fn admit(&mut self, pipeline: &str, stream: &str) -> bool {
        let known = self.seen.get(pipeline);
        if known.is_some_and(|streams| streams.contains(stream)) {
            return true;
        }
        let used = known.map_or(0, BTreeSet::len);
        if used >= self.per_pipeline || self.total >= self.total_max {
            return false;
        }
        self.seen
            .entry(pipeline.to_owned())
            .or_default()
            .insert(stream.to_owned());
        self.total += 1;
        true
    }
}

/// One registry for the whole process, shared even across provider lifetimes.
static STREAM_LABELS: LazyLock<Arc<Mutex<StreamRegistry>>> =
    LazyLock::new(|| Arc::new(Mutex::new(StreamRegistry::default())));
/// The `budget_group` labels of the process, kept apart from the stream labels.
static GROUP_LABELS: LazyLock<Mutex<BTreeSet<String>>> =
    LazyLock::new(|| Mutex::new(BTreeSet::new()));

pub(super) struct RequestMetrics {
    requests: Counter<u64>,
    retries: Counter<u64>,
    backoff: Histogram<f64>,
    duration: Histogram<f64>,
    pages: Counter<u64>,
    labels: Arc<Mutex<StreamRegistry>>,
    freshness: Gauge<f64>,
    files: Counter<u64>,
    file_bytes: Counter<u64>,
    file_attempts: Counter<u64>,
    file_retries: Counter<u64>,
    partition_retries: Counter<u64>,
    group_requests: Counter<u64>,
    group_waits: Counter<u64>,
    group_wait_seconds: Counter<f64>,
}

impl RequestMetrics {
    pub(super) fn new(meter: &Meter) -> Self {
        Self::with_labels(meter, Arc::clone(&STREAM_LABELS))
    }

    fn with_labels(meter: &Meter, labels: Arc<Mutex<StreamRegistry>>) -> Self {
        Self {
            requests: meter
                .u64_counter("runnel.http.requests")
                .with_unit("{request}")
                .with_description("Source HTTP request attempts ({request})")
                .build(),
            retries: meter
                .u64_counter("runnel.http.retries")
                .with_unit("{request}")
                .with_description("Source HTTP retries scheduled ({request})")
                .build(),
            backoff: meter
                .f64_histogram("runnel.http.backoff.seconds")
                .with_unit("s")
                .with_description("Time spent waiting before source HTTP retries (s)")
                .with_boundaries(BACKOFF_BOUNDARIES.to_vec())
                .build(),
            duration: meter
                .f64_histogram("runnel.http.request.duration")
                .with_unit("s")
                .with_description("Source HTTP transport send duration (s)")
                .build(),
            pages: meter
                .u64_counter("runnel.pages")
                .with_unit("{page}")
                .with_description("Source pages read by a run ({page})")
                .build(),
            freshness: meter
                .f64_gauge("runnel.stream.freshness.lag")
                .with_unit("s")
                .with_description(
                    "Lag of the newest committed datetime cursor behind the run clock (s)",
                )
                .build(),
            files: meter
                .u64_counter("runnel.files")
                .with_unit("{file}")
                .with_description("Raw files landed by a run, by outcome status ({file})")
                .build(),
            file_bytes: meter
                .u64_counter("runnel.file.bytes")
                .with_unit("By")
                .with_description("Bytes of raw files written to the destination (By)")
                .build(),
            file_attempts: meter
                .u64_counter("runnel.file.attempts")
                .with_unit("{attempt}")
                .with_description(
                    "Calls to the file sink by stage (lookup, upload, seal, adopt) and result: ok, retried (repeated inside the sink) or failed ({attempt})",
                )
                .build(),
            file_retries: meter
                .u64_counter("runnel.file.retries")
                .with_unit("{retry}")
                .with_description(
                    "Calls to the file sink tried again, by stage and the class of the answer that earned the retry ({retry})",
                )
                .build(),
            partition_retries: meter
                .u64_counter("runnel.partition_retries")
                .with_unit("{partition}")
                .with_description(
                    "Owed child partitions by retry outcome: retried, landed_late, owed, postponed, dropped_<reason> ({partition})",
                )
                .build(),
            group_requests: meter
                .u64_counter("runnel.budget_group.requests")
                .with_unit("{request}")
                .with_description(
                    "Source requests drawn from a shared budget_group window ({request})",
                )
                .build(),
            group_waits: meter
                .u64_counter("runnel.budget_group.waits")
                .with_unit("{wait}")
                .with_description("Waits for a budget_group window or Retry-After pause ({wait})")
                .build(),
            group_wait_seconds: meter
                .f64_counter("runnel.budget_group.wait.duration")
                .with_unit("s")
                .with_description("Time spent waiting for a budget_group window or pause (s)")
                .build(),
            labels,
        }
    }

    fn group(group: &str) -> KeyValue {
        let mut labels = GROUP_LABELS
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let label = if labels.contains(group) || labels.len() < MAX_GROUP_LABELS {
            labels.insert(group.to_owned());
            group
        } else {
            "other"
        };
        KeyValue::new("budget_group", label.to_owned())
    }

    /// The stream label of `stream` within `pipeline`'s own cap.
    fn stream(&self, pipeline: &str, stream: &str) -> KeyValue {
        let admitted = self
            .labels
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .admit(pipeline, stream);
        let label = if admitted { stream } else { "other" };
        KeyValue::new("stream", label.to_owned())
    }

    /// The labels every stream series carries: the pipeline (left out when none is known, as for
    /// an observer that no run scoped) and the stream. `extra` follows.
    fn series(&self, pipeline: &str, stream: &str, extra: &[KeyValue]) -> Vec<KeyValue> {
        let mut labels = Vec::with_capacity(extra.len() + 2);
        if !pipeline.is_empty() {
            labels.push(KeyValue::new("pipeline_id", pipeline.to_owned()));
        }
        labels.push(self.stream(pipeline, stream));
        labels.extend_from_slice(extra);
        labels
    }

    /// The observer of one pipeline's runs: every stream series it reports carries `pipeline_id`
    /// and counts its streams against that pipeline's cap. An empty `pipeline_id` reports none.
    pub(super) fn scoped(self: &Arc<Self>, pipeline_id: &str) -> PipelineRequests {
        PipelineRequests {
            metrics: Arc::clone(self),
            pipeline: pipeline_id.to_owned(),
        }
    }
}

/// [`RequestMetrics`] seen from the runs of one pipeline.
pub(super) struct PipelineRequests {
    metrics: Arc<RequestMetrics>,
    pipeline: String,
}

impl RequestObserver for PipelineRequests {
    fn attempt_finished(&self, stream: &str, status: StatusClass, duration: Duration) {
        let metrics = &self.metrics;
        let attributes = metrics.series(
            &self.pipeline,
            stream,
            &[KeyValue::new("status_class", status.as_str())],
        );
        metrics.requests.add(1, &attributes);
        metrics.duration.record(duration.as_secs_f64(), &attributes);
    }
    fn attempt_failed(&self, stream: &str, cause: TransportCause, duration: Duration) {
        let metrics = &self.metrics;
        let attributes = metrics.series(
            &self.pipeline,
            stream,
            &[
                KeyValue::new("status_class", StatusClass::TransportError.as_str()),
                KeyValue::new("cause", cause.as_str()),
            ],
        );
        metrics.requests.add(1, &attributes);
        metrics.duration.record(duration.as_secs_f64(), &attributes);
    }
    fn retry_scheduled(&self, stream: &str, reason: RetryReason, _attempt: RetryAttempt) {
        let metrics = &self.metrics;
        metrics.retries.add(
            1,
            &metrics.series(
                &self.pipeline,
                stream,
                &[KeyValue::new("reason", reason.as_str())],
            ),
        );
    }
    fn backoff_waited(&self, stream: &str, duration: Duration) {
        let metrics = &self.metrics;
        metrics.backoff.record(
            duration.as_secs_f64(),
            &metrics.series(&self.pipeline, stream, &[]),
        );
    }
    fn auxiliary_attempt_finished(
        &self,
        purpose: RequestPurpose,
        stream: Option<&str>,
        status: StatusClass,
        duration: Duration,
    ) {
        // The same series as the source attempts, apart by `purpose`. A token call has no stream.
        let metrics = &self.metrics;
        let own = [
            KeyValue::new("status_class", status.as_str()),
            KeyValue::new("purpose", purpose.as_str()),
        ];
        let attributes = match stream {
            Some(stream) => metrics.series(&self.pipeline, stream, &own),
            None => {
                let mut labels = Vec::with_capacity(3);
                if !self.pipeline.is_empty() {
                    labels.push(KeyValue::new("pipeline_id", self.pipeline.clone()));
                }
                labels.extend_from_slice(&own);
                labels
            }
        };
        metrics.requests.add(1, &attributes);
        metrics.duration.record(duration.as_secs_f64(), &attributes);
    }
    fn files_landed(&self, stream: &str, status: &'static str, count: u64) {
        let metrics = &self.metrics;
        metrics.files.add(
            count,
            &metrics.series(&self.pipeline, stream, &[KeyValue::new("status", status)]),
        );
    }
    fn file_bytes_stored(&self, stream: &str, bytes: u64) {
        if bytes > 0 {
            let metrics = &self.metrics;
            metrics
                .file_bytes
                .add(bytes, &metrics.series(&self.pipeline, stream, &[]));
        }
    }
    fn file_landing(&self, event: &FileLandingEvent<'_>) {
        let metrics = &self.metrics;
        // The run's own wrapper fills the pipeline in; this scope is the fallback.
        let pipeline = if event.pipeline_id.is_empty() {
            self.pipeline.as_str()
        } else {
            event.pipeline_id
        };
        let owner = KeyValue::new("pipeline_id", pipeline.to_owned());
        match event.signal {
            FileSignal::Attempt { stage, result, .. } => metrics.file_attempts.add(
                1,
                &[
                    owner,
                    KeyValue::new("stage", stage.as_str()),
                    KeyValue::new("result", result.as_str()),
                ],
            ),
            FileSignal::Retry { stage, class, .. } => metrics.file_retries.add(
                1,
                &[
                    owner,
                    KeyValue::new("stage", stage.as_str()),
                    KeyValue::new("storage_class", class.as_str()),
                ],
            ),
            // The file that stopped the run: no page finished, so `files_landed` never counted it.
            // The reason is one of the closed tokens of the landing refusals.
            FileSignal::Failed { reason } => metrics.files.add(
                1,
                &metrics.series(
                    pipeline,
                    event.stream,
                    &[
                        KeyValue::new("status", "failed"),
                        KeyValue::new(
                            "reason",
                            if is_safe_token(reason) {
                                reason
                            } else {
                                "other"
                            },
                        ),
                    ],
                ),
            ),
        }
    }
    fn pages_read(&self, stream: &str, count: u64) {
        let metrics = &self.metrics;
        metrics
            .pages
            .add(count, &metrics.series(&self.pipeline, stream, &[]));
    }
    fn partition_retries(&self, stream: &str, outcome: &'static str, count: u64) {
        let metrics = &self.metrics;
        metrics.partition_retries.add(
            count,
            &metrics.series(&self.pipeline, stream, &[KeyValue::new("outcome", outcome)]),
        );
    }
    fn budget_group_request(&self, group: &str) {
        self.metrics
            .group_requests
            .add(1, &[RequestMetrics::group(group)]);
    }
    fn budget_group_waited(&self, group: &str, duration: Duration) {
        let attributes = [RequestMetrics::group(group)];
        self.metrics.group_waits.add(1, &attributes);
        self.metrics
            .group_wait_seconds
            .add(duration.as_secs_f64(), &attributes);
    }
}

#[cfg(test)]
#[path = "../../../tests/unit/commands/telemetry/stream_labels.rs"]
mod tests;

impl runnel_core::execution::FreshnessObserver for RequestMetrics {
    fn freshness_lag(&self, pipeline_id: &str, stream: &str, lag: Duration) {
        self.freshness.record(
            lag.as_secs_f64(),
            &[
                KeyValue::new("pipeline_id", pipeline_id.to_owned()),
                self.stream(pipeline_id, stream),
            ],
        );
    }
}

use super::super as execution;
use super::parent_rows::ParentRows;
use super::partitions::{PartitionProduct, RouterStorage, RouterValues};
use super::read_window::{Window, WindowRead};
use super::{Runner, value_at_path};
use crate::expression::Context;
use execution::cursor::{CursorKind, Partition, parse_cursor_datetime};
use execution::{
    CancellationPort, Clock, ExecutionError, HttpPort, HttpRequest, HttpResponse,
    HttpStreamResponse, Mode, RecordSink, Result, Stream,
};
use serde_json::{Map, Value};
use std::{
    collections::{BTreeSet, VecDeque},
    sync::Arc,
    time::Duration,
};

/// An accepted response: whole, or with its body still to be read.
pub(in crate::execution) enum Sent {
    Buffered(HttpResponse),
    Streamed(StreamedResponse),
    /// A rule answered `REDUCE_PAGE_SIZE`: the page was refused as too big and none of it was
    /// read. The paginator decides what is asked for next.
    Reduce(execution::SourceHttpDiagnostic),
}

/// A response whose status and headers were judged and whose body is a reader. The byte
/// reservation travels with it and is settled once the body has been read.
pub(in crate::execution) struct StreamedResponse {
    pub(in crate::execution) status: u16,
    pub(in crate::execution) headers: std::collections::BTreeMap<String, String>,
    pub(in crate::execution) body: Box<dyn std::io::Read + Send>,
    pub(in crate::execution) reservation:
        Option<execution::concurrency::ResponseReservation<'static>>,
    pub(in crate::execution) max_bytes: usize,
    /// What the head of this response said (status, attempts), for a failure that only the body
    /// can cause: an oversized one is reported with the status it arrived under.
    pub(in crate::execution) diagnostic: Option<crate::execution::SourceHttpDiagnostic>,
}

/// What the port handed back, before the retry rules have judged it.
enum Arrival {
    Whole(HttpResponse),
    Open(HttpStreamResponse),
}

impl Arrival {
    /// The head of the response as the retry rules see it, and the body still unread.
    fn split(self) -> (HttpResponse, Option<Box<dyn std::io::Read + Send>>) {
        match self {
            Self::Whole(response) => (response, None),
            Self::Open(response) => (
                HttpResponse {
                    status: response.status,
                    headers: response.headers,
                    body: Vec::new(),
                },
                Some(response.body),
            ),
        }
    }
}

impl<H: HttpPort + ?Sized, C: Clock + ?Sized, S: RecordSink + ?Sized> Runner<'_, '_, '_, H, C, S> {
    fn persists_partition_state(&self, index: usize, stream: &Stream) -> bool {
        matches!(self.mode, Mode::Extract | Mode::Read)
            && stream.cursor.is_some()
            && stream.partitioned_state()
            && (self.sample_compute_cursor
                || self
                    .plan
                    .selected
                    .iter()
                    .zip(&self.plan.selected_modes)
                    .any(|(&selected, mode)| {
                        selected == index && *mode == execution::SyncMode::Incremental
                    }))
    }

    pub(super) fn state_for_partition(
        &self,
        index: usize,
        stream: &Stream,
        partition: &Map<String, Value>,
    ) -> Result<Map<String, Value>> {
        let Some(cursor) = &stream.cursor else {
            return Ok(Map::new());
        };
        // A fresh incremental partition must be safe before its first request,
        // even when there is no committed checkpoint to look up yet.
        let partition_key = if self.persists_partition_state(index, stream) {
            Some(execution::cursor::partition_state_key(partition)?)
        } else {
            None
        };
        let Some(checkpoint) = self.cursor_states.get(&index) else {
            return Ok(Map::new());
        };
        if cursor.kind == CursorKind::SyncToken {
            return checkpoint
                .as_object()
                .cloned()
                .ok_or(ExecutionError::Configuration);
        }
        let value = if stream.partitioned_state() {
            let key = match partition_key {
                Some(key) => key,
                None => execution::cursor::partition_state_key(partition)?,
            };
            checkpoint.as_object().and_then(|states| states.get(&key))
        } else {
            Some(checkpoint)
        };
        Ok(value
            .cloned()
            .map(|value| Map::from_iter([(cursor.field.clone(), value)]))
            .unwrap_or_default())
    }

    pub(in crate::execution) fn before_effect(&mut self) -> Result<()> {
        if self
            .cancellation
            .is_some_and(CancellationPort::is_cancelled)
        {
            return Err(ExecutionError::Cancelled);
        }
        if let Some(supervisor) = self.lease_supervisor.as_deref_mut() {
            supervisor.before_effect(self.clock.now())?;
        }
        Ok(())
    }
    pub(in crate::execution) fn remaining(&self) -> Result<Duration> {
        let remaining = self
            .limits
            .elapsed
            .checked_sub(self.clock.elapsed().saturating_sub(self.start))
            .filter(|d| !d.is_zero())
            .ok_or(ExecutionError::Deadline)?;
        if let Some(supervisor) = self.lease_supervisor.as_deref() {
            supervisor.bound_timeout(self.clock.now(), remaining)
        } else {
            Ok(remaining)
        }
    }

    pub(in crate::execution) fn send_stream_request(
        &mut self,
        stream: &Stream,
        request: HttpRequest,
    ) -> Result<HttpResponse> {
        match self.send_stream_request_as(stream, request, false)? {
            Sent::Buffered(response) => Ok(response),
            // A buffered request never yields a reader, and only a paginated page reduces.
            Sent::Streamed(_) => Err(ExecutionError::Configuration),
            Sent::Reduce(diagnostic) => Err(ExecutionError::SourceHttp(diagnostic.exhausted())),
        }
    }

    /// As [`send_stream_request`](Self::send_stream_request), but when `stream_body` and the
    /// port reads lazily, the accepted response comes back with its body unread. Every
    /// decision before the body (retry, refresh, ignore, reset, split) is made from the status
    /// and headers, as it is for a buffered response; the caller guarantees no rule needs the
    /// body (`Stream::judges_without_body`).
    pub(in crate::execution) fn send_stream_request_as(
        &mut self,
        stream: &Stream,
        mut request: HttpRequest,
        stream_body: bool,
    ) -> Result<Sent> {
        crate::sources::failure::set_step("stream_request");
        let stream_body = stream_body && self.http.streams_bodies();
        let mut attempts = 0;
        let mut request_attempts = 0;
        let mut refreshed = false;
        // Context belongs to this page only and survives a successful retry wait.
        let mut last_failure = None;
        let result = (|| {
            loop {
                execution::requester_transport::ensure_supported(self.http, &request.transport)?;
                let usage = Arc::clone(&self.usage);
                let (reservation, authorization, pooled, timeout) = loop {
                    self.authorize(stream.auth.as_ref(), &mut request)?;
                    let reservation = execution::concurrency::wait_for_shared_response_capacity(
                        &usage,
                        self.limits.response_bytes,
                        self.limits.total_bytes,
                        || {
                            self.before_effect()?;
                            self.remaining()?;
                            if usage.requests() >= self.limits.requests {
                                return Err(ExecutionError::Budget);
                            }
                            Ok(())
                        },
                    )?;
                    // A token pool takes its credential and its call from its own run state.
                    let (authorization, pooled) = match stream.auth.as_ref() {
                        Some(execution::auth::RequestAuth::TokenPool(pool)) => {
                            let index = self.acquire_pooled_call(pool, &mut request)?;
                            (None, Some((pool, index)))
                        }
                        auth => (
                            match self.acquire_call(&mut request, auth)? {
                                execution::auth::CachedAuthorization::Ready(receipt) => receipt,
                                execution::auth::CachedAuthorization::RefreshRequired => {
                                    drop(reservation);
                                    continue;
                                }
                            },
                            None,
                        ),
                    };
                    // A byte or API wait can consume the old timeout or lease.
                    self.before_effect()?;
                    let timeout = self.remaining()?.min(request.transport.attempt_ceiling());
                    usage.reserve_request(self.limits.requests)?;
                    break (reservation, authorization, pooled, timeout);
                };
                self.report.requests += 1;
                let max_bytes = reservation.amount();
                request_attempts += 1;
                let attempt_started = self
                    .plan
                    .request_observer
                    .as_ref()
                    .map(|_| self.clock.elapsed());
                let send = || {
                    if stream_body {
                        self.http
                            .send_streaming(&request, max_bytes, timeout)
                            .map(Arrival::Open)
                    } else {
                        self.http
                            .send(&request, max_bytes, timeout)
                            .map(Arrival::Whole)
                    }
                };
                // A cause left by an earlier attempt of this thread is not this attempt's.
                let _ = execution::take_transport_cause();
                #[cfg(feature = "otel")]
                let sent = crate::telemetry::request(
                    &stream.metric_stream,
                    request.method.as_str(),
                    send,
                    |arrival| match arrival {
                        Arrival::Whole(response) => response.status,
                        Arrival::Open(response) => response.status,
                    },
                );
                #[cfg(not(feature = "otel"))]
                let sent = {
                    let mut send = send;
                    send()
                };
                if let (Some(observer), Some(started)) =
                    (&self.plan.request_observer, attempt_started)
                {
                    let status = match &sent {
                        Ok(Arrival::Whole(response)) => {
                            execution::StatusClass::from_status(response.status)
                        }
                        Ok(Arrival::Open(response)) => {
                            execution::StatusClass::from_status(response.status)
                        }
                        Err(ExecutionError::HttpResponseBudget { status }) => {
                            execution::StatusClass::from_status(*status)
                        }
                        Err(_) => execution::StatusClass::TransportError,
                    };
                    let duration = self.clock.elapsed().saturating_sub(started);
                    if matches!(sent, Err(ExecutionError::Http)) {
                        let cause = execution::take_transport_cause()
                            .unwrap_or(execution::TransportCause::Other);
                        observer.attempt_failed(&stream.metric_stream, cause, duration);
                    } else {
                        observer.attempt_finished(&stream.metric_stream, status, duration);
                    }
                }
                let sent = match sent {
                    Ok(sent) => sent,
                    Err(error) => {
                        drop(reservation);
                        if let ExecutionError::HttpResponseBudget { status } = error {
                            last_failure = Some(super::super::retry::status_diagnostic(
                                status,
                                request_attempts,
                            ));
                            return Err(ExecutionError::Budget);
                        }
                        // No answer at all (a timeout, a reset connection) is retried
                        // as a `RequestException` is, under the same attempts and budgets.
                        // Once the attempts or waits run out, the failure stays a failure to answer.
                        if error == ExecutionError::Http
                            && let Some(rule) = stream.rules.iter().find(|rule| rule.transport)
                        {
                            let diagnostic =
                                super::super::retry::transport_diagnostic(request_attempts);
                            last_failure = Some(diagnostic.clone());
                            self.back_off_source(
                                Some(&stream.metric_stream),
                                rule,
                                &mut attempts,
                                None,
                                diagnostic,
                            )?;
                            continue;
                        }
                        return Err(error);
                    }
                };
                // Settle the reservation before any check below can return, so a
                // cancellation or an expired deadline never leaves peers waiting on
                // capacity that nobody will hand back. A body still to be read keeps it: the
                // reader settles it once it knows how many bytes the body took.
                let (response, mut unread) = sent.split();
                let oversized = response.body.len() > max_bytes;
                let mut reservation = Some(reservation);
                if oversized {
                    reservation = None;
                } else if unread.is_none()
                    && let Some(reservation) = reservation.take()
                {
                    reservation.consume(response.body.len());
                }
                match pooled {
                    Some((pool, index)) => {
                        self.update_pooled_budget(pool, index, &request, &response);
                    }
                    None => self.update_budget(&request, &response),
                }
                // Only numeric response metadata is safe before the response and work bounds.
                last_failure = Some(
                    super::super::retry::status_diagnostic(response.status, request_attempts)
                        .with_request_id(&response.headers),
                );
                let arrival = last_failure.clone();
                self.before_effect()?;
                self.remaining()?;
                if oversized {
                    return Err(ExecutionError::Budget);
                }
                self.report.response_bytes += response.body.len();
                let mut resolution =
                    super::super::retry::resolve_response(&stream.rules, &response, &request.url)
                        .ok_or(ExecutionError::Configuration)?;
                // The default 401 mapping can recover only when this request sent a cached token.
                // A declared refresh filter controls which rejections trigger a new login.
                if response.status == 401
                    && resolution.rule.transport
                    && authorization.is_some()
                    && !stream
                        .rules
                        .iter()
                        .any(|rule| rule.action == "REFRESH_TOKEN_THEN_RETRY")
                {
                    resolution.action = execution::SourceHttpAction::RefreshTokenThenRetry;
                }
                let diagnostic = resolution
                    .diagnostic(Some(response.status), request_attempts)
                    .with_request_id(&response.headers);
                last_failure = diagnostic.is_valid().then(|| diagnostic.clone());
                let action = resolution.action.as_str();
                // A response whose status is 2xx is parsed whatever a filter says (a
                // `requests.Response` is truthy exactly when it is `ok`): IGNORE drops a failed
                // response, never a good page.
                let action = if action == "IGNORE" && (200..300).contains(&response.status) {
                    "SUCCESS"
                } else {
                    action
                };
                // A `304` to the validators of a conditional stream says nothing changed since the
                // last commit: the read ends with no record, as an ignored response ends it, and
                // the run reports the stream as not modified. A `304` to any other request is
                // the failure every redirect status is.
                let not_modified = stream.conditional_get
                    && response.status == 304
                    && execution::conditional_get::carries_validators(&request);
                let action = if not_modified {
                    self.report
                        .not_modified
                        .insert(stream.metric_stream.clone());
                    "IGNORE"
                } else {
                    action
                };
                // A body that is not the page is still bounded: read as a buffered response would
                // have been, so an oversized error body is refused with its status (`Budget`)
                // instead of being dropped unread and retried.
                if action != "SUCCESS"
                    && let Some(body) = unread.take()
                {
                    let mut read = 0usize;
                    let mut sink = [0u8; 4096];
                    let mut body = std::io::Read::take(body, max_bytes as u64 + 1);
                    loop {
                        match std::io::Read::read(&mut body, &mut sink) {
                            Ok(0) | Err(_) => break,
                            Ok(count) => read += count,
                        }
                    }
                    if read > max_bytes {
                        self.report.response_bytes += read;
                        return Err(ExecutionError::Budget);
                    }
                    // Error bodies consume the run's allowance too. Settle before retrying or
                    // carrying on to another stream, returning only the unused grant.
                    if let Some(reservation) = reservation.take() {
                        reservation.consume(read);
                    }
                    self.report.response_bytes += read;
                }
                // A token pool decides what the response means for the credential that sent the
                // request: a rate limit rests it, an authentication failure takes it out, and
                // the request goes again with another credential.
                if let Some((pool, index)) = pooled
                    && action != "SUCCESS"
                    && self.pool_verdict(
                        pool,
                        index,
                        &stream.metric_stream,
                        &response,
                        action == "RATE_LIMITED",
                    )? != execution::auth::Verdict::Keep
                {
                    continue;
                }
                match action {
                    "SUCCESS" => {
                        return Ok(match unread.take() {
                            None => Sent::Buffered(response),
                            Some(body) => Sent::Streamed(StreamedResponse {
                                status: response.status,
                                headers: response.headers,
                                body,
                                reservation: reservation.take(),
                                max_bytes,
                                diagnostic: arrival,
                            }),
                        });
                    }
                    "IGNORE" => {
                        // The read counts the response (`page_request_failed`); a `304` to a
                        // conditional request is counted as `not_modified` instead.
                        self.report.last_ignored_status =
                            (!not_modified).then_some(response.status);
                        return Err(ExecutionError::ResponseIgnored);
                    }
                    // The token was rejected: drop it, log in again and send the request once more.
                    // A second rejection after a refresh is a bad credential, not an expired one.
                    "REFRESH_TOKEN_THEN_RETRY" => {
                        if refreshed {
                            return Err(ExecutionError::SourceHttp(diagnostic.exhausted()));
                        }
                        refreshed = true;
                        self.forget_token(authorization);
                    }
                    "RESET_PAGINATION" => return Err(ExecutionError::PaginationResetRequested),
                    "REDUCE_PAGE_SIZE" => return Ok(Sent::Reduce(diagnostic)),
                    "SPLIT_REQUEST_WINDOW" => {
                        return Err(ExecutionError::RequestWindowSplitRequested);
                    }
                    "RETRY" | "RATE_LIMITED" => {
                        self.back_off_source(
                            Some(&stream.metric_stream),
                            resolution.rule,
                            &mut attempts,
                            Some(&response),
                            diagnostic,
                        )?;
                    }
                    _ => return Err(ExecutionError::SourceHttp(diagnostic)),
                }
            }
        })();
        result.map_err(|error| match last_failure {
            Some(diagnostic) => error.with_http_diagnostic(diagnostic),
            None => error,
        })
    }

    /// Read selected stream `index` into the sink.
    pub(super) fn run_selected(&mut self, index: usize) -> Result<()> {
        self.read_stream(index, false).map(drop)
    }

    /// The rows of parent stream `index`, for its children's partitions. A parent is read from
    /// its own start whatever reads it, so the run reads it once and its other children share the
    /// rows (one `Arc`, charged once); after the last read the run counts for it they are released.
    pub(super) fn parent_rows(&mut self, index: usize) -> Result<Arc<ParentRows>> {
        // A parent read from a child's cursor (`incremental_dependency`) is a part of it.
        if self.incremental_parents.contains_key(&index) {
            let records = self.read_stream(index, true)?;
            let parent_stream = self
                .plan
                .execution_stream(index, &self.cursor_states, self.now)
                .clone();
            if let Some(cursor) = parent_stream.cursor.as_ref() {
                let mut greatest = None;
                for record in records.rows() {
                    // Every row must be comparable before advancing the child's parent floor:
                    // ignoring one lets a sibling move the floor past an undiscovered change.
                    let value = record
                        .get(&cursor.field)
                        .filter(|value| !value.is_null())
                        .ok_or(ExecutionError::Response)?;
                    let at = parse_cursor_datetime(cursor, value)?;
                    if greatest.as_ref().is_none_or(|(best, _)| at > *best) {
                        greatest = Some((at, value.clone()));
                    }
                }
                // A record dated past this run's clock would move the floor past parents not
                // yet read: the floor never goes past the run's start.
                let greatest = greatest.map(|(at, value)| {
                    if at > self.now {
                        Value::String(execution::cursor::write_cursor_datetime(cursor, self.now))
                    } else {
                        value
                    }
                });
                if let Some(entry) = self.incremental_parents.get_mut(&index) {
                    entry.1 = greatest;
                }
            }
            return Ok(Arc::new(records));
        }
        let rows = match self.parent_records.get(&index) {
            Some(rows) => Arc::clone(rows),
            None => Arc::new(self.read_stream(index, true)?),
        };
        // Keep the rows for the reads still to come; the last reader holds them alone.
        match self.parent_consumers.get_mut(&index) {
            Some(remaining) if *remaining <= 1 => {
                self.parent_consumers.remove(&index);
                self.parent_records.remove(&index);
            }
            Some(remaining) => {
                *remaining -= 1;
                self.parent_records.insert(index, Arc::clone(&rows));
            }
            // Not counted: kept to the end of the run, as before.
            None => {
                self.parent_records.insert(index, Arc::clone(&rows));
            }
        }
        Ok(rows)
    }

    /// The key of `parent`'s cursor in its child's state (by the parent's stream key).
    pub(super) fn parent_state_key_of(&self, parent: usize) -> String {
        execution::cursor::parent_state_key(
            self.plan
                .available_stream_keys
                .get(parent)
                .map_or("", String::as_str),
        )
    }

    /// The key a child read with `incremental_dependency` keeps its parent's cursor under.
    pub(in crate::execution) fn incremental_parent_key(&self, stream: &Stream) -> Option<String> {
        match &stream.partition {
            Some(Partition::Parent {
                index,
                incremental_dependency: true,
                ..
            }) => Some(self.parent_state_key_of(*index)),
            _ => None,
        }
    }

    /// The parent this child reads incrementally (`incremental_dependency`): one parent, both
    /// cursors datetime, the child's state per partition. Otherwise the parent is read in full.
    fn incremental_parent(&self, index: usize, stream: &Stream) -> Option<usize> {
        let Some(Partition::Parent {
            index: parent,
            incremental_dependency: true,
            ..
        }) = &stream.partition
        else {
            return None;
        };
        let datetime = |stream: &Stream| {
            stream
                .cursor
                .as_ref()
                .is_some_and(|cursor| cursor.kind == CursorKind::Datetime)
        };
        let parent_stream = self
            .plan
            .execution_stream(*parent, &self.cursor_states, self.now);
        let incremental = self
            .plan
            .selected
            .iter()
            .position(|selected| *selected == index)
            .is_some_and(|position| {
                self.plan.selected_modes.get(position) == Some(&execution::SyncMode::Incremental)
            });
        (matches!(self.mode, Mode::Extract | Mode::Read)
            && incremental
            && stream.partitioned_state()
            && datetime(stream)
            && datetime(parent_stream)
            && self.plan.selected.contains(&index))
        .then_some(*parent)
    }

    fn read_stream(&mut self, index: usize, parent: bool) -> Result<ParentRows> {
        let stream = self.prepare_stream(index)?;
        if matches!(self.mode, Mode::Discover) {
            if let Some(schema) = &stream.schema_document {
                self.discovered_schemas
                    .insert(index, schema.as_ref().clone());
            }
            return Ok(self.empty_rows());
        }
        self.run_stream(&stream, index, parent, false)
    }

    pub(super) fn prepare_stream(&mut self, index: usize) -> Result<Stream> {
        let mut stream = self
            .plan
            .execution_stream(index, &self.cursor_states, self.now)
            .clone();
        if let Some(dynamic_schema) = stream.dynamic_schema.take() {
            crate::sources::failure::set_step("dynamic_schema");
            let fetcher_index = usize::MAX - 1;
            let sample = self.run_schema_sample(&dynamic_schema.fetcher, fetcher_index)?;
            let (no_partition, no_interval, no_state) = (Map::new(), Map::new(), Map::new());
            let schema_context = Context {
                config: &self.config,
                partition: &no_partition,
                interval: &no_interval,
                state: &no_state,
                now: self.now,
            };
            let schema = execution::compile_properties::build_dynamic_schema(
                sample.first(),
                &dynamic_schema,
                &schema_context,
            )?;
            stream.schema = Some(Arc::new(
                jsonschema::validator_for(&schema).map_err(|_| ExecutionError::Response)?,
            ));
            stream.schema_document = Some(Arc::new(schema));
        }
        if matches!(self.mode, Mode::Discover) {
            return Ok(stream);
        }
        for query_index in 0..stream.query.len() {
            let dynamic = match &stream.query[query_index].1 {
                execution::request::QueryParameter::DynamicProperties {
                    fetcher,
                    property_field_path,
                    always,
                    chunking,
                    selected,
                } => Some((
                    fetcher.clone(),
                    property_field_path.clone(),
                    always.clone(),
                    chunking.clone(),
                    selected.clone(),
                )),
                _ => None,
            };
            let Some((fetcher, path, always, chunking, selected)) = dynamic else {
                continue;
            };
            let fetcher_index = usize::MAX
                .checked_sub(query_index)
                .ok_or(ExecutionError::Budget)?;
            let records = self
                .run_stream(&fetcher, fetcher_index, true, true)?
                .into_rows();
            let mut properties = Vec::new();
            let mut seen = BTreeSet::new();
            for record in records {
                let value = value_at_path(&record, &path)
                    .and_then(Value::as_str)
                    .filter(|value| !value.is_empty() && !value.chars().any(char::is_control))
                    .ok_or(ExecutionError::Response)?;
                if seen.insert(value.to_owned()) {
                    if properties.len() >= 10_000 {
                        return Err(ExecutionError::Budget);
                    }
                    properties.push(value.to_owned());
                }
            }
            if let Some(selected) = selected {
                properties.retain(|property| selected.contains(property));
            }
            let total_count = properties.len().saturating_add(always.len());
            let total_bytes = properties
                .iter()
                .chain(always.iter())
                .map(String::len)
                .sum::<usize>();
            if total_count > 10_000 || total_bytes > 65_536 {
                return Err(ExecutionError::Budget);
            }
            let parameter = if let Some(chunking) = chunking {
                if let Some(limit) = chunking.limit {
                    let chunks = execution::compile_properties::split_property_fields(
                        &properties,
                        &always,
                        limit,
                        &chunking.limit_type,
                    )?;
                    let merge_keys = if chunks.len() > 1 {
                        chunking.merge_keys
                    } else {
                        Vec::new()
                    };
                    execution::request::QueryParameter::PropertyChunks { chunks, merge_keys }
                } else {
                    let mut values = always;
                    values.extend(properties);
                    execution::request::QueryParameter::StaticValues(values)
                }
            } else {
                let mut values = always;
                values.extend(properties);
                execution::request::QueryParameter::StaticValues(values)
            };
            stream.query[query_index].1 = parameter;
        }
        Ok(stream)
    }

    fn run_stream(
        &mut self,
        stream_definition: &Stream,
        index: usize,
        parent: bool,
        auxiliary: bool,
    ) -> Result<ParentRows> {
        self.run_stream_with_schema_sample(stream_definition, index, parent, auxiliary, false)
    }

    /// No rows yet, charged to this run's parent-row budget as they arrive.
    pub(super) fn empty_rows(&self) -> ParentRows {
        ParentRows::new(Arc::clone(&self.usage), self.plan.parent_cache_bytes)
    }

    fn run_schema_sample(
        &mut self,
        stream_definition: &Stream,
        index: usize,
    ) -> Result<Vec<Value>> {
        self.run_stream_with_schema_sample(stream_definition, index, true, true, true)
            .map(ParentRows::into_rows)
    }

    fn run_stream_with_schema_sample(
        &mut self,
        stream_definition: &Stream,
        index: usize,
        parent: bool,
        auxiliary: bool,
        schema_sample: bool,
    ) -> Result<ParentRows> {
        let stream = stream_definition.clone();
        if !parent
            && !auxiliary
            && matches!(self.mode, Mode::Extract)
            && self.sink.wants_checkpoints()
            && self.plan.repair.is_none()
            && let Some(parent_index) = self.incremental_parent(index, &stream)
            && self.plan.checkpoint_parent(&stream) == Some(parent_index)
        {
            return self.read_child_checkpoints(index, &stream, parent_index);
        }
        let mut collected = self.empty_rows();
        // The parent's children read its keys, `extra_fields` and, for an incremental child, its
        // cursor field only: keep just those, unless someone (a sample) needs the whole row.
        let projection = (parent && !auxiliary && !schema_sample)
            .then(|| self.plan.parent_projection(index))
            .flatten();
        // The partitions are generated one at a time from the routers' values, never held as
        // their cross product. The values are charged to the run's memory budget.
        let mut product = PartitionProduct::new(Vec::new());
        let mut _derived_fields = None;
        // `incremental_dependency`: the parent is read from the cursor the child committed for it.
        let incremental_parent = (!parent && !auxiliary)
            .then(|| self.incremental_parent(index, &stream))
            .flatten();
        if let Some(parent_index) = incremental_parent {
            let parent_key = self.parent_state_key_of(parent_index);
            // A floor the parent's cursor cannot read is no floor: the parent is read in full.
            let parent_cursor = self
                .plan
                .execution_stream(parent_index, &self.cursor_states, self.now)
                .cursor
                .clone();
            let floor = self
                .cursor_states
                .get(&index)
                .and_then(Value::as_object)
                .and_then(|states| states.get(&parent_key))
                .filter(|value| {
                    parent_cursor
                        .as_ref()
                        .is_some_and(|cursor| parse_cursor_datetime(cursor, value).is_ok())
                })
                .cloned();
            // A repair reads the parents of its range: from the range's first instant, in the
            // parent's own format, up to its end (`read_partition_windows`), whatever the child
            // last committed for the parent.
            let floor = match (self.plan.repair.as_ref(), parent_cursor.as_ref()) {
                (Some(repair), Some(cursor)) => Some(Value::String(
                    execution::cursor::write_cursor_datetime(cursor, repair.from),
                )),
                _ => floor,
            };
            self.incremental_parents.insert(parent_index, (floor, None));
        }
        if let Some(p) = &stream.partition {
            crate::sources::failure::set_step("partitions");
            // Each router yields `(field, values)`; a list of routers is their cross
            // product, the first outermost.
            let mut routers = Vec::new();
            let mut combined_len = 1usize;
            for router in p.routers() {
                if stream.cursor.is_none() && matches!(router, Partition::Parent { .. }) {
                    let lazy = self
                        .lazy_parent_router(router)
                        .map_err(|error| self.refuse_fan_out(index, &stream, error))?;
                    if combined_len.saturating_mul(lazy.values.len().max(1))
                        > self.limits.partitions
                    {
                        let error = self.usage.note_fan_out_refusal();
                        return Err(self.refuse_fan_out(index, &stream, error));
                    }
                    combined_len = combined_len.saturating_mul(lazy.values.len());
                    routers.push(lazy);
                    continue;
                }
                let (values, field) = self
                    .router_values(router)
                    .map_err(|error| self.refuse_fan_out(index, &stream, error))?;
                let values = if stream.cursor.is_some()
                    && matches!(router, Partition::Parent { .. } | Partition::List { .. })
                {
                    // An incremental child reads a partition once: two parents (or a
                    // repeated list value) that give the same key share one partition
                    // state, and the repeat is skipped.
                    let mut seen = BTreeSet::new();
                    values
                        .into_iter()
                        .filter(|(value, _)| {
                            serde_json::to_string(value).is_ok_and(|key| seen.insert(key))
                        })
                        .collect()
                } else {
                    values
                };
                if combined_len.saturating_mul(values.len().max(1)) > self.limits.partitions {
                    let error = self.usage.note_fan_out_refusal();
                    return Err(self.refuse_fan_out(index, &stream, error));
                }
                combined_len = combined_len.saturating_mul(values.len());
                routers.push(RouterValues {
                    field,
                    values: RouterStorage::Materialized(values),
                });
            }
            product = PartitionProduct::new(routers);
            // What the routers derived from the parents' rows is held for the whole read: it
            // is charged, so a parent with large `extra_fields` cannot multiply unchecked.
            _derived_fields = Some(
                self.usage
                    .memory()
                    .reserve_or_fail(product.retained_bytes())?,
            );
            let mut resolved = BTreeSet::new();
            for ordinal in 0..product.len() {
                let partition = product.partition(ordinal);
                let partition = &partition;
                let key = if !parent && !auxiliary && self.persists_partition_state(index, &stream)
                {
                    execution::cursor::partition_state_key(partition)?
                } else {
                    execution::cursor::partition_inventory_key(partition)?
                };
                resolved.insert(key);
            }
            // A child read from a parent floor resolves only the changed parents' partitions;
            // the others are still its partitions, and keep their state.
            if incremental_parent.is_some()
                && let Some(states) = self.cursor_states.get(&index).and_then(Value::as_object)
            {
                resolved.extend(states.keys().cloned());
            }
            self.resolved_partition_keys.insert(index, resolved);
        }
        // The child's state carries the parent's cursor for the next run: the greatest the
        // parent read, or the one it was read from.
        if let Some(parent_index) = incremental_parent
            && let Some((floor, seen)) = self.incremental_parents.remove(&parent_index)
            && let Some(value) = seen.or(floor)
            && self.plan.repair.is_none()
        {
            let mut states = self
                .cursor_candidates
                .get(&index)
                .or_else(|| self.cursor_states.get(&index))
                .and_then(Value::as_object)
                .cloned()
                .unwrap_or_default();
            let parent_key = self.parent_state_key_of(parent_index);
            states.insert(parent_key.clone(), value);
            if let Some(cursor) = stream.cursor.as_ref() {
                let owed_key = self.owed_state_key_of(index);
                let window_key = self.window_state_key_of(index);
                let (fitted, evictions) = execution::cursor::fit_partition_states_keeping(
                    states,
                    self.resolved_partition_keys.get(&index),
                    &[
                        Some(parent_key.as_str()),
                        Some(owed_key.as_str()),
                        Some(window_key.as_str()),
                    ],
                    cursor,
                )
                .map_err(|error| error.into_execution_error(&mut *self.sink, index))?;
                states = fitted;
                self.report.record_partition_evictions(index, evictions);
            }
            self.cursor_candidates.insert(index, Value::Object(states));
        }
        // A stream that retries its owed partitions (`partition_retry`) watches what each one gives,
        // then reads the owed ones that are due, within the run's budgets.
        let mut owed = self.open_owed_ledger(index, parent, auxiliary)?;
        let reads = (parent, auxiliary, schema_sample);
        if self.read_partitions(
            &stream,
            index,
            &product,
            reads,
            projection.as_ref(),
            &mut owed,
            &mut collected,
        )? {
            return Ok(collected);
        }
        self.read_due_partitions(&stream, index, owed.as_mut(), &mut collected)?;
        self.finish_owed(
            index,
            &stream,
            owed,
            !parent && !auxiliary && !schema_sample,
        )?;
        Ok(collected)
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn read_partitions(
        &mut self,
        stream: &Stream,
        index: usize,
        product: &PartitionProduct,
        reads: (bool, bool, bool),
        projection: Option<&super::parent_rows::ParentProjection>,
        owed: &mut Option<crate::partition_retry::OwedLedger>,
        collected: &mut ParentRows,
    ) -> Result<bool> {
        const ACCEPTED_BATCH: usize = 64;
        // A repair of a stream with partitions reads each window through every partition, in the
        // order of their keys, and commits the window once: the window is the unit of resume.
        if !reads.0 && !reads.1 && !reads.2 && self.repair_of(index).is_some_and(|r| r.partitioned)
        {
            return self.read_repair_partitions(stream, index, product, projection, collected);
        }
        // A stream that asks for a pool reads its partitions in batches, taken in partition order.
        let pool = self.partition_pool_size(stream, index, reads, owed.is_some());
        if pool > 1 && product.len() > 1 {
            self.read_partitions_in_parallel(stream, index, product, pool, false)?;
            return Ok(false);
        }
        let delay = owed
            .as_ref()
            .and_then(|_| self.accepted_reprobe_delay(index));
        let mut pending = Vec::new();
        for ordinal in 0..product.len() {
            let (stop, accepted) = self.read_partition(
                stream,
                index,
                &product.partition(ordinal),
                reads,
                projection,
                owed.as_mut(),
                collected,
                delay.is_some(),
                false,
            )?;
            if stop {
                if self.sample_max_records.is_some() && ordinal + 1 < product.len() {
                    self.sample_truncated = true;
                }
                return Ok(true);
            }
            if accepted && let Some(delay) = delay {
                pending.push((ordinal, self.clock.elapsed().saturating_add(delay)));
            }
            if !pending.is_empty()
                && (pending.len() == ACCEPTED_BATCH || ordinal + 1 == product.len())
            {
                for (ordinal, ready) in pending.drain(..) {
                    let wait = ready.saturating_sub(self.clock.elapsed());
                    if self.work_remaining()? <= wait {
                        return Err(ExecutionError::Deadline);
                    }
                    self.sleep_within_run(wait)?;
                    self.read_partition(
                        stream,
                        index,
                        &product.partition(ordinal),
                        reads,
                        projection,
                        owed.as_mut(),
                        collected,
                        false,
                        false,
                    )?;
                }
            }
        }
        Ok(false)
    }

    pub(super) fn read_due_partitions(
        &mut self,
        stream: &Stream,
        index: usize,
        ledger: Option<&mut crate::partition_retry::OwedLedger>,
        collected: &mut ParentRows,
    ) -> Result<()> {
        if let Some(ledger) = ledger {
            let due = ledger.due(self.now);
            let mut left = due.len();
            for (_, partition) in due {
                if !self.retry_budget_left() {
                    break;
                }
                left -= 1;
                self.read_partition(
                    stream,
                    index,
                    &partition,
                    (false, false, false),
                    None,
                    Some(&mut *ledger),
                    collected,
                    false,
                    true,
                )?;
            }
            ledger.postpone(left);
        }
        Ok(())
    }

    /// Read one partition of stream `index` to its last window. `true` when the stream has read
    /// all it needs (a sample, a check). With `owed`, what the partition gave is recorded in the
    /// stream's owed set.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn read_partition(
        &mut self,
        stream: &Stream,
        index: usize,
        partition: &Map<String, Value>,
        (parent, auxiliary, schema_sample): (bool, bool, bool),
        projection: Option<&super::parent_rows::ParentProjection>,
        owed: Option<&mut crate::partition_retry::OwedLedger>,
        collected: &mut ParentRows,
        defer_accepted: bool,
        retrying: bool,
    ) -> Result<(bool, bool)> {
        let watched = match owed {
            Some(ledger) => {
                let key = execution::cursor::partition_state_key(partition)?;
                self.watch_partition(index, retrying);
                Some((ledger, key))
            }
            None => None,
        };
        let stop = self.read_partition_windows(
            stream,
            index,
            partition,
            (parent, auxiliary, schema_sample),
            projection,
            collected,
        )?;
        if let Some((ledger, key)) = watched {
            let (outcome, accepted) = self.watched_outcome();
            if accepted && defer_accepted {
                return Ok((stop, true));
            }
            let mut identity = partition.clone();
            identity.remove(crate::expression::EXTRA_FIELDS);
            ledger.observe(key, &identity, outcome, self.now)?;
        }
        Ok((stop, false))
    }

    pub(super) fn read_partition_windows(
        &mut self,
        stream: &Stream,
        index: usize,
        partition: &Map<String, Value>,
        (parent, auxiliary, schema_sample): (bool, bool, bool),
        projection: Option<&super::parent_rows::ParentProjection>,
        collected: &mut ParentRows,
    ) -> Result<bool> {
        // A repair of a stream without partitions reads the range through its one partition.
        if !parent
            && !auxiliary
            && let Some(to) = self.repair_of(index).map(|repair| repair.to)
        {
            return self.read_repair_windows(
                stream,
                index,
                &super::repair::RepairTargets::One(partition, to),
                projection,
                collected,
            );
        }
        // A parent is read from its own start date on every run, as one is read
        // whose `incremental_dependency` is off: a committed cursor of its own, from
        // when it was selected itself, would hide the partitions the child still needs.
        // With it on, from the cursor the child last committed for it.
        let state = if parent {
            match (
                stream.cursor.as_ref(),
                self.incremental_parents
                    .get(&index)
                    .and_then(|(floor, _)| floor.clone()),
            ) {
                (Some(cursor), Some(floor)) => Map::from_iter([(cursor.field.clone(), floor)]),
                _ => Map::new(),
            }
        } else {
            self.state_for_partition(index, stream, partition)?
        };
        let checkpointed = !parent && !auxiliary && self.checkpoints(stream, partition);
        // The parent of a repair's child, read from the child's `incremental_dependency`, ends
        // with the repair's range: the partitions it yields are those of the range.
        let end_limit = (parent && self.incremental_parents.contains_key(&index))
            .then(|| self.plan.repair.as_ref().map(|repair| repair.to))
            .flatten();
        let (intervals, more_windows) =
            self.cursor_intervals(stream, partition, &state, checkpointed, end_limit)?;
        let last_end = intervals
            .last()
            .and_then(|interval| interval.get("end_time"))
            .cloned();
        let client_window = stream
            .cursor
            .as_ref()
            .filter(|cursor| cursor.client_side || cursor.data_feed)
            .map(|cursor| self.client_side_window(cursor, partition, &state))
            .transpose()?;
        let mut intervals = intervals
            .into_iter()
            .map(|interval| (interval, 0usize))
            .collect::<VecDeque<_>>();
        let window = Window {
            stream,
            index,
            partition,
            state: &state,
            parent,
            auxiliary,
            schema_sample,
            client_window,
            repair: None,
            projection,
        };
        let parallel = self.parallel_windows(&window);
        // The end of the last window read in full: where the stream ends when the run's soft stop
        // (`limits.soft_stop`) calls for it before the windows left.
        let mut completed_end: Option<Value> = None;
        while let Some((mut interval, split_depth)) = intervals.pop_front() {
            if self.soft_stop_before(&window, completed_end.as_ref(), intervals.len() + 1)? {
                return Ok(false);
            }
            if checkpointed {
                if self.read_window_group(
                    &window,
                    interval.clone(),
                    split_depth,
                    collected,
                    self.reject_window_replay(&window),
                )? {
                    return Ok(true);
                }
                self.checkpoint_interval(index, stream, partition, &interval)?;
                completed_end = interval.get("end_time").cloned();
            } else {
                let records_before = self.report.records;
                match self.read_window(
                    &window,
                    &mut interval,
                    split_depth,
                    &mut intervals,
                    collected,
                )? {
                    WindowRead::Stop => {
                        if self.sample_max_records.is_some()
                            && (!intervals.is_empty() || more_windows)
                        {
                            self.sample_truncated = true;
                        }
                        return Ok(true);
                    }
                    WindowRead::Read { split: true, .. }
                        if self.report.records > records_before
                            && self.reject_window_replay(&window) =>
                    {
                        return Err(ExecutionError::RequestWindowSplitAfterDelivery);
                    }
                    WindowRead::Read { split, .. } => {
                        if !split {
                            completed_end = interval.get("end_time").cloned();
                        }
                    }
                }
            }
            // The first window ran here (its authentication is now cached); the rest of a
            // backfill's windows can be read by a pool.
            if parallel
                && intervals.len() > 1
                && !self.read_windows_in_parallel(&window, &mut intervals, completed_end.take())?
            {
                // The pool stopped at the soft stop: the stream ended at the last window it read.
                return Ok(false);
            }
        }
        // The windows this run could hold are read; the rest are for the next run, which
        // starts at this run's cursor. That cursor never passes the last window read: a
        // record beyond it (a source that ignores the end bound) would skip the windows left.
        if more_windows {
            if self.sample_max_records.is_some() {
                self.sample_truncated = true;
            } else {
                self.end_before_windows_left(index, stream, last_end)?;
            }
        }
        Ok(false)
    }
}

//! One micro-batch of a streaming stream, read inside a run.
//!
//! A run that reaches a streaming stream asks the plan's session (a [`Committer`] that keeps
//! its feed from run to run) for the next batch, and hands the batch to the record path as
//! one page shaped `{"records": [...], "position": "..."}`. From there the stream is read like
//! any other: the record selector picks `records`, the transformations, the schema and the
//! destination mapping apply, the sink takes the rows, and the sync-token cursor reads `position`
//! as the candidate state, so the position is committed with the rows and only with them.
//!
//! The run's own limits bound the call: the time it has left (the batch ends before the run has
//! to commit), the records and response bytes it may still read, its cancellation and its lease,
//! which a long wait renews. The connection is opened through the run's request machinery (the
//! stream's requester, its credentials, retry rules, rate and byte budgets and host rules), so a
//! reconnect is as safe as a first request.
//!
//! Modes other than a committed run read the stream once and keep nothing: `read`, `dry-run`
//! and `check` open a connection, take one batch and close it. Discovery reads no records.
mod grpc;

use super::super as execution;
use super::Runner;
use super::read_window::{BufferedPage, Window, WindowRead};
use super::reset::SplitCursor;
use super::stream::Sent;
use crate::expression::Context;
use crate::streaming::{
    BatchEnd, Committer, Control, FeedError, FeedLink, Form, OpenedStream, OpenedWebSocket,
    RecordFeed, StreamingSettings,
};
use execution::pagination::PageState;
use execution::{
    CancellationPort, Clock, ExecutionError, HttpPort, HttpResponse, Mode, RecordSink, Result,
    SourceHttpFailureCategory,
};
use serde_json::{Map, Value, json};
use std::{
    collections::BTreeMap,
    time::{Duration, Instant},
};

/// What a one-shot read of a stream waits for its first records.
const PROBE_WINDOW: Duration = Duration::from_secs(5);

/// A link that opens a stream's connection through a run.
struct RunnerLink<'r, 'a, 'l, 'c, 'w, H: ?Sized, C: ?Sized, S: ?Sized> {
    runner: &'r mut Runner<'a, 'l, 'c, H, C, S>,
    window: Window<'w>,
    interval: &'w Map<String, Value>,
    form: Form,
    settings: &'w StreamingSettings,
}

fn host(error: ExecutionError) -> FeedError {
    FeedError::Host(error)
}

impl<H: HttpPort + ?Sized, C: Clock + ?Sized, S: RecordSink + ?Sized> FeedLink
    for RunnerLink<'_, '_, '_, '_, '_, H, C, S>
{
    fn open_http(&mut self, from: Option<&str>) -> std::result::Result<OpenedStream, FeedError> {
        let runner = &mut *self.runner;
        // A port that reads a body whole would wait for a response that never ends.
        if !runner.http.streams_bodies() {
            return Err(host(ExecutionError::Unsupported));
        }
        let stream = self.window.stream;
        // A wait kept from an earlier request is not this open's.
        runner.usage.note_server_wait(None);
        let mut state = self.window.state.clone();
        match from {
            Some(position) => {
                state.insert("token".into(), Value::String(position.to_owned()));
            }
            None => {
                state.remove("token");
            }
        }
        let mut request = {
            let context = Context {
                config: &runner.config,
                partition: self.window.partition,
                interval: self.interval,
                state: &state,
                now: runner.now,
            };
            stream
                .request(&context, &PageState::default(), None)
                .map_err(host)?
        };
        if self.form == Form::EventStream {
            if !request
                .headers
                .keys()
                .any(|name| name.eq_ignore_ascii_case("accept"))
            {
                request
                    .headers
                    .insert("Accept".into(), "text/event-stream".into());
            }
            if !request
                .headers
                .keys()
                .any(|name| name.eq_ignore_ascii_case("cache-control"))
            {
                request
                    .headers
                    .insert("Cache-Control".into(), "no-cache".into());
            }
        }
        match runner.send_stream_request_as(stream, request, true) {
            Ok(Sent::Streamed(response)) => {
                // The open answered: a wait a retry of it was told is spent.
                runner.usage.note_server_wait(None);
                let reservation = response.reservation;
                Ok(OpenedStream {
                    status: response.status,
                    headers: response.headers,
                    body: response.body,
                    byte_limit: Some(response.max_bytes),
                    on_close: reservation.map(|reservation| {
                        Box::new(move |bytes: usize| {
                            let amount = reservation.amount();
                            reservation.consume(bytes.min(amount));
                        }) as Box<dyn FnOnce(usize) + Send>
                    }),
                })
            }
            Ok(_) => Err(host(ExecutionError::Configuration)),
            // No answer at all, or a failure the source says to try again later: the committer
            // reconnects after its backoff, from the committed position.
            Err(ExecutionError::Http) => Err(FeedError::Disconnected),
            Err(error)
                if error.source_http_diagnostic().is_some_and(|diagnostic| {
                    diagnostic.category == SourceHttpFailureCategory::TransientError
                }) =>
            {
                Err(FeedError::Disconnected)
            }
            Err(error) => Err(host(error)),
        }
    }

    fn retry_after(&mut self) -> Option<Duration> {
        self.runner.usage.take_server_wait()
    }

    fn open_grpc(
        &mut self,
        from: Option<&str>,
    ) -> std::result::Result<Box<dyn execution::GrpcMessages>, FeedError> {
        self.open_grpc_call(from)
    }

    fn open_websocket(
        &mut self,
        from: Option<&str>,
    ) -> std::result::Result<OpenedWebSocket, FeedError> {
        let runner = &mut *self.runner;
        let stream = self.window.stream;
        let mut state = self.window.state.clone();
        match from {
            Some(position) => {
                state.insert("token".into(), Value::String(position.to_owned()));
            }
            None => {
                state.remove("token");
            }
        }
        let mut request = {
            let context = Context {
                config: &runner.config,
                partition: self.window.partition,
                interval: self.interval,
                state: &state,
                now: runner.now,
            };
            stream
                .request(&context, &PageState::default(), None)
                .map_err(host)?
        };
        // A `401` at the handshake is answered as the HTTP forms answer it: the credential the
        // request carried is dropped, a new one is acquired and the handshake goes once more. A
        // second rejection is a bad credential.
        let mut refreshed = false;
        loop {
            let (timeout, authorization) = loop {
                runner
                    .authorize(stream.auth.as_ref(), &mut request)
                    .map_err(host)?;
                let authorization = match runner
                    .acquire_call(&mut request, stream.auth.as_ref())
                    .map_err(host)?
                {
                    execution::auth::CachedAuthorization::Ready(receipt) => receipt,
                    execution::auth::CachedAuthorization::RefreshRequired => continue,
                };
                runner.before_effect().map_err(host)?;
                let timeout = runner
                    .remaining()
                    .map_err(host)?
                    .min(request.transport.attempt_ceiling());
                runner
                    .usage
                    .reserve_request(runner.limits.requests)
                    .map_err(host)?;
                break (timeout, authorization);
            };
            runner.report.requests += 1;
            let mut socket = match runner.http.open_socket(&request.url, timeout) {
                Ok(socket) => socket,
                Err(ExecutionError::Http) => return Err(FeedError::Disconnected),
                Err(error) => return Err(host(error)),
            };
            match crate::streaming::websocket::handshake(&mut *socket, &request, timeout) {
                Ok(leftover) => {
                    return Ok(OpenedWebSocket {
                        stream: socket,
                        leftover,
                    });
                }
                Err(FeedError::Unauthorized) if !refreshed && authorization.is_some() => {
                    refreshed = true;
                    runner.forget_token(authorization);
                }
                Err(FeedError::Unauthorized) => return Err(FeedError::Refused),
                Err(error) => return Err(error),
            }
        }
    }

    fn keep_alive(&mut self) -> std::result::Result<(), FeedError> {
        self.runner.before_effect().map_err(host)
    }
}

impl<H: HttpPort + ?Sized, C: Clock + ?Sized, S: RecordSink + ?Sized> Runner<'_, '_, '_, H, C, S> {
    /// Read the next micro-batch of a streaming stream and deliver it as one page.
    pub(super) fn read_streaming_window(
        &mut self,
        window: &Window<'_>,
        interval: &mut Map<String, Value>,
        collected: &mut super::parent_rows::ParentRows,
        settings: &StreamingSettings,
    ) -> Result<WindowRead> {
        let done = WindowRead::Read {
            split: false,
            ignored: false,
        };
        if matches!(self.mode, Mode::Discover) {
            return Ok(done);
        }
        let plan = self.plan;
        let index = window.index;
        let committed = window
            .state
            .get("token")
            .and_then(Value::as_str)
            .map(str::to_owned);
        let cancellation = self.cancellation;
        let cancelled = move || cancellation.is_some_and(CancellationPort::is_cancelled);
        let records_left = self.limits.records.saturating_sub(self.usage.records());
        let mut control = Control::new(&cancelled);
        // The cap is hard: a batch holds whole events and never passes the room the run has
        // left, so an event that does not fit waits for the next run. An event that holds more
        // records than the run may ever read fails the session instead of wedging it.
        control.max_records = Some(records_left.max(1));
        control.max_event_records = Some(self.limits.records.max(1));
        control.max_bytes = Some(self.limits.response_bytes);
        // Leave the run a moment to hand the batch to the sink and commit.
        let work_left = self.remaining()?.saturating_sub(Duration::from_secs(1));
        control.until = Some(Instant::now() + work_left);

        #[cfg(feature = "otel")]
        let phase = crate::telemetry::Phase::start("runnel.streaming.batch");
        let batch = if matches!(self.mode, Mode::Extract) {
            let mut session = plan.streaming.session(index, settings)?;
            session.resume_from(committed);
            let mut link = RunnerLink {
                runner: &mut *self,
                window: *window,
                interval,
                form: settings.form,
                settings,
            };
            session.next_batch(&mut link, &control)
        } else {
            // A read that commits nothing keeps no session: one batch, then close.
            control.until = Some(control.until.map_or_else(
                || Instant::now() + PROBE_WINDOW,
                |until| until.min(Instant::now() + PROBE_WINDOW),
            ));
            let mut one_shot = one_shot(settings, self.sample_max_records)?;
            let mut link = RunnerLink {
                runner: &mut *self,
                window: *window,
                interval,
                form: settings.form,
                settings,
            };
            let batch = one_shot.next_batch(&mut link, &control);
            one_shot.close();
            batch
        };
        #[cfg(feature = "otel")]
        phase.finish(batch.is_err());
        let batch = batch.map_err(ExecutionError::from)?;
        match batch.end {
            // The open batch is discarded, never committed: the next start reads it again.
            BatchEnd::Cancelled => return Err(ExecutionError::Cancelled),
            end if !end.is_final() => {
                self.report.windows_remaining = matches!(self.mode, Mode::Extract);
                if self.report.windows_remaining {
                    self.sink.windows_remaining(index);
                }
            }
            _ => {}
        }
        if batch.records.is_empty() {
            return Ok(done);
        }
        crate::sources::failure::set_step("streaming_batch");
        let _held = self.usage.memory().acquire_forced(batch.bytes)?;
        let page = json!({"records": batch.records, "position": batch.position});
        self.handle_buffered_page(
            window,
            interval,
            &mut PageState::default(),
            &mut SplitCursor::default(),
            &mut 0,
            &mut 0,
            collected,
            BufferedPage {
                response: HttpResponse {
                    status: 200,
                    headers: BTreeMap::new(),
                    body: Vec::new(),
                },
                json_override: Some(page),
                request_id: None,
                counts_page: true,
            },
        )?;
        Ok(done)
    }
}

/// A session for one batch: the stream's feed, limited to what a sample may take.
fn one_shot(
    settings: &StreamingSettings,
    sample: Option<usize>,
) -> Result<Committer<Box<dyn RecordFeed>>> {
    let mut batch = settings.batch;
    if let Some(sample) = sample {
        batch.max_records = batch.max_records.min(sample.max(1));
    }
    batch.window = batch.window.min(PROBE_WINDOW);
    Ok(Committer::new(
        settings.build_feed()?,
        batch,
        settings.session,
    ))
}

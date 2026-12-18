//! Where a run hands a page's records to the file stage (see [`crate::execution::file_stage`]):
//! after the records are judged and before they are mapped, so a record's row carries the outcome
//! of its file and the file object exists before the row reaches the destination.
use super::super::file_stage::{Control, PageLanding, PageRun};
use super::Runner;
use crate::execution::{
    Clock, ExecutionError, HttpPort, HttpRequest, HttpResponse, HttpStreamResponse,
    HttpTransportOptions, MemoryPermit, Mode, RecordSink, Result,
};
use crate::file_download::{
    FileLandingEvent, FileSignal, FileSinkProvider, ObservedHttp, ObservingProvider,
};
use crate::sources::failure::is_forwardable_file_key;
use serde_json::Map;
use serde_json::Value;
use std::sync::Arc;
use std::time::{Duration, Instant};

/// A page's file columns, and the memory the page is charged until its rows are mapped.
pub(super) type LandedColumns = (Vec<Map<String, Value>>, Option<MemoryPermit>);

/// Take the file columns a worker landed off its records, in record order: `None` when the worker
/// landed nothing (the run lands the page's files itself).
///
/// # Errors
/// [`ExecutionError::Configuration`] when only some of the records carry columns, or a record's
/// columns are not an object: the page was not landed whole.
pub(super) fn take_landed_files(records: &mut [Value]) -> Result<Option<Vec<Map<String, Value>>>> {
    let mut columns = Vec::new();
    for record in records.iter_mut() {
        match record
            .as_object_mut()
            .and_then(|object| object.remove(crate::mapping::LANDED_FILES_FIELD))
        {
            Some(Value::Object(landed)) => columns.push(landed),
            Some(_) => return Err(ExecutionError::Configuration),
            None => {}
        }
    }
    match columns.len() {
        0 => Ok(None),
        count if count == records.len() => Ok(Some(columns)),
        _ => Err(ExecutionError::Configuration),
    }
}

/// Lends the run's transport, whatever its type, to the engine as a trait object.
struct LentHttp<'a, H: ?Sized>(&'a mut H);

impl<H: HttpPort + ?Sized> HttpPort for LentHttp<'_, H> {
    fn supports_transport_options(&self, options: &HttpTransportOptions) -> bool {
        self.0.supports_transport_options(options)
    }

    fn send(
        &mut self,
        request: &HttpRequest,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<HttpResponse> {
        self.0.send(request, max_bytes, timeout)
    }

    fn send_streaming(
        &mut self,
        request: &HttpRequest,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<HttpStreamResponse> {
        self.0.send_streaming(request, max_bytes, timeout)
    }

    fn streams_bodies(&self) -> bool {
        self.0.streams_bodies()
    }

    fn open_socket(
        &mut self,
        url: &str,
        timeout: Duration,
    ) -> Result<Box<dyn super::super::BidirectionalStream>> {
        self.0.open_socket(url, timeout)
    }

    fn fork_for_worker(&self) -> Option<Box<dyn HttpPort + Send>> {
        self.0.fork_for_worker()
    }

    fn open_grpc_stream(
        &mut self,
        call: &crate::execution::GrpcCall,
    ) -> std::result::Result<Box<dyn crate::execution::GrpcMessages>, crate::execution::GrpcFailure>
    {
        self.0.open_grpc_stream(call)
    }
}

impl<H: HttpPort + ?Sized, C: Clock + ?Sized, S: RecordSink + ?Sized> Runner<'_, '_, '_, H, C, S> {
    /// Land the files of a page of stream `index`. Returns each record's file columns, to add to
    /// its mapped row, or nothing unless the stream declares `files` and the run extracts for a
    /// destination, with the memory the page's jobs and columns are charged: the caller holds it
    /// until the rows are mapped.
    ///
    /// A download under an inherited OAuth token takes the requester's token for the page. A 401 on
    /// it refreshes the token once, for the page, and retries the files that got the 401 once; a
    /// second 401 is that file's `auth_failed`.
    pub(super) fn land_files(&mut self, index: usize, records: &[Value]) -> Result<LandedColumns> {
        if !matches!(self.mode, Mode::Extract) {
            return Ok((Vec::new(), None));
        }
        let Some(stream) = self.plan.file_landing.of(index) else {
            return Ok((Vec::new(), None));
        };
        let stream_name = stream.stream_name.clone();
        let credential = stream
            .credential
            .clone()
            .filter(|credential| credential.is_dynamic());
        let started = self.with_file_page(&stream_name, |page, _, _| {
            PageRun::start(page, index, records)
        });
        let Some(mut run) = self.landing_failed(&stream_name, started)? else {
            return Ok((Vec::new(), None));
        };
        let mut token = match &credential {
            Some(credential) if !run.is_empty() => Some(self.file_token(credential)?),
            _ => None,
        };
        let first = self.with_file_page(&stream_name, |page, http, control| {
            run.run(
                page,
                http,
                control,
                token.as_ref().map(|(value, _)| value.as_str()),
                None,
            )
        });
        self.landing_failed(&stream_name, first)?;
        let retry = run.unauthorized();
        if let (Some(credential), false) = (&credential, retry.is_empty()) {
            // The 401s came on this token: forget it, once, and retry those files on a new one.
            self.forget_token(token.take().map(|(_, receipt)| receipt));
            token = Some(self.file_token(credential)?);
            let second = self.with_file_page(&stream_name, |page, http, control| {
                run.run(
                    page,
                    http,
                    control,
                    token.as_ref().map(|(value, _)| value.as_str()),
                    Some(&retry),
                )
            });
            self.landing_failed(&stream_name, second)?;
        }
        let landed = self.landing_failed(&stream_name, run.finish())?;
        let report = landed.report;
        if let Some(observer) = &self.plan.request_observer {
            for (status, count) in &report.counts {
                observer.files_landed(&stream_name, status, *count);
            }
            observer.file_bytes_stored(&stream_name, report.stored_bytes);
        }
        self.report.files.entry(index).or_default().merge(&report);
        Ok((landed.columns, landed.held))
    }

    /// Land the files of a page a partition worker read, and put each record's columns in the
    /// record (under [`crate::mapping::LANDED_FILES_FIELD`]), where the run that maps the page
    /// takes them off again. Only a worker lent the destination's file sinks lands its own files;
    /// any other reader leaves them to the run's mapping.
    pub(super) fn land_files_in_worker(
        &mut self,
        index: usize,
        records: &mut [Value],
    ) -> Result<()> {
        if !matches!(self.mode, Mode::Extract)
            || records.is_empty()
            || self.plan.file_landing.of(index).is_none()
            || self.sink.file_sinks().is_none()
        {
            return Ok(());
        }
        let (columns, _held) = self.land_files(index, records)?;
        if columns.len() != records.len() {
            return Err(ExecutionError::Configuration);
        }
        for (record, columns) in records.iter_mut().zip(columns) {
            record
                .as_object_mut()
                .ok_or(ExecutionError::Configuration)?
                .insert(
                    crate::mapping::LANDED_FILES_FIELD.to_owned(),
                    Value::Object(columns),
                );
        }
        Ok(())
    }

    /// Say to the observer that a file's landing stopped the run, before the error returns: the
    /// failed series of `runnel.files` counts the file even though its page never finished.
    fn landing_failed<T>(&self, stream: &str, result: Result<T>) -> Result<T> {
        if let (Some(observer), Err(error)) = (&self.plan.request_observer, &result)
            && let ExecutionError::FileLanding(fault) = error.primary_error()
        {
            observer.file_landing(&FileLandingEvent {
                pipeline_id: "",
                stream,
                file_key: fault
                    .key
                    .as_deref()
                    .filter(|key| is_forwardable_file_key(key)),
                signal: FileSignal::Failed {
                    reason: fault.reason,
                },
            });
        }
        result
    }

    /// Run `body` with the page's landing: the run's sinks, budget, lease heartbeat and transport.
    fn with_file_page<R>(
        &mut self,
        stream: &str,
        body: impl FnOnce(&PageLanding<'_>, &mut dyn HttpPort, Control<'_>) -> Result<R>,
    ) -> Result<R> {
        let provider = self
            .sink
            .file_sinks()
            .ok_or(ExecutionError::Configuration)?;
        // Each sink the run opens says its calls to the run's observer, when it has one.
        let observing = self
            .plan
            .request_observer
            .as_ref()
            .map(|observer| ObservingProvider::new(provider.as_ref(), Arc::clone(observer)));
        let provider: &dyn FileSinkProvider = match &observing {
            Some(observing) => observing,
            None => provider.as_ref(),
        };
        // The run's own deadline, not the lease's: a file may take longer than a third of the
        // lease, and the heartbeat below keeps the lease alive while it does.
        let remaining = self
            .limits
            .elapsed
            .checked_sub(self.clock.elapsed().saturating_sub(self.start))
            .filter(|left| !left.is_zero())
            .ok_or(ExecutionError::Deadline)?;
        let deadline = Instant::now().checked_add(remaining);
        let page = PageLanding {
            landing: &self.plan.file_landing,
            state: self.usage.files(),
            provider,
            memory: self.usage.memory(),
            config: &self.config,
            now: self.now,
            deadline,
        };
        let cancellation = self.cancellation;
        let (supervisor, clock) = (&mut self.lease_supervisor, &*self.clock);
        let mut heartbeat = || {
            if cancellation.is_some_and(crate::execution::CancellationPort::is_cancelled) {
                return Err(ExecutionError::Cancelled);
            }
            match supervisor.as_deref_mut() {
                Some(supervisor) => supervisor.before_effect(clock.now()),
                None => Ok(()),
            }
        };
        crate::sources::failure::set_step("file_land");
        // The downloads say each request to the run's observer, when it has one.
        let mut lent = LentHttp(&mut *self.http);
        let mut observed;
        let http: &mut dyn HttpPort = match &self.plan.request_observer {
            Some(observer) => {
                observed = ObservedHttp::new(&mut lent, Arc::clone(observer), stream);
                &mut observed
            }
            None => &mut lent,
        };
        body(
            &page,
            http,
            Control {
                cancellation,
                heartbeat: &mut heartbeat,
            },
        )
    }
}

#[cfg(test)]
#[path = "../../../tests/unit/execution/runner/file_landing/tests.rs"]
mod tests;

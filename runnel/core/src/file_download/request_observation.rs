//! What the download requests of a raw-file landing tell the run's observer and the trace.
//!
//! A file's source is a URL the record names, fetched with `send_streaming`, one call for the first
//! request and one for each redirect hop. [`ObservedHttp`] wraps the run's transport for the landing
//! and says each of those calls: a `runnel.request` span (a child of the run, with the closed
//! `runnel.request.purpose` attribute) and one [`RequestObserver::auxiliary_attempt_finished`]. It
//! changes nothing about the call. Only the stream name, the closed purpose, the status class and a
//! duration leave the wrapper: never the URL, a header, a body or a file name.
use crate::execution::{
    BidirectionalStream, ExecutionError, GrpcCall, GrpcFailure, GrpcMessages, HttpPort,
    HttpRequest, HttpResponse, HttpStreamResponse, HttpTransportOptions, RequestObserver,
    RequestPurpose, status_class_of,
};
use std::ops::DerefMut;
use std::sync::Arc;
use std::time::{Duration, Instant};

/// A transport that says each request it sends. `H` is the transport it holds: the run's own
/// (borrowed) or the handle a worker thread was given.
pub(crate) struct ObservedHttp<H> {
    inner: H,
    observer: Arc<dyn RequestObserver>,
    /// The stream the downloads belong to, as the landing names it.
    stream: String,
}

impl<H> ObservedHttp<H>
where
    H: DerefMut,
    H::Target: HttpPort,
{
    pub(crate) fn new(inner: H, observer: Arc<dyn RequestObserver>, stream: &str) -> Self {
        Self {
            inner,
            observer,
            stream: stream.to_owned(),
        }
    }

    /// Send with `send`, inside the request span, and say how the attempt ended.
    fn observed<T>(
        &mut self,
        method: &'static str,
        status: fn(&T) -> u16,
        send: impl FnOnce(&mut H::Target) -> Result<T, ExecutionError>,
    ) -> Result<T, ExecutionError> {
        let started = Instant::now();
        #[cfg(feature = "otel")]
        let result = crate::telemetry::auxiliary_request(
            RequestPurpose::FileDownload,
            Some(&self.stream),
            method,
            || send(&mut *self.inner),
            status,
        );
        #[cfg(not(feature = "otel"))]
        let result = {
            let _ = method;
            send(&mut *self.inner)
        };
        self.observer.auxiliary_attempt_finished(
            RequestPurpose::FileDownload,
            Some(&self.stream),
            status_class_of(&result, status),
            started.elapsed(),
        );
        result
    }
}

impl<H> HttpPort for ObservedHttp<H>
where
    H: DerefMut,
    H::Target: HttpPort,
{
    fn supports_transport_options(&self, options: &HttpTransportOptions) -> bool {
        (*self.inner).supports_transport_options(options)
    }

    fn send(
        &mut self,
        request: &HttpRequest,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        self.observed(
            request.method.as_str(),
            |response: &HttpResponse| response.status,
            |inner| inner.send(request, max_bytes, timeout),
        )
    }

    fn send_streaming(
        &mut self,
        request: &HttpRequest,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<HttpStreamResponse, ExecutionError> {
        self.observed(
            request.method.as_str(),
            |response: &HttpStreamResponse| response.status,
            |inner| inner.send_streaming(request, max_bytes, timeout),
        )
    }

    fn streams_bodies(&self) -> bool {
        (*self.inner).streams_bodies()
    }

    fn open_socket(
        &mut self,
        url: &str,
        timeout: Duration,
    ) -> Result<Box<dyn BidirectionalStream>, ExecutionError> {
        (*self.inner).open_socket(url, timeout)
    }

    /// A worker's handle says its requests to the same observer, for the same stream.
    fn fork_for_worker(&self) -> Option<Box<dyn HttpPort + Send>> {
        let fork = (*self.inner).fork_for_worker()?;
        Some(Box::new(ObservedHttp {
            inner: fork,
            observer: Arc::clone(&self.observer),
            stream: self.stream.clone(),
        }))
    }

    fn open_grpc_stream(&mut self, call: &GrpcCall) -> Result<Box<dyn GrpcMessages>, GrpcFailure> {
        (*self.inner).open_grpc_stream(call)
    }
}

#[cfg(test)]
#[path = "../../tests/unit/file_download/request_observation.rs"]
mod tests;

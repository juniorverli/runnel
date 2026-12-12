//! The request-time half of `insecure_http_hosts`: a transport wrapper that sends only the
//! requests whose URL the connection's list permits.
//!
//! Validation and compilation check the URLs a manifest writes. A URL that is rendered only when
//! a request is built (a template over the partition, a next-page link, an asynchronous
//! download target) is checked here, in front of whatever transport the run was given. An `https`
//! URL passes untouched; an `http` URL passes only for a listed host; any other scheme is refused.
//! The wrapper is the one place the rule lives for every request kind: data, authenticator and
//! OAuth token requests, and asynchronous job requests. Workers forked from the transport are
//! wrapped too.
use super::{
    BidirectionalStream, ExecutionError, HttpPort, HttpRequest, HttpResponse, HttpStreamResponse,
    Result,
};
use crate::insecure_http::InsecureHttpHosts;
use std::time::Duration;

fn check(hosts: &InsecureHttpHosts, request: &HttpRequest) -> Result<()> {
    if hosts.permits_text(&request.url) {
        Ok(())
    } else {
        Err(ExecutionError::InsecureHttpRefused)
    }
}

/// The run's transport, behind the plan's `insecure_http_hosts`.
pub(super) struct GuardedHttp<'a> {
    inner: &'a mut dyn HttpPort,
    hosts: InsecureHttpHosts,
}

impl<'a> GuardedHttp<'a> {
    pub(super) fn new(inner: &'a mut dyn HttpPort, hosts: InsecureHttpHosts) -> Self {
        Self { inner, hosts }
    }
}

impl HttpPort for GuardedHttp<'_> {
    fn supports_transport_options(&self, options: &super::HttpTransportOptions) -> bool {
        self.inner.supports_transport_options(options)
    }

    fn send(
        &mut self,
        request: &HttpRequest,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<HttpResponse> {
        check(&self.hosts, request)?;
        self.inner.send(request, max_bytes, timeout)
    }

    fn send_streaming(
        &mut self,
        request: &HttpRequest,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<HttpStreamResponse> {
        check(&self.hosts, request)?;
        self.inner.send_streaming(request, max_bytes, timeout)
    }

    fn streams_bodies(&self) -> bool {
        self.inner.streams_bodies()
    }

    fn open_socket(
        &mut self,
        url: &str,
        timeout: Duration,
    ) -> Result<Box<dyn BidirectionalStream>> {
        if !self.hosts.permits_text(url) {
            return Err(ExecutionError::InsecureHttpRefused);
        }
        self.inner.open_socket(url, timeout)
    }

    fn fork_for_worker(&self) -> Option<Box<dyn HttpPort + Send>> {
        let inner = self.inner.fork_for_worker()?;
        Some(Box::new(GuardedFork {
            inner,
            hosts: self.hosts.clone(),
        }))
    }

    fn install_client_identity(&mut self, pem: &[u8]) -> Result<()> {
        self.inner.install_client_identity(pem)
    }

    fn open_grpc_stream(
        &mut self,
        call: &super::GrpcCall,
    ) -> std::result::Result<Box<dyn super::GrpcMessages>, super::GrpcFailure> {
        if !self.hosts.permits_text(&call.url) {
            return Err(super::GrpcFailure::Host(
                ExecutionError::InsecureHttpRefused,
            ));
        }
        self.inner.open_grpc_stream(call)
    }
}

/// A worker's handle: the forked transport, behind the same list.
struct GuardedFork {
    inner: Box<dyn HttpPort + Send>,
    hosts: InsecureHttpHosts,
}

impl HttpPort for GuardedFork {
    fn supports_transport_options(&self, options: &super::HttpTransportOptions) -> bool {
        self.inner.supports_transport_options(options)
    }

    fn send(
        &mut self,
        request: &HttpRequest,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<HttpResponse> {
        check(&self.hosts, request)?;
        self.inner.send(request, max_bytes, timeout)
    }

    fn send_streaming(
        &mut self,
        request: &HttpRequest,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<HttpStreamResponse> {
        check(&self.hosts, request)?;
        self.inner.send_streaming(request, max_bytes, timeout)
    }

    fn streams_bodies(&self) -> bool {
        self.inner.streams_bodies()
    }

    fn open_socket(
        &mut self,
        url: &str,
        timeout: Duration,
    ) -> Result<Box<dyn BidirectionalStream>> {
        if !self.hosts.permits_text(url) {
            return Err(ExecutionError::InsecureHttpRefused);
        }
        self.inner.open_socket(url, timeout)
    }

    fn fork_for_worker(&self) -> Option<Box<dyn HttpPort + Send>> {
        let inner = self.inner.fork_for_worker()?;
        Some(Box::new(Self {
            inner,
            hosts: self.hosts.clone(),
        }))
    }

    fn install_client_identity(&mut self, pem: &[u8]) -> Result<()> {
        self.inner.install_client_identity(pem)
    }

    fn open_grpc_stream(
        &mut self,
        call: &super::GrpcCall,
    ) -> std::result::Result<Box<dyn super::GrpcMessages>, super::GrpcFailure> {
        if !self.hosts.permits_text(&call.url) {
            return Err(super::GrpcFailure::Host(
                ExecutionError::InsecureHttpRefused,
            ));
        }
        self.inner.open_grpc_stream(call)
    }
}

#[cfg(test)]
#[path = "../../tests/unit/execution/insecure_guard/tests.rs"]
mod tests;

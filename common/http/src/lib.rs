//! HTTPS transport, plain HTTP only for the hosts a connection names in `insecure_http_hosts`.
//! Redirects and implicit decompression are disabled, and no setting turns certificate
//! verification off.
use runnel_core::execution::{
    BidirectionalStream, ExecutionError, HttpMethod, HttpPort, HttpRequest, HttpResponse,
    HttpStreamResponse, TransportCause, note_transport_cause, safe_url,
};
use rustls_pki_types::{CertificateDer, PrivateKeyDer, ServerName, pem::PemObject};
use std::{
    collections::BTreeMap,
    io::Read,
    net::{TcpStream, ToSocketAddrs},
    time::Duration,
};

mod client_policy;
mod egress;
mod egress_process;
#[cfg(feature = "grpc")]
mod grpc;
mod hardened;
mod retirement;

pub use client_policy::ClientSettings;
pub use egress::{EgressPolicy, EgressRefused, RefusalReason, classify_address};
pub use egress_process::{current_egress_policy, egress_policy};
pub use hardened::{
    HardenedClientError, HardenedOptions, hardened_blocking_builder, hardened_blocking_client,
};

type ReadTimer = std::sync::Arc<client_policy::ReadTimer>;
type ClientPin = std::sync::Arc<reqwest::blocking::Client>;
type OpenResponse = (
    u16,
    reqwest::blocking::Response,
    Option<ReadTimer>,
    ClientPin,
);

#[derive(Clone)]
pub struct HttpsClient {
    policies: std::sync::Arc<client_policy::ClientPolicies>,
}
impl HttpsClient {
    /// A client that refuses every destination its egress policy refuses: a private, loopback,
    /// link-local, metadata or local-name destination, with no host allowed. A caller that must
    /// reach a named private host passes that host's allow list to [`HttpsClient::with_egress`].
    pub fn new() -> Result<Self, ExecutionError> {
        Self::with_egress(EgressPolicy::strict(Vec::<String>::new()))
    }

    /// A client that trusts `certificate` as a root and checks no destination. A test fixture
    /// constructor: a production caller uses [`HttpsClient::new`] or [`HttpsClient::with_egress`].
    pub fn with_root_certificate_pem(certificate: &[u8]) -> Result<Self, ExecutionError> {
        let root_der =
            CertificateDer::from_pem_slice(certificate).map_err(|_| ExecutionError::Http)?;
        let certificate =
            reqwest::Certificate::from_pem(certificate).map_err(|_| ExecutionError::Http)?;
        Ok(Self {
            policies: std::sync::Arc::new(client_policy::ClientPolicies::new(
                Some(certificate),
                Some(root_der),
            )?),
        })
    }

    /// A client built from `settings`: its egress policy, the hosts it may reach over plain HTTP
    /// and the extra trust roots it adds to the platform's. Plain HTTP is refused for every host
    /// the settings do not list, and an `https://` URL is never retried over HTTP.
    pub fn with_settings(settings: ClientSettings) -> Result<Self, ExecutionError> {
        Ok(Self {
            policies: std::sync::Arc::new(client_policy::ClientPolicies::with_settings(
                settings,
                #[cfg(test)]
                None,
            )?),
        })
    }

    /// A client that refuses the destinations `egress` refuses. A caller that takes destinations
    /// from a manifest or a configuration passes its connection's allow list here, in a strict
    /// policy; [`EgressPolicy::permissive`] is for test fixtures and debug builds.
    pub fn with_egress(egress: EgressPolicy) -> Result<Self, ExecutionError> {
        Ok(Self {
            policies: std::sync::Arc::new(client_policy::ClientPolicies::with_policy(
                None, egress,
            )?),
        })
    }
}
impl HttpsClient {
    /// Send the request and check everything knowable before the body: the URL, the declared
    /// encoding and the declared length. The body is left unread.
    fn open(
        &self,
        request: &HttpRequest,
        max_bytes: usize,
        timeout: Duration,
        streaming: bool,
    ) -> Result<OpenResponse, ExecutionError> {
        let started = std::time::Instant::now();
        let url = safe_url(&request.url)?;
        // The scheme check comes first and is the only place plain HTTP is allowed. The egress
        // policy is checked next and unchanged: a listed host still needs `network.allow_hosts`
        // to be a private or loopback one.
        if !self.policies.insecure_http_hosts().permits(&url) {
            return Err(ExecutionError::InsecureHttpRefused);
        }
        self.policies
            .egress()
            .check_url(&url)
            .map_err(|_| ExecutionError::UnsafeRequest)?;
        if timeout.is_zero() || max_bytes == 0 {
            return Err(ExecutionError::Budget);
        }
        let method = match request.method {
            HttpMethod::Get => reqwest::Method::GET,
            HttpMethod::Post => reqwest::Method::POST,
            HttpMethod::Put => reqwest::Method::PUT,
            HttpMethod::Delete => reqwest::Method::DELETE,
            HttpMethod::Head => reqwest::Method::HEAD,
        };
        let client = self.policies.client(&request.transport)?;
        let timer = if request.transport.read_timeout.is_some() {
            Some(self.policies.read_timer()?)
        } else {
            None
        };
        // Client construction/cache contention consumes the same call budget.
        let timeout = timeout
            .checked_sub(started.elapsed())
            .filter(|remaining| !remaining.is_zero())
            .ok_or(ExecutionError::Budget)?;
        let mut builder = client.request(method, &request.url).timeout(timeout);
        for (key, value) in &request.headers {
            builder = builder.header(key, value);
        }
        if let Some(body) = &request.body {
            builder = builder.body(body.clone());
        }
        let response = builder.send().map_err(|error| send_error(&error))?;
        let status = response.status().as_u16();
        // A redirect is never followed (credentials stay on the host they were sent to). It is
        // an answer, judged by the requester's rules as any other status: not a request that
        // got no answer, which is what `ExecutionError::Http` means and what is retried.
        // A streaming caller reads no body from a status other than 2xx (a download judges the
        // status alone), so an encoding there cannot be mistaken for the file: the status stays
        // visible to it, as a refused credential or a redirect must.
        if (!streaming || response.status().is_success())
            && response
                .headers()
                .get_all(reqwest::header::CONTENT_ENCODING)
                .iter()
                .any(|v| v != "identity")
        {
            return Err(ExecutionError::Response);
        }
        if response
            .content_length()
            .is_some_and(|n| n > max_bytes as u64)
        {
            return Err(ExecutionError::HttpResponseBudget { status });
        }
        Ok((status, response, timer, client))
    }
}
impl HttpPort for HttpsClient {
    fn supports_transport_options(
        &self,
        options: &runnel_core::execution::HttpTransportOptions,
    ) -> bool {
        options.validate()
    }

    fn send(
        &mut self,
        request: &HttpRequest,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        let (status, response, timer, client) = self.open(request, max_bytes, timeout, false)?;
        let headers = response_headers(response.headers());
        let body = bounded_read(
            ResponseReader {
                response,
                timer,
                _client: client,
            },
            max_bytes,
        )
        .map_err(|error| match error {
            ExecutionError::Budget => ExecutionError::HttpResponseBudget { status },
            other => other,
        })?;
        Ok(HttpResponse {
            status,
            headers,
            body,
        })
    }

    /// The body is the connection itself: nothing is read until the caller reads it, the
    /// request's `timeout` still bounds the whole exchange, and no more than `max_bytes + 1`
    /// bytes are ever handed out (the extra byte lets the caller see the overrun).
    fn send_streaming(
        &mut self,
        request: &HttpRequest,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<HttpStreamResponse, ExecutionError> {
        let (status, response, timer, client) = self.open(request, max_bytes, timeout, true)?;
        let headers = response_headers(response.headers());
        Ok(HttpStreamResponse {
            status,
            headers,
            body: Box::new(
                ResponseReader {
                    response,
                    timer,
                    _client: client,
                }
                .take((max_bytes as u64).saturating_add(1)),
            ),
        })
    }

    fn streams_bodies(&self) -> bool {
        true
    }

    #[cfg(feature = "grpc")]
    fn open_grpc_stream(
        &mut self,
        call: &runnel_core::execution::GrpcCall,
    ) -> Result<Box<dyn runnel_core::execution::GrpcMessages>, runnel_core::execution::GrpcFailure>
    {
        grpc::open(&self.policies, call)
    }

    fn open_socket(
        &mut self,
        raw_url: &str,
        timeout: Duration,
    ) -> Result<Box<dyn BidirectionalStream>, ExecutionError> {
        let started = std::time::Instant::now();
        let url = safe_url(raw_url)?;
        if !self.policies.insecure_http_hosts().permits(&url) {
            return Err(ExecutionError::InsecureHttpRefused);
        }
        self.policies
            .egress()
            .check_url(&url)
            .map_err(|_| ExecutionError::UnsafeRequest)?;
        if timeout.is_zero() {
            return Err(ExecutionError::Budget);
        }
        let host = url.host_str().ok_or(ExecutionError::UnsafeRequest)?;
        let port = url
            .port_or_known_default()
            .ok_or(ExecutionError::UnsafeRequest)?;
        let resolved: Vec<_> = (host, port)
            .to_socket_addrs()
            .map_err(|_| ExecutionError::Http)?
            .collect();
        if resolved.is_empty() {
            return Err(ExecutionError::Http);
        }
        let allowed = self
            .policies
            .egress()
            .filter_resolved(host, resolved)
            .map_err(|_| ExecutionError::UnsafeRequest)?;
        let mut connected = None;
        for addr in allowed {
            let remaining = timeout
                .checked_sub(started.elapsed())
                .filter(|d| !d.is_zero())
                .ok_or(ExecutionError::Budget)?;
            if let Ok(stream) = TcpStream::connect_timeout(&addr, remaining) {
                connected = Some(stream);
                break;
            }
        }
        let tcp = connected.ok_or(ExecutionError::Http)?;
        let _ = tcp.set_nodelay(true);
        let remaining = timeout
            .checked_sub(started.elapsed())
            .filter(|d| !d.is_zero())
            .ok_or(ExecutionError::Budget)?;
        // Short read timeout so streaming loops wake promptly on shutdown or idle timeout.
        let _ = tcp.set_read_timeout(Some(remaining.min(Duration::from_millis(250))));
        let _ = tcp.set_write_timeout(Some(remaining.min(Duration::from_secs(30))));
        if url.scheme() == "https" {
            let config = self.policies.tls_config()?;
            let server_name =
                ServerName::try_from(host.to_owned()).map_err(|_| ExecutionError::UnsafeRequest)?;
            let conn = rustls::ClientConnection::new(config, server_name)
                .map_err(|_| ExecutionError::Http)?;
            let mut tls = rustls::StreamOwned::new(conn, tcp);
            while tls.conn.is_handshaking() {
                if started.elapsed() >= timeout {
                    return Err(ExecutionError::Http);
                }
                match tls.conn.complete_io(&mut tls.sock) {
                    Ok(_) => {}
                    Err(error)
                        if matches!(
                            error.kind(),
                            std::io::ErrorKind::WouldBlock
                                | std::io::ErrorKind::TimedOut
                                | std::io::ErrorKind::Interrupted
                        ) => {}
                    Err(error) => {
                        return Err(if is_certificate_error(&error) {
                            ExecutionError::HttpCertificate
                        } else {
                            ExecutionError::Http
                        });
                    }
                }
            }
            Ok(Box::new(tls))
        } else {
            Ok(Box::new(tcp))
        }
    }

    fn fork_for_worker(&self) -> Option<Box<dyn HttpPort + Send>> {
        Some(Box::new(self.clone()))
    }

    /// Worker handles share `policies`, so they present the identity without a second install.
    fn install_client_identity(&mut self, pem: &[u8]) -> Result<(), ExecutionError> {
        // reqwest keeps the last private key it reads and drops the rest, so a buffer with two
        // keys is refused here, before reqwest can pick one of them.
        if private_key_sections(pem) != 1 {
            return Err(ExecutionError::Http);
        }
        let certs = CertificateDer::pem_slice_iter(pem)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|_| ExecutionError::Http)?;
        let key = PrivateKeyDer::from_pem_slice(pem).map_err(|_| ExecutionError::Http)?;
        let identity = reqwest::Identity::from_pem(pem).map_err(|_| ExecutionError::Http)?;
        self.policies.set_identity(identity, (certs, key))
    }
}
/// The blocking reqwest wrapper polls the async body on this calling thread.
/// Enter the shared running timer only for that poll; the response retains it
/// even if the originating worker or cached client is dropped.
struct ResponseReader {
    response: reqwest::blocking::Response,
    timer: Option<ReadTimer>,
    _client: ClientPin,
}
impl Read for ResponseReader {
    fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
        let _guard = self.timer.as_ref().map(|runtime| runtime.enter());
        self.response.read(buffer).map_err(|error| {
            if body_timed_out(&error) {
                // The wrapped error is dropped: it may name the request URL.
                std::io::Error::new(std::io::ErrorKind::TimedOut, "response body timed out")
            } else {
                error
            }
        })
    }
}
/// Whether a body read failed because a timeout elapsed, as the caller can tell a stall from a
/// reset by the `io::ErrorKind` alone.
fn body_timed_out(error: &std::io::Error) -> bool {
    let mut source: Option<&(dyn std::error::Error + 'static)> =
        error.get_ref().map(|inner| inner as _);
    while let Some(current) = source {
        if current
            .downcast_ref::<reqwest::Error>()
            .is_some_and(reqwest::Error::is_timeout)
        {
            return true;
        }
        source = current.source();
    }
    error.kind() == std::io::ErrorKind::TimedOut
}
/// A request that got no answer. A destination refused at name resolution is `UnsafeRequest`,
/// not a network fault, so it is not retried as one. A certificate the client does not accept
/// is `HttpCertificate`: waiting cannot fix it, so it is not retried either.
fn send_error(error: &reqwest::Error) -> ExecutionError {
    let mut source: Option<&(dyn std::error::Error + 'static)> = Some(error);
    while let Some(current) = source {
        if current.downcast_ref::<EgressRefused>().is_some() {
            return ExecutionError::UnsafeRequest;
        }
        if is_certificate_error(current) {
            return ExecutionError::HttpCertificate;
        }
        source = current.source();
    }
    note_transport_cause(transport_cause(error));
    ExecutionError::Http
}
/// The closed class of a request that got no answer, read from the type of each error in the
/// chain and the kind of each `io::Error`. No message of the client is kept or passed on.
fn transport_cause(error: &reqwest::Error) -> TransportCause {
    let mut cause = if error.is_timeout() {
        TransportCause::Timeout
    } else if error.is_connect() {
        TransportCause::Connect
    } else {
        TransportCause::Other
    };
    let mut source: Option<&(dyn std::error::Error + 'static)> = Some(error);
    while let Some(current) = source {
        if let Some(found) = cause_of_link(current) {
            // A timeout, a name that did not resolve or a TLS failure says more than "connect".
            if cause == TransportCause::Connect || cause == TransportCause::Other {
                cause = found;
            }
        }
        source = current.source();
    }
    cause
}
/// What one error of the chain says, when it says anything: a TLS failure, a name that did not
/// resolve (the resolver's own wording), or the kind of an `io::Error` and the error it wraps.
fn cause_of_link(error: &(dyn std::error::Error + 'static)) -> Option<TransportCause> {
    if error.downcast_ref::<rustls::Error>().is_some() {
        return Some(TransportCause::Tls);
    }
    if let Some(io) = error.downcast_ref::<std::io::Error>() {
        if let Some(inner) = io.get_ref().and_then(|inner| cause_of_link(inner)) {
            return Some(inner);
        }
        return match io.kind() {
            std::io::ErrorKind::TimedOut => Some(TransportCause::Timeout),
            std::io::ErrorKind::ConnectionReset
            | std::io::ErrorKind::ConnectionAborted
            | std::io::ErrorKind::BrokenPipe
            | std::io::ErrorKind::UnexpectedEof => Some(TransportCause::Reset),
            std::io::ErrorKind::ConnectionRefused
            | std::io::ErrorKind::NotConnected
            | std::io::ErrorKind::AddrNotAvailable => Some(TransportCause::Connect),
            _ => None,
        };
    }
    error
        .to_string()
        .starts_with("dns error")
        .then_some(TransportCause::Dns)
}
/// Whether `error` is, or is an `io::Error` wrapping (at any depth), a rustls certificate
/// verification failure. `io::Error::source` skips the error it wraps, so the wrapped error is
/// read with `get_ref`.
fn is_certificate_error(error: &(dyn std::error::Error + 'static)) -> bool {
    if matches!(
        error.downcast_ref::<rustls::Error>(),
        Some(rustls::Error::InvalidCertificate(_))
    ) {
        return true;
    }
    error
        .downcast_ref::<std::io::Error>()
        .and_then(std::io::Error::get_ref)
        .is_some_and(|inner| is_certificate_error(inner))
}
/// Response headers by lower-case name, repeated headers joined with `, `.
/// Values are decoded as UTF-8; only an invalid UTF-8 value is skipped.
fn response_headers(headers: &reqwest::header::HeaderMap) -> BTreeMap<String, String> {
    let mut out: BTreeMap<String, String> = BTreeMap::new();
    for (name, value) in headers {
        let Ok(value) = std::str::from_utf8(value.as_bytes()) else {
            continue;
        };
        out.entry(name.as_str().to_owned())
            .and_modify(|joined| {
                joined.push_str(", ");
                joined.push_str(value);
            })
            .or_insert_with(|| value.to_owned());
    }
    out
}
/// The number of private-key sections in a PEM buffer: its `BEGIN ... PRIVATE KEY` lines.
fn private_key_sections(pem: &[u8]) -> usize {
    pem.split(|byte| *byte == b'\n')
        .map(<[u8]>::trim_ascii)
        .filter(|line| line.starts_with(b"-----BEGIN ") && line.ends_with(b"PRIVATE KEY-----"))
        .count()
}
fn bounded_read(reader: impl Read, max_bytes: usize) -> Result<Vec<u8>, ExecutionError> {
    let mut body = Vec::new();
    reader
        .take((max_bytes as u64).saturating_add(1))
        .read_to_end(&mut body)
        .map_err(|_| ExecutionError::Http)?;
    if body.len() > max_bytes {
        return Err(ExecutionError::Budget);
    }
    Ok(body)
}
#[cfg(test)]
#[path = "../tests/unit/tests.rs"]
mod tests;

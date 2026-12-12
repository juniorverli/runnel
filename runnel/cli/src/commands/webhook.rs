//! The listener of webhook streams (experimental).
//!
//! `runnel run` starts it, before its first run, for a connection whose manifest declares the
//! `webhook` streaming form, and keeps it until the run chain ends. `runnel serve` supervises that
//! run and holds the listener's address and port as its own settings. The rules of a request
//! (who may post, what a body must be, when an answer is sent) live in
//! `runnel_core::streaming::WebhookEndpoint`; this module is the socket around them.
//!
//! What the listener bounds:
//!
//! | limit | value |
//! | --- | --- |
//! | routes | exactly the declared paths; any other path is `404` |
//! | request head | 16 KiB, read within 10 s of the first byte |
//! | body | `streaming.max_event_bytes`: a declared length over it is refused before reading, and a body that grows past it stops the read |
//! | body read | 10 s, and no more than the request's own time |
//! | request | `webhook.request_timeout_seconds` from the head to the answer |
//! | concurrent requests | `webhook.max_concurrent_requests` per path; more get the retry status |
//! | connections | four times the concurrent requests of all paths, at least 64 |
//!
//! It never logs a body, a header value or a secret. A refused request is counted, not described.
use std::collections::BTreeMap;
use std::convert::Infallible;
use std::net::{IpAddr, Ipv4Addr, SocketAddr, TcpListener};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::thread::JoinHandle;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use http_body_util::{BodyExt, Full, Limited};
use hyper::body::{Bytes, Incoming};
use hyper::header;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Request, Response, StatusCode};
use hyper_util::rt::{TokioIo, TokioTimer};
use runnel_core::execution::{ExecutionPlan, SecretBackend};
use runnel_core::streaming::webhook_feed::{Head, InboundHead, Reply, Submitted};
use runnel_core::streaming::{WebhookEndpoint, WebhookSettings};
use tokio::net::TcpStream;
use tokio::sync::Semaphore;

use super::log;

/// How long a request head may take to arrive.
const HEADER_READ_TIMEOUT: Duration = Duration::from_secs(10);
/// How long a request body may take to arrive.
const BODY_READ_TIMEOUT: Duration = Duration::from_secs(10);
/// The largest request head buffered.
const MAX_HEAD_BYTES: usize = 16 * 1024;
/// How long a stopping listener waits for the answers it owes.
const DRAIN: Duration = Duration::from_secs(2);
/// How often the counters are logged.
const COUNTER_INTERVAL: Duration = Duration::from_secs(30);
/// How long a secret may take to resolve.
const SECRET_TIMEOUT: Duration = Duration::from_secs(10);
/// How often the accept loop looks at the stop flag.
const STOP_POLL: Duration = Duration::from_millis(100);

#[derive(clap::Args, Clone, Debug, Default)]
pub(crate) struct WebhookArgs {
    /// Address the webhook listener binds, for a connection that declares a webhook stream.
    /// Defaults to 127.0.0.1. A non-loopback address (`0.0.0.0`, a public interface) exposes the
    /// listener to the network and is a deliberate choice; put a reverse proxy that terminates
    /// TLS in front of it.
    #[arg(long)]
    pub(crate) webhook_bind: Option<String>,
    /// Port of the webhook listener. Required for a connection that declares a webhook stream;
    /// 0 lets the system choose, and the chosen port is in the `runnel_webhook_listening` event.
    /// `runnel serve` refuses 0: it restarts the listener, and each restart would pick another port.
    #[arg(long)]
    pub(crate) webhook_port: Option<u16>,
}

impl WebhookArgs {
    /// The arguments that hand these settings to a `runnel run` child.
    pub(crate) fn child_args(&self) -> Vec<String> {
        let mut args = Vec::new();
        if let Some(bind) = &self.webhook_bind {
            args.push(format!("--webhook-bind={bind}"));
        }
        if let Some(port) = self.webhook_port {
            args.push(format!("--webhook-port={port}"));
        }
        args
    }

    /// The address to bind, or the problem with the one given.
    pub(crate) fn address(&self) -> Result<IpAddr, &'static str> {
        self.webhook_bind
            .as_deref()
            .map_or(Ok(IpAddr::V4(Ipv4Addr::LOCALHOST)), |bind| {
                bind.parse().map_err(|_| "RNL-RUN-WEBHOOK-LISTENER-FAILED")
            })
    }
}

/// Why the listener did not start. Each maps to a registered diagnostic code.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum StartError {
    /// The connection declares a webhook stream and no port was given.
    NotConfigured,
    /// A secret the endpoint needs was not declared or could not be read.
    Secret,
    /// The address is invalid, the port is taken, or the endpoint could not be attached.
    Listener,
}

impl StartError {
    pub(crate) fn code(self) -> &'static str {
        match self {
            Self::NotConfigured => "RNL-RUN-WEBHOOK-NOT-CONFIGURED",
            Self::Secret => "RNL-RUN-WEBHOOK-SECRET-UNAVAILABLE",
            Self::Listener => "RNL-RUN-WEBHOOK-LISTENER-FAILED",
        }
    }
}

struct Route {
    endpoint: Arc<WebhookEndpoint>,
    permits: Arc<Semaphore>,
}

struct Shared {
    routes: BTreeMap<String, Route>,
    active: AtomicUsize,
    connections: AtomicUsize,
    max_connections: usize,
}

/// A running listener. Dropping it stops it: waiting requests are answered with the retry
/// status, and the answers owed are given a moment to be written.
pub(crate) struct Listener {
    stop: Arc<AtomicBool>,
    shared: Arc<Shared>,
    thread: Option<JoinHandle<()>>,
}

impl Drop for Listener {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        for route in self.shared.routes.values() {
            route.endpoint.close();
        }
        let until = Instant::now() + DRAIN;
        while self.shared.active.load(Ordering::SeqCst) > 0 && Instant::now() < until {
            std::thread::sleep(Duration::from_millis(10));
        }
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

fn resolve_secrets(
    plan: &ExecutionPlan,
    secrets: &mut dyn SecretBackend,
    settings: &WebhookSettings,
) -> Result<BTreeMap<String, String>, StartError> {
    let mut values = BTreeMap::new();
    for key in settings.secret_keys() {
        let reference = plan
            .secret_references()
            .get(key)
            .ok_or(StartError::Secret)?;
        let value = secrets
            .access(reference, SECRET_TIMEOUT)
            .map_err(|_| StartError::Secret)?;
        values.insert(key.to_owned(), value.value);
    }
    Ok(values)
}

/// Start the listener for the webhook streams of `plan` and attach each stream's feed. `None`
/// when the plan has no webhook stream.
pub(crate) fn start(
    plan: &ExecutionPlan,
    secrets: &mut dyn SecretBackend,
    args: &WebhookArgs,
) -> Result<Option<Listener>, StartError> {
    let streams = plan.webhook_streams();
    if streams.is_empty() {
        return Ok(None);
    }
    let port = args.webhook_port.ok_or(StartError::NotConfigured)?;
    let ip = args.address().map_err(|_| StartError::Listener)?;
    let mut routes = BTreeMap::new();
    for (key, settings) in &streams {
        let webhook = settings.webhook.as_ref().ok_or(StartError::Listener)?;
        // Two streams cannot share a path: a request would belong to both.
        if routes.contains_key(&webhook.path) {
            return Err(StartError::Listener);
        }
        let (endpoint, feed) =
            WebhookEndpoint::new(settings, resolve_secrets(plan, secrets, webhook)?)
                .map_err(|_| StartError::Secret)?;
        plan.attach_record_feed(key, Box::new(feed))
            .map_err(|_| StartError::Listener)?;
        routes.insert(
            webhook.path.clone(),
            Route {
                permits: Arc::new(Semaphore::new(endpoint.max_concurrent_requests())),
                endpoint: Arc::new(endpoint),
            },
        );
    }
    let socket = TcpListener::bind(SocketAddr::new(ip, port)).map_err(|_| StartError::Listener)?;
    socket
        .set_nonblocking(true)
        .map_err(|_| StartError::Listener)?;
    let address = socket.local_addr().map_err(|_| StartError::Listener)?;
    let concurrent: usize = routes
        .values()
        .map(|route| route.endpoint.max_concurrent_requests())
        .sum();
    let shared = Arc::new(Shared {
        routes,
        active: AtomicUsize::new(0),
        connections: AtomicUsize::new(0),
        max_connections: (concurrent * 4).max(64),
    });
    let stop = Arc::new(AtomicBool::new(false));
    let thread = {
        let (shared, stop) = (Arc::clone(&shared), Arc::clone(&stop));
        std::thread::Builder::new()
            .name("runnel-webhook".into())
            .spawn(move || serve(socket, &shared, &stop))
            .map_err(|_| StartError::Listener)?
    };
    log::emit(&serde_json::json!({
        "severity": "NOTICE",
        "message": "runnel_webhook_listening",
        "webhook": {
            "address": address.ip().to_string(),
            "port": address.port(),
            "paths": shared.routes.keys().collect::<Vec<_>>(),
            "public": !address.ip().is_loopback(),
        },
    }));
    Ok(Some(Listener {
        stop,
        shared,
        thread: Some(thread),
    }))
}

fn serve(socket: TcpListener, shared: &Arc<Shared>, stop: &AtomicBool) {
    let Ok(runtime) = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    else {
        return;
    };
    runtime.block_on(async {
        let Ok(socket) = tokio::net::TcpListener::from_std(socket) else {
            return;
        };
        let mut reported = Instant::now();
        while !stop.load(Ordering::SeqCst) {
            if reported.elapsed() >= COUNTER_INTERVAL {
                reported = Instant::now();
                log_counters(shared);
            }
            let accepted = tokio::select! {
                accepted = socket.accept() => accepted,
                () = tokio::time::sleep(STOP_POLL) => continue,
            };
            let Ok((stream, _)) = accepted else {
                tokio::time::sleep(Duration::from_millis(50)).await;
                continue;
            };
            if shared.connections.load(Ordering::SeqCst) >= shared.max_connections {
                // Nothing is read: the socket closes and the sender tries again.
                continue;
            }
            shared.connections.fetch_add(1, Ordering::SeqCst);
            let shared = Arc::clone(shared);
            tokio::spawn(async move {
                serve_connection(&shared, stream).await;
                shared.connections.fetch_sub(1, Ordering::SeqCst);
            });
        }
        log_counters(shared);
    });
    // A handler still in its blocking thread has been answered by `close`; do not wait for it.
    runtime.shutdown_background();
}

fn log_counters(shared: &Shared) {
    let paths: serde_json::Map<String, serde_json::Value> = shared
        .routes
        .iter()
        .map(|(path, route)| {
            let stats = route.endpoint.stats();
            (
                path.clone(),
                serde_json::json!({
                    "received": stats.received,
                    "committed_requests": stats.committed_requests,
                    "committed_records": stats.committed_records,
                    "refused_unauthenticated": stats.refused_unauthenticated,
                    "refused_invalid": stats.refused_invalid,
                    "refused_too_large": stats.refused_too_large,
                    "retry_queue_full": stats.retry_queue_full,
                    "retry_not_committed": stats.retry_not_committed,
                    "handshakes": stats.handshakes,
                    "queued": stats.queued,
                }),
            )
        })
        .collect();
    log::emit(&serde_json::json!({
        "severity": "INFO",
        "message": "runnel_webhook_counters",
        "webhook": {"paths": paths},
    }));
}

async fn serve_connection(shared: &Arc<Shared>, stream: TcpStream) {
    let _ = stream.set_nodelay(true);
    let handler = {
        let shared = Arc::clone(shared);
        service_fn(move |request| handle(Arc::clone(&shared), request))
    };
    let mut builder = http1::Builder::new();
    builder
        .timer(TokioTimer::new())
        .header_read_timeout(HEADER_READ_TIMEOUT)
        .max_buf_size(MAX_HEAD_BYTES)
        .half_close(false);
    let _ = builder
        .serve_connection(TokioIo::new(stream), handler)
        .await;
}

type Answer = Result<Response<Held>, Infallible>;

/// Counts a request in flight until its answer has been written: the guard travels in the
/// response body, which hyper drops once it has sent it. A stopping listener waits for these.
struct InFlight(Arc<Shared>);

impl InFlight {
    fn enter(shared: &Arc<Shared>) -> Self {
        shared.active.fetch_add(1, Ordering::SeqCst);
        Self(Arc::clone(shared))
    }
}

impl Drop for InFlight {
    fn drop(&mut self) {
        self.0.active.fetch_sub(1, Ordering::SeqCst);
    }
}

/// The body of an answer, holding the request's place until it is gone.
struct Held {
    body: Full<Bytes>,
    _in_flight: InFlight,
}

impl hyper::body::Body for Held {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Result<hyper::body::Frame<Bytes>, Infallible>>> {
        std::pin::Pin::new(&mut self.body).poll_frame(cx)
    }

    fn is_end_stream(&self) -> bool {
        self.body.is_end_stream()
    }

    fn size_hint(&self) -> hyper::body::SizeHint {
        self.body.size_hint()
    }
}

fn respond(reply: &Reply, close: bool, in_flight: InFlight) -> Response<Held> {
    let mut builder = Response::builder()
        .status(StatusCode::from_u16(reply.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR))
        .header(header::CONTENT_TYPE, reply.content_type)
        .header(header::CACHE_CONTROL, "no-store")
        .header(header::X_CONTENT_TYPE_OPTIONS, "nosniff");
    if let Some(seconds) = reply.retry_after {
        builder = builder.header(header::RETRY_AFTER, seconds);
    }
    if let Some(allow) = reply.allow {
        builder = builder.header(header::ALLOW, allow);
    }
    if close {
        builder = builder.header(header::CONNECTION, "close");
    }
    builder
        .body(Held {
            body: Full::new(Bytes::from(reply.body.clone())),
            _in_flight: in_flight,
        })
        .expect("a response of fixed headers is valid")
}

fn not_found(in_flight: InFlight) -> Response<Held> {
    respond(
        &Reply {
            status: 404,
            content_type: "application/json",
            body: br#"{"code":"not_found"}"#.to_vec(),
            retry_after: None,
            allow: None,
        },
        true,
        in_flight,
    )
}

fn now_seconds() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| {
            i64::try_from(elapsed.as_secs()).unwrap_or(i64::MAX)
        })
}

async fn handle(shared: Arc<Shared>, request: Request<Incoming>) -> Answer {
    let started = Instant::now();
    let in_flight = InFlight::enter(&shared);
    let (parts, body) = request.into_parts();
    // A route is an exact path. Nothing else is answered, and nothing says what exists.
    let Some(route) = shared.routes.get(parts.uri.path()) else {
        return Ok(not_found(in_flight));
    };
    let endpoint = Arc::clone(&route.endpoint);
    let Ok(_permit) = Arc::clone(&route.permits).try_acquire_owned() else {
        return Ok(respond(&endpoint.overloaded(), true, in_flight));
    };
    let path = parts.uri.path().to_owned();
    let query = parts.uri.query().unwrap_or_default().to_owned();
    let method = parts.method.as_str().to_owned();
    let headers = parts.headers;
    let content_length = headers
        .get(header::CONTENT_LENGTH)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<u64>().ok());
    // The head and its header lookup are not `Send`: they end here, before the first await.
    let early = {
        let lookup = |name: &str| headers.get(name).and_then(|value| value.to_str().ok());
        let head = InboundHead {
            method: &method,
            path: &path,
            query: &query,
            header: &lookup,
            content_length,
            now: now_seconds(),
        };
        match endpoint.check_head(&head) {
            Head::Answered(reply) => Some(reply),
            Head::ReadBody => None,
        }
    };
    if let Some(reply) = early {
        return Ok(respond(&reply, reply.status != 200, in_flight));
    }
    let limit = endpoint.request_timeout();
    let body_time = BODY_READ_TIMEOUT.min(limit.saturating_sub(started.elapsed()));
    let body = match tokio::time::timeout(
        body_time,
        Limited::new(body, endpoint.max_body_bytes()).collect(),
    )
    .await
    {
        Err(_) => return Ok(respond(&endpoint.body_timeout(), true, in_flight)),
        Ok(Err(_)) => return Ok(respond(&endpoint.too_large(), true, in_flight)),
        Ok(Ok(collected)) => collected.to_bytes(),
    };
    let deadline = started + limit;
    let worker = Arc::clone(&endpoint);
    // Checking a signature and waiting for a commit block; neither runs on the socket's thread.
    let reply = tokio::task::spawn_blocking(move || {
        let lookup = |name: &str| headers.get(name).and_then(|value| value.to_str().ok());
        let head = InboundHead {
            method: &method,
            path: &path,
            query: &query,
            header: &lookup,
            content_length,
            now: now_seconds(),
        };
        match worker.submit(&head, &body) {
            Submitted::Answered(reply) => reply,
            Submitted::Waiting(ticket) => {
                // The body is not needed while the batch fills.
                drop(body);
                worker.wait(ticket, deadline)
            }
        }
    })
    .await
    .unwrap_or_else(|_| endpoint.unavailable());
    Ok(respond(&reply, reply.status >= 400, in_flight))
}

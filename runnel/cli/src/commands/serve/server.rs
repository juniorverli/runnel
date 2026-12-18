//! The HTTP server of `runnel serve`: hyper 1.x over a current-thread Tokio runtime that only
//! `serve` starts, with socket timeouts.
//!
//! What the server bounds, all of it reading a request and none of it running one:
//!
//! | limit | default | when it ends the connection |
//! | --- | --- | --- |
//! | header read | 10 s | the head of a request is not complete 10 s after its first byte (or, for a first request, after the connection opened): `408`, then close |
//! | body read | 30 s | a request body is still being read: `408 envelope_timeout`, then the connection ends with its answer |
//! | request total | 120 s | head and body of one request together; the body gets what is left of it |
//! | keep-alive idle | 60 s | no byte arrives between two requests: close, no answer |
//! | connections | 64 | more connections than this: `503 service_busy` and close, except probe requests |
//! | probe reserve | 4 | connections 65 to 68 answer `GET /healthz` and `GET /readyz` only |
//!
//! A run itself is never subject to them: once the head of `POST /run` is read, the run takes as long
//! as it takes and the socket is not watched.
use std::convert::Infallible;
use std::io;
use std::pin::{Pin, pin};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::task::{Context, Poll};
use std::time::Duration;

use hyper::body::{Body, Bytes, Frame, SizeHint};
use hyper::rt::{Read, ReadBufCursor, Write};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinSet;
use tokio::time::{Instant, Sleep};

use super::super::log;
use super::Children;
use super::routes::{Service, route};

/// How long the head of a request may take to arrive.
pub(super) const HEADER_READ_TIMEOUT: Duration = Duration::from_secs(10);

/// How long a request body may take to arrive.
pub(super) const BODY_READ_TIMEOUT: Duration = Duration::from_secs(30);

/// How long reading one whole request, head and body, may take.
pub(super) const REQUEST_READ_TOTAL: Duration = Duration::from_secs(120);

/// How long a connection may sit idle between two requests.
pub(super) const KEEP_ALIVE_IDLE: Duration = Duration::from_secs(60);

/// Most connections served at once. A connection beyond it is answered `503` and closed.
pub(super) const MAX_CONNECTIONS: usize = 64;

/// Connections beyond [`MAX_CONNECTIONS`] kept for `GET /healthz` and `GET /readyz`.
pub(super) const PROBE_CONNECTIONS: usize = 4;

/// Most request handlers at once. A request beyond it is answered `503` without running anything,
/// so a burst of slow requests cannot exhaust the process.
pub(super) const MAX_IN_FLIGHT_REQUESTS: usize = 64;

/// Most status lookups at once, counted apart from [`MAX_IN_FLIGHT_REQUESTS`]. A stalled push holds a
/// handler until its client gives up, so the status answer must not wait behind it. Each lookup starts
/// a `runnel status` child, so this stays small.
pub(super) const MAX_IN_FLIGHT_STATUS: usize = 8;

/// Most health-probe answers at once. `GET /healthz` and `GET /readyz` have a pool of their own, apart
/// from the request handlers and the status lookups, so a service saturated by pushes and runs still
/// answers its probes.
pub(super) const MAX_IN_FLIGHT_PROBES: usize = 4;

/// The largest request head the server buffers, request line and headers together.
const MAX_HEAD_BYTES: usize = 64 * 1024;

/// How often the accept loop looks at the shutdown flag.
const STOP_POLL: Duration = Duration::from_millis(100);

/// The limits of one server. [`Default`] holds the documented ones; tests inject short ones.
#[derive(Clone, Copy, Debug)]
pub(super) struct ServerLimits {
    pub(super) header_read: Duration,
    pub(super) body_read: Duration,
    pub(super) request_total: Duration,
    pub(super) keep_alive_idle: Duration,
    pub(super) max_connections: usize,
    pub(super) probe_connections: usize,
    pub(super) max_requests: usize,
    pub(super) max_status: usize,
    pub(super) max_probes: usize,
}

impl Default for ServerLimits {
    fn default() -> Self {
        Self {
            header_read: HEADER_READ_TIMEOUT,
            body_read: BODY_READ_TIMEOUT,
            request_total: REQUEST_READ_TOTAL,
            keep_alive_idle: KEEP_ALIVE_IDLE,
            max_connections: MAX_CONNECTIONS,
            probe_connections: PROBE_CONNECTIONS,
            max_requests: MAX_IN_FLIGHT_REQUESTS,
            max_status: MAX_IN_FLIGHT_STATUS,
            max_probes: MAX_IN_FLIGHT_PROBES,
        }
    }
}

/// The answer of a request that did not finish its head in time.
fn request_timeout_reply() -> Vec<u8> {
    raw_reply(
        "408 Request Timeout",
        r#"{"code":"request_timeout"}"#,
        false,
    )
}

/// The answer of a connection the server has no room for.
fn busy_reply() -> Vec<u8> {
    raw_reply(
        "503 Service Unavailable",
        r#"{"code":"service_busy"}"#,
        true,
    )
}

/// A complete `Connection: close` answer written straight to a socket.
fn raw_reply(status: &str, body: &str, retry_after: bool) -> Vec<u8> {
    let retry = if retry_after {
        "Retry-After: 5\r\n"
    } else {
        ""
    };
    format!(
        "HTTP/1.1 {status}\r\nContent-Type: application/json\r\n{retry}Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
    .into_bytes()
}

/// Where one connection is in its request cycle, which decides what the socket may wait for.
#[derive(Clone, Copy, Debug)]
enum Phase {
    /// Reading the head of a request: since the connection opened, or since the first byte of a
    /// request that followed an idle wait.
    Head { since: Instant },
    /// The head is read and a handler owns the request; the socket is not watched.
    Handling { request_since: Instant },
    /// The answer is sent; waiting for the next request.
    Idle { since: Instant },
}

/// What ended a wait.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Expiry {
    Head,
    Idle,
}

/// The phase of one connection, shared by its socket wrapper and its handlers.
pub(super) struct ConnTimers {
    phase: Mutex<Phase>,
    limits: ServerLimits,
}

impl ConnTimers {
    fn new(limits: ServerLimits) -> Self {
        Self {
            phase: Mutex::new(Phase::Head {
                since: Instant::now(),
            }),
            limits,
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Phase> {
        self.phase.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// When the current wait ends, and why. A request in the hands of a handler waits for nothing.
    fn deadline(&self) -> Option<(Instant, Expiry)> {
        match *self.lock() {
            Phase::Head { since } => Some((
                since + self.limits.header_read.min(self.limits.request_total),
                Expiry::Head,
            )),
            Phase::Idle { since } => Some((since + self.limits.keep_alive_idle, Expiry::Idle)),
            Phase::Handling { .. } => None,
        }
    }

    /// A read returned: after an idle wait, that is the first byte of the next request.
    fn bytes_arrived(&self) {
        let mut phase = self.lock();
        if matches!(*phase, Phase::Idle { .. }) {
            *phase = Phase::Head {
                since: Instant::now(),
            };
        }
    }

    /// The head is complete and a handler has the request.
    pub(super) fn head_complete(&self) {
        let mut phase = self.lock();
        let request_since = match *phase {
            Phase::Head { since } => since,
            Phase::Handling { request_since } => request_since,
            Phase::Idle { .. } => Instant::now(),
        };
        *phase = Phase::Handling { request_since };
    }

    /// The answer has been sent.
    fn response_done(&self) {
        let mut phase = self.lock();
        if matches!(*phase, Phase::Handling { .. }) {
            *phase = Phase::Idle {
                since: Instant::now(),
            };
        }
    }

    fn is_handling(&self) -> bool {
        matches!(*self.lock(), Phase::Handling { .. })
    }

    /// How long the body of the request in hand may still take: the body limit, and no more than is
    /// left of the total limit.
    pub(super) fn body_budget(&self) -> Duration {
        let left = match *self.lock() {
            Phase::Handling { request_since } => self
                .limits
                .request_total
                .saturating_sub(request_since.elapsed()),
            _ => self.limits.request_total,
        };
        self.limits.body_read.min(left)
    }
}

/// A socket that watches the waits of [`ConnTimers`]: a head that is late is answered `408` and the
/// read fails; an idle wait that runs out reads as end of file, which ends the connection quietly.
struct TimedIo {
    inner: TokioIo<TcpStream>,
    timers: Arc<ConnTimers>,
    sleep: Pin<Box<Sleep>>,
    armed: Option<Instant>,
}

impl TimedIo {
    fn new(stream: TcpStream, timers: Arc<ConnTimers>) -> Self {
        Self {
            inner: TokioIo::new(stream),
            timers,
            sleep: Box::pin(tokio::time::sleep(Duration::ZERO)),
            armed: None,
        }
    }
}

impl Read for TimedIo {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: ReadBufCursor<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        let deadline = this.timers.deadline();
        if let Poll::Ready(result) = Pin::new(&mut this.inner).poll_read(cx, buf) {
            if result.is_ok() {
                this.timers.bytes_arrived();
            }
            return Poll::Ready(result);
        }
        let Some((deadline, expiry)) = deadline else {
            this.armed = None;
            return Poll::Pending;
        };
        if this.armed != Some(deadline) {
            this.sleep.as_mut().reset(deadline);
            this.armed = Some(deadline);
        }
        if this.sleep.as_mut().poll(cx).is_pending() {
            return Poll::Pending;
        }
        match expiry {
            Expiry::Idle => Poll::Ready(Ok(())),
            Expiry::Head => {
                // Nothing of an answer is in flight while a head is being read, so the `408`
                // goes out whole; a socket that cannot take it is closed without one.
                let _ = this.inner.inner().try_write(&request_timeout_reply());
                Poll::Ready(Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "the request head did not arrive in time",
                )))
            }
        }
    }
}

impl Write for TimedIo {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.get_mut().inner).poll_write(cx, buf)
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_shutdown(cx)
    }

    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.get_mut().inner).poll_write_vectored(cx, bufs)
    }
}

/// The body of an answer. When hyper has sent it and drops it, the connection starts its idle wait.
pub(super) struct ReplyBody {
    data: Option<Bytes>,
    timers: Arc<ConnTimers>,
}

impl ReplyBody {
    pub(super) fn new(body: Vec<u8>, timers: Arc<ConnTimers>) -> Self {
        Self {
            data: Some(Bytes::from(body)),
            timers,
        }
    }
}

impl Body for ReplyBody {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Infallible>>> {
        Poll::Ready(self.data.take().map(|data| Ok(Frame::data(data))))
    }

    fn is_end_stream(&self) -> bool {
        self.data.is_none()
    }

    fn size_hint(&self) -> SizeHint {
        SizeHint::with_exact(self.data.as_ref().map_or(0, |data| data.len() as u64))
    }
}

impl Drop for ReplyBody {
    fn drop(&mut self) {
        self.timers.response_done();
    }
}

/// Counts the requests of one kind in flight.
pub(super) struct Pool {
    active: AtomicUsize,
    cap: usize,
}

/// Holds a place in a [`Pool`] until dropped.
pub(super) struct PoolGuard(Arc<Pool>);

impl Pool {
    pub(super) fn new(cap: usize) -> Arc<Self> {
        Arc::new(Self {
            active: AtomicUsize::new(0),
            cap,
        })
    }

    /// A place, or `None` when the pool is full.
    pub(super) fn enter(self: &Arc<Self>) -> Option<PoolGuard> {
        self.active
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |active| {
                (active < self.cap).then_some(active + 1)
            })
            .ok()
            .map(|_| PoolGuard(Arc::clone(self)))
    }

    pub(super) fn active(&self) -> usize {
        self.active.load(Ordering::SeqCst)
    }
}

impl Drop for PoolGuard {
    fn drop(&mut self) {
        self.0.active.fetch_sub(1, Ordering::SeqCst);
    }
}

/// Counts an open connection until dropped.
struct ConnectionGuard(Arc<AtomicUsize>);

impl Drop for ConnectionGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

/// Serve requests on `listener` until `service.stopping` is set, then stop taking connections, hand
/// SIGTERM to the runs in flight, and wait up to `grace` for their answers.
#[cfg(test)]
pub(super) fn run_server(
    listener: std::net::TcpListener,
    service: Arc<Service>,
    children: &Children,
    grace: Duration,
) -> Result<(), &'static str> {
    run_server_with_stop_time(listener, service, children, grace, &OnceLock::new())
}

pub(super) fn run_server_with_stop_time(
    listener: std::net::TcpListener,
    service: Arc<Service>,
    children: &Children,
    grace: Duration,
    stopped_at: &OnceLock<std::time::Instant>,
) -> Result<(), &'static str> {
    listener
        .set_nonblocking(true)
        .map_err(|_| "runnel serve could not configure its listener")?;
    // The socket is bound, so a client that connects now is queued until the loop below accepts it.
    // `--port 0` lets the system choose; this event is where the chosen port is read.
    if let Ok(address) = listener.local_addr() {
        log::emit(&serde_json::json!({
            "severity": "NOTICE",
            "message": "runnel_serve_listening",
            "address": address.ip().to_string(),
            "port": address.port(),
        }));
    }
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|_| "runnel serve could not start its server runtime")?;
    runtime.block_on(async {
        let listener = TcpListener::from_std(listener)
            .map_err(|_| "runnel serve could not configure its listener")?;
        accept_until_stopped(listener, &service, children, grace, stopped_at).await;
        Ok::<(), &'static str>(())
    })?;
    // A run still in its blocking thread past the grace is killed with the instance; the runtime must
    // not wait for it.
    runtime.shutdown_background();
    Ok(())
}

async fn accept_until_stopped(
    listener: TcpListener,
    service: &Arc<Service>,
    children: &Children,
    grace: Duration,
    stopped_at: &OnceLock<std::time::Instant>,
) {
    let limits = service.limits;
    let (shutdown, _) = tokio::sync::watch::channel(false);
    let mut tasks = JoinSet::new();
    let connections = Arc::new(AtomicUsize::new(0));
    while !service.stopping.load(Ordering::SeqCst) {
        while tasks.try_join_next().is_some() {}
        let accepted = tokio::select! {
            accepted = listener.accept() => accepted,
            () = tokio::time::sleep(STOP_POLL) => continue,
        };
        let Ok((stream, _)) = accepted else {
            // Out of descriptors or a peer that vanished: do not spin on it.
            tokio::time::sleep(Duration::from_millis(50)).await;
            continue;
        };
        let open = connections.load(Ordering::SeqCst);
        if open >= limits.max_connections + limits.probe_connections {
            // Nothing is read: the refusal goes out at once and the socket closes.
            let _ = stream.try_write(&busy_reply());
            continue;
        }
        connections.fetch_add(1, Ordering::SeqCst);
        let guard = ConnectionGuard(Arc::clone(&connections));
        let probe_only = open >= limits.max_connections;
        let service = Arc::clone(service);
        let stop = shutdown.subscribe();
        tasks.spawn(async move {
            let _guard = guard;
            serve_connection(service, stream, probe_only, stop).await;
        });
    }
    // Stopping: no new connection is taken, each run in flight gets the SIGTERM this process
    // received, and the process waits for them to answer before it exits.
    drop(listener);
    log::emit(&serde_json::json!({
        "severity": "NOTICE",
        "message": "runnel_serve_shutdown",
        "in_flight": service.pools.in_flight(),
    }));
    let _ = shutdown.send(true);
    children.terminate_all();
    let remaining = remaining_grace(grace, stopped_at.get().copied(), std::time::Instant::now());
    let drained = tokio::time::timeout(remaining, async {
        while tasks.join_next().await.is_some() {}
    })
    .await
    .is_ok();
    let still_running = service.pools.in_flight();
    if !drained && still_running > 0 {
        // These runs are killed with the instance; recovery records them once their lease
        // expires.
        log::emit(&serde_json::json!({
            "severity": "WARNING",
            "message": "runnel_serve_shutdown_incomplete",
            "still_running": still_running,
        }));
    }
    tasks.abort_all();
}

fn remaining_grace(
    grace: Duration,
    stopped_at: Option<std::time::Instant>,
    now: std::time::Instant,
) -> Duration {
    stopped_at.map_or(grace, |at| {
        grace.saturating_sub(now.saturating_duration_since(at))
    })
}

/// One connection, from its first byte to its end. `probe_only` marks a connection from the
/// reserve, which answers `GET /healthz` and `GET /readyz` only.
async fn serve_connection(
    service: Arc<Service>,
    stream: TcpStream,
    probe_only: bool,
    mut stop: tokio::sync::watch::Receiver<bool>,
) {
    let _ = stream.set_nodelay(true);
    let timers = Arc::new(ConnTimers::new(service.limits));
    let mut io = TimedIo::new(stream, Arc::clone(&timers));
    let handler_timers = Arc::clone(&timers);
    let handler = service_fn(move |request| {
        route(
            Arc::clone(&service),
            Arc::clone(&handler_timers),
            probe_only,
            request,
        )
    });
    let mut builder = http1::Builder::new();
    builder
        .title_case_headers(true)
        .half_close(false)
        .max_buf_size(MAX_HEAD_BYTES);
    let mut connection = pin!(builder.serve_connection(&mut io, handler));
    let mut stopping = false;
    loop {
        tokio::select! {
            _result = connection.as_mut() => break,
            Ok(_) = stop.wait_for(|stop| *stop), if !stopping => {
                stopping = true;
                if timers.is_handling() {
                    // The request in hand is answered, then the connection ends.
                    connection.as_mut().graceful_shutdown();
                } else {
                    // Idle, or still sending a head: nothing is owed to it.
                    break;
                }
            }
        }
    }
}

#[cfg(test)]
mod shutdown_tests {
    use super::*;

    #[test]
    fn drain_budget_starts_at_the_signal() {
        let stopped_at = std::time::Instant::now();
        let grace = Duration::from_secs(8);
        assert_eq!(remaining_grace(grace, None, stopped_at), grace);
        assert_eq!(
            remaining_grace(grace, Some(stopped_at), stopped_at + Duration::from_secs(2)),
            Duration::from_secs(6)
        );
        assert_eq!(
            remaining_grace(grace, Some(stopped_at), stopped_at + Duration::from_secs(9)),
            Duration::ZERO
        );
    }
}

//! The routes of `runnel serve`: what each request is answered, independent of the socket it came
//! on. Blocking work (a run, a status lookup, a readiness check) runs on Tokio's blocking pool.
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use http_body_util::BodyExt;
use hyper::body::{Body, Bytes, Incoming};
use hyper::header::{self, HeaderMap};
use hyper::{Method, Request, Response, StatusCode};

use super::super::log;
use super::super::telemetry::Telemetry;
#[cfg(feature = "otel")]
use super::super::telemetry::trace_context::request_context;
use super::auth::ServeAuth;
use super::hosted::Hosted;
use super::readiness::Readiness;
use super::server::{ConnTimers, Pool, ReplyBody, ServerLimits};
use super::{
    PUBSUB_BODY_TIMEOUT, PUBSUB_ENVELOPE_LIMIT, RunRunner, RunSlots, ServeArgs, execute_run_http,
    execute_service_status, execute_service_status_list, interval, pubsub_answer,
    pubsub_idempotency_key, resolve_run_idempotency_key, status_list_limit, status_run_id,
};

/// What the service answers.
pub(super) struct Reply {
    status: u16,
    body: Vec<u8>,
    retry_after: bool,
    close: bool,
    challenge: bool,
    /// Why a `500` or `503` was answered, one of [`REFUSAL_REASONS`]; `None` for any other answer.
    reason: Option<&'static str>,
}

/// Why the service answered `500 runtime_unavailable` or `503 service_busy`. The set is closed: a
/// reason is chosen where the answer is built and never comes from a request or a child.
pub(super) const REFUSAL_REASONS: [&str; 10] = [
    "handler_panicked",
    "run_unavailable",
    "status_unavailable",
    "probe_pool_full",
    "connection_limit",
    "request_pool_full",
    "status_pool_full",
    "run_slots_full",
    "shutting_down",
    "unspecified",
];

/// The outcomes `runnel.serve.requests` counts, one per answered request. The set is closed; a test
/// checks that every answer maps into it.
#[cfg(test)]
pub(super) const REQUEST_OUTCOMES: [&str; 10] = [
    "ok",
    "unauthorized",
    "service_busy",
    "shutting_down",
    "runtime_unavailable",
    "not_found",
    "invalid_request",
    "timeout",
    "run_failed",
    "other",
];

/// The outcome an answer counts as, from its status and, for the two statuses that share several
/// codes, its `code`.
pub(super) fn request_outcome(status: u16, body: &[u8]) -> &'static str {
    let code = || {
        serde_json::from_slice::<serde_json::Value>(body)
            .ok()
            .and_then(|value| value["code"].as_str().map(str::to_owned))
    };
    match status {
        200..=299 => "ok",
        400 => "invalid_request",
        401 => "unauthorized",
        404 => "not_found",
        408 => "timeout",
        502 => "run_failed",
        500 if code().as_deref() == Some("runtime_unavailable") => "runtime_unavailable",
        503 => match code().as_deref() {
            Some("service_busy") => "service_busy",
            Some("shutting_down") => "shutting_down",
            _ => "other",
        },
        _ => "other",
    }
}

impl Reply {
    pub(super) fn json(status: u16, body: impl Into<Vec<u8>>) -> Self {
        Self {
            status,
            body: body.into(),
            retry_after: false,
            close: false,
            challenge: false,
            reason: None,
        }
    }

    /// The same answer, with the closed reason a `500` or `503` carries in its log event.
    fn because(self, reason: &'static str) -> Self {
        debug_assert!(REFUSAL_REASONS.contains(&reason));
        Self {
            reason: Some(reason),
            ..self
        }
    }

    /// The caller sent no valid token: `401` with `WWW-Authenticate: Bearer`.
    pub(super) fn unauthorized() -> Self {
        Self {
            challenge: true,
            ..Self::json(401, br#"{"code":"unauthorized"}"#.as_slice())
        }
    }

    /// Every extraction slot is held, or a pool is full: transient, so the caller retries with the
    /// same idempotency key.
    pub(super) fn busy() -> Self {
        Self::busy_because("unspecified")
    }

    /// `busy`, naming which limit was reached.
    fn busy_because(reason: &'static str) -> Self {
        Self {
            retry_after: true,
            ..Self::json(503, br#"{"code":"service_busy"}"#.as_slice())
        }
        .because(reason)
    }

    /// The answer of a request that arrived after the service began to stop.
    fn shutting_down() -> Self {
        Self::json(503, br#"{"code":"shutting_down"}"#.as_slice()).because("shutting_down")
    }

    /// The status and body, for tests that call a handler without a socket.
    #[cfg(test)]
    pub(super) fn parts(&self) -> (u16, &[u8]) {
        (self.status, &self.body)
    }

    /// The same answer, and the connection ends after it.
    fn closing(self) -> Self {
        Self {
            close: true,
            ..self
        }
    }

    fn into_response(self, timers: Arc<ConnTimers>) -> Response<ReplyBody> {
        let mut builder = Response::builder()
            .status(StatusCode::from_u16(self.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR))
            .header(header::CONTENT_TYPE, "application/json");
        if self.retry_after {
            builder = builder.header(header::RETRY_AFTER, "5");
        }
        if self.close {
            builder = builder.header(header::CONNECTION, "close");
        }
        if self.challenge {
            builder = builder.header(header::WWW_AUTHENTICATE, "Bearer");
        }
        builder
            .body(ReplyBody::new(self.body, timers))
            .expect("a response of fixed headers is valid")
    }
}

/// The request pools of one service: handlers, status lookups and probes are counted apart.
pub(super) struct Pools {
    requests: Arc<Pool>,
    status: Arc<Pool>,
    probes: Arc<Pool>,
}

impl Pools {
    fn new(limits: &ServerLimits) -> Self {
        Self {
            requests: Pool::new(limits.max_requests),
            status: Pool::new(limits.max_status),
            probes: Pool::new(limits.max_probes),
        }
    }

    /// Requests being answered now, probes included.
    pub(super) fn in_flight(&self) -> usize {
        self.requests.active() + self.status.active() + self.probes.active()
    }
}

/// Everything a request handler needs, shared by every connection.
pub(super) struct Service {
    pub(super) args: Arc<ServeArgs>,
    pub(super) slots: Arc<RunSlots>,
    pub(super) runner: Arc<RunRunner>,
    pub(super) interval_policy: Option<interval::IntervalPolicy>,
    pub(super) stopping: Arc<AtomicBool>,
    /// The readiness of the one pipeline; `None` for a serve project, whose `hosted` answers.
    pub(super) readiness: Option<Arc<Readiness>>,
    pub(super) limits: ServerLimits,
    pub(super) pools: Pools,
    /// The pipelines of a serve project; `None` for a service of one pipeline.
    pub(super) hosted: Option<Arc<Hosted>>,
    pub(super) auth: Option<ServeAuth>,
    /// The webhook listener of the one pipeline, when it declares a webhook stream.
    pub(super) webhook: Option<Arc<super::webhook::WebhookStatus>>,
    /// The pipeline of a service of one pipeline; `None` for a serve project, whose events leave
    /// it out.
    pipeline_id: Option<String>,
    /// Where `runnel.serve.requests` is counted; `None` counts nothing.
    telemetry: Option<Arc<Telemetry>>,
}

impl Service {
    pub(super) fn new(
        args: Arc<ServeArgs>,
        runner: Arc<RunRunner>,
        stopping: Arc<AtomicBool>,
        readiness: Arc<Readiness>,
        limits: ServerLimits,
    ) -> Self {
        Self {
            slots: Arc::new(RunSlots::new(args.max_active_runs)),
            args,
            runner,
            interval_policy: None,
            stopping,
            readiness: Some(readiness),
            pools: Pools::new(&limits),
            limits,
            hosted: None,
            auth: None,
            webhook: None,
            pipeline_id: None,
            telemetry: None,
        }
    }

    /// The service of a serve project: its routes take a pipeline selector and its runs belong to
    /// `hosted`.
    pub(super) fn hosted(
        args: Arc<ServeArgs>,
        hosted: Arc<Hosted>,
        stopping: Arc<AtomicBool>,
    ) -> Self {
        let limits = ServerLimits::default();
        Self {
            slots: Arc::new(RunSlots::new(args.max_active_runs)),
            args,
            runner: Arc::new(|_: &str, _: &ServeArgs| {
                (500, br#"{"code":"runtime_unavailable"}"#.to_vec())
            }),
            interval_policy: None,
            stopping,
            readiness: None,
            pools: Pools::new(&limits),
            limits,
            hosted: Some(hosted),
            auth: None,
            webhook: None,
            pipeline_id: None,
            telemetry: None,
        }
    }

    /// The same service with its run slots given, so a test can hold one.
    #[cfg(test)]
    pub(super) fn with_slots(self, slots: Arc<RunSlots>) -> Self {
        Self { slots, ..self }
    }

    pub(super) fn with_interval_policy(self, policy: Option<interval::IntervalPolicy>) -> Self {
        Self {
            interval_policy: policy,
            ..self
        }
    }

    pub(super) fn with_auth(self, auth: Option<ServeAuth>) -> Self {
        Self { auth, ..self }
    }

    pub(super) fn with_webhook(self, webhook: Option<Arc<super::webhook::WebhookStatus>>) -> Self {
        Self { webhook, ..self }
    }

    /// The same service, naming its pipeline in the events it logs for an answer it refused.
    pub(super) fn with_pipeline_id(self, pipeline_id: String) -> Self {
        Self {
            pipeline_id: Some(pipeline_id),
            ..self
        }
    }

    /// The same service, counting each answered request in `telemetry`.
    pub(super) fn with_telemetry(self, telemetry: Arc<Telemetry>) -> Self {
        Self {
            telemetry: Some(telemetry),
            ..self
        }
    }
}

/// At most this many refusal events of one kind are logged per second; the others are counted.
const REFUSAL_LOGS_PER_SECOND: u32 = 5;

static RUNTIME_UNAVAILABLE_LOG: runnel_core::serve_auth::LogLimiter =
    runnel_core::serve_auth::LogLimiter::new(REFUSAL_LOGS_PER_SECOND);

static BUSY_LOG: runnel_core::serve_auth::LogLimiter =
    runnel_core::serve_auth::LogLimiter::new(REFUSAL_LOGS_PER_SECOND);

/// The structured event for an answer the service refused, or `None` for any other answer. A `500
/// runtime_unavailable` is an `ERROR` and a `503 service_busy` a `WARNING`. The event names the
/// closed `reason`, the pipeline when the service has one, and how many events of its kind the
/// rate limit held back. The service assigns no request ID, so none is named; no path, header or
/// body of the request is read.
pub(super) fn refusal_event(
    outcome: &str,
    reason: Option<&str>,
    pipeline_id: Option<&str>,
    suppressed: u64,
) -> Option<serde_json::Value> {
    let (severity, message) = match outcome {
        "runtime_unavailable" => ("ERROR", "runnel_serve_runtime_unavailable"),
        "service_busy" => ("WARNING", "runnel_serve_busy"),
        _ => return None,
    };
    let mut event = serde_json::json!({
        "severity": severity,
        "message": message,
        "reason": reason.unwrap_or("unspecified"),
    });
    if let Some(pipeline_id) = pipeline_id {
        event["pipeline_id"] = pipeline_id.into();
    }
    if suppressed > 0 {
        event["suppressed"] = suppressed.into();
    }
    Some(event)
}

/// Counts one answer and logs the event of a refused one.
fn observe_reply(service: &Service, reply: &Reply) {
    let outcome = request_outcome(reply.status, &reply.body);
    if let Some(telemetry) = &service.telemetry {
        telemetry.record_request(outcome);
    }
    let limiter = match outcome {
        "runtime_unavailable" => &RUNTIME_UNAVAILABLE_LOG,
        "service_busy" => &BUSY_LOG,
        _ => return,
    };
    if let Some(suppressed) = limiter.admit(std::time::Instant::now())
        && let Some(event) = refusal_event(
            outcome,
            reply.reason,
            service.pipeline_id.as_deref(),
            suppressed,
        )
    {
        log::emit(&event);
    }
}

/// The hyper service function: one request, one answer.
pub(super) async fn route(
    service: Arc<Service>,
    timers: Arc<ConnTimers>,
    probe_only: bool,
    request: Request<Incoming>,
) -> Result<Response<ReplyBody>, std::convert::Infallible> {
    timers.head_complete();
    let reply = dispatch(&service, &timers, probe_only, request).await;
    observe_reply(&service, &reply);
    Ok(reply.into_response(timers))
}

/// Run `work` on the blocking pool. `None` when it panicked.
async fn blocking<T: Send + 'static>(work: impl FnOnce() -> T + Send + 'static) -> Option<T> {
    tokio::task::spawn_blocking(work).await.ok()
}

/// A handler that panicked answers as a run that could not start.
fn runtime_unavailable() -> Reply {
    Reply::json(500, br#"{"code":"runtime_unavailable"}"#.as_slice()).because("handler_panicked")
}

/// The answer a handler's own `(status, body)` makes. A `500` carries `reason`, the closed class
/// of the handler that returned it.
fn answered(status: u16, body: Vec<u8>, reason: &'static str) -> Reply {
    let reply = Reply::json(status, body);
    if status == 500 {
        reply.because(reason)
    } else {
        reply
    }
}

/// The line of [`unauthorized_event_value`], for tests that read it as text.
#[cfg(test)]
pub(super) fn unauthorized_event(method: &Method, path: &str, suppressed: u64) -> String {
    unauthorized_event_value(method, path, suppressed).to_string()
}

/// The reason every refused request names: the service does not tell a missing token from a wrong
/// one, so the set has one member.
const UNAUTHORIZED_REASON: &str = "token_rejected";

/// The structured warning for a refused request. It names the method, one of the fixed route
/// labels and the closed reason, never the request's own path or query, which a caller controls and
/// could fill with a credential. No header is logged.
fn unauthorized_event_value(method: &Method, path: &str, suppressed: u64) -> serde_json::Value {
    let route = match path {
        "/run" | "/pubsub" | "/status" | "/webhooks" => path,
        _ => "other",
    };
    let mut event = serde_json::json!({
        "severity": "WARNING",
        "message": "runnel_serve_unauthorized",
        "method": method.as_str(),
        "route": route,
        "reason": UNAUTHORIZED_REASON,
    });
    if suppressed > 0 {
        event["suppressed"] = suppressed.into();
    }
    event
}

/// At most this many refused requests are logged per second; the others are counted.
const UNAUTHORIZED_LOGS_PER_SECOND: u32 = 5;

static UNAUTHORIZED_LOG: runnel_core::serve_auth::LogLimiter =
    runnel_core::serve_auth::LogLimiter::new(UNAUTHORIZED_LOGS_PER_SECOND);

/// The line to log for a refused request, or `None` when this second's budget is spent. The next
/// line that is logged carries the count of the ones that were not.
#[cfg(test)]
pub(super) fn limited_unauthorized_event(
    limiter: &runnel_core::serve_auth::LogLimiter,
    now: std::time::Instant,
    method: &Method,
    path: &str,
) -> Option<String> {
    limited_unauthorized_value(limiter, now, method, path).map(|event| event.to_string())
}

/// `limited_unauthorized_event`, as the event itself.
fn limited_unauthorized_value(
    limiter: &runnel_core::serve_auth::LogLimiter,
    now: std::time::Instant,
    method: &Method,
    path: &str,
) -> Option<serde_json::Value> {
    limiter
        .admit(now)
        .map(|suppressed| unauthorized_event_value(method, path, suppressed))
}

async fn dispatch(
    service: &Arc<Service>,
    timers: &ConnTimers,
    probe_only: bool,
    request: Request<Incoming>,
) -> Reply {
    let (parts, body) = request.into_parts();
    let target = parts
        .uri
        .path_and_query()
        .map_or("/", |target| target.as_str())
        .to_owned();
    let get = parts.method == Method::GET;
    if get && matches!(target.as_str(), "/healthz" | "/readyz") {
        let Some(_place) = service.pools.probes.enter() else {
            return Reply::busy_because("probe_pool_full");
        };
        return probe_reply(service, &target).await;
    }
    if probe_only {
        return Reply::busy_because("connection_limit").closing();
    }
    if let Some(auth) = &service.auth
        && !auth.authorizes(&parts.headers)
    {
        if let Some(event) = limited_unauthorized_value(
            &UNAUTHORIZED_LOG,
            std::time::Instant::now(),
            &parts.method,
            parts.uri.path(),
        ) {
            log::emit(&event);
        }
        return Reply::unauthorized();
    }
    let status_request = get && (target == "/status" || target.starts_with("/status?"));
    let pool = if status_request {
        &service.pools.status
    } else {
        &service.pools.requests
    };
    let Some(_place) = pool.enter() else {
        return Reply::busy_because(if status_request {
            "status_pool_full"
        } else {
            "request_pool_full"
        });
    };
    if let Some(hosted) = &service.hosted {
        return super::hosted::dispatch(
            hosted,
            timers,
            &parts.method,
            &target,
            &parts.headers,
            body,
        )
        .await;
    }
    if status_request {
        return status_reply(service, &target).await;
    }
    if get && target == "/webhooks" {
        return service.webhook.as_ref().map_or_else(
            || Reply::json(404, br#"{"code":"not_found"}"#.as_slice()),
            |webhook| Reply::json(200, webhook.body()),
        );
    }
    if parts.method == Method::POST && target == "/pubsub" {
        return pubsub_reply(service, timers, &parts.headers, body).await;
    }
    if parts.method != Method::POST || target != "/run" {
        return Reply::json(404, br#"{"code":"not_found"}"#.as_slice());
    }
    if body.size_hint().exact().is_some_and(|length| length > 0)
        || parts.headers.contains_key(header::TRANSFER_ENCODING)
    {
        return Reply::json(400, br#"{"code":"invalid_request"}"#.as_slice());
    }
    run_reply(service, &parts.headers).await
}

/// `GET /healthz` is liveness and checks nothing. `GET /readyz` is `503 shutting_down` once the
/// service is stopping, else the cached readiness report.
pub(super) async fn probe_reply(service: &Arc<Service>, target: &str) -> Reply {
    if target == "/healthz" {
        return Reply::json(200, br#"{"status":"ok"}"#.as_slice());
    }
    if service.stopping.load(Ordering::SeqCst) {
        return Reply::shutting_down();
    }
    if let Some(hosted) = &service.hosted {
        let hosted = Arc::clone(hosted);
        return match blocking(move || hosted.readiness.report()).await {
            Some((status, body)) => Reply::json(status, body),
            None => runtime_unavailable(),
        };
    }
    let Some(readiness) = service.readiness.clone() else {
        return runtime_unavailable();
    };
    match blocking(move || readiness.report()).await {
        Some(report) => Reply::json(report.status(), report.body()),
        None => runtime_unavailable(),
    }
}

async fn status_reply(service: &Arc<Service>, target: &str) -> Reply {
    let Some(run_id) = status_run_id(target) else {
        // Without a `run_id`, the request lists the newest runs.
        if let Some(limit) = status_list_limit(target) {
            let args = Arc::clone(&service.args);
            return match blocking(move || execute_service_status_list(limit, &args)).await {
                Some((status, body)) => answered(status, body, "status_unavailable"),
                None => runtime_unavailable(),
            };
        }
        if target.starts_with("/status?limit=") {
            return Reply::json(400, br#"{"code":"limit_invalid"}"#.as_slice());
        }
        return Reply::json(400, br#"{"code":"run_id_invalid"}"#.as_slice());
    };
    let args = Arc::clone(&service.args);
    match blocking(move || execute_service_status(&run_id, &args)).await {
        Some((status, body)) => answered(status, body, "status_unavailable"),
        None => runtime_unavailable(),
    }
}

/// `POST /run`: validated before it asks for a slot, then run on the blocking pool.
async fn run_reply(service: &Arc<Service>, headers: &HeaderMap) -> Reply {
    let scheduled = header_is(headers, "x-cloudscheduler", "true");
    let idempotency_key = match resolve_run_idempotency_key(headers) {
        Ok(key) => key,
        Err((status, body)) => return Reply::json(status, body),
    };
    let service = Arc::clone(service);
    // The context of the request, built here and attached on the thread that runs it: a header
    // `traceparent` and `tracestate` are the only source on `POST /run`.
    #[cfg(feature = "otel")]
    let trace_context = request_context(headers, None);
    let outcome = blocking(move || {
        #[cfg(feature = "otel")]
        let _trace_context = trace_context.attach();
        let clock = interval::SystemServeClock::new();
        execute_run_http(
            scheduled,
            &idempotency_key,
            &service.args,
            &service.slots,
            &service.runner,
            service.interval_policy.as_ref(),
            &service.stopping,
            &clock,
            None,
        )
    })
    .await;
    match outcome {
        Some((503, _)) => Reply::busy_because("run_slots_full"),
        Some((status, body)) => answered(status, body, "run_unavailable"),
        None => runtime_unavailable(),
    }
}

/// `POST /pubsub`: a Pub/Sub push that runs the work its message names. The message ID is the
/// idempotency key, `pubsub-<messageId>`, so a redelivery asks for the run it already started.
///
/// This route sits behind the serve token like every other route except the probes. A Pub/Sub
/// push cannot add a custom header, and Cloud Run IAM does not replace the token check, so a push
/// is answered `401` while a token is set. The route is not usable behind the token until
/// Google identity-token verification is added.
#[cfg_attr(not(feature = "otel"), allow(unused_variables))]
async fn pubsub_reply(
    service: &Arc<Service>,
    timers: &ConnTimers,
    headers: &HeaderMap,
    body: Incoming,
) -> Reply {
    let timeout = timers.body_budget().min(PUBSUB_BODY_TIMEOUT);
    let body = match read_limited(body, PUBSUB_ENVELOPE_LIMIT, timeout).await {
        Ok(body) => body,
        Err("envelope_timeout") => {
            return Reply::json(408, br#"{"code":"envelope_timeout"}"#.as_slice());
        }
        Err(code) => return Reply::json(400, format!(r#"{{"code":"{code}"}}"#)),
    };
    let Some(idempotency_key) = pubsub_idempotency_key(&body) else {
        return Reply::json(400, br#"{"code":"envelope_invalid"}"#.as_slice());
    };
    let service = Arc::clone(service);
    // The header wins over the message's trace attributes, even when malformed.
    #[cfg(feature = "otel")]
    let trace_context = request_context(headers, Some(&body));
    // As for `POST /run`: the slot is back before the client has its answer.
    let outcome = blocking(move || {
        #[cfg(feature = "otel")]
        let _trace_context = trace_context.attach();
        let _slot = service.slots.try_acquire()?;
        Some((service.runner)(&idempotency_key, &service.args))
    })
    .await;
    match outcome {
        Some(Some((status, body))) => {
            let (status, body) = pubsub_answer(status, body);
            answered(status, body, "run_unavailable")
        }
        Some(None) => Reply::busy_because("run_slots_full"),
        None => runtime_unavailable(),
    }
}

/// Whether `headers` holds `name` with the value `expected`, ignoring case.
fn header_is(headers: &HeaderMap, name: &str, expected: &str) -> bool {
    headers.get_all(name).iter().any(|value| {
        value
            .to_str()
            .is_ok_and(|v| v.eq_ignore_ascii_case(expected))
    })
}

/// The body of a request, read through a limit and a deadline: at most `limit + 1` bytes are kept,
/// and a body still arriving after `timeout` is refused, whether it is stalled or trickling. The
/// error is the answer's `code`.
pub(super) async fn read_limited<B>(
    body: B,
    limit: usize,
    timeout: Duration,
) -> Result<Vec<u8>, &'static str>
where
    B: Body<Data = Bytes> + Unpin,
{
    let read = async {
        let mut body = body;
        let mut bytes = Vec::new();
        while let Some(frame) = body.frame().await {
            let frame = frame.map_err(|_| "envelope_invalid")?;
            if let Ok(data) = frame.into_data() {
                let room = (limit + 1).saturating_sub(bytes.len());
                bytes.extend_from_slice(&data[..data.len().min(room)]);
                if bytes.len() > limit {
                    return Err("envelope_too_large");
                }
            }
        }
        Ok(bytes)
    };
    tokio::time::timeout(timeout, read)
        .await
        .map_err(|_| "envelope_timeout")?
}

#[cfg(test)]
#[path = "../../../tests/unit/commands/serve/routes_tests.rs"]
mod tests;

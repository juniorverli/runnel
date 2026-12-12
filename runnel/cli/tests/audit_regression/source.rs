//! The loopback HTTP source of the battery: synthetic rows with stable ids and a known expected
//! set, with faults by request. It is one server for both.
//!
//! Data routes:
//!   `GET /api/v2/items?offset=&limit=&updated_since=&updated_until=`  `{"results": [...], "count": N}`
//!   `GET /secure/items`  needs `Authorization: Bearer TOKEN_SINTETICO_FASE1`
//!   `GET /keyed/items?api_key=CHAVE_SINTETICA_FASE1`  the credential is in the URL
//! A refused `/keyed/items` echoes the request target in the error body, so a wrong key travels
//! back to the client in a response the product must not repeat.

use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

pub const BEARER_TOKEN: &str = "TOKEN_SINTETICO_FASE1";
pub const URL_KEY: &str = "CHAVE_SINTETICA_FASE1";

/// The data set the source serves.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Phase {
    /// Ids 1 to 25, `updated_at` in January 2026.
    A,
    /// A, plus ids 26 to 40 in February, and ids 3 and 7 changed (`-v2`, 2026-02-10).
    B,
    /// B, plus ids 41 to 45 in March.
    C,
    /// No row: the source answers 200 with an empty list.
    Empty,
}

/// The rows of `phase`, by id.
pub fn dataset(phase: Phase) -> BTreeMap<i64, Value> {
    let mut rows = BTreeMap::new();
    if phase == Phase::Empty {
        return rows;
    }
    let row = |id: i64, name: String, updated_at: String| json!({"id": id, "name": name, "updated_at": updated_at});
    for id in 1..=25 {
        rows.insert(
            id,
            row(
                id,
                format!("item-{id:03}"),
                format!("2026-01-{:02}", id % 28 + 1),
            ),
        );
    }
    if matches!(phase, Phase::B | Phase::C) {
        for id in 26..=40 {
            rows.insert(
                id,
                row(
                    id,
                    format!("item-{id:03}"),
                    format!("2026-02-{:02}", id - 25),
                ),
            );
        }
        for id in [3, 7] {
            rows.insert(
                id,
                row(id, format!("item-{id:03}-v2"), "2026-02-10".to_owned()),
            );
        }
    }
    if phase == Phase::C {
        for id in 41..=45 {
            rows.insert(
                id,
                row(
                    id,
                    format!("item-{id:03}"),
                    format!("2026-03-{:02}", id - 40),
                ),
            );
        }
    }
    rows
}

/// A fault applied to data requests, counted from the moment it is installed (the first is 1).
#[derive(Clone, Copy, Debug)]
pub enum Fault {
    None,
    /// Hold request `page` until `release`: an observable point to kill or suspend the client.
    Hang {
        page: usize,
    },
    /// Answer `code` to `times` requests from request `page` on.
    Status {
        page: usize,
        code: u16,
        times: usize,
    },
}

struct State {
    phase: Phase,
    fault: Fault,
    seen: usize,
    delay: Duration,
    ignore_until: bool,
    /// `path?query` of each data request, the query sorted by name and without `api_key`.
    log: Vec<String>,
    hung: bool,
    hold: bool,
}

pub struct MockSource {
    port: u16,
    state: Arc<Mutex<State>>,
    stop: Arc<AtomicBool>,
    thread: Option<JoinHandle<()>>,
}

fn respond(request: tiny_http::Request, status: u16, body: &Value) {
    let response = tiny_http::Response::from_data(body.to_string().into_bytes())
        .with_status_code(status)
        .with_header(
            tiny_http::Header::from_bytes(&b"Content-Type"[..], &b"application/json"[..])
                .expect("header"),
        );
    let _ = request.respond(response);
}

fn serve(state: &Mutex<State>, request: tiny_http::Request) {
    let target = request.url().to_owned();
    let (path, query_text) = target.split_once('?').unwrap_or((&target, ""));
    let query: BTreeMap<String, String> = query_text
        .split('&')
        .filter(|pair| !pair.is_empty())
        .map(|pair| {
            let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
            (
                key.to_owned(),
                value.replace("%3A", ":").replace("%2D", "-"),
            )
        })
        .collect();
    let authorization = request
        .headers()
        .iter()
        .find(|header| header.field.equiv("Authorization"))
        .map(|header| header.value.as_str().to_owned());
    let (n, fault, phase, delay, ignore_until) = {
        let mut state = state.lock().unwrap();
        state.seen += 1;
        let logged: Vec<String> = query
            .iter()
            .filter(|(key, _)| key.as_str() != "api_key")
            .map(|(key, value)| format!("{key}={value}"))
            .collect();
        state.log.push(format!("{path}?{}", logged.join("&")));
        (
            state.seen,
            state.fault,
            state.phase,
            state.delay,
            state.ignore_until,
        )
    };
    if !delay.is_zero() {
        std::thread::sleep(delay);
    }
    match fault {
        Fault::Hang { page } if page == n => {
            {
                let mut state = state.lock().unwrap();
                state.hung = true;
                state.hold = true;
            }
            let end = Instant::now() + Duration::from_secs(600);
            while state.lock().unwrap().hold && Instant::now() < end {
                std::thread::sleep(Duration::from_millis(20));
            }
        }
        Fault::Status { page, code, times } if page <= n && n < page + times => {
            return respond(request, code, &json!({"error": "injected failure"}));
        }
        _ => {}
    }
    match path {
        "/secure/items" => {
            if authorization.as_deref() != Some(&format!("Bearer {BEARER_TOKEN}")) {
                return respond(request, 401, &json!({"error": "unauthorized"}));
            }
        }
        "/keyed/items" => {
            if query.get("api_key").map(String::as_str) != Some(URL_KEY) {
                return respond(
                    request,
                    401,
                    &json!({"error": "unauthorized", "echo": target}),
                );
            }
        }
        "/api/v2/items" => {}
        _ => return respond(request, 404, &json!({"error": "not found"})),
    }
    let text = |row: &Value| row["updated_at"].as_str().unwrap_or("").to_owned();
    let mut rows: Vec<Value> = dataset(phase).into_values().collect();
    if let Some(since) = query.get("updated_since") {
        rows.retain(|row| text(row) >= *since);
    }
    if let Some(until) = query.get("updated_until")
        && !ignore_until
    {
        rows.retain(|row| text(row) <= *until);
    }
    let number = |name: &str, default: usize| {
        query
            .get(name)
            .and_then(|value| value.parse().ok())
            .unwrap_or(default)
    };
    let (offset, limit) = (number("offset", 0), number("limit", 10));
    let page: Vec<&Value> = rows.iter().skip(offset).take(limit).collect();
    respond(request, 200, &json!({"results": page, "count": rows.len()}));
}

impl MockSource {
    /// Bind an ephemeral loopback port and serve each request on its own thread, so a held
    /// request does not stop the others.
    pub fn start() -> Self {
        let server = tiny_http::Server::http("127.0.0.1:0").expect("bind a loopback port");
        let port = server.server_addr().to_ip().expect("an IP address").port();
        let state = Arc::new(Mutex::new(State {
            phase: Phase::A,
            fault: Fault::None,
            seen: 0,
            delay: Duration::ZERO,
            ignore_until: false,
            log: Vec::new(),
            hung: false,
            hold: false,
        }));
        let stop = Arc::new(AtomicBool::new(false));
        let thread = {
            let (state, stop) = (state.clone(), stop.clone());
            std::thread::spawn(move || {
                while !stop.load(Ordering::SeqCst) {
                    if let Ok(Some(request)) = server.recv_timeout(Duration::from_millis(25)) {
                        let state = state.clone();
                        std::thread::spawn(move || serve(&state, request));
                    }
                }
            })
        };
        Self {
            port,
            state,
            stop,
            thread: Some(thread),
        }
    }

    pub fn port(&self) -> u16 {
        self.port
    }

    pub fn set_phase(&self, phase: Phase) {
        self.state.lock().unwrap().phase = phase;
    }

    /// Install `fault` and restart the request count it is measured against.
    pub fn fault(&self, fault: Fault) {
        let mut state = self.state.lock().unwrap();
        state.fault = fault;
        state.seen = 0;
        state.hung = false;
    }

    /// Delay every data response by `millis`.
    pub fn delay(&self, millis: u64) {
        self.state.lock().unwrap().delay = Duration::from_millis(millis);
    }

    /// A source that does not respect the end of the window: it ignores `updated_until`.
    pub fn ignore_until(&self, ignore: bool) {
        self.state.lock().unwrap().ignore_until = ignore;
    }

    /// Wait until a `Fault::Hang` holds a request. False when none did within `timeout`.
    pub fn wait_hung(&self, timeout: Duration) -> bool {
        let end = Instant::now() + timeout;
        while Instant::now() < end {
            if self.state.lock().unwrap().hung {
                return true;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        false
    }

    /// Let the held request go on and remove the fault.
    pub fn release(&self) {
        let mut state = self.state.lock().unwrap();
        state.hold = false;
        state.hung = false;
        state.fault = Fault::None;
    }

    /// Every data request so far, as `path?query`.
    pub fn requests(&self) -> Vec<String> {
        self.state.lock().unwrap().log.clone()
    }

    pub fn request_count(&self) -> usize {
        self.state.lock().unwrap().log.len()
    }
}

impl Drop for MockSource {
    fn drop(&mut self) {
        self.state.lock().unwrap().hold = false;
        self.stop.store(true, Ordering::SeqCst);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

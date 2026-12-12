//! A fake Cloud Storage JSON API on loopback HTTP: exact enough for the commit protocol.
//!
//! Test only. It serves what `GoogleStorageClient` sends in a run: multipart and resumable
//! uploads with `ifGenerationMatch`, and `alt=media` downloads of an exact generation. Only
//! the latest generation of an object is kept. Anything else answers 501 and is logged.

use state::State;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::Duration;
use wire::{error, parse_query, percent_decode};

#[path = "fake_gcs/state.rs"]
mod state;
#[cfg(test)]
#[path = "fake_gcs/tests.rs"]
mod tests;
#[path = "fake_gcs/wire.rs"]
mod wire;

const LOG_CAP: usize = 10_000;

pub(crate) struct FakeGcs {
    addr: SocketAddr,
    state: Arc<Mutex<State>>,
    stop: Arc<AtomicBool>,
    thread: Option<JoinHandle<()>>,
}

fn serve(state: &Mutex<State>, mut request: tiny_http::Request, port: u16) {
    let method = request.method().as_str().to_owned();
    let url = request.url().to_owned();
    let header = |name: &'static str| {
        request
            .headers()
            .iter()
            .find(|h| h.field.equiv(name))
            .map(|h| h.value.as_str().to_owned())
            .unwrap_or_default()
    };
    let (content_type, range) = (header("Content-Type"), header("Content-Range"));
    let mut body = Vec::new();
    if request.as_reader().read_to_end(&mut body).is_err() {
        return;
    }
    let (path, query) = url.split_once('?').unwrap_or((&url, ""));
    let query = parse_query(query);
    let segments: Vec<&str> = path.trim_start_matches('/').split('/').collect();
    let mut state = state.lock().unwrap();
    if state.log.len() < LOG_CAP {
        state.log.push(format!("{method} {url}"));
        static FIRST: std::sync::OnceLock<std::time::Instant> = std::sync::OnceLock::new();
        state.times.push(
            FIRST
                .get_or_init(std::time::Instant::now)
                .elapsed()
                .as_secs_f64(),
        );
    }
    let answer = match (method.as_str(), segments.as_slice()) {
        ("POST", ["upload", "storage", "v1", "b", bucket, "o"]) => {
            state.upload(&percent_decode(bucket), &query, &content_type, body, port)
        }
        ("PUT", ["upload", "resumable", id]) => state.resume(id, &range, body),
        ("GET", ["storage", "v1", "b", bucket, "o", object]) => {
            state.download(&percent_decode(bucket), &percent_decode(object), &query)
        }
        _ => error(501, &format!("fake GCS does not implement {method} {path}")),
    };
    if answer.status >= 400 && state.errors.len() < LOG_CAP {
        state
            .errors
            .push(format!("{method} {url} -> {}", answer.status));
    }
    drop(state);
    let mut response = tiny_http::Response::from_data(answer.body).with_status_code(answer.status);
    for (name, value) in answer.headers {
        response.add_header(
            tiny_http::Header::from_bytes(name.as_bytes(), value.as_bytes()).expect("header"),
        );
    }
    let _ = request.respond(response);
}

impl FakeGcs {
    /// Bind an ephemeral loopback port and serve on one worker thread.
    pub(crate) fn start() -> Self {
        let server = tiny_http::Server::http("127.0.0.1:0").expect("bind a loopback port");
        let addr = server.server_addr().to_ip().expect("an IP address");
        let state = Arc::new(Mutex::new(State::default()));
        let stop = Arc::new(AtomicBool::new(false));
        let thread = {
            let (state, stop) = (state.clone(), stop.clone());
            std::thread::spawn(move || {
                while !stop.load(Ordering::SeqCst) {
                    if let Ok(Some(request)) = server.recv_timeout(Duration::from_millis(25)) {
                        let started = std::time::Instant::now();
                        serve(&state, request, addr.port());
                        let micros = started.elapsed().as_micros() as usize;
                        crate::FAKE_SERVE_MICROS.fetch_add(micros, Ordering::SeqCst);
                        crate::FAKE_SERVE_MAX_MICROS.fetch_max(micros, Ordering::SeqCst);
                    }
                }
            })
        };
        Self {
            addr,
            state,
            stop,
            thread: Some(thread),
        }
    }

    pub(crate) fn endpoint(&self) -> String {
        format!("http://{}", self.addr)
    }

    /// The sum of the stored object bodies (the latest generation of each object).
    pub(crate) fn retained_bytes(&self) -> u64 {
        self.state
            .lock()
            .unwrap()
            .objects
            .values()
            .map(|o| o.body.len() as u64)
            .sum()
    }

    /// The text of every retained object whose name starts with one of `prefixes`, for the
    /// diagnosis of a failed cell.
    pub(crate) fn texts(&self, prefixes: &[&str]) -> Vec<(String, String)> {
        self.state
            .lock()
            .unwrap()
            .objects
            .iter()
            .filter(|((_, name), _)| prefixes.iter().any(|prefix| name.starts_with(prefix)))
            .map(|((_, name), stored)| {
                let text = String::from_utf8_lossy(&stored.body);
                (name.clone(), text.chars().take(2000).collect())
            })
            .collect()
    }

    pub(crate) fn object_count(&self) -> usize {
        self.state.lock().unwrap().objects.len()
    }

    /// `METHOD path?query` of each request, at most 10,000.
    pub(crate) fn requests(&self) -> Vec<String> {
        self.state.lock().unwrap().log.clone()
    }

    /// The requests the store answered with an error status.
    pub(crate) fn errors(&self) -> Vec<String> {
        self.state.lock().unwrap().errors.clone()
    }

    /// The arrival time of each logged request, in seconds since the first.
    pub(crate) fn request_times(&self) -> Vec<f64> {
        self.state.lock().unwrap().times.clone()
    }
}

impl Drop for FakeGcs {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

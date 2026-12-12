//! Scripted Vertex responses from the S2 design, served only on loopback.
//! These fixtures exercise the adapter contract; they are not captures from a live provider.
#![allow(dead_code)]

use serde_json::Value;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, Ordering},
};
use std::thread::{self, JoinHandle};
use std::time::Duration;
use tiny_http::{Header, Response, Server, StatusCode};

pub const TOKEN: &str = "example-loopback-token";

pub struct Reply {
    pub status: u16,
    pub body: String,
    pub headers: Vec<(&'static str, String)>,
}

impl Reply {
    pub fn json(body: Value) -> Self {
        Self {
            status: 200,
            body: body.to_string(),
            headers: Vec::new(),
        }
    }
}

#[derive(Clone, Debug)]
pub struct Seen {
    pub method: String,
    pub path: String,
    pub authorized: bool,
    pub content_type: Option<String>,
    pub body: Value,
}

/// How a handler answers: from the request it saw and how many requests came before it.
pub type Handler = Box<dyn FnMut(&Seen, usize) -> Reply + Send + 'static>;

pub struct FakeVertex {
    pub endpoint: String,
    seen: Arc<Mutex<Vec<Seen>>>,
    stop: Arc<AtomicBool>,
    worker: Option<JoinHandle<()>>,
}

impl FakeVertex {
    /// Replays `replies` in order, then answers 501.
    pub fn start(replies: Vec<Reply>) -> Self {
        let mut replies = replies.into_iter();
        Self::start_with(Box::new(move |_, _| {
            replies.next().unwrap_or(Reply {
                status: 501,
                body: "{}".to_owned(),
                headers: Vec::new(),
            })
        }))
    }

    /// Answers each request with what `handler` says.
    pub fn start_with(mut handler: Handler) -> Self {
        let server = Server::http("127.0.0.1:0").expect("loopback server");
        let endpoint = format!("http://{}", server.server_addr());
        let seen = Arc::new(Mutex::new(Vec::new()));
        let stop = Arc::new(AtomicBool::new(false));
        let record = seen.clone();
        let stopping = stop.clone();
        let worker = thread::spawn(move || {
            while !stopping.load(Ordering::Relaxed) {
                let Some(mut request) = server
                    .recv_timeout(Duration::from_millis(20))
                    .expect("receive")
                else {
                    continue;
                };
                let mut bytes = Vec::new();
                request
                    .as_reader()
                    .read_to_end(&mut bytes)
                    .expect("request body");
                let header = |name: &'static str| {
                    request
                        .headers()
                        .iter()
                        .find(|h| h.field.equiv(name))
                        .map(|h| h.value.as_str())
                };
                let authorized =
                    header("Authorization") == Some(format!("Bearer {TOKEN}").as_str());
                let content_type = header("Content-Type").map(str::to_owned);
                let seen_now = Seen {
                    method: request.method().to_string(),
                    path: request.url().to_owned(),
                    authorized,
                    content_type,
                    body: if bytes.is_empty() {
                        Value::Null
                    } else {
                        serde_json::from_slice(&bytes).expect("JSON request")
                    },
                };
                let index = {
                    let mut seen = record.lock().expect("seen");
                    seen.push(seen_now.clone());
                    seen.len() - 1
                };
                let reply = handler(&seen_now, index);
                let mut response =
                    Response::from_string(reply.body).with_status_code(StatusCode(reply.status));
                for (name, value) in reply.headers {
                    response.add_header(Header::from_bytes(name, value).expect("response header"));
                }
                let _ = request.respond(response);
            }
        });
        Self {
            endpoint,
            seen,
            stop,
            worker: Some(worker),
        }
    }

    pub fn seen(&self) -> Vec<Seen> {
        self.seen.lock().expect("seen").clone()
    }
}

impl Drop for FakeVertex {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        self.worker
            .take()
            .expect("worker")
            .join()
            .expect("fake server");
    }
}

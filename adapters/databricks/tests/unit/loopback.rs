//! A loopback HTTP server for the offline tests. It answers each request with the next scripted
//! response and records what it received. It binds 127.0.0.1 only.

use std::{
    thread::{self, JoinHandle},
    time::Duration,
};

use runnel_core::execution::CancellationPort;
use tiny_http::{Header, Response, Server};

/// One request the server received.
#[derive(Debug)]
pub(crate) struct Seen {
    pub method: String,
    pub url: String,
    pub authorization: Option<String>,
    pub body: String,
}

/// Serve the script in order. The thread ends after the last scripted response, so joining it
/// returns every request that was made.
pub(crate) fn serve(script: Vec<(u16, String)>) -> (url::Url, JoinHandle<Vec<Seen>>) {
    let server = Server::http("127.0.0.1:0").expect("the loopback server binds");
    let port = server
        .server_addr()
        .to_ip()
        .expect("the loopback server has an address")
        .port();
    let base =
        url::Url::parse(&format!("http://127.0.0.1:{port}/")).expect("the loopback URL parses");
    let handle = thread::spawn(move || {
        let mut seen = Vec::new();
        for (status, body) in script {
            let Ok(Some(mut request)) = server.recv_timeout(Duration::from_secs(20)) else {
                break;
            };
            let authorization = request
                .headers()
                .iter()
                .find(|header| header.field.equiv("Authorization"))
                .map(|header| header.value.as_str().to_owned());
            let mut text = String::new();
            let _ = request.as_reader().read_to_string(&mut text);
            seen.push(Seen {
                method: request.method().to_string(),
                url: request.url().to_owned(),
                authorization,
                body: text,
            });
            let json = Header::from_bytes(&b"Content-Type"[..], &b"application/json"[..])
                .expect("the content type header is valid");
            let response = Response::from_string(body)
                .with_status_code(status)
                .with_header(json);
            let _ = request.respond(response);
        }
        seen
    });
    (base, handle)
}

/// A cancellation port that never cancels.
pub(crate) struct Never;

impl CancellationPort for Never {
    fn is_cancelled(&self) -> bool {
        false
    }
}

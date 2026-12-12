use super::*;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

/// A forkable transport that records every URL it was asked to send.
#[derive(Clone, Default)]
struct Recording(Arc<Mutex<Vec<String>>>);

impl HttpPort for Recording {
    fn send(&mut self, request: &HttpRequest, _: usize, _: Duration) -> Result<HttpResponse> {
        self.0.lock().unwrap().push(request.url.clone());
        Ok(HttpResponse {
            status: 200,
            headers: BTreeMap::new(),
            body: b"{}".to_vec(),
        })
    }

    fn fork_for_worker(&self) -> Option<Box<dyn HttpPort + Send>> {
        Some(Box::new(self.clone()))
    }
}

fn request(url: &str) -> HttpRequest {
    HttpRequest {
        url: url.to_owned(),
        method: super::super::HttpMethod::Get,
        headers: BTreeMap::new(),
        body: None,
        json_rpc_id: None,
        transport: Default::default(),
    }
}

#[test]
fn the_wrapper_and_every_worker_forked_from_it_send_only_what_the_list_permits() {
    let recording = Recording::default();
    let mut inner = recording.clone();
    let hosts = InsecureHttpHosts::parse(["assets.example.internal"]).unwrap();
    let mut guarded = GuardedHttp::new(&mut inner, hosts);
    let mut forks = vec![guarded.fork_for_worker().expect("a worker handle")];
    let nested = forks[0].fork_for_worker().expect("a worker of a worker");
    forks.push(nested);
    for fork in &mut forks {
        let send = |fork: &mut Box<dyn HttpPort + Send>, url: &str| {
            fork.send(&request(url), 16, Duration::from_secs(1))
        };
        assert!(send(fork, "https://anywhere.example/a").is_ok());
        assert!(send(fork, "http://assets.example.internal/a").is_ok());
        for refused in [
            "http://other.internal/a",
            "http://assets.example.internal.evil.net/a",
            "ftp://assets.example.internal/a",
            "not a url",
        ] {
            assert_eq!(
                send(fork, refused).err(),
                Some(ExecutionError::InsecureHttpRefused),
                "{refused}"
            );
        }
    }
    assert!(
        guarded
            .send_streaming(
                &request("http://other.internal/a"),
                16,
                Duration::from_secs(1)
            )
            .is_err()
    );
    // Only the permitted requests reached the transport.
    let sent = recording.0.lock().unwrap().clone();
    assert_eq!(
        sent,
        [
            "https://anywhere.example/a",
            "http://assets.example.internal/a",
            "https://anywhere.example/a",
            "http://assets.example.internal/a"
        ]
    );
}

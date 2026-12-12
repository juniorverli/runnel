use super::*;
use runnel_core::execution::HttpTransportOptions;
use std::sync::mpsc::{self, Receiver, Sender};
use std::time::Instant;

type Tls = rustls::StreamOwned<rustls::ServerConnection, std::net::TcpStream>;
type Script = Box<dyn FnOnce(&mut Tls, Sender<()>, Receiver<()>) + Send>;
type Fixture = (
    HttpsClient,
    String,
    Receiver<()>,
    Sender<()>,
    thread::JoinHandle<()>,
);

// The ready signal means TLS completed and the server received the complete
// request. The stop channel avoids sleeping after a timeout is observed.
fn scripted_fixture(script: Script, public_root: bool) -> Fixture {
    let cert =
        rcgen::generate_simple_self_signed(vec!["localhost".into(), "127.0.0.1".into()]).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let client = if public_root {
        HttpsClient::with_root_certificate_pem(cert.cert.pem().as_bytes()).unwrap()
    } else {
        HttpsClient {
            policies: Arc::new(
                client_policy::ClientPolicies::with_resolution(
                    reqwest::Certificate::from_der(cert.cert.der()).unwrap(),
                    "localhost".into(),
                    address,
                )
                .unwrap(),
            ),
        }
    };
    let hostname = if public_root {
        "127.0.0.1"
    } else {
        "localhost"
    };
    let url = format!("https://{hostname}:{}/records", address.port());
    let key = rustls::pki_types::PrivatePkcs8KeyDer::from(cert.signing_key.serialize_der());
    let config = rustls::ServerConfig::builder_with_provider(Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .unwrap()
    .with_no_client_auth()
    .with_single_cert(vec![cert.cert.der().clone()], key.into())
    .unwrap();
    let (ready_tx, ready_rx) = mpsc::channel();
    let (stop_tx, stop_rx) = mpsc::channel();
    let server = thread::spawn(move || {
        let (socket, _) = listener.accept().unwrap();
        socket
            .set_read_timeout(Some(Duration::from_secs(15)))
            .unwrap();
        let mut tls = rustls::StreamOwned::new(
            rustls::ServerConnection::new(Arc::new(config)).unwrap(),
            socket,
        );
        let mut request = Vec::new();
        let mut byte = [0];
        while !request.ends_with(b"\r\n\r\n") {
            if tls.read_exact(&mut byte).is_err() {
                return;
            }
            request.push(byte[0]);
            if request.len() > 8192 {
                return;
            }
        }
        assert!(
            !String::from_utf8_lossy(&request)
                .to_ascii_lowercase()
                .contains("accept-encoding:")
        );
        script(&mut tls, ready_tx, stop_rx);
    });
    (client, url, ready_rx, stop_tx, server)
}

fn request(url: String, options: HttpTransportOptions) -> HttpRequest {
    HttpRequest {
        url,
        method: HttpMethod::Get,
        headers: Default::default(),
        body: None,
        json_rpc_id: None,
        transport: options,
    }
}

fn read_policy(seconds: u64) -> HttpTransportOptions {
    HttpTransportOptions {
        read_timeout: Some(Duration::from_secs(seconds)),
        ..Default::default()
    }
}

#[test]
fn connect_bound_stops_a_stalled_tls_handshake() {
    let _serial = serial();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let (accepted_tx, accepted_rx) = mpsc::channel();
    let (stop_tx, stop_rx) = mpsc::channel();
    let server = thread::spawn(move || {
        let (_socket, _) = listener.accept().unwrap();
        accepted_tx.send(()).unwrap();
        let _ = stop_rx.recv_timeout(Duration::from_secs(15));
    });
    let mut client = HttpsClient::with_egress(EgressPolicy::permissive()).unwrap();
    let options = HttpTransportOptions {
        connect_timeout: Some(Duration::from_secs(2)),
        ..Default::default()
    };
    let start = Instant::now();
    let result = client.send(
        &request(format!("https://127.0.0.1:{port}/"), options),
        8,
        Duration::from_secs(12),
    );
    let elapsed = start.elapsed();
    assert!(
        accepted_rx.try_recv().is_ok(),
        "TCP was accepted before the handshake stalled"
    );
    stop_tx.send(()).unwrap();
    server.join().unwrap();
    assert_eq!(result.err(), Some(ExecutionError::Http));
    assert!(elapsed < Duration::from_secs(10));
}

#[test]
fn read_bound_stops_slow_headers_after_tls() {
    let _serial = serial();
    let (mut client, url, ready, stop, server) = scripted_fixture(
        Box::new(|_, ready, stop| {
            ready.send(()).unwrap();
            let _ = stop.recv_timeout(Duration::from_secs(15));
        }),
        false,
    );
    let start = Instant::now();
    let result = client.send(&request(url, read_policy(3)), 8, Duration::from_secs(12));
    let elapsed = start.elapsed();
    let saw_request = ready.try_recv().is_ok();
    stop.send(()).unwrap();
    server.join().unwrap();
    assert!(
        saw_request,
        "TLS and request must complete before the header stall"
    );
    assert_eq!(result.err(), Some(ExecutionError::Http));
    assert!(elapsed < Duration::from_secs(10));
}

#[test]
fn read_bound_stops_stalled_buffered_and_streamed_bodies() {
    let _serial = serial();
    for streaming in [false, true] {
        let (mut client, url, ready, stop, server) = scripted_fixture(
            Box::new(|tls, ready, stop| {
                tls.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n")
                    .unwrap();
                tls.flush().unwrap();
                ready.send(()).unwrap();
                let _ = stop.recv_timeout(Duration::from_secs(15));
            }),
            false,
        );
        let request = request(url, read_policy(3));
        let start = Instant::now();
        let failed = if streaming {
            let response = client
                .send_streaming(&request, 8, Duration::from_secs(12))
                .unwrap();
            let mut body = Vec::new();
            { response.body }.read_to_end(&mut body).is_err()
        } else {
            client.send(&request, 8, Duration::from_secs(12)).is_err()
        };
        let elapsed = start.elapsed();
        let sent_headers = ready.try_recv().is_ok();
        stop.send(()).unwrap();
        server.join().unwrap();
        assert!(sent_headers && failed);
        assert!(elapsed < Duration::from_secs(10));
    }
}

fn trickle(tls: &mut Tls, ready: Sender<()>, stop: Receiver<()>) {
    tls.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 12\r\nConnection: close\r\n\r\n")
        .unwrap();
    tls.flush().unwrap();
    ready.send(()).unwrap();
    for _ in 0..12 {
        if tls.write_all(b"x").and_then(|()| tls.flush()).is_err() {
            break;
        }
        if stop.recv_timeout(Duration::from_millis(250)).is_ok() {
            break;
        }
    }
}

#[test]
fn progress_resets_body_timeout_but_total_deadline_still_wins() {
    let _serial = serial();
    for total in [Duration::from_secs(12), Duration::from_millis(1500)] {
        // The public constructor's PEM root must survive policy-specific builds.
        let (mut client, url, ready, stop, server) = scripted_fixture(Box::new(trickle), true);
        let start = Instant::now();
        let result = client.send(&request(url, read_policy(2)), 32, total);
        let elapsed = start.elapsed();
        let sent_headers = ready.try_recv().is_ok();
        let _ = stop.send(());
        server.join().unwrap();
        assert!(sent_headers);
        if total == Duration::from_secs(12) {
            assert_eq!(result.unwrap().body, b"xxxxxxxxxxxx");
            assert!(
                elapsed > Duration::from_secs(2),
                "transfer outlived one read interval"
            );
        } else {
            assert_eq!(result.err(), Some(ExecutionError::Http));
            assert!(elapsed < Duration::from_secs(8));
        }
    }
}

#[test]
fn options_are_validated_and_the_bounded_cache_is_shared_by_forks() {
    let _serial = serial();
    let mut client = HttpsClient::new().unwrap();
    let bad = HttpTransportOptions {
        read_timeout: Some(Duration::ZERO),
        ..Default::default()
    };
    assert!(!client.supports_transport_options(&bad));
    assert_eq!(
        client
            .send(
                &request("https://invalid.invalid/".into(), bad),
                8,
                Duration::from_secs(1)
            )
            .err(),
        Some(ExecutionError::Unsupported)
    );
    assert_eq!(client.policies.cached_options().len(), 1);
    let fork = client.fork_for_worker().unwrap();
    for seconds in 1..=10 {
        let policy = HttpTransportOptions {
            connect_timeout: Some(Duration::from_secs(seconds)),
            tcp_keepalive: Some(seconds % 2 == 0),
            ..Default::default()
        };
        // Validation runs before contacting the network; policy construction is
        // exercised directly to inspect the shared, bounded cache.
        assert!(fork.supports_transport_options(&policy));
        client.policies.client(&policy).unwrap();
    }
    let cached = client.policies.cached_options();
    assert_eq!(cached.len(), 8);
    assert!(!cached.contains(&HttpTransportOptions::default()));
    assert!(cached.contains(&HttpTransportOptions {
        connect_timeout: Some(Duration::from_secs(10)),
        tcp_keepalive: Some(true),
        ..Default::default()
    }));
    // Both keepalive values produce separate policies; socket option behavior
    // itself remains best effort and platform dependent.
    assert!(fork.supports_transport_options(&HttpTransportOptions {
        tcp_keepalive: Some(false),
        ..Default::default()
    }));
}

#[test]
fn fork_uses_shared_policy_and_preserves_fixture_trust() {
    let _serial = serial();
    let (client, url, server) = fixture(
        b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}",
        Duration::ZERO,
    );
    let mut fork = client.fork_for_worker().unwrap();
    let options = HttpTransportOptions {
        read_timeout: Some(Duration::from_secs(10)),
        tcp_keepalive: Some(false),
        ..Default::default()
    };
    assert_eq!(
        fork.send(&request(url, options), 8, Duration::from_secs(15))
            .unwrap()
            .body,
        b"{}"
    );
    assert!(server.join().unwrap());
    assert!(client.policies.cached_options().contains(&options));
}

#[test]
fn streamed_body_keeps_read_timer_alive_after_transport_is_dropped() {
    let _serial = serial();
    let (mut client, url, server) = fixture(
        b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}",
        Duration::from_millis(200),
    );
    let response = client
        .send_streaming(&request(url, read_policy(10)), 8, Duration::from_secs(15))
        .unwrap();
    drop(client);
    let mut body = Vec::new();
    { response.body }.read_to_end(&mut body).unwrap();
    assert_eq!(body, b"{}");
    assert!(server.join().unwrap());
}

#[test]
fn saturated_retirement_returns_without_waiting_and_keeps_cached_client() {
    let _serial = serial();
    let (blocked_tx, blocked_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel::<()>();
    let retirement = retirement::Retirement::with_hook(move || {
        let _ = blocked_tx.send(());
        let _ = release_rx.recv();
    });
    let policies = client_policy::ClientPolicies::with_retirement(retirement).unwrap();
    let policy = |seconds| HttpTransportOptions {
        connect_timeout: Some(Duration::from_secs(seconds)),
        ..Default::default()
    };
    for seconds in 1..=8 {
        drop(policies.client(&policy(seconds)).unwrap());
    }
    blocked_rx.recv_timeout(Duration::from_secs(5)).unwrap();
    // The worker is blocked on its first retirement; queue all eight slots.
    for seconds in 9..=16 {
        drop(policies.client(&policy(seconds)).unwrap());
    }
    let before = policies.cached_options();
    let start = Instant::now();
    assert!(matches!(
        policies.client(&policy(17)),
        Err(ExecutionError::Http)
    ));
    assert!(start.elapsed() < Duration::from_secs(2));
    assert_eq!(
        policies.cached_options(),
        before,
        "the LRU client must be restored"
    );
    let start = Instant::now();
    drop(policies.client(&policy(16)).unwrap());
    assert!(
        start.elapsed() < Duration::from_secs(2),
        "cache hits do not wait for retirement"
    );
    // Disconnect releases every waiting hook, including queued clients.
    drop(release_tx);
}

#[test]
fn response_with_read_timer_can_be_dropped_inside_an_async_task() {
    let _serial = serial();
    let (mut client, url, server) = fixture(
        b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}",
        Duration::from_millis(200),
    );
    let response = client
        .send_streaming(&request(url, read_policy(10)), 8, Duration::from_secs(15))
        .unwrap();
    drop(client);
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_time()
        .build()
        .unwrap();
    runtime.block_on(async move {
        tokio::spawn(async move { drop(response) }).await.unwrap();
    });
    assert!(server.join().unwrap());
}

#[test]
fn configured_read_timeout_distinguishes_short_and_long_body_delays() {
    let _serial = serial();
    for streaming in [false, true] {
        for seconds in [2, 5] {
            let (mut client, url, ready, stop, server) = scripted_fixture(
                Box::new(|tls, ready, stop| {
                    tls.write_all(
                        b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n",
                    )
                    .unwrap();
                    tls.flush().unwrap();
                    ready.send(()).unwrap();
                    if stop.recv_timeout(Duration::from_secs(3)).is_err() {
                        let _ = tls.write_all(b"{}").and_then(|()| tls.flush());
                    }
                }),
                false,
            );
            let request = request(url, read_policy(seconds));
            let result = if streaming {
                client
                    .send_streaming(&request, 8, Duration::from_secs(15))
                    .and_then(|response| {
                        let mut body = Vec::new();
                        { response.body }
                            .read_to_end(&mut body)
                            .map_err(|_| ExecutionError::Http)?;
                        Ok(body)
                    })
            } else {
                client
                    .send(&request, 8, Duration::from_secs(15))
                    .map(|response| response.body)
            };
            let saw_headers = ready.try_recv().is_ok();
            let _ = stop.send(());
            server.join().unwrap();
            assert!(saw_headers, "test requires headers before the body delay");
            if seconds == 2 {
                assert_eq!(result.err(), Some(ExecutionError::Http));
            } else {
                assert_eq!(result.unwrap(), b"{}");
            }
        }
    }
}

#[test]
fn retirement_waits_for_active_request_pins() {
    let _serial = serial();
    let (entered_tx, entered_rx) = mpsc::channel();
    let retirement = retirement::Retirement::with_hook(move || {
        let _ = entered_tx.send(());
    });
    let policies = client_policy::ClientPolicies::with_retirement(retirement).unwrap();
    let pin = policies.client(&HttpTransportOptions::default()).unwrap();
    let weak = Arc::downgrade(&pin);
    for seconds in 1..=8 {
        drop(
            policies
                .client(&HttpTransportOptions {
                    connect_timeout: Some(Duration::from_secs(seconds)),
                    ..Default::default()
                })
                .unwrap(),
        );
    }
    entered_rx.recv_timeout(Duration::from_secs(5)).unwrap();
    assert!(
        weak.strong_count() >= 2,
        "retirement worker holds a separate pin"
    );
    drop(pin);
    let deadline = Instant::now() + Duration::from_secs(5);
    while weak.strong_count() != 0 && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(
        weak.strong_count(),
        0,
        "worker drops the final client after pins drain"
    );
}

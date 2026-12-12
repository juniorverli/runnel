#[path = "tests/certificate_tests.rs"]
mod certificate_tests;
#[path = "tests/policy_tests.rs"]
mod policy_tests;
#[path = "tests/transport_fault_tests.rs"]
mod transport_fault_tests;
use super::*;
use std::{
    io::Write,
    net::TcpListener,
    sync::{Arc, Mutex, MutexGuard},
    thread,
};

/// Debug-build key generation and TLS handshakes are CPU-heavy; running
/// the fixtures one at a time keeps their timeouts meaningful under load.
fn serial() -> MutexGuard<'static, ()> {
    static TLS_FIXTURES: Mutex<()> = Mutex::new(());
    TLS_FIXTURES
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

#[test]
fn https_transport_can_fork_sendable_worker_handles_offline() {
    let client = HttpsClient::new().unwrap();
    let first = client.fork_for_worker().expect("worker transport");
    let second = client
        .fork_for_worker()
        .expect("independent worker transport");
    let first = thread::spawn(move || drop(first));
    let second = thread::spawn(move || drop(second));
    first.join().unwrap();
    second.join().unwrap();
}

fn fixture(
    response: &'static [u8],
    delay: Duration,
) -> (HttpsClient, String, thread::JoinHandle<bool>) {
    fixture_with_request(response, delay, "GET", None)
}

fn fixture_with_request(
    response: &'static [u8],
    delay: Duration,
    expected_method: &'static str,
    expected_body: Option<&'static [u8]>,
) -> (HttpsClient, String, thread::JoinHandle<bool>) {
    let certificate = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let client = HttpsClient {
        policies: Arc::new(
            client_policy::ClientPolicies::with_resolution(
                reqwest::Certificate::from_der(certificate.cert.der()).unwrap(),
                "localhost".into(),
                listener.local_addr().unwrap(),
            )
            .unwrap(),
        ),
    };
    let key = rustls::pki_types::PrivatePkcs8KeyDer::from(certificate.signing_key.serialize_der());
    let config = rustls::ServerConfig::builder_with_provider(Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .unwrap()
    .with_no_client_auth()
    .with_single_cert(vec![certificate.cert.der().clone()], key.into())
    .unwrap();
    let url = format!(
        "https://localhost:{}/records",
        listener.local_addr().unwrap().port()
    );
    let server = thread::spawn(move || {
        let (socket, _) = listener.accept().unwrap();
        socket
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        let connection = rustls::ServerConnection::new(Arc::new(config)).unwrap();
        let mut tls = rustls::StreamOwned::new(connection, socket);
        let mut request = Vec::new();
        let mut byte = [0; 1];
        while !request.ends_with(b"\r\n\r\n") {
            if tls.read_exact(&mut byte).is_err() {
                return false;
            }
            request.push(byte[0]);
            if request.len() > 8192 {
                return false;
            }
        }
        assert!(
            !String::from_utf8_lossy(&request)
                .to_ascii_lowercase()
                .contains("accept-encoding:")
        );
        assert!(String::from_utf8_lossy(&request).starts_with(&format!("{expected_method} ")));
        if let Some(expected_body) = expected_body {
            let content_length = String::from_utf8_lossy(&request)
                .lines()
                .find_map(|line| {
                    let (name, value) = line.split_once(':')?;
                    name.eq_ignore_ascii_case("content-length")
                        .then(|| value.trim().parse::<usize>().ok())
                        .flatten()
                })
                .unwrap();
            assert_eq!(content_length, expected_body.len());
            let mut body = vec![0; content_length];
            if tls.read_exact(&mut body).is_err() {
                return false;
            }
            assert_eq!(body, expected_body);
        }
        let body_start = response.windows(4).position(|w| w == b"\r\n\r\n").unwrap() + 4;
        if tls
            .write_all(&response[..body_start])
            .and_then(|()| tls.flush())
            .is_err()
        {
            return false;
        }
        // Delay only the body: timeout coverage must get past TLS and headers.
        thread::sleep(delay);
        let _ = tls.write_all(&response[body_start..]);
        let _ = tls.flush();
        true
    });
    (client, url, server)
}

#[test]
fn https_fixture_sends_post_json_body() {
    let _serial = serial();
    let (mut client, url, server) = fixture_with_request(
        b"HTTP/1.1 200 OK\r\nContent-Length: 11\r\nConnection: close\r\n\r\n{\"ok\":true}",
        Duration::ZERO,
        "POST",
        Some(b"{\"jsonrpc\":\"2.0\"}"),
    );
    let response = client.send(
        &HttpRequest {
            url,
            method: HttpMethod::Post,
            headers: BTreeMap::from([("content-type".into(), "application/json".into())]),
            body: Some(b"{\"jsonrpc\":\"2.0\"}".to_vec()),
            json_rpc_id: Some(1.into()),
            transport: Default::default(),
        },
        32,
        Duration::from_secs(10),
    );
    assert_eq!(response.unwrap().body, b"{\"ok\":true}");
    assert!(server.join().unwrap());
}
#[test]
fn https_fixture_reads_json_answers_redirects_unfollowed_and_rejects_oversized_streams() {
    let _serial = serial();
    for (response,max,expected) in [
        (&b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}"[..],8,None),
        (&b"HTTP/1.1 302 Found\r\nLocation: https://redirect-canary.invalid/\r\nContent-Length: 2\r\n\r\n{}"[..],8,None),
        (&b"HTTP/1.1 200 OK\r\nContent-Encoding: gzip\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}"[..],8,Some(ExecutionError::Response)),
        (&b"HTTP/1.1 200 OK\r\nContent-Encoding: identity\r\nContent-Encoding: gzip\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}"[..],8,Some(ExecutionError::Response)),
        (&b"HTTP/1.1 200 OK\r\nContent-Length: 9999\r\nConnection: close\r\n\r\n"[..],8,Some(ExecutionError::HttpResponseBudget { status: 200 })),
        (&b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n9\r\n123456789\r\n0\r\n\r\n"[..],8,Some(ExecutionError::HttpResponseBudget { status: 200 })),
        (&b"HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n123456789"[..],8,Some(ExecutionError::HttpResponseBudget { status: 200 })),
        (&b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 9999\r\nConnection: close\r\n\r\n"[..],8,Some(ExecutionError::HttpResponseBudget { status: 503 })),
        (&b"HTTP/1.1 503 Service Unavailable\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n9\r\n123456789\r\n0\r\n\r\n"[..],8,Some(ExecutionError::HttpResponseBudget { status: 503 })),
    ] {
        let (mut client,url,server)=fixture(response,Duration::ZERO);
        let result=client.send(&HttpRequest {url,method:HttpMethod::Get,headers:Default::default(),body:None,json_rpc_id:None,transport:Default::default()},max,Duration::from_secs(10));
        if let Some(error)=expected {assert_eq!(result.err(),Some(error));} else {assert_eq!(result.unwrap().body,b"{}");}
        assert!(server.join().unwrap());
    }
}
#[test]
fn https_timeout_stops_stalled_body_read() {
    // The client budget must comfortably cover TLS and headers under a
    // loaded test machine (a full workspace run took more than 6 s), while
    // the body stall stays well past it.
    let _serial = serial();
    let (mut client, url, server) = fixture(
        b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n{}",
        Duration::from_secs(30),
    );
    let result = client.send(
        &HttpRequest {
            url,
            method: HttpMethod::Get,
            headers: Default::default(),
            body: None,
            json_rpc_id: None,
            transport: Default::default(),
        },
        8,
        Duration::from_secs(15),
    );
    assert!(result.is_err());
    assert!(
        server.join().unwrap(),
        "server must send headers before the body stalls"
    );
}
#[test]
fn streaming_returns_at_the_headers_and_reads_the_body_lazily_within_its_bound() {
    let _serial = serial();
    // The body arrives 800 ms after the headers: a buffered read could not return first.
    let (mut client, url, server) = fixture(
        b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}",
        Duration::from_millis(800),
    );
    let request = HttpRequest {
        url,
        method: HttpMethod::Get,
        headers: Default::default(),
        body: None,
        json_rpc_id: None,
        transport: Default::default(),
    };
    assert!(client.streams_bodies());
    let response = client
        .send_streaming(&request, 8, Duration::from_secs(15))
        .unwrap();
    let returned = std::time::Instant::now();
    assert_eq!(response.status, 200);
    let mut body = Vec::new();
    { response.body }.read_to_end(&mut body).unwrap();
    assert_eq!(body, b"{}");
    assert!(
        returned.elapsed() >= Duration::from_millis(400),
        "the body was already read when the response was handed back"
    );
    assert!(server.join().unwrap());
}

#[test]
fn a_streamed_answer_other_than_2xx_keeps_its_status_whatever_its_encoding() {
    let _serial = serial();
    for (response, status, refused) in [
        (&b"HTTP/1.1 401 Unauthorized\r\nContent-Encoding: gzip\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}"[..], 401, false),
        (&b"HTTP/1.1 302 Found\r\nLocation: https://elsewhere.invalid/\r\nContent-Encoding: br\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}"[..], 302, false),
        // A body that would be read as the file still must not arrive encoded.
        (&b"HTTP/1.1 200 OK\r\nContent-Encoding: gzip\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}"[..], 200, true),
    ] {
        let (mut client, url, server) = fixture(response, Duration::ZERO);
        let request = HttpRequest {
            url,
            method: HttpMethod::Get,
            headers: Default::default(),
            body: None,
            json_rpc_id: None,
            transport: Default::default(),
        };
        let result = client.send_streaming(&request, 8, Duration::from_secs(15));
        if refused {
            assert_eq!(result.err(), Some(ExecutionError::Response), "status {status}");
        } else {
            assert_eq!(result.unwrap().status, status);
        }
        assert!(server.join().unwrap());
    }
}

#[test]
fn a_streamed_body_never_hands_out_more_than_the_bound_and_one_byte() {
    let _serial = serial();
    let (mut client, url, server) = fixture(
        b"HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n123456789ABCDEF",
        Duration::ZERO,
    );
    let request = HttpRequest {
        url,
        method: HttpMethod::Get,
        headers: Default::default(),
        body: None,
        json_rpc_id: None,
        transport: Default::default(),
    };
    let response = client
        .send_streaming(&request, 8, Duration::from_secs(15))
        .unwrap();
    let mut body = Vec::new();
    { response.body }.read_to_end(&mut body).unwrap();
    assert_eq!(body.len(), 9, "the overrun is visible and nothing more");
    assert!(server.join().unwrap());
    // A declared length over the bound is refused before any body is read, as `send` does.
    let (mut client, url, server) = fixture(
        b"HTTP/1.1 200 OK\r\nContent-Length: 9999\r\nConnection: close\r\n\r\n",
        Duration::ZERO,
    );
    let request = HttpRequest {
        url,
        method: HttpMethod::Get,
        headers: Default::default(),
        body: None,
        json_rpc_id: None,
        transport: Default::default(),
    };
    assert_eq!(
        client
            .send_streaming(&request, 8, Duration::from_secs(15))
            .err(),
        Some(ExecutionError::HttpResponseBudget { status: 200 })
    );
    assert!(server.join().unwrap());
}

#[test]
fn a_streamed_body_read_stops_at_the_request_timeout() {
    let _serial = serial();
    let (mut client, url, server) = fixture(
        b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n{}",
        Duration::from_secs(30),
    );
    let request = HttpRequest {
        url,
        method: HttpMethod::Get,
        headers: Default::default(),
        body: None,
        json_rpc_id: None,
        transport: Default::default(),
    };
    let response = client
        .send_streaming(&request, 8, Duration::from_secs(15))
        .unwrap();
    let started = std::time::Instant::now();
    let mut body = Vec::new();
    assert!({ response.body }.read_to_end(&mut body).is_err());
    assert!(started.elapsed() < Duration::from_secs(25));
    assert!(server.join().unwrap());
}

#[test]
fn response_headers_decode_utf8_and_skip_only_invalid_values() {
    use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
    let mut headers = HeaderMap::new();
    let name = |n: &str| HeaderName::from_bytes(n.as_bytes()).unwrap();
    headers.append(
        name("x-next"),
        HeaderValue::from_bytes("caf\u{e9}".as_bytes()).unwrap(),
    );
    headers.append(name("x-bad"), HeaderValue::from_bytes(b"\xff\xfe").unwrap());
    headers.append(
        name("link"),
        HeaderValue::from_static("<https://a.invalid/2>; rel=\"next\""),
    );
    headers.append(
        name("link"),
        HeaderValue::from_static("<https://a.invalid/9>; rel=\"last\""),
    );
    let decoded = response_headers(&headers);
    assert_eq!(decoded["x-next"], "caf\u{e9}");
    assert!(!decoded.contains_key("x-bad"));
    assert_eq!(
        decoded["link"],
        "<https://a.invalid/2>; rel=\"next\", <https://a.invalid/9>; rel=\"last\""
    );
}
#[test]
fn response_reader_bounds_even_without_content_length() {
    assert_eq!(bounded_read(&b"12345"[..], 4), Err(ExecutionError::Budget));
    assert_eq!(bounded_read(&b"1234"[..], 4).unwrap(), b"1234");
}
#[test]
fn unsafe_urls_fail_without_network() {
    let mut c = HttpsClient::new().unwrap();
    for url in [
        "http://example.invalid/",
        "https://user:password@example.invalid/",
        "https://example.invalid/#fragment",
    ] {
        assert!(
            c.send(
                &HttpRequest {
                    url: url.into(),
                    method: HttpMethod::Get,
                    headers: Default::default(),
                    body: None,
                    json_rpc_id: None,
                    transport: Default::default(),
                },
                100,
                Duration::from_secs(1)
            )
            .is_err()
        );
    }
}
#[test]
fn a_name_refused_at_resolution_is_unsafe_not_a_network_fault() {
    // Calls the client directly: `open` would refuse `localhost` by its name before resolving.
    let policies = client_policy::ClientPolicies::with_policy(
        None,
        EgressPolicy::strict(Vec::<String>::new()),
    )
    .unwrap();
    let client = policies
        .client(&runnel_core::execution::HttpTransportOptions::default())
        .unwrap();
    let error = client.get("https://localhost:1/").send().unwrap_err();
    assert_eq!(send_error(&error), ExecutionError::UnsafeRequest);
}

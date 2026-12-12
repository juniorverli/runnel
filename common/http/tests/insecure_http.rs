//! Plain `http://` is an explicit opt-in per host. Each fixture is a loopback server written
//! here, so no network is involved. The client reaches a host over HTTP only when its settings
//! list that host; the egress policy still decides which hosts may be reached; a redirect is never
//! followed; and an `https://` URL is never retried over HTTP.
use runnel_core::InsecureHttpHosts;
use runnel_core::execution::{ExecutionError, HttpMethod, HttpPort, HttpRequest, HttpResponse};
use runnel_http::{ClientSettings, EgressPolicy, HardenedOptions, HttpsClient};
use std::{
    io::{Read, Write},
    net::{TcpListener, TcpStream},
    thread,
    time::Duration,
};

const TIMEOUT: Duration = Duration::from_secs(10);

fn get(url: &str) -> HttpRequest {
    HttpRequest {
        url: url.into(),
        method: HttpMethod::Get,
        headers: [("authorization".to_owned(), "Bearer CANARY-TOKEN".to_owned())].into(),
        body: None,
        json_rpc_id: None,
        transport: Default::default(),
    }
}

fn send(client: &mut HttpsClient, url: &str) -> Result<HttpResponse, ExecutionError> {
    client.send(&get(url), 1024, TIMEOUT)
}

fn hosts(entries: &[&str]) -> InsecureHttpHosts {
    InsecureHttpHosts::parse(entries.iter().copied()).unwrap()
}

fn client(egress: EgressPolicy, listed: &[&str]) -> HttpsClient {
    HttpsClient::with_settings(ClientSettings::new(egress).insecure_http_hosts(hosts(listed)))
        .unwrap()
}

/// What the first bytes of a connection were, and its full request head when it was HTTP.
struct Seen {
    first_byte: u8,
    head: String,
}

/// A plain HTTP server that answers `connections` connections with `answer`, then stops.
fn serve(connections: usize, answer: &'static str) -> (u16, thread::JoinHandle<Vec<Seen>>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let handle = thread::spawn(move || {
        let mut seen = Vec::new();
        for _ in 0..connections {
            let (mut socket, _) = listener.accept().unwrap();
            socket
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            let mut head = Vec::new();
            let mut byte = [0];
            while !head.ends_with(b"\r\n\r\n") && head.len() < 8192 {
                if socket.read_exact(&mut byte).is_err() {
                    break;
                }
                head.push(byte[0]);
                // A TLS ClientHello is not an HTTP head: stop at the first record.
                if head[0] == 0x16 && head.len() >= 5 {
                    break;
                }
            }
            seen.push(Seen {
                first_byte: head.first().copied().unwrap_or(0),
                head: String::from_utf8_lossy(&head).into_owned(),
            });
            let _ = socket.write_all(answer.as_bytes());
            let _ = socket.flush();
        }
        seen
    });
    (port, handle)
}

const OK: &str = "HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}";

#[test]
fn plain_http_is_refused_for_an_unlisted_host_and_nothing_connects() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let port = listener.local_addr().unwrap().port();
    let url = format!("http://127.0.0.1:{port}/records");
    // No list, another host, and the same host on another port: all refused.
    for mut client in [
        HttpsClient::with_settings(ClientSettings::new(EgressPolicy::permissive())).unwrap(),
        client(EgressPolicy::permissive(), &["assets.example.internal"]),
        client(
            EgressPolicy::permissive(),
            &[&format!("127.0.0.1:{}", port.wrapping_add(1))],
        ),
    ] {
        assert_eq!(
            send(&mut client, &url).err(),
            Some(ExecutionError::InsecureHttpRefused)
        );
    }
    assert_eq!(
        listener.accept().err().map(|error| error.kind()),
        Some(std::io::ErrorKind::WouldBlock),
        "a refused request opens no connection"
    );
    // The default client never accepted plain HTTP.
    let mut default = HttpsClient::new().unwrap();
    assert!(send(&mut default, &url).is_err());
}

#[test]
fn plain_http_to_a_listed_host_is_sent_with_the_credentials_of_the_request() {
    let (port, server) = serve(1, OK);
    let mut client = client(EgressPolicy::permissive(), &[&format!("127.0.0.1:{port}")]);
    let response = send(&mut client, &format!("http://127.0.0.1:{port}/records")).unwrap();
    assert_eq!(
        (response.status, response.body.as_slice()),
        (200, &b"{}"[..])
    );
    let seen = server.join().unwrap();
    assert!(
        seen[0].head.starts_with("GET /records HTTP/1.1"),
        "{}",
        seen[0].head
    );
    // The authenticator's header is sent as written; the warning says so.
    assert!(
        seen[0]
            .head
            .to_ascii_lowercase()
            .contains("authorization: bearer canary-token")
    );
}

#[test]
fn a_worker_forked_from_the_client_keeps_the_list() {
    let (port, server) = serve(1, OK);
    let client = client(EgressPolicy::permissive(), &["127.0.0.1"]);
    let mut worker = client.fork_for_worker().expect("a worker handle");
    let ok = worker
        .send(&get(&format!("http://127.0.0.1:{port}/a")), 64, TIMEOUT)
        .unwrap();
    assert_eq!(ok.status, 200);
    server.join().unwrap();
    assert_eq!(
        worker
            .send(&get("http://other.internal/a"), 64, TIMEOUT)
            .err(),
        Some(ExecutionError::InsecureHttpRefused)
    );
}

#[test]
fn the_list_does_not_widen_which_hosts_the_egress_policy_lets_through() {
    let (port, server) = serve(1, OK);
    let url = format!("http://127.0.0.1:{port}/records");
    let entry = format!("127.0.0.1:{port}");
    // Listed for plain HTTP, but loopback is refused by the strict egress policy.
    let mut strict = client(EgressPolicy::strict(Vec::<String>::new()), &[&entry]);
    assert_eq!(
        send(&mut strict, &url).err(),
        Some(ExecutionError::UnsafeRequest)
    );
    // Named in egress_allow_hosts too, it is reached.
    let mut allowed = client(EgressPolicy::strict(["127.0.0.1".to_owned()]), &[&entry]);
    assert_eq!(send(&mut allowed, &url).unwrap().status, 200);
    server.join().unwrap();
    // Allowed by egress_allow_hosts but not listed for plain HTTP: still refused.
    let mut unlisted = client(EgressPolicy::strict(["127.0.0.1".to_owned()]), &[]);
    assert_eq!(
        send(&mut unlisted, &url).err(),
        Some(ExecutionError::InsecureHttpRefused)
    );
}

#[test]
fn a_redirect_is_an_answer_and_is_never_followed() {
    let (port, server) = serve(
        1,
        "HTTP/1.1 302 Found\r\nLocation: http://127.0.0.1:1/elsewhere\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
    );
    let mut client = client(EgressPolicy::permissive(), &["127.0.0.1"]);
    let response = send(&mut client, &format!("http://127.0.0.1:{port}/a")).unwrap();
    assert_eq!(response.status, 302);
    assert_eq!(
        server.join().unwrap().len(),
        1,
        "the Location was not requested"
    );
}

#[test]
fn an_https_url_is_never_retried_over_plain_http() {
    // The server speaks plain HTTP only. The TLS handshake fails; nothing falls back.
    let (port, server) = serve(3, OK);
    let mut client = client(EgressPolicy::permissive(), &["127.0.0.1"]);
    assert!(send(&mut client, &format!("https://127.0.0.1:{port}/records")).is_err());
    // Release the server's remaining accepts.
    for _ in 0..3 {
        let _ = TcpStream::connect(("127.0.0.1", port));
    }
    for seen in server.join().unwrap().iter().take(1) {
        assert_eq!(
            seen.first_byte, 0x16,
            "the first connection was a TLS handshake"
        );
        assert!(!seen.head.starts_with("GET "), "{}", seen.head);
    }
}

#[test]
fn destination_clients_stay_https_only_whatever_a_source_lists() {
    let (port, server) = serve(1, OK);
    // The source client may reach this host over HTTP...
    let mut source = client(EgressPolicy::permissive(), &["127.0.0.1"]);
    assert_eq!(
        send(&mut source, &format!("http://127.0.0.1:{port}/a"))
            .unwrap()
            .status,
        200
    );
    server.join().unwrap();
    // ...and a destination client, built by the one hardened builder with its default options,
    // refuses the same URL. No list reaches it: the list lives in the source client's settings.
    let destination = runnel_http::hardened_blocking_client(&HardenedOptions::https()).unwrap();
    assert!(destination.get("http://127.0.0.1:9/a").send().is_err());
}

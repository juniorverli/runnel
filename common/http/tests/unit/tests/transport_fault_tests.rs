//! What the HTTPS adapter hands the core for the faults a status table cannot show (matrix rows
//! H11, H14, H45 and H49): a redirect that is not followed, a destination the egress policy
//! refuses, a name that does not resolve, and a body that ends early. The core's own tests
//! (`runnel/core/tests/unit/execution/retry/status_table_tests.rs`) script the errors this adapter returns and prove what
//! each one does to a run.
use super::*;

pub(super) fn get(url: String) -> HttpRequest {
    HttpRequest {
        url,
        method: HttpMethod::Get,
        headers: BTreeMap::from([("authorization".into(), "Bearer canary".into())]),
        body: None,
        json_rpc_id: None,
        transport: Default::default(),
    }
}

#[test]
fn h49_a_body_shorter_than_its_declared_length_is_a_transport_failure() {
    let _serial = serial();
    let response: &[u8] =
        b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\nConnection: close\r\n\r\n0123456789";
    let (mut client, url, server) = fixture(response, Duration::ZERO);
    assert_eq!(
        client.send(&get(url), 1024, Duration::from_secs(15)).err(),
        Some(ExecutionError::Http)
    );
    assert!(server.join().unwrap());
    // Streamed: the headers arrive, and reading the body reports the break.
    let (mut client, url, server) = fixture(response, Duration::ZERO);
    let streamed = client
        .send_streaming(&get(url), 1024, Duration::from_secs(15))
        .unwrap();
    assert_eq!(streamed.status, 200);
    let mut body = Vec::new();
    assert!({ streamed.body }.read_to_end(&mut body).is_err());
    assert!(server.join().unwrap());
}

#[test]
fn h11_303_307_and_308_arrive_as_answers_and_the_location_is_not_followed() {
    let _serial = serial();
    for (line, status) in [
        ("303 See Other", 303),
        ("307 Temporary Redirect", 307),
        ("308 Permanent Redirect", 308),
    ] {
        // Following would send the credential to a loopback address; the answer is returned as it is.
        let response: &'static [u8] = Box::leak(
            format!(
                "HTTP/1.1 {line}\r\nLocation: https://127.0.0.1:9/admin\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
            )
            .into_bytes()
            .into_boxed_slice(),
        );
        let (mut client, url, server) = fixture(response, Duration::ZERO);
        let answer = client.send(&get(url), 64, Duration::from_secs(15)).unwrap();
        assert_eq!(answer.status, status);
        assert_eq!(answer.headers["location"], "https://127.0.0.1:9/admin");
        assert!(answer.body.is_empty());
        assert!(server.join().unwrap());
    }
}

#[test]
fn h14_the_egress_policy_refuses_loopback_private_and_metadata_destinations_before_connecting() {
    // A redirect target is never requested, and a request named for one of these never leaves.
    let mut client = HttpsClient::new().unwrap();
    for url in [
        "https://127.0.0.1:9/admin",
        "https://localhost:9/admin",
        "https://[::1]:9/admin",
        "https://10.0.0.5/internal",
        "https://192.168.1.10/internal",
        "https://169.254.169.254/latest/meta-data",
    ] {
        assert_eq!(
            client
                .send(&get(url.into()), 64, Duration::from_secs(5))
                .err(),
            Some(ExecutionError::UnsafeRequest),
            "{url}"
        );
    }
}

#[test]
fn h45_a_name_that_does_not_resolve_is_a_transport_failure_not_an_egress_refusal() {
    // `.invalid` is reserved by RFC 6761 and never resolves.
    let mut client = HttpsClient::new().unwrap();
    assert_eq!(
        client
            .send(
                &get("https://does-not-exist.invalid/records".into()),
                64,
                Duration::from_secs(15)
            )
            .err(),
        Some(ExecutionError::Http)
    );
}

#[test]
fn a_name_that_does_not_resolve_leaves_the_closed_cause_dns_beside_the_failure() {
    let mut client = HttpsClient::new().unwrap();
    let _ = runnel_core::execution::take_transport_cause();
    assert_eq!(
        client
            .send(
                &get("https://does-not-exist.invalid/records".into()),
                64,
                Duration::from_secs(15)
            )
            .err(),
        Some(ExecutionError::Http)
    );
    assert_eq!(
        runnel_core::execution::take_transport_cause(),
        Some(runnel_core::execution::TransportCause::Dns)
    );
    assert_eq!(
        runnel_core::execution::take_transport_cause(),
        None,
        "reading the cause forgets it"
    );
}

#[test]
fn h65_a_response_that_breaks_the_http_protocol_is_a_transport_failure() {
    let _serial = serial();
    // A header line with no colon, a status line that is not HTTP, an invalid status code, and a
    // header name with a space: each is a parse error in the client, which reports no answer.
    for (case, response) in [
        (
            "header without a colon",
            &b"HTTP/1.1 200 OK\r\nBroken header line\r\nContent-Length: 2\r\n\r\n{}"[..],
        ),
        ("not HTTP", &b"SSH-2.0-OpenSSH_9.6\r\n\r\n"[..]),
        (
            "invalid status code",
            &b"HTTP/1.1 20 OK\r\nContent-Length: 2\r\n\r\n{}"[..],
        ),
        (
            "space in a header name",
            &b"HTTP/1.1 200 OK\r\nBad Name: x\r\nContent-Length: 2\r\n\r\n{}"[..],
        ),
    ] {
        let (mut client, url, server) = fixture(response, Duration::ZERO);
        assert_eq!(
            client.send(&get(url), 64, Duration::from_secs(15)).err(),
            Some(ExecutionError::Http),
            "{case}"
        );
        let _ = server.join();
    }
}

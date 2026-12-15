//! A failing store: the part of a multipart upload is refused and so is the abort that follows.
//! The write fails as it always did; the abort that could not clean up is said once, with its step
//! and the class of the answer, and nothing the store or the caller named leaves in the event.
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::thread;
use std::time::Duration;

use runnel_core::object_failure::capture;
use runnel_object_store::StorageClient;
use runnel_s3_client::S3StorageClient;

/// One byte above the client's 8 MiB multipart threshold, so `put` takes the multipart upload path.
const ABOVE_MULTIPART_THRESHOLD: usize = 8 * 1024 * 1024 + 1;
const SECRET_OBJECT: &str = "secret-object-name/part.bin";
const SECRET_UPLOAD_ID: &str = "secret-upload-id";

/// Reads one request: its head, then the body its `Content-Length` announces.
fn read_request(stream: &mut TcpStream) -> Option<String> {
    let mut head = Vec::new();
    let mut byte = [0u8; 1];
    while !head.ends_with(b"\r\n\r\n") {
        if stream.read(&mut byte).ok()? == 0 {
            return None;
        }
        head.push(byte[0]);
    }
    let head = String::from_utf8_lossy(&head).into_owned();
    let length = head
        .lines()
        .find_map(|line| {
            let (name, value) = line.split_once(':')?;
            name.eq_ignore_ascii_case("content-length")
                .then(|| value.trim().parse::<usize>().ok())
                .flatten()
        })
        .unwrap_or(0);
    let mut remaining = length;
    let mut block = vec![0u8; 64 * 1024];
    while remaining > 0 {
        let want = remaining.min(block.len());
        let read = stream.read(&mut block[..want]).ok()?;
        if read == 0 {
            break;
        }
        remaining -= read;
    }
    Some(head)
}

fn answer(stream: &mut TcpStream, status: &str, body: &str) {
    let _ = write!(
        stream,
        "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
}

/// A store that opens an upload, refuses its first part with 500 and refuses the abort with 403.
fn serve_failing_store() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").expect("a loopback port");
    let endpoint = format!("http://{}", listener.local_addr().expect("its address"));
    thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { return };
            let Some(head) = read_request(&mut stream) else {
                continue;
            };
            let request_line = head.lines().next().unwrap_or_default().to_owned();
            if request_line.starts_with("POST") && request_line.contains("uploads") {
                answer(
                    &mut stream,
                    "200 OK",
                    &format!(
                        "<InitiateMultipartUploadResult><UploadId>{SECRET_UPLOAD_ID}</UploadId></InitiateMultipartUploadResult>"
                    ),
                );
            } else if request_line.starts_with("PUT") {
                answer(
                    &mut stream,
                    "500 Internal Server Error",
                    "<Error><Code>InternalError</Code><Message>secret-store-text</Message></Error>",
                );
            } else if request_line.starts_with("DELETE") {
                answer(
                    &mut stream,
                    "403 Forbidden",
                    "<Error><Code>AccessDenied</Code><Message>secret-store-text</Message></Error>",
                );
            } else {
                answer(&mut stream, "400 Bad Request", "");
            }
        }
    });
    endpoint
}

#[test]
fn an_abort_that_fails_is_said_with_its_step_and_class_and_no_text() {
    let endpoint = serve_failing_store();
    let mut client = S3StorageClient::loopback(&endpoint).expect("loopback S3 client");
    let payload = vec![7u8; ABOVE_MULTIPART_THRESHOLD];
    let (result, events) = capture(|| {
        client.put(
            "secret-bucket-name",
            SECRET_OBJECT,
            payload,
            Duration::from_secs(30),
        )
    });
    assert!(result.is_err(), "the refused part fails the write");
    assert_eq!(events.len(), 1, "{events:?}");
    let event = &events[0];
    assert_eq!(event["severity"], "WARNING");
    assert_eq!(event["message"], "runnel_destination_cleanup_failed");
    assert_eq!(event["component"], "s3");
    assert_eq!(event["step"], "multipart_abort");
    assert_eq!(event["reason"], "forbidden");
    let line = event.to_string();
    for text in [
        "secret-bucket-name",
        "secret-object-name",
        SECRET_UPLOAD_ID,
        "secret-store-text",
        "AccessDenied",
        "127.0.0.1",
    ] {
        assert!(!line.contains(text), "{line}");
    }
}

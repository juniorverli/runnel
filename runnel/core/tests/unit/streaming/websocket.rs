//! Unit tests for the RFC 6455 WebSocket handshake, framing, control frames, and feed.
use crate::execution::{HttpMethod, HttpRequest, HttpTransportOptions};
use crate::streaming::websocket::{accept_for_key, handshake};
use crate::streaming::{
    EventDecoder, FeedError, FeedLink, FeedPoll, OnClose, OpenedStream, OpenedWebSocket,
    PositionSource, RecordFeed, WebSocketFeed,
};
use serde_json::json;
use std::{
    collections::{BTreeMap, VecDeque},
    io::{Read, Write},
    sync::{
        Arc, Mutex,
        mpsc::{Receiver, Sender, channel},
    },
    time::Duration,
};

/// In-memory duplex stream for testing WebSocket framing and control replies without sockets.
struct Duplex {
    rx: Receiver<Vec<u8>>,
    buf: VecDeque<u8>,
    tx: Sender<Vec<u8>>,
}

impl Read for Duplex {
    fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
        if self.buf.is_empty() {
            match self.rx.recv_timeout(Duration::from_millis(200)) {
                Ok(bytes) => self.buf.extend(bytes),
                Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::TimedOut,
                        "duplex read timeout",
                    ));
                }
                Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => return Ok(0),
            }
        }
        let mut n = 0;
        while n < out.len() {
            let Some(byte) = self.buf.pop_front() else {
                break;
            };
            out[n] = byte;
            n += 1;
        }
        Ok(n)
    }
}

impl Write for Duplex {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.tx
            .send(bytes.to_vec())
            .map_err(|_| std::io::Error::new(std::io::ErrorKind::BrokenPipe, "closed"))?;
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn duplex_pair() -> (Duplex, Duplex) {
    let (a_tx, b_rx) = channel();
    let (b_tx, a_rx) = channel();
    (
        Duplex {
            rx: a_rx,
            buf: VecDeque::new(),
            tx: a_tx,
        },
        Duplex {
            rx: b_rx,
            buf: VecDeque::new(),
            tx: b_tx,
        },
    )
}

fn server_frame(fin: bool, opcode: u8, payload: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    out.push((if fin { 0x80 } else { 0x00 }) | (opcode & 0x0F));
    let len = payload.len();
    if len <= 125 {
        out.push(len as u8);
    } else if len <= u16::MAX as usize {
        out.push(126);
        out.extend_from_slice(&(len as u16).to_be_bytes());
    } else {
        out.push(127);
        out.extend_from_slice(&(len as u64).to_be_bytes());
    }
    out.extend_from_slice(payload);
    out
}

struct WsLink {
    opens: Vec<Option<String>>,
    streams: VecDeque<Result<OpenedWebSocket, FeedError>>,
}

impl FeedLink for WsLink {
    fn open_http(&mut self, _: Option<&str>) -> Result<OpenedStream, FeedError> {
        unreachable!()
    }
    fn open_websocket(&mut self, from: Option<&str>) -> Result<OpenedWebSocket, FeedError> {
        self.opens.push(from.map(str::to_owned));
        self.streams.pop_front().unwrap()
    }
}

fn feed(on_close: OnClose, max_event_bytes: usize) -> WebSocketFeed {
    WebSocketFeed::new(
        EventDecoder::new(
            vec!["items".into()],
            PositionSource::Field(vec!["seq".into()]),
            Vec::new(),
        ),
        Duration::from_secs(30),
        max_event_bytes,
        on_close,
    )
}

#[test]
fn rfc_6455_accept_matches_the_specification_test_vector() {
    assert_eq!(
        accept_for_key("dGhlIHNhbXBsZSBub25jZQ=="),
        "s3pPLMBiTxaQ9kYGzzhZRbK+xOo="
    );
}

#[test]
fn upgrade_handshake_validates_accept_and_preserves_leftover_frame_bytes() {
    let (mut client, mut server) = duplex_pair();
    let seen_headers = Arc::new(Mutex::new(String::new()));
    let captured = Arc::clone(&seen_headers);
    let server_thread = std::thread::spawn(move || {
        let mut req = Vec::new();
        let mut buf = [0u8; 512];
        while !req.windows(4).any(|w| w == b"\r\n\r\n") {
            let n = server.read(&mut buf).unwrap();
            req.extend_from_slice(&buf[..n]);
        }
        let text = String::from_utf8(req).unwrap();
        let key = text
            .lines()
            .find_map(|line| {
                let (k, v) = line.split_once(':')?;
                k.eq_ignore_ascii_case("sec-websocket-key")
                    .then(|| v.trim().to_owned())
            })
            .unwrap();
        *captured.lock().unwrap() = text;
        let accept = accept_for_key(&key);
        let mut response = format!(
            "HTTP/1.1 101 Switching Protocols\r\n\
             Upgrade: websocket\r\n\
             Connection: Upgrade\r\n\
             Sec-WebSocket-Accept: {accept}\r\n\r\n"
        )
        .into_bytes();
        response.extend_from_slice(&server_frame(true, 0x1, b"hello"));
        server.write_all(&response).unwrap();
    });
    let mut headers = BTreeMap::new();
    headers.insert("Authorization".into(), "Bearer tok".into());
    let request = HttpRequest {
        url: "https://events.example.com/v1/ws?after=7".into(),
        method: HttpMethod::Get,
        headers,
        body: None,
        json_rpc_id: None,
        transport: HttpTransportOptions::default(),
    };
    let leftover = handshake(&mut client, &request, Duration::from_secs(5)).unwrap();
    server_thread.join().unwrap();
    assert_eq!(leftover, server_frame(true, 0x1, b"hello"));
    let req_text = seen_headers.lock().unwrap();
    assert!(req_text.starts_with("GET /v1/ws?after=7 HTTP/1.1\r\n"));
    assert!(req_text.contains("Authorization: Bearer tok\r\n"));
}

#[test]
fn upgrade_handshake_refuses_bad_accept_and_treats_503_as_disconnect() {
    let (mut client, mut server) = duplex_pair();
    let t = std::thread::spawn(move || {
        let mut buf = [0u8; 512];
        let _ = server.read(&mut buf);
        server
            .write_all(
                b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: wrong\r\n\r\n",
            )
            .unwrap();
    });
    let request = HttpRequest {
        url: "https://events.example.com/ws".into(),
        method: HttpMethod::Get,
        headers: BTreeMap::new(),
        body: None,
        json_rpc_id: None,
        transport: HttpTransportOptions::default(),
    };
    assert_eq!(
        handshake(&mut client, &request, Duration::from_secs(5)),
        Err(FeedError::Refused)
    );
    t.join().unwrap();

    let (mut client, mut server) = duplex_pair();
    let t = std::thread::spawn(move || {
        let mut buf = [0u8; 512];
        let _ = server.read(&mut buf);
        server
            .write_all(b"HTTP/1.1 503 Unavailable\r\nContent-Length: 0\r\n\r\n")
            .unwrap();
    });
    assert_eq!(
        handshake(&mut client, &request, Duration::from_secs(5)),
        Err(FeedError::Disconnected)
    );
    t.join().unwrap();
}

#[test]
fn websocket_feed_reassembles_fragments_answers_pings_and_handles_close() {
    let (client, mut server) = duplex_pair();
    let mut link = WsLink {
        opens: Vec::new(),
        streams: VecDeque::from([Ok(OpenedWebSocket {
            stream: Box::new(client),
            leftover: Vec::new(),
        })]),
    };
    let mut ws = feed(OnClose::Finish, 4096);
    ws.connect(Some("4"), &mut link).unwrap();
    assert_eq!(link.opens, [Some("4".into())]);

    // Send a fragmented JSON message with an interleaved Ping frame (RFC 6455 §5.4).
    let part1 = b"{\"seq\": 5, ";
    let part2 = b"\"items\": [{\"a\": 1}]}";
    server.write_all(&server_frame(false, 0x1, part1)).unwrap();
    server.write_all(&server_frame(true, 0x9, b"hb")).unwrap();
    server.write_all(&server_frame(true, 0x0, part2)).unwrap();

    let FeedPoll::Item(item) = ws.poll(Duration::from_secs(5)).unwrap() else {
        panic!("expected decoded websocket item");
    };
    assert_eq!(item.position.as_deref(), Some("5"));
    assert_eq!(item.records, [json!({"a": 1})]);

    // Verify the feed sent a masked Pong (0x8A) with payload "hb".
    let mut reply = [0u8; 8];
    server.read_exact(&mut reply).unwrap();
    assert_eq!(reply[0], 0x8A);
    assert_eq!(reply[1], 0x82);
    let mask = &reply[2..6];
    let unmasked: Vec<u8> = reply[6..8]
        .iter()
        .enumerate()
        .map(|(i, b)| b ^ mask[i & 3])
        .collect();
    assert_eq!(unmasked, b"hb");

    // Server sends Close -> feed finishes cleanly when on_close is Finish.
    server.write_all(&server_frame(true, 0x8, &[])).unwrap();
    assert_eq!(ws.poll(Duration::from_secs(5)), Ok(FeedPoll::End));
}

#[test]
fn websocket_feed_refuses_oversized_frame_and_masked_server_frame() {
    let (client, mut server) = duplex_pair();
    let mut link = WsLink {
        opens: Vec::new(),
        streams: VecDeque::from([Ok(OpenedWebSocket {
            stream: Box::new(client),
            leftover: Vec::new(),
        })]),
    };
    let mut ws = feed(OnClose::Reconnect, 32);
    ws.connect(None, &mut link).unwrap();
    let big = format!(r#"{{"seq": 1, "pad": "{}"}}"#, "x".repeat(64));
    server
        .write_all(&server_frame(true, 0x1, big.as_bytes()))
        .unwrap();
    assert_eq!(
        ws.poll(Duration::from_secs(5)),
        Err(FeedError::EventTooLarge)
    );

    // A masked server frame violates RFC 6455 §5.1 and is refused as malformed.
    let (client, mut server) = duplex_pair();
    link.streams.push_back(Ok(OpenedWebSocket {
        stream: Box::new(client),
        leftover: Vec::new(),
    }));
    let mut ws = feed(OnClose::Reconnect, 4096);
    ws.connect(None, &mut link).unwrap();
    server
        .write_all(&[0x81, 0x82, 1, 2, 3, 4, b'{' ^ 1, b'}' ^ 2])
        .unwrap();
    assert_eq!(ws.poll(Duration::from_secs(5)), Err(FeedError::Malformed));
}

#[test]
fn a_401_at_the_handshake_is_reported_so_the_host_can_refresh_and_a_403_is_refused() {
    let request = HttpRequest {
        url: "https://events.example.com/ws".into(),
        method: HttpMethod::Get,
        headers: BTreeMap::new(),
        body: None,
        json_rpc_id: None,
        transport: HttpTransportOptions::default(),
    };
    for (answer, expected) in [
        ("401 Unauthorized", FeedError::Unauthorized),
        ("403 Forbidden", FeedError::Refused),
    ] {
        let (mut client, mut server) = duplex_pair();
        let t = std::thread::spawn(move || {
            let mut buf = [0u8; 512];
            let _ = server.read(&mut buf);
            server
                .write_all(format!("HTTP/1.1 {answer}\r\nContent-Length: 0\r\n\r\n").as_bytes())
                .unwrap();
        });
        assert_eq!(
            handshake(&mut client, &request, Duration::from_secs(5)),
            Err(expected)
        );
        t.join().unwrap();
    }
}

#[test]
fn a_close_frame_the_server_sent_is_a_clean_reconnect_when_the_manifest_reconnects() {
    let (client, mut server) = duplex_pair();
    let mut link = WsLink {
        opens: Vec::new(),
        streams: VecDeque::from([Ok(OpenedWebSocket {
            stream: Box::new(client),
            leftover: Vec::new(),
        })]),
    };
    let mut ws = feed(OnClose::Reconnect, 4096);
    ws.connect(None, &mut link).unwrap();
    server.write_all(&server_frame(true, 0x8, &[])).unwrap();
    assert_eq!(ws.poll(Duration::from_secs(5)), Err(FeedError::Reconnect));
}

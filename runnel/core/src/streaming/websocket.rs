//! WebSocket messages (RFC 6455): the HTTP/1.1 Upgrade handshake, frame reader/writer, and feed.
//!
//! A WebSocket stream opens over the host's socket transport (`HttpPort::open_socket`), which
//! enforces the same scheme (`insecure_http_hosts`), egress (`allow_hosts` + resolved-address
//! filtering), trust-root, and client-certificate rules as every HTTP request. After the HTTP/1.1
//! `101 Switching Protocols` handshake verifies `Sec-WebSocket-Accept`, one reader thread decodes
//! RFC 6455 frames and hands complete messages through a small bounded queue:
//!
//! * text (`0x1`) and binary (`0x2`) messages, including fragmented continuation frames (`0x0`),
//!   are reassembled up to `max_event_bytes` (checked before allocating) and decoded as JSON;
//! * server `Ping` frames (`0x9`) are answered with a masked `Pong` (`0xA`) carrying the same
//!   payload and count as connection activity for the idle timeout;
//! * server `Close` frames (`0x8`) receive a best-effort masked `Close` reply and end the
//!   connection cleanly (reconnecting or finishing according to `on_close`);
//! * server frames with non-zero reserved bits, client-masking, or invalid control-frame shapes
//!   are refused;
//! * when the bounded queue is full, the reader stops reading from the socket so TCP backpressure
//!   slows the sender.
//!
//! WebSocket messages carry no wire-level event id, so the resumption position is always a field
//! of each message's JSON (`PositionSource::Field`), sent on reconnect as the configured header or
//! query parameter in the Upgrade request.
use super::connection::{Closed, IdleClock, QUEUE_CHUNKS};
use super::decoder::EventDecoder;
use super::feed::{FeedError, FeedLink, FeedPoll, OpenedWebSocket, RecordFeed};
use super::settings::OnClose;
use crate::execution::{BidirectionalStream, HttpRequest};
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use std::{
    collections::BTreeMap,
    io::{ErrorKind, Read, Write},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
        mpsc::{Receiver, RecvTimeoutError, SyncSender, sync_channel},
    },
    time::{Duration, Instant},
};

/// RFC 6455 §1.3 WebSocket handshake GUID.
const WS_GUID: &str = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";
/// Maximum size of the HTTP/1.1 Upgrade response head.
const MAX_HANDSHAKE_HEAD_BYTES: usize = 16 * 1024;
/// Maximum payload length of an RFC 6455 control frame (§5.5).
const MAX_CONTROL_PAYLOAD: usize = 125;

const OP_CONT: u8 = 0x0;
const OP_TEXT: u8 = 0x1;
const OP_BINARY: u8 = 0x2;
const OP_CLOSE: u8 = 0x8;
const OP_PING: u8 = 0x9;
const OP_PONG: u8 = 0xA;

/// Pure-Rust SHA-1 (FIPS 180-4 / RFC 3174), used only for the RFC 6455 §1.3
/// `Sec-WebSocket-Accept` handshake check.
pub(crate) fn sha1(input: &[u8]) -> [u8; 20] {
    let mut h: [u32; 5] = [0x67452301, 0xEFCDAB89, 0x98BADCFE, 0x10325476, 0xC3D2E1F0];
    let bit_len = (input.len() as u64).wrapping_mul(8);
    let mut msg = input.to_vec();
    msg.push(0x80);
    while msg.len() % 64 != 56 {
        msg.push(0);
    }
    msg.extend_from_slice(&bit_len.to_be_bytes());
    for chunk in msg.as_chunks::<64>().0 {
        let mut w = [0u32; 80];
        for (i, word) in chunk.as_chunks::<4>().0.iter().enumerate() {
            w[i] = u32::from_be_bytes(*word);
        }
        for i in 16..80 {
            w[i] = (w[i - 3] ^ w[i - 8] ^ w[i - 14] ^ w[i - 16]).rotate_left(1);
        }
        let [mut a, mut b, mut c, mut d, mut e] = h;
        for (i, &word) in w.iter().enumerate() {
            let (f, k) = match i {
                0..=19 => ((b & c) | ((!b) & d), 0x5A827999u32),
                20..=39 => (b ^ c ^ d, 0x6ED9EBA1u32),
                40..=59 => ((b & c) | (b & d) | (c & d), 0x8F1BBCDCu32),
                _ => (b ^ c ^ d, 0xCA62C1D6u32),
            };
            let temp = a
                .rotate_left(5)
                .wrapping_add(f)
                .wrapping_add(e)
                .wrapping_add(k)
                .wrapping_add(word);
            e = d;
            d = c;
            c = b.rotate_left(30);
            b = a;
            a = temp;
        }
        h[0] = h[0].wrapping_add(a);
        h[1] = h[1].wrapping_add(b);
        h[2] = h[2].wrapping_add(c);
        h[3] = h[3].wrapping_add(d);
        h[4] = h[4].wrapping_add(e);
    }
    let mut out = [0u8; 20];
    for (i, word) in h.iter().enumerate() {
        out[i * 4..(i + 1) * 4].copy_from_slice(&word.to_be_bytes());
    }
    out
}

/// Compute the expected `Sec-WebSocket-Accept` header value for `key` (RFC 6455 §1.3).
pub(crate) fn accept_for_key(key: &str) -> String {
    let mut buf = Vec::with_capacity(key.len() + WS_GUID.len());
    buf.extend_from_slice(key.as_bytes());
    buf.extend_from_slice(WS_GUID.as_bytes());
    STANDARD.encode(sha1(&buf))
}

/// Perform the HTTP/1.1 WebSocket Upgrade handshake over `stream` for `request`, returning any
/// unread bytes that followed `\r\n\r\n`.
pub(crate) fn handshake(
    stream: &mut dyn BidirectionalStream,
    request: &HttpRequest,
    timeout: Duration,
) -> Result<Vec<u8>, FeedError> {
    let deadline = Instant::now() + timeout;
    let url = url::Url::parse(&request.url).map_err(|_| FeedError::Refused)?;
    let host = url.host_str().ok_or(FeedError::Refused)?;
    let host_header = match url.port() {
        Some(port) => format!("{host}:{port}"),
        None => host.to_owned(),
    };
    let mut target = url.path().to_owned();
    if target.is_empty() {
        target.push('/');
    }
    if let Some(query) = url.query() {
        target.push('?');
        target.push_str(query);
    }
    let key = STANDARD.encode(uuid::Uuid::new_v4().as_bytes());
    let mut head = format!(
        "GET {target} HTTP/1.1\r\n\
         Host: {host_header}\r\n\
         Upgrade: websocket\r\n\
         Connection: Upgrade\r\n\
         Sec-WebSocket-Key: {key}\r\n\
         Sec-WebSocket-Version: 13\r\n"
    );
    for (name, value) in &request.headers {
        let lower = name.to_ascii_lowercase();
        if matches!(
            lower.as_str(),
            "host" | "upgrade" | "connection" | "sec-websocket-key" | "sec-websocket-version"
        ) {
            continue;
        }
        if name.contains(['\r', '\n']) || value.contains(['\r', '\n']) {
            return Err(FeedError::Refused);
        }
        head.push_str(name);
        head.push_str(": ");
        head.push_str(value);
        head.push_str("\r\n");
    }
    head.push_str("\r\n");
    write_all_until(stream, head.as_bytes(), deadline).map_err(|_| FeedError::Disconnected)?;
    flush_until(stream, deadline).map_err(|_| FeedError::Disconnected)?;

    let mut raw = Vec::new();
    let mut buf = [0u8; 1024];
    let end = loop {
        if let Some(pos) = raw.windows(4).position(|window| window == b"\r\n\r\n") {
            break pos + 4;
        }
        if raw.len() >= MAX_HANDSHAKE_HEAD_BYTES {
            return Err(FeedError::Refused);
        }
        if Instant::now() >= deadline {
            return Err(FeedError::Disconnected);
        }
        match stream.read(&mut buf) {
            Ok(0) => return Err(FeedError::Disconnected),
            Ok(n) => raw.extend_from_slice(&buf[..n]),
            Err(error)
                if matches!(
                    error.kind(),
                    ErrorKind::WouldBlock | ErrorKind::TimedOut | ErrorKind::Interrupted
                ) => {}
            Err(_) => return Err(FeedError::Disconnected),
        }
    };
    let leftover = raw.split_off(end);
    let head_text = std::str::from_utf8(&raw).map_err(|_| FeedError::Refused)?;
    let mut lines = head_text.split("\r\n");
    let status_line = lines.next().ok_or(FeedError::Refused)?;
    let status: u16 = status_line
        .split_whitespace()
        .nth(1)
        .and_then(|code| code.parse().ok())
        .ok_or(FeedError::Refused)?;
    if status == 429 || (500..=599).contains(&status) {
        return Err(FeedError::Disconnected);
    }
    if status == 401 {
        return Err(FeedError::Unauthorized);
    }
    if status != 101 {
        return Err(FeedError::Refused);
    }
    let mut headers: BTreeMap<String, String> = BTreeMap::new();
    for line in lines {
        if line.is_empty() {
            break;
        }
        let (name, value) = line.split_once(':').ok_or(FeedError::Refused)?;
        let key = name.trim().to_ascii_lowercase();
        let value = value.trim().to_owned();
        headers
            .entry(key)
            .and_modify(|existing| {
                existing.push_str(", ");
                existing.push_str(&value);
            })
            .or_insert(value);
    }
    let upgrade_ok = headers
        .get("upgrade")
        .is_some_and(|value| value.eq_ignore_ascii_case("websocket"));
    let connection_ok = headers.get("connection").is_some_and(|value| {
        value
            .split(',')
            .any(|token| token.trim().eq_ignore_ascii_case("upgrade"))
    });
    let expected = accept_for_key(&key);
    let accept_ok = headers
        .get("sec-websocket-accept")
        .is_some_and(|value| value == &expected);
    if !upgrade_ok || !connection_ok || !accept_ok {
        return Err(FeedError::Refused);
    }
    Ok(leftover)
}

fn write_all_until(
    stream: &mut dyn Write,
    mut bytes: &[u8],
    deadline: Instant,
) -> std::io::Result<()> {
    while !bytes.is_empty() {
        if Instant::now() >= deadline {
            return Err(std::io::Error::new(ErrorKind::TimedOut, "write timed out"));
        }
        match stream.write(bytes) {
            Ok(0) => {
                return Err(std::io::Error::new(
                    ErrorKind::WriteZero,
                    "write returned zero",
                ));
            }
            Ok(n) => bytes = &bytes[n..],
            Err(error)
                if matches!(
                    error.kind(),
                    ErrorKind::WouldBlock | ErrorKind::TimedOut | ErrorKind::Interrupted
                ) => {}
            Err(error) => return Err(error),
        }
    }
    Ok(())
}

fn flush_until(stream: &mut dyn Write, deadline: Instant) -> std::io::Result<()> {
    loop {
        if Instant::now() >= deadline {
            return Err(std::io::Error::new(ErrorKind::TimedOut, "flush timed out"));
        }
        match stream.flush() {
            Ok(()) => return Ok(()),
            Err(error)
                if matches!(
                    error.kind(),
                    ErrorKind::WouldBlock | ErrorKind::TimedOut | ErrorKind::Interrupted
                ) => {}
            Err(error) => return Err(error),
        }
    }
}

/// Write a single masked client-to-server RFC 6455 frame (`FIN = 1`, `MASK = 1`).
pub(crate) fn write_client_frame(
    stream: &mut dyn Write,
    opcode: u8,
    payload: &[u8],
) -> std::io::Result<()> {
    let mut frame = Vec::with_capacity(14 + payload.len());
    frame.push(0x80 | (opcode & 0x0F));
    let len = payload.len();
    if len <= 125 {
        frame.push(0x80 | (len as u8));
    } else if len <= u16::MAX as usize {
        frame.push(0x80 | 126);
        frame.extend_from_slice(&(len as u16).to_be_bytes());
    } else {
        frame.push(0x80 | 127);
        frame.extend_from_slice(&(len as u64).to_be_bytes());
    }
    let mask = *uuid::Uuid::new_v4().as_bytes();
    let mask = [mask[0], mask[1], mask[2], mask[3]];
    frame.extend_from_slice(&mask);
    frame.extend(
        payload
            .iter()
            .enumerate()
            .map(|(i, byte)| byte ^ mask[i & 3]),
    );
    stream.write_all(&frame)?;
    stream.flush()
}

struct Frame {
    fin: bool,
    opcode: u8,
    payload: Vec<u8>,
}

struct FrameReader {
    stream: Box<dyn BidirectionalStream>,
    buf: Vec<u8>,
    pos: usize,
}

impl FrameReader {
    fn new(stream: Box<dyn BidirectionalStream>, leftover: Vec<u8>) -> Self {
        Self {
            stream,
            buf: leftover,
            pos: 0,
        }
    }

    /// Read exactly `len` bytes, checking `stop` on read timeouts so shutdown does not hang.
    fn read_exact_stoppable(
        &mut self,
        len: usize,
        stop: &AtomicBool,
    ) -> Result<Vec<u8>, ReadOutcome> {
        let mut out = Vec::with_capacity(len);
        while out.len() < len {
            let avail = self.buf.len() - self.pos;
            if avail > 0 {
                let take = avail.min(len - out.len());
                out.extend_from_slice(&self.buf[self.pos..self.pos + take]);
                self.pos += take;
                if self.pos == self.buf.len() {
                    self.buf.clear();
                    self.pos = 0;
                }
                continue;
            }
            if stop.load(Ordering::SeqCst) {
                return Err(ReadOutcome::Stopped);
            }
            let mut chunk = [0u8; 4096];
            match self.stream.read(&mut chunk) {
                Ok(0) => return Err(ReadOutcome::Eof),
                Ok(n) => {
                    self.buf.extend_from_slice(&chunk[..n]);
                }
                Err(error)
                    if matches!(
                        error.kind(),
                        ErrorKind::WouldBlock | ErrorKind::TimedOut | ErrorKind::Interrupted
                    ) =>
                {
                    if stop.load(Ordering::SeqCst) {
                        return Err(ReadOutcome::Stopped);
                    }
                }
                Err(_) => return Err(ReadOutcome::Failed),
            }
        }
        Ok(out)
    }

    fn read_frame(
        &mut self,
        max_event_bytes: usize,
        stop: &AtomicBool,
    ) -> Result<Frame, ReadOutcome> {
        let head = self.read_exact_stoppable(2, stop)?;
        let fin = (head[0] & 0x80) != 0;
        let rsv = head[0] & 0x70;
        let opcode = head[0] & 0x0F;
        let masked = (head[1] & 0x80) != 0;
        let len7 = head[1] & 0x7F;
        if rsv != 0 || masked {
            return Err(ReadOutcome::ProtocolError);
        }
        let len: usize = match len7 {
            0..=125 => usize::from(len7),
            126 => {
                let ext = self.read_exact_stoppable(2, stop)?;
                usize::from(u16::from_be_bytes([ext[0], ext[1]]))
            }
            127 => {
                let ext = self.read_exact_stoppable(8, stop)?;
                let raw = u64::from_be_bytes([
                    ext[0], ext[1], ext[2], ext[3], ext[4], ext[5], ext[6], ext[7],
                ]);
                if (raw & (1u64 << 63)) != 0 {
                    return Err(ReadOutcome::ProtocolError);
                }
                usize::try_from(raw).map_err(|_| ReadOutcome::TooLarge)?
            }
            _ => unreachable!(),
        };
        if opcode >= 0x8 {
            if !fin || len > MAX_CONTROL_PAYLOAD {
                return Err(ReadOutcome::ProtocolError);
            }
        } else if len > max_event_bytes {
            return Err(ReadOutcome::TooLarge);
        }
        let payload = self.read_exact_stoppable(len, stop)?;
        Ok(Frame {
            fin,
            opcode,
            payload,
        })
    }
}

enum ReadOutcome {
    Eof,
    Stopped,
    Failed,
    ProtocolError,
    TooLarge,
}

enum WsChunk {
    Message(Vec<u8>),
    /// A control frame (ping/pong) arrived, counting as activity for idle timeout.
    Activity,
    TooLarge,
    Malformed,
    Closed(Closed),
}

struct WsConnection {
    queue: Receiver<WsChunk>,
    stop: Arc<AtomicBool>,
    idle: IdleClock,
    closed: Option<Closed>,
}

impl Drop for WsConnection {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
    }
}

fn ws_read_loop(
    opened: OpenedWebSocket,
    max_event_bytes: usize,
    queue: SyncSender<WsChunk>,
    stop: Arc<AtomicBool>,
) {
    let mut reader = FrameReader::new(opened.stream, opened.leftover);
    let mut fragmented: Option<(u8, Vec<u8>)> = None;
    let last = loop {
        if stop.load(Ordering::SeqCst) {
            let _ = write_client_frame(&mut *reader.stream, OP_CLOSE, &[]);
            break WsChunk::Closed(Closed::Failed);
        }
        let frame = match reader.read_frame(max_event_bytes, &stop) {
            Ok(frame) => frame,
            Err(ReadOutcome::Eof) => break WsChunk::Closed(Closed::Failed),
            Err(ReadOutcome::Stopped) => {
                let _ = write_client_frame(&mut *reader.stream, OP_CLOSE, &[]);
                break WsChunk::Closed(Closed::Failed);
            }
            Err(ReadOutcome::Failed) => break WsChunk::Closed(Closed::Failed),
            Err(ReadOutcome::TooLarge) => break WsChunk::TooLarge,
            Err(ReadOutcome::ProtocolError) => break WsChunk::Malformed,
        };
        match frame.opcode {
            OP_PING => {
                let _ = write_client_frame(&mut *reader.stream, OP_PONG, &frame.payload);
                if queue.send(WsChunk::Activity).is_err() {
                    break WsChunk::Closed(Closed::Failed);
                }
            }
            OP_PONG => {
                if queue.send(WsChunk::Activity).is_err() {
                    break WsChunk::Closed(Closed::Failed);
                }
            }
            OP_CLOSE => {
                let _ = write_client_frame(&mut *reader.stream, OP_CLOSE, &[]);
                break WsChunk::Closed(Closed::Ended);
            }
            OP_TEXT | OP_BINARY => {
                if fragmented.is_some() {
                    break WsChunk::Malformed;
                }
                if frame.fin {
                    if queue.send(WsChunk::Message(frame.payload)).is_err() {
                        let _ = write_client_frame(&mut *reader.stream, OP_CLOSE, &[]);
                        break WsChunk::Closed(Closed::Failed);
                    }
                } else {
                    fragmented = Some((frame.opcode, frame.payload));
                }
            }
            OP_CONT => {
                let Some((op, mut assembled)) = fragmented.take() else {
                    break WsChunk::Malformed;
                };
                if assembled.len().saturating_add(frame.payload.len()) > max_event_bytes {
                    break WsChunk::TooLarge;
                }
                assembled.extend_from_slice(&frame.payload);
                if frame.fin {
                    if queue.send(WsChunk::Message(assembled)).is_err() {
                        let _ = write_client_frame(&mut *reader.stream, OP_CLOSE, &[]);
                        break WsChunk::Closed(Closed::Failed);
                    }
                } else {
                    fragmented = Some((op, assembled));
                }
            }
            _ => break WsChunk::Malformed,
        }
    };
    let _ = queue.send(last);
}

impl WsConnection {
    fn start(opened: OpenedWebSocket, max_event_bytes: usize, idle_timeout: Duration) -> Self {
        let (sender, queue) = sync_channel(QUEUE_CHUNKS);
        let stop = Arc::new(AtomicBool::new(false));
        let thread_stop = Arc::clone(&stop);
        std::thread::Builder::new()
            .name("runnel-ws-reader".into())
            .spawn(move || ws_read_loop(opened, max_event_bytes, sender, thread_stop))
            .expect("the operating system starts a thread");
        Self {
            queue,
            stop,
            idle: IdleClock::new(idle_timeout),
            closed: None,
        }
    }

    fn pull(&mut self, wait: Duration) -> WsPulled {
        if let Some(closed) = self.closed {
            return WsPulled::Closed(closed);
        }
        let idle_left = self.idle.left();
        if idle_left.is_zero() {
            return self.close(Closed::Idle);
        }
        let waited_from = Instant::now();
        match self.queue.recv_timeout(wait.min(idle_left)) {
            Ok(WsChunk::Message(bytes)) => {
                self.idle.active();
                WsPulled::Message(bytes)
            }
            Ok(WsChunk::Activity) => {
                self.idle.active();
                WsPulled::Quiet
            }
            Ok(WsChunk::TooLarge) => {
                self.closed = Some(Closed::Failed);
                WsPulled::TooLarge
            }
            Ok(WsChunk::Malformed) => {
                self.closed = Some(Closed::Failed);
                WsPulled::Malformed
            }
            Ok(WsChunk::Closed(reason)) => self.close(reason),
            Err(RecvTimeoutError::Disconnected) => self.close(Closed::Failed),
            Err(RecvTimeoutError::Timeout) => {
                if self.idle.quiet_for(waited_from.elapsed()) {
                    self.close(Closed::Idle)
                } else {
                    WsPulled::Quiet
                }
            }
        }
    }

    fn close(&mut self, reason: Closed) -> WsPulled {
        self.closed = Some(reason);
        self.stop.store(true, Ordering::SeqCst);
        WsPulled::Closed(reason)
    }
}

enum WsPulled {
    Message(Vec<u8>),
    Quiet,
    TooLarge,
    Malformed,
    Closed(Closed),
}

/// A feed that reads JSON messages from a WebSocket connection.
pub struct WebSocketFeed {
    decoder: EventDecoder,
    idle_timeout: Duration,
    max_event_bytes: usize,
    on_close: OnClose,
    connection: Option<WsConnection>,
    ended: bool,
}

impl WebSocketFeed {
    pub fn new(
        decoder: EventDecoder,
        idle_timeout: Duration,
        max_event_bytes: usize,
        on_close: OnClose,
    ) -> Self {
        Self {
            decoder,
            idle_timeout,
            max_event_bytes,
            on_close,
            connection: None,
            ended: false,
        }
    }
}

impl RecordFeed for WebSocketFeed {
    fn connect(
        &mut self,
        committed: Option<&str>,
        link: &mut dyn FeedLink,
    ) -> Result<(), FeedError> {
        if self.connection.is_some() || self.ended {
            return Ok(());
        }
        let opened = link.open_websocket(committed)?;
        self.connection = Some(WsConnection::start(
            opened,
            self.max_event_bytes,
            self.idle_timeout,
        ));
        Ok(())
    }

    fn poll(&mut self, wait: Duration) -> Result<FeedPoll, FeedError> {
        let until = Instant::now() + wait;
        loop {
            let Some(connection) = self.connection.as_mut() else {
                return if self.ended {
                    Ok(FeedPoll::End)
                } else {
                    Err(FeedError::Disconnected)
                };
            };
            match connection.pull(until.saturating_duration_since(Instant::now())) {
                WsPulled::Message(bytes) => {
                    if bytes.iter().all(u8::is_ascii_whitespace) {
                        if Instant::now() >= until {
                            return Ok(FeedPoll::Idle);
                        }
                        continue;
                    }
                    let payload =
                        crate::parse_strict_json(&bytes).map_err(|_| FeedError::Malformed)?;
                    return self
                        .decoder
                        .item(&payload, None, bytes.len())
                        .map(FeedPoll::Item);
                }
                WsPulled::Quiet => {
                    if Instant::now() >= until {
                        return Ok(FeedPoll::Idle);
                    }
                }
                WsPulled::TooLarge => {
                    self.connection = None;
                    return Err(FeedError::EventTooLarge);
                }
                WsPulled::Malformed => {
                    self.connection = None;
                    return Err(FeedError::Malformed);
                }
                WsPulled::Closed(reason) => {
                    self.connection = None;
                    if reason == Closed::Ended && self.on_close == OnClose::Finish {
                        self.ended = true;
                        return Ok(FeedPoll::End);
                    }
                    // A close the server asked for is the protocol working, not a failure.
                    return Err(if reason == Closed::Ended {
                        FeedError::Reconnect
                    } else {
                        FeedError::Disconnected
                    });
                }
            }
        }
    }

    fn abandon(&mut self) {
        self.connection = None;
        self.ended = false;
    }

    fn close(&mut self) {
        self.connection = None;
    }
}

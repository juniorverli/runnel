//! The reader side of a pull feed: one thread reads the connection and hands chunks through a
//! small bounded queue, so the feed can wait for a chunk with a timeout and a stalled
//! destination stops the reading.
//!
//! A blocking `read` cannot be given a time window, so it never runs on the caller's thread.
//! The queue holds [`QUEUE_CHUNKS`] chunks of at most [`CHUNK_BYTES`]; when it is full the
//! thread blocks in `send` and stops calling `read`, the socket buffer fills and the sender is
//! slowed down. Dropping the connection stops the thread at its next wake-up; a `read` that
//! never returns (a server that sends nothing and does not close) ends with the transport's own
//! timeout, which the host sets from the run's time limit.
//!
//! The idle timeout counts only time the feed spent waiting for a chunk and got none. Time the
//! consumer spent elsewhere (publishing a batch to a slow destination) never counts, and chunks
//! already queued are read before the connection can be reported idle.
use super::feed::OpenedStream;
use std::{
    io::Read,
    sync::mpsc::{Receiver, RecvTimeoutError, SyncSender, sync_channel},
    time::{Duration, Instant},
};

pub(crate) const CHUNK_BYTES: usize = 16 * 1024;
pub(crate) const QUEUE_CHUNKS: usize = 4;

/// The idle timeout of a connection: it runs only while the consumer waits for the connection
/// and nothing arrives, so a consumer that is busy elsewhere never makes a connection idle.
#[derive(Clone, Copy, Debug)]
pub(crate) struct IdleClock {
    limit: Duration,
    quiet: Duration,
}

impl IdleClock {
    pub(crate) fn new(limit: Duration) -> Self {
        Self {
            limit,
            quiet: Duration::ZERO,
        }
    }

    /// How much longer a wait may last before the connection is idle.
    pub(crate) fn left(&self) -> Duration {
        self.limit.saturating_sub(self.quiet)
    }

    /// Something arrived.
    pub(crate) fn active(&mut self) {
        self.quiet = Duration::ZERO;
    }

    /// A wait of `waited` ended with nothing; whether the connection is idle now.
    pub(crate) fn quiet_for(&mut self, waited: Duration) -> bool {
        self.quiet = self.quiet.saturating_add(waited);
        self.quiet >= self.limit
    }
}

enum Chunk {
    Data(Vec<u8>),
    /// The body ended; the bytes it carried.
    Eof(usize),
    /// A read timed out: the transport's request timeout ended the exchange.
    TimedOut,
    Failed,
}

/// Why a connection ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Closed {
    /// The server ended the body.
    Ended,
    /// The body stopped at the byte limit the host set; the server did not end it.
    ByteLimit,
    /// The transport's request timeout ended an exchange that had delivered bytes: a connection
    /// that was alive, not one that failed.
    TimedOut,
    /// The transport failed (reset, a timeout before any byte).
    Failed,
    /// No byte arrived for the idle timeout.
    Idle,
}

pub(crate) enum Pulled {
    Data(Vec<u8>),
    /// Nothing within the wait; the connection is alive.
    Quiet,
    Closed(Closed),
}

pub(crate) struct Connection {
    queue: Receiver<Chunk>,
    byte_limit: Option<usize>,
    idle: IdleClock,
    received: bool,
    closed: Option<Closed>,
}

fn read_loop(
    mut body: Box<dyn Read + Send>,
    queue: SyncSender<Chunk>,
    on_close: Option<Box<dyn FnOnce(usize) + Send>>,
) {
    let mut total = 0usize;
    let mut buffer = vec![0u8; CHUNK_BYTES];
    let last = loop {
        match body.read(&mut buffer) {
            Ok(0) => break Chunk::Eof(total),
            Ok(read) => {
                total = total.saturating_add(read);
                if queue.send(Chunk::Data(buffer[..read].to_vec())).is_err() {
                    break Chunk::Failed;
                }
            }
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => {}
            Err(error) if error.kind() == std::io::ErrorKind::TimedOut => break Chunk::TimedOut,
            Err(_) => break Chunk::Failed,
        }
    };
    if let Some(on_close) = on_close {
        on_close(total);
    }
    // The receiver may be gone already.
    let _ = queue.send(last);
}

impl Connection {
    pub(crate) fn start(stream: OpenedStream, idle_timeout: Duration) -> Self {
        let (sender, queue) = sync_channel(QUEUE_CHUNKS);
        let OpenedStream {
            body,
            byte_limit,
            on_close,
            ..
        } = stream;
        std::thread::Builder::new()
            .name("runnel-stream-reader".into())
            .spawn(move || read_loop(body, sender, on_close))
            .expect("the operating system starts a thread");
        Self {
            queue,
            byte_limit,
            idle: IdleClock::new(idle_timeout),
            received: false,
            closed: None,
        }
    }

    /// The next chunk, waiting up to `wait`. Any byte, a keep-alive comment included, counts as
    /// activity for the idle timeout.
    pub(crate) fn pull(&mut self, wait: Duration) -> Pulled {
        if let Some(closed) = self.closed {
            return Pulled::Closed(closed);
        }
        let idle_left = self.idle.left();
        if idle_left.is_zero() {
            return self.close(Closed::Idle);
        }
        let waited_from = Instant::now();
        match self.queue.recv_timeout(wait.min(idle_left)) {
            Ok(Chunk::Data(bytes)) => {
                self.idle.active();
                self.received = true;
                Pulled::Data(bytes)
            }
            Ok(Chunk::Eof(total)) => {
                let limited = self.byte_limit.is_some_and(|limit| total > limit);
                self.close(if limited {
                    Closed::ByteLimit
                } else {
                    Closed::Ended
                })
            }
            Ok(Chunk::TimedOut) => self.close(if self.received {
                Closed::TimedOut
            } else {
                Closed::Failed
            }),
            Ok(Chunk::Failed) | Err(RecvTimeoutError::Disconnected) => self.close(Closed::Failed),
            Err(RecvTimeoutError::Timeout) => {
                if self.idle.quiet_for(waited_from.elapsed()) {
                    self.close(Closed::Idle)
                } else {
                    Pulled::Quiet
                }
            }
        }
    }

    fn close(&mut self, reason: Closed) -> Pulled {
        self.closed = Some(reason);
        Pulled::Closed(reason)
    }
}

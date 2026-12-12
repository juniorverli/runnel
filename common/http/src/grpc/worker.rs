//! One call on its own thread, and the bounded queue between that thread and the reader.
//!
//! The thread owns a small current-thread Tokio runtime: the connection (TLS, HTTP/2), the
//! reflection exchange and the call all run on it, and it never blocks on the reader. The reader
//! is the core's blocking [`GrpcMessages`]: it waits on a condition variable with a timeout. The
//! queue holds a few messages; when it is full the thread stops reading the call, so the HTTP/2
//! flow-control window closes and the server is slowed down instead of a buffer growing.
use super::{codec::RawCodec, convert, status::classify_status};
use bytes::Bytes;
use prost_reflect::MessageDescriptor;
use runnel_core::execution::{GrpcFailure, GrpcMessages, GrpcPoll};
use std::{
    collections::VecDeque,
    str::FromStr,
    sync::{
        Arc, Condvar, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::sync::Notify;
use tonic::{Request, client::Grpc, metadata::MetadataMap, transport::Channel};

/// What the queue may hold in bytes of wire messages, at most; the count of messages is this
/// divided by the maximum message size, at least one and at most [`MAX_QUEUED`].
const QUEUE_BYTES: usize = 4 * 1024 * 1024;
const MAX_QUEUED: usize = 16;

type Item = Result<GrpcPoll, GrpcFailure>;

struct Queue {
    items: VecDeque<Item>,
    /// A final item (an end or a failure) was queued; nothing follows.
    finished: bool,
}

/// What the thread and the reader share.
pub(super) struct Shared {
    queue: Mutex<Queue>,
    ready: Condvar,
    space: Notify,
    closing: Notify,
    closed: AtomicBool,
    capacity: usize,
}

impl Shared {
    pub(super) fn new(max_message_bytes: usize) -> Arc<Self> {
        Arc::new(Self {
            queue: Mutex::new(Queue {
                items: VecDeque::new(),
                finished: false,
            }),
            ready: Condvar::new(),
            space: Notify::new(),
            closing: Notify::new(),
            closed: AtomicBool::new(false),
            capacity: (QUEUE_BYTES / max_message_bytes.max(1)).clamp(1, MAX_QUEUED),
        })
    }

    /// Queue `item`, waiting for room. False when the reader is gone.
    async fn push(&self, item: Item) -> bool {
        let last = !matches!(item, Ok(GrpcPoll::Message { .. }));
        let mut item = Some(item);
        loop {
            if self.closed.load(Ordering::Acquire) {
                return false;
            }
            {
                let mut queue = self.queue.lock().unwrap_or_else(|e| e.into_inner());
                if queue.items.len() < self.capacity || last {
                    queue.items.extend(item.take());
                    queue.finished |= last;
                    drop(queue);
                    self.ready.notify_one();
                    return true;
                }
            }
            tokio::select! {
                () = self.space.notified() => {}
                () = self.closing.notified() => return false,
            }
        }
    }

    fn close(&self) {
        self.closed.store(true, Ordering::Release);
        self.closing.notify_one();
    }
}

/// The reader side of a call. Dropping it closes the call.
pub(super) struct Reader {
    shared: Arc<Shared>,
    /// How the call ended, once it has: every later `next` answers the same.
    done: Option<Result<(), GrpcFailure>>,
}

impl Reader {
    pub(super) fn new(shared: Arc<Shared>) -> Self {
        Self { shared, done: None }
    }
}

impl Drop for Reader {
    fn drop(&mut self) {
        self.shared.close();
    }
}

impl GrpcMessages for Reader {
    fn next(&mut self, wait: Duration) -> Result<GrpcPoll, GrpcFailure> {
        if let Some(done) = &self.done {
            return done.clone().map(|()| GrpcPoll::End);
        }
        let until = Instant::now() + wait;
        let mut queue = self.shared.queue.lock().unwrap_or_else(|e| e.into_inner());
        loop {
            if let Some(item) = queue.items.pop_front() {
                drop(queue);
                self.shared.space.notify_one();
                match &item {
                    Ok(GrpcPoll::End) => self.done = Some(Ok(())),
                    Err(failure) => self.done = Some(Err(failure.clone())),
                    Ok(_) => {}
                }
                return item;
            }
            if queue.finished {
                return Err(GrpcFailure::Transient);
            }
            let left = until.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return Ok(GrpcPoll::Idle);
            }
            queue = self
                .shared
                .ready
                .wait_timeout(queue, left)
                .unwrap_or_else(|e| e.into_inner())
                .0;
        }
    }
}

/// Everything a call needs once it is connected.
pub(super) struct Session {
    pub(super) channel: Channel,
    pub(super) metadata: MetadataMap,
    pub(super) path: String,
    pub(super) request: Vec<u8>,
    pub(super) output: MessageDescriptor,
    pub(super) max_message_bytes: usize,
    pub(super) deadline: Option<Duration>,
}

/// Read the call and queue what it yields until it ends, fails, or the reader goes away.
pub(super) async fn pump(session: Session, shared: Arc<Shared>) {
    let started = Instant::now();
    let Session {
        channel,
        metadata,
        path,
        request,
        output,
        max_message_bytes,
        deadline,
    } = session;
    let mut call = Request::new(Bytes::from(request));
    *call.metadata_mut() = metadata;
    if let Some(deadline) = deadline {
        call.set_timeout(deadline);
    }
    let Ok(path) = http::uri::PathAndQuery::from_str(&path) else {
        shared.push(Err(GrpcFailure::Descriptor)).await;
        return;
    };
    let mut grpc = Grpc::new(channel).max_decoding_message_size(max_message_bytes);
    let expired = async {
        match deadline {
            Some(deadline) => tokio::time::sleep_until((started + deadline).into()).await,
            None => std::future::pending().await,
        }
    };
    tokio::pin!(expired);
    let opened = tokio::select! {
        opened = async {
            grpc.ready().await.map_err(|_| GrpcFailure::Transient)?;
            grpc.server_streaming(call, path, RawCodec)
                .await
                .map_err(|status| classify_status(&status))
        } => opened,
        () = &mut expired => Err(GrpcFailure::Transient),
        () = shared.closing.notified() => return,
    };
    let mut stream = match opened {
        Ok(response) => response.into_inner(),
        Err(failure) => {
            shared.push(Err(failure)).await;
            return;
        }
    };
    loop {
        let message = tokio::select! {
            message = stream.message() => message,
            () = &mut expired => {
                shared.push(Err(GrpcFailure::Transient)).await;
                return;
            }
            () = shared.closing.notified() => return,
        };
        let item = match message {
            Ok(Some(bytes)) => {
                let size = bytes.len();
                convert::decode_response(&output, &bytes)
                    .map(|json| GrpcPoll::Message { json, bytes: size })
            }
            Ok(None) => Ok(GrpcPoll::End),
            Err(status) => Err(classify_status(&status)),
        };
        let last = !matches!(item, Ok(GrpcPoll::Message { .. }));
        if !shared.push(item).await || last {
            return;
        }
    }
}

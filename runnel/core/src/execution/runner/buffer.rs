//! Ordered worker delivery without retaining complete streams or windows.
//!
//! Each active worker queues at most 8 MiB of serialized records (256 MiB at
//! the hard 32-worker limit), independently of the run's total input budget.
//! Its decoded current response/page, chunk under construction, and reusable
//! serialization buffer for one record are separate working memory. A record
//! larger than the queue cap is refused.
use super::super::concurrency::catch_worker_panic;
use super::super::{ExecutionError, MemoryBudget, MemoryPermit, RecordSink, Result};
use serde_json::Value;
use std::{
    collections::VecDeque,
    io::{self, Write},
    sync::{
        Arc, Condvar, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};

const QUEUE_BYTES: usize = 8 * 1024 * 1024;
const QUEUE_CHUNKS: usize = 64;
const CONTROL_POLL: Duration = Duration::from_millis(10);

struct State<R> {
    /// Each chunk travels with the memory it is charged for, returned when it is taken.
    pages: VecDeque<(usize, Vec<u8>, Option<MemoryPermit>)>,
    bytes: usize,
    high_water: usize,
    done: Option<Result<R>>,
    closed: bool,
}

struct Queue<R> {
    state: Mutex<State<R>>,
    changed: Condvar,
    capacity: usize,
}

impl<R> Queue<R> {
    fn new(capacity: usize) -> Self {
        Self {
            state: Mutex::new(State {
                pages: VecDeque::new(),
                bytes: 0,
                high_water: 0,
                done: None,
                closed: false,
            }),
            changed: Condvar::new(),
            capacity,
        }
    }

    fn send(
        &self,
        index: usize,
        bytes: Vec<u8>,
        permit: Option<MemoryPermit>,
        cancelled: &AtomicBool,
    ) -> Result<()> {
        if bytes.len() > self.capacity {
            return Err(ExecutionError::Budget);
        }
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        while !state.closed
            && !cancelled.load(Ordering::Acquire)
            && (state.bytes + bytes.len() > self.capacity || state.pages.len() >= QUEUE_CHUNKS)
        {
            state = self
                .changed
                .wait_timeout(state, CONTROL_POLL)
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .0;
        }
        if state.closed || cancelled.load(Ordering::Acquire) {
            return Err(ExecutionError::Cancelled);
        }
        state.bytes += bytes.len();
        state.high_water = state.high_water.max(state.bytes);
        state.pages.push_back((index, bytes, permit));
        self.changed.notify_all();
        Ok(())
    }

    // A queued chunk can be drained to release its permit. Wait for room rather than
    // allowing later queues to consume the head's working reserve and forced allowance.
    #[allow(clippy::too_many_arguments)]
    fn send_budgeted(
        &self,
        index: usize,
        bytes: Vec<u8>,
        memory: &Arc<MemoryBudget>,
        leave: usize,
        head: &AtomicUsize,
        position: usize,
        cancelled: &AtomicBool,
    ) -> Result<()> {
        if bytes.len() > self.capacity || !memory.can_ever_fit(bytes.len(), 0) {
            return Err(ExecutionError::Budget);
        }
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        loop {
            if state.closed || cancelled.load(Ordering::Acquire) {
                return Err(ExecutionError::Cancelled);
            }
            if state.bytes + bytes.len() <= self.capacity && state.pages.len() < QUEUE_CHUNKS {
                let is_head = head.load(Ordering::Acquire) == position;
                let permit = if is_head && state.pages.is_empty() {
                    Some(memory.acquire_forced(bytes.len())?)
                } else {
                    memory.try_acquire_leaving(bytes.len(), if is_head { 0 } else { leave })
                };
                if let Some(permit) = permit {
                    state.bytes += bytes.len();
                    state.high_water = state.high_water.max(state.bytes);
                    state.pages.push_back((index, bytes, Some(permit)));
                    self.changed.notify_all();
                    return Ok(());
                }
            }
            drop(state);
            memory.pause(CONTROL_POLL);
            state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
        }
    }

    fn close(&self) {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .closed = true;
        self.changed.notify_all();
    }
}

struct CloseOnDrop<'a, R> {
    queues: &'a [Queue<R>],
    cancelled: &'a AtomicBool,
}
impl<R> Drop for CloseOnDrop<'_, R> {
    fn drop(&mut self) {
        self.cancelled.store(true, Ordering::Release);
        for queue in self.queues {
            queue.close();
        }
    }
}

/// Pages may be staged for the current window before it finishes, as in the
/// sequential reader. Only `Complete` may publish that window's checkpoint.
pub(super) enum Event<R> {
    Poll,
    Page(usize, Vec<Value>),
    Complete(R),
}

pub(super) struct StreamingSink<'a> {
    send: &'a dyn Fn(usize, Vec<u8>, Option<MemoryPermit>) -> Result<()>,
    capacity: usize,
    error: Option<ExecutionError>,
    /// The run's budget, which queued chunks are charged to while they wait.
    memory: Option<&'a Arc<MemoryBudget>>,
    /// The position the consumer is draining, and this worker's own.
    head: &'a AtomicUsize,
    position: usize,
    /// The destination's file sinks, when the worker lands the files of its own pages.
    files: Option<Arc<dyn super::super::FileSinkProvider>>,
}

impl StreamingSink<'_> {
    /// Lend the worker the destination's file sinks: it lands the files of its pages itself, so
    /// the run takes pages whose files already exist.
    pub(super) fn lend_file_sinks(
        &mut self,
        files: Option<Arc<dyn super::super::FileSinkProvider>>,
    ) {
        self.files = files;
    }

    /// The reader translates sink errors; retain the actual internal stop cause.
    pub(super) fn error(&self) -> Option<ExecutionError> {
        self.error.clone()
    }

    fn enqueue(&self, index: usize, records: &[Value]) -> Result<()> {
        if self.capacity < 2 {
            return Err(ExecutionError::Budget);
        }
        let mut record_bytes = RecordBytes {
            bytes: Vec::new(),
            limit: self.capacity - 2,
        };
        let mut chunk = vec![b'['];
        for record in records {
            record_bytes.bytes.clear();
            serde_json::to_writer(&mut record_bytes, record).map_err(|_| ExecutionError::Budget)?;
            let separator = usize::from(chunk.len() > 1);
            if chunk.len() + separator + record_bytes.bytes.len() + 1 > self.capacity {
                self.send_chunk(index, chunk)?;
                chunk = vec![b'['];
            }
            if chunk.len() > 1 {
                chunk.push(b',');
            }
            chunk.extend_from_slice(&record_bytes.bytes);
        }
        self.send_chunk(index, chunk)
    }

    fn send_chunk(&self, index: usize, mut bytes: Vec<u8>) -> Result<()> {
        bytes.push(b']');
        // A queue send cannot wait for memory while holding its current batch.
        let permit = self
            .memory
            .map(|memory| memory.acquire_forced(bytes.len()))
            .transpose()?;
        // Release spare capacity before the chunk enters the queue.
        let bytes = bytes.into_boxed_slice().into_vec();
        (self.send)(index, bytes, permit)
    }
}

impl RecordSink for StreamingSink<'_> {
    fn file_sinks(&self) -> Option<Arc<dyn super::super::FileSinkProvider>> {
        self.files.clone()
    }

    fn delivery_head(&self) -> bool {
        self.head.load(Ordering::Acquire) == self.position
    }

    fn page(&mut self, index: usize, records: &[Value]) -> Result<()> {
        let result = self.enqueue(index, records);
        if let Err(error) = &result {
            self.error = Some(error.clone());
        }
        result
    }
}

struct RecordBytes {
    bytes: Vec<u8>,
    limit: usize,
}
impl Write for RecordBytes {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() > self.limit.saturating_sub(self.bytes.len()) {
            return Err(io::Error::other("parallel record exceeds queue capacity"));
        }
        self.bytes.extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Run a bounded batch and consume its pages/completions in input order while
/// producers are still active. Every wait polls run control. Closing all queues
/// before joining ensures a stopped consumer never strands a blocked producer.
pub(super) fn ordered<T, R, F, C>(
    tasks: Vec<T>,
    memory: &Arc<MemoryBudget>,
    head_reserve: usize,
    worker: F,
    consume: C,
) -> Result<()>
where
    T: Send,
    R: Send,
    F: Fn(T, &AtomicBool, &mut StreamingSink<'_>) -> Result<R> + Sync,
    C: FnMut(Event<R>) -> Result<()>,
{
    ordered_with_capacity_and_reserve(
        tasks,
        QUEUE_BYTES,
        Some(memory),
        head_reserve,
        worker,
        consume,
    )
}

#[cfg(test)]
fn ordered_with_capacity<T, R, F, C>(
    tasks: Vec<T>,
    capacity: usize,
    memory: Option<&Arc<MemoryBudget>>,
    worker: F,
    consume: C,
) -> Result<()>
where
    T: Send,
    R: Send,
    F: Fn(T, &AtomicBool, &mut StreamingSink<'_>) -> Result<R> + Sync,
    C: FnMut(Event<R>) -> Result<()>,
{
    ordered_with_capacity_and_reserve(tasks, capacity, memory, 0, worker, consume)
}

fn ordered_with_capacity_and_reserve<T, R, F, C>(
    tasks: Vec<T>,
    capacity: usize,
    memory: Option<&Arc<MemoryBudget>>,
    head_reserve: usize,
    worker: F,
    mut consume: C,
) -> Result<()>
where
    T: Send,
    R: Send,
    F: Fn(T, &AtomicBool, &mut StreamingSink<'_>) -> Result<R> + Sync,
    C: FnMut(Event<R>) -> Result<()>,
{
    let capacity = memory.map_or(capacity, |memory| capacity.min(memory.limit()));
    let queues = tasks
        .iter()
        .map(|_| Queue::new(capacity))
        .collect::<Vec<_>>();
    let cancelled = AtomicBool::new(false);
    let first_error = Mutex::new(None);
    let panicked = AtomicBool::new(false);
    let head = AtomicUsize::new(0);
    let result = std::thread::scope(|scope| {
        let close = CloseOnDrop {
            queues: &queues,
            cancelled: &cancelled,
        };
        for (position, (task, queue)) in tasks.into_iter().zip(&queues).enumerate() {
            let worker = &worker;
            let cancelled = &cancelled;
            let first_error = &first_error;
            let head = &head;
            let panicked = &panicked;
            #[cfg(feature = "otel")]
            let trace_context = opentelemetry::Context::current();
            scope.spawn(move || {
                #[cfg(feature = "otel")]
                let _trace_guard = trace_context.attach();
                let send = |index, bytes, permit| match memory {
                    Some(memory) => queue.send_budgeted(
                        index,
                        bytes,
                        memory,
                        head_reserve,
                        head,
                        position,
                        cancelled,
                    ),
                    None => queue.send(index, bytes, permit, cancelled),
                };
                let mut sink = StreamingSink {
                    send: &send,
                    capacity,
                    error: None,
                    memory: None,
                    head,
                    position,
                    files: None,
                };
                let result = catch_worker_panic(|| worker(task, cancelled, &mut sink))
                    .unwrap_or_else(|| {
                        panicked.store(true, Ordering::Release);
                        Err(ExecutionError::Concurrency)
                    });
                if let Err(error) = &result {
                    let mut first = first_error
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    if first.is_none() {
                        *first = Some(error.clone());
                    }
                    cancelled.store(true, Ordering::Release);
                }
                queue
                    .state
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .done = Some(result);
                queue.changed.notify_all();
            });
        }
        let result = (|| {
            for (position, queue) in queues.iter().enumerate() {
                // This is the queue the delivery is blocked on: its worker may use the shared
                // forced allowance, and fails rather than waiting if that allowance is full.
                head.store(position, Ordering::Release);
                loop {
                    if panicked.load(Ordering::Acquire) {
                        return Err(ExecutionError::Concurrency);
                    }
                    consume(Event::Poll)?;
                    let mut state = queue
                        .state
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    if let Some((index, bytes, permit)) = state.pages.pop_front() {
                        state.bytes -= bytes.len();
                        queue.changed.notify_all();
                        drop(state);
                        let records =
                            serde_json::from_slice(&bytes).map_err(|_| ExecutionError::Response)?;
                        // The queued bytes are gone and the decoded page is the consumer's.
                        drop((bytes, permit));
                        if panicked.load(Ordering::Acquire) {
                            return Err(ExecutionError::Concurrency);
                        }
                        consume(Event::Page(index, records))?;
                    } else if let Some(result) = state.done.take() {
                        drop(state);
                        if panicked.load(Ordering::Acquire) {
                            return Err(ExecutionError::Concurrency);
                        }
                        consume(Event::Complete(result?))?;
                        break;
                    } else {
                        drop(
                            queue
                                .changed
                                .wait_timeout(state, CONTROL_POLL)
                                .unwrap_or_else(std::sync::PoisonError::into_inner),
                        );
                    }
                }
            }
            Ok(())
        })();
        drop(close);
        result
    });
    if panicked.load(Ordering::Acquire) {
        return Err(ExecutionError::Concurrency);
    }
    if matches!(result, Err(ExecutionError::Cancelled))
        && let Some(error) = first_error
            .into_inner()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    {
        return Err(error);
    }
    result
}

#[cfg(test)]
#[path = "../../../tests/unit/execution/runner/buffer/tests.rs"]
mod tests;

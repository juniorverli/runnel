//! The micro-batch committer: cuts a [`RecordFeed`] into batches, advances the committed
//! position only after a batch is confirmed, and reconnects with a backoff.
//!
//! The state machine, from the feed's side:
//!
//! ```text
//! next_batch ──► items ──► batch ──► (host publishes) ──► confirm ──► acknowledge(feed)
//!    ▲                                      │
//!    │                                      └──► abandon ──► feed.abandon, committed unchanged
//!    └── connect / reconnect (backoff) from the committed position
//! ```
//!
//! * A batch holds whole events and ends at the first of: `max_records` records, `max_bytes` of
//!   events, `window` since its first record, a lost connection, the end of the stream, the
//!   session's `max_duration` and a cancelled run. The window starts at the first record, so a
//!   quiet stream never makes an empty batch; the host's own deadline ([`Control::until`]) can
//!   still return an empty one.
//! * `committed` is the position of the last confirmed batch. It never moves for a batch that
//!   was not confirmed, and it is what every reconnect sends.
//! * A batch that was handed out and is neither confirmed nor abandoned (the host crashed in
//!   between, or reads the truth from its control store) is settled by
//!   [`Committer::resume_from`]: if the committed position the host read is the batch's
//!   position, the batch was published and is acknowledged; otherwise it was not, and it is
//!   abandoned.
//! * Reconnecting waits `initial`, then twice as long, up to `max` (the server's own `retry`
//!   hint replaces the first wait, bounded by `max`), with up to 20 percent of jitter, and stops
//!   after `attempts` failures in a row. A connection that delivers an item has recovered.
//!   A connection that ends the way the protocol allows ([`FeedError::Reconnect`]: the server
//!   finished a response, or the request timeout ended an exchange that had delivered bytes) is
//!   no failure: the count starts again from zero and the next connection opens after at most
//!   `initial` since the last one opened, so a quiet long-polling endpoint never exhausts the
//!   attempts.
//! * The failure that ended a connection is counted when the batch is returned and checked when
//!   the next connection is due, so the whole events read before a drop are always published
//!   first, even with one attempt.
//! * A record cap from the host ([`Control::max_records`]) is a hard bound for a batch: an event
//!   is never split, so an event that would pass the cap is held back for the next batch. An
//!   event that holds more records than the host could ever take ([`Control::max_event_records`])
//!   fails with [`FeedError::EventTooManyRecords`]. `BatchLimits::max_records` is a soft bound:
//!   a batch ends once it holds that many records, and may pass it by the last event's records.
use super::feed::{BatchReceipt, FeedError, FeedItem, FeedLink, FeedPoll, RecordFeed};
use crate::execution::ExecutionError;
use serde_json::Value;
use std::time::{Duration, Instant};

/// How long one wait for an item lasts at most, so cancellation and deadlines are seen promptly.
const POLL_SLICE: Duration = Duration::from_millis(100);
/// How long a backoff sleeps between looks at cancellation.
const SLEEP_SLICE: Duration = Duration::from_millis(20);
/// The longest a reconnect waits on what the server asked for in `Retry-After`. The session's own
/// duration still ends the wait sooner.
const MAX_ASKED_WAIT: Duration = Duration::from_secs(3600);

/// When a batch ends.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BatchLimits {
    pub max_records: usize,
    pub window: Duration,
    pub max_bytes: usize,
}

/// The wait between reconnects.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Reconnect {
    pub initial: Duration,
    pub max: Duration,
    /// Failures in a row after which the session fails.
    pub attempts: u32,
}

/// What bounds a whole session.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SessionLimits {
    pub max_duration: Duration,
    pub reconnect: Reconnect,
}

/// Why a batch ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BatchEnd {
    Records,
    Bytes,
    Window,
    /// The connection was lost; the next batch reconnects from the committed position.
    Disconnected,
    /// The host's deadline for this call passed; the session goes on.
    HostDeadline,
    /// The stream ended. The session is over.
    StreamEnded,
    /// The session's maximum duration passed. The session is over.
    MaxDuration,
    /// The run was cancelled. The session is over; the batch is to be discarded.
    Cancelled,
}

impl BatchEnd {
    /// Whether no batch follows.
    pub fn is_final(self) -> bool {
        matches!(
            self,
            Self::StreamEnded | Self::MaxDuration | Self::Cancelled
        )
    }
}

/// Whole events taken from the feed, to be published together.
#[derive(Clone, Debug, PartialEq)]
pub struct Batch {
    pub records: Vec<Value>,
    /// The position after the batch's last event that named one.
    pub position: Option<String>,
    /// How many feed items the batch took.
    pub items: usize,
    pub bytes: usize,
    pub end: BatchEnd,
}

impl Batch {
    fn empty() -> Self {
        Self {
            records: Vec::new(),
            position: None,
            items: 0,
            bytes: 0,
            end: BatchEnd::Window,
        }
    }

    fn receipt(&self) -> BatchReceipt {
        BatchReceipt {
            position: self.position.clone(),
            items: self.items,
            records: self.records.len(),
        }
    }
}

/// What a caller gives for one call: cancellation, the time it may take and its own caps.
pub struct Control<'a> {
    pub cancelled: &'a dyn Fn() -> bool,
    /// The latest time the call may keep waiting for the stream (the run's time left).
    pub until: Option<Instant>,
    /// The most records this call may take, when the host has less room than the batch limit
    /// (the records a run may still read). A hard bound: no batch holds more.
    pub max_records: Option<usize>,
    /// The most records one event may hold for the host ever to take it (the run's whole record
    /// limit). An event over it can never be read and fails the session; an event over
    /// `max_records` only, is held back for the next call. Without it `max_records` is both.
    pub max_event_records: Option<usize>,
    /// The most event bytes this call may take, under the same condition.
    pub max_bytes: Option<usize>,
}

impl<'a> Control<'a> {
    pub fn new(cancelled: &'a dyn Fn() -> bool) -> Self {
        Self {
            cancelled,
            until: None,
            max_records: None,
            max_event_records: None,
            max_bytes: None,
        }
    }

    pub fn until(mut self, until: Instant) -> Self {
        self.until = Some(until);
        self
    }
}

/// The destination side of [`Committer::drive`]: `Ok` only after the batch is durable.
pub trait BatchPublisher {
    fn publish(&mut self, batch: &Batch) -> Result<(), PublishFailed>;
}

/// A batch was not published.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PublishFailed;

/// What [`Committer::drive`] did.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DriveReport {
    pub batches: usize,
    pub records: usize,
    pub end: BatchEnd,
}

/// Why [`Committer::drive`] stopped early.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DriveError {
    Feed(FeedError),
    Publish(PublishFailed),
}

struct Pending {
    position: Option<String>,
    receipt: BatchReceipt,
    #[cfg(feature = "otel")]
    timing: Option<(Instant, Duration)>,
}

#[cfg(feature = "otel")]
impl Pending {
    fn record_commit(&self) {
        if let Some((first_record, window_used)) = self.timing {
            crate::telemetry::streaming_commit(
                self.receipt.records,
                window_used,
                first_record.elapsed(),
            );
        }
    }
}

/// What the next connection owes the one that just ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Owed {
    Nothing,
    /// A failure: check the attempts, then wait the backoff.
    Backoff,
    /// A clean end: wait until `initial` has passed since the last connection opened.
    Pace(Instant),
}

/// Owns a feed and cuts it into batches.
pub struct Committer<F: RecordFeed> {
    feed: F,
    batch: BatchLimits,
    session: SessionLimits,
    committed: Option<String>,
    started: Option<Instant>,
    pending: Option<Pending>,
    over: Option<BatchEnd>,
    failures: u32,
    owed: Owed,
    /// When the current connection opened.
    connected_since: Option<Instant>,
    #[cfg(feature = "otel")]
    attempted_connection: bool,
    /// An event taken from the feed that did not fit the last batch's record cap. It is the
    /// first event of the next batch, unless the batch it follows is abandoned.
    carry: Option<FeedItem>,
}

impl<F: RecordFeed> Committer<F> {
    pub fn new(feed: F, batch: BatchLimits, session: SessionLimits) -> Self {
        Self {
            feed,
            batch,
            session,
            committed: None,
            started: None,
            pending: None,
            over: None,
            failures: 0,
            owed: Owed::Nothing,
            connected_since: None,
            #[cfg(feature = "otel")]
            attempted_connection: false,
            carry: None,
        }
    }

    /// The position of the last confirmed batch (or the one the host resumed from).
    pub fn committed(&self) -> Option<&str> {
        self.committed.as_deref()
    }

    /// Whether the session is over: no batch will follow.
    pub fn is_over(&self) -> bool {
        self.over.is_some()
    }

    /// The limits of a session, for a host that sizes its own deadlines from them.
    pub fn limits(&self) -> (BatchLimits, SessionLimits) {
        (self.batch, self.session)
    }

    /// Time left of the session's maximum duration; none before the first batch.
    pub fn remaining_session(&self) -> Option<Duration> {
        self.started
            .map(|started| self.session.max_duration.saturating_sub(started.elapsed()))
    }

    /// Settle a batch handed out earlier after the host's run committed `committed`: a batch with
    /// no position of its own still committed and is acknowledged without dropping the connection.
    pub fn confirm_pending(&mut self, committed: Option<String>) {
        if let Some(pending) = self.pending.take() {
            if pending.position.is_none() || pending.position == committed {
                #[cfg(feature = "otel")]
                pending.record_commit();
                // The feed may refuse to acknowledge; the data is already durable either way.
                let _ = self.feed.acknowledge(&pending.receipt);
            } else {
                self.forget_connection();
                self.feed.abandon();
            }
        }
        if committed.is_some() {
            self.committed = committed;
        }
    }

    /// Settle a batch handed out earlier against the position the host read from its control
    /// store, and continue from that position. See the module notes.
    pub fn resume_from(&mut self, committed: Option<String>) {
        if let Some(pending) = self.pending.take() {
            if pending.position.is_some() && pending.position == committed {
                // The feed may refuse to acknowledge; the data is already durable either way.
                let _ = self.feed.acknowledge(&pending.receipt);
            } else {
                self.forget_connection();
                self.feed.abandon();
            }
        }
        if self.committed != committed {
            // Events held back were read after a position the host no longer stands on.
            self.carry = None;
        }
        self.committed = committed;
    }

    /// The batch is durable: advance the committed position, then tell the feed.
    pub fn confirm(&mut self, batch: &Batch) -> Result<(), FeedError> {
        #[cfg(feature = "otel")]
        if let Some(pending) = &self.pending {
            pending.record_commit();
        }
        self.pending = None;
        if batch.position.is_some() {
            self.committed = batch.position.clone();
        }
        self.feed.acknowledge(&batch.receipt())
    }

    /// The batch was not published: the committed position stays, and the feed delivers again
    /// everything after it.
    pub fn abandon(&mut self) {
        self.pending = None;
        self.forget_connection();
        self.feed.abandon();
    }

    /// Release the feed's connection.
    pub fn close(&mut self) {
        self.carry = None;
        self.connected_since = None;
        self.feed.close();
    }

    /// The connection is dropped and what was read after the committed position is read again.
    fn forget_connection(&mut self) {
        self.carry = None;
        self.connected_since = None;
        self.owed = Owed::Nothing;
    }

    /// Connect if the feed is not connected, then collect the next batch.
    pub fn next_batch(
        &mut self,
        link: &mut dyn FeedLink,
        control: &Control<'_>,
    ) -> Result<Batch, FeedError> {
        let started = *self.started.get_or_insert_with(Instant::now);
        let mut batch = Batch::empty();
        if let Some(end) = self.over {
            batch.end = end;
            return Ok(batch);
        }
        let mut window_start: Option<Instant> = None;
        loop {
            if (control.cancelled)() {
                return Ok(self.finish(batch, BatchEnd::Cancelled, true, window_start));
            }
            if started.elapsed() >= self.session.max_duration {
                return Ok(self.finish(batch, BatchEnd::MaxDuration, true, window_start));
            }
            if control.until.is_some_and(|until| Instant::now() >= until) {
                return Ok(self.finish(batch, BatchEnd::HostDeadline, false, window_start));
            }
            if let Some(end) = self.cut(&batch, window_start, control) {
                return Ok(self.finish(batch, end, false, window_start));
            }
            if let Some(item) = self.carry.take() {
                if self.admit(&mut batch, item, &mut window_start, control)? {
                    continue;
                }
                return Ok(self.finish(batch, BatchEnd::Records, false, window_start));
            }
            link.keep_alive()?;
            if !self.ensure_connected(link, control, started)? {
                // Cancelled, out of time or past the session: the checks above say which.
                continue;
            }
            let mut wait =
                POLL_SLICE.min(self.session.max_duration.saturating_sub(started.elapsed()));
            if let Some(start) = window_start {
                wait = wait.min(self.batch.window.saturating_sub(start.elapsed()));
            }
            if let Some(until) = control.until {
                wait = wait.min(until.saturating_duration_since(Instant::now()));
            }
            match self.feed.poll(wait) {
                Ok(FeedPoll::Item(item)) => {
                    self.failures = 0;
                    if !self.admit(&mut batch, item, &mut window_start, control)? {
                        return Ok(self.finish(batch, BatchEnd::Records, false, window_start));
                    }
                }
                Ok(FeedPoll::Idle) => {}
                Ok(FeedPoll::End) => {
                    return Ok(self.finish(batch, BatchEnd::StreamEnded, true, window_start));
                }
                Err(failure @ (FeedError::Disconnected | FeedError::Reconnect)) => {
                    // The failure is counted now and checked when the next connection is due, so
                    // whole events already read are published first, even with one attempt.
                    let since = self.connected_since.take();
                    if failure == FeedError::Reconnect {
                        self.failures = 0;
                        let paced = since.map_or_else(Instant::now, |since| {
                            since + self.session.reconnect.initial
                        });
                        self.owed = Owed::Pace(paced);
                    } else {
                        self.failures += 1;
                        self.owed = Owed::Backoff;
                    }
                    if !batch.records.is_empty() {
                        // Everything read so far is whole: publish it first, then reconnect from
                        // the position it commits.
                        return Ok(self.finish(batch, BatchEnd::Disconnected, false, window_start));
                    }
                    // Nothing but position-only events was read: start the batch again.
                    batch = Batch::empty();
                    window_start = None;
                }
                Err(error) => return Err(error),
            }
        }
    }

    /// Publish every batch through `publisher` until the session is over.
    ///
    /// A failed publication abandons the batch and stops with the failure: the committed
    /// position did not move, and the next session starts from it. A cancelled session discards
    /// its open batch the same way.
    pub fn drive(
        &mut self,
        link: &mut dyn FeedLink,
        publisher: &mut dyn BatchPublisher,
        control: &Control<'_>,
    ) -> Result<DriveReport, DriveError> {
        let mut report = DriveReport {
            batches: 0,
            records: 0,
            end: BatchEnd::Window,
        };
        loop {
            let batch = match self.next_batch(link, control) {
                Ok(batch) => batch,
                Err(error) => {
                    self.abandon();
                    return Err(DriveError::Feed(error));
                }
            };
            report.end = batch.end;
            if batch.end == BatchEnd::Cancelled {
                self.abandon();
                return Ok(report);
            }
            if !batch.records.is_empty() {
                match publisher.publish(&batch) {
                    Ok(()) => {
                        self.confirm(&batch).map_err(DriveError::Feed)?;
                        report.batches += 1;
                        report.records += batch.records.len();
                    }
                    Err(failure) => {
                        self.abandon();
                        return Err(DriveError::Publish(failure));
                    }
                }
            }
            if batch.end.is_final() {
                self.close();
                return Ok(report);
            }
        }
    }

    /// Which limit a batch has reached, if any.
    fn cut(
        &self,
        batch: &Batch,
        window_start: Option<Instant>,
        control: &Control<'_>,
    ) -> Option<BatchEnd> {
        let max_records = control.max_records.map_or(self.batch.max_records, |cap| {
            cap.min(self.batch.max_records)
        });
        let max_bytes = control
            .max_bytes
            .map_or(self.batch.max_bytes, |cap| cap.min(self.batch.max_bytes));
        if batch.records.len() >= max_records.max(1) {
            Some(BatchEnd::Records)
        } else if batch.bytes >= max_bytes && !batch.records.is_empty() {
            Some(BatchEnd::Bytes)
        } else if window_start.is_some_and(|start| start.elapsed() >= self.batch.window) {
            Some(BatchEnd::Window)
        } else {
            None
        }
    }

    fn finish(
        &mut self,
        mut batch: Batch,
        end: BatchEnd,
        over: bool,
        first_record: Option<Instant>,
    ) -> Batch {
        #[cfg(not(feature = "otel"))]
        let _ = first_record;
        batch.end = end;
        if over {
            self.over = Some(end);
        }
        if !batch.records.is_empty() {
            self.pending = Some(Pending {
                position: batch.position.clone(),
                receipt: batch.receipt(),
                #[cfg(feature = "otel")]
                timing: first_record.map(|first| (first, first.elapsed())),
            });
        }
        batch
    }

    /// Take `item` into `batch`, unless it would pass the host's record cap: then it is held
    /// back for the next batch and this returns false. An event that can never fit fails.
    fn admit(
        &mut self,
        batch: &mut Batch,
        item: FeedItem,
        window_start: &mut Option<Instant>,
        control: &Control<'_>,
    ) -> Result<bool, FeedError> {
        let records = item.records.len();
        let ever = control.max_event_records.or(control.max_records);
        if ever.is_some_and(|ever| records > ever) {
            return Err(FeedError::EventTooManyRecords);
        }
        if control
            .max_records
            .is_some_and(|room| batch.records.len().saturating_add(records) > room)
        {
            self.carry = Some(item);
            return Ok(false);
        }
        batch.items += 1;
        batch.bytes = batch.bytes.saturating_add(item.bytes);
        if item.position.is_some() {
            batch.position = item.position;
        }
        if records > 0 && window_start.is_none() {
            *window_start = Some(Instant::now());
        }
        batch.records.extend(item.records);
        Ok(true)
    }

    /// Connect if the feed is not connected, after the wait the last connection owes. False
    /// when the wait was cut short by cancellation, a deadline or the session's end, so the
    /// caller looks at those before it tries again.
    fn ensure_connected(
        &mut self,
        link: &mut dyn FeedLink,
        control: &Control<'_>,
        started: Instant,
    ) -> Result<bool, FeedError> {
        match self.owed {
            Owed::Nothing => {}
            Owed::Backoff => {
                if self.failures >= self.session.reconnect.attempts {
                    return Err(FeedError::Host(ExecutionError::StreamReconnectsExhausted));
                }
                if self.backoff(control, started, None) {
                    return Ok(false);
                }
                self.owed = Owed::Nothing;
            }
            Owed::Pace(until) => {
                if self.sleep_until(until, control, started) {
                    return Ok(false);
                }
                self.owed = Owed::Nothing;
            }
        }
        loop {
            #[cfg(feature = "otel")]
            if self.connected_since.is_none() {
                if self.attempted_connection {
                    crate::telemetry::streaming_reconnect();
                }
                self.attempted_connection = true;
            }
            match self.feed.connect(self.committed.as_deref(), link) {
                Ok(()) => {
                    self.connected_since.get_or_insert_with(Instant::now);
                    return Ok(true);
                }
                Err(FeedError::Disconnected | FeedError::Reconnect) => {
                    self.failures += 1;
                    if self.failures >= self.session.reconnect.attempts {
                        return Err(FeedError::Host(ExecutionError::StreamReconnectsExhausted));
                    }
                    // A server that said how long to wait is believed, as a request is.
                    let asked = link.retry_after();
                    if self.backoff(control, started, asked) {
                        return Ok(false);
                    }
                }
                Err(error) => return Err(error),
            }
        }
    }

    /// Wait before the next reconnect: the longer, the more failures in a row, or exactly what
    /// the server asked for (`asked`, from a `Retry-After`), never more than [`MAX_ASKED_WAIT`].
    /// True when the wait was cut short.
    fn backoff(
        &mut self,
        control: &Control<'_>,
        started: Instant,
        asked: Option<Duration>,
    ) -> bool {
        if let Some(asked) = asked {
            return self.sleep_until(Instant::now() + asked.min(MAX_ASKED_WAIT), control, started);
        }
        let reconnect = self.session.reconnect;
        let doubling = reconnect
            .initial
            .saturating_mul(1u32 << self.failures.saturating_sub(1).min(16));
        let base = match (self.failures, self.feed.retry_hint()) {
            (1, Some(hint)) => hint,
            _ => doubling,
        }
        .min(reconnect.max);
        let jitter = f64::from(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |elapsed| elapsed.subsec_nanos() % 1_000),
        ) / 1_000.0;
        let wait = base.mul_f64(1.0 + 0.2 * jitter);
        self.sleep_until(Instant::now() + wait, control, started)
    }

    /// Sleep until `end`, looking at cancellation and the limits. True when cut short.
    fn sleep_until(&self, end: Instant, control: &Control<'_>, started: Instant) -> bool {
        while Instant::now() < end {
            if (control.cancelled)()
                || started.elapsed() >= self.session.max_duration
                || control.until.is_some_and(|until| Instant::now() >= until)
            {
                return true;
            }
            std::thread::sleep(SLEEP_SLICE.min(end.saturating_duration_since(Instant::now())));
        }
        false
    }
}

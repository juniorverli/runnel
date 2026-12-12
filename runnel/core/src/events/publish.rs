//! The publication after a commit, and the preparation before it: the cursor that records how far
//! events were published.
//!
//! The cursor is a compare-and-swap object in the connection's control state. It names the newest
//! committed run whose events are all published or skipped (`run_id` absent: the beginning of the
//! history). It moves only past runs whose every event was accepted by the publisher, or whose row
//! could not become an event and was counted as skipped.
//!
//! Before a run commits, [`prepare_run`] creates the cursor when it does not exist, anchored at the
//! newest run already in the history. The anchor is recorded before the run's commit, so a run whose
//! publication never happens (a crash, a table snapshot still pending) is covered by the next
//! publication that succeeds. The first run of a connection anchors at the beginning, so no commit made
//! before events were configured is published.
//!
//! [`publish_after_commit`] never creates a cursor. A missing cursor after a commit means the
//! preparation did not record one, so nothing is published and an operator must decide.
//!
//! A publication does a bounded amount of work: at most [`PublicationBudget::max_objects`] committed
//! objects and about [`PublicationBudget::max_events`] events. What is left stays pending for the next
//! publication, and the report counts it from the history without reading it.
//!
//! An `append_deduped` run commits the complete merged table, so its entry publishes only the rows
//! whose key the table before it did not hold: an update of an existing key has no event. Any other
//! entry publishes every row it wrote.
//!
//! The cursor also holds a position inside the first run it has not covered (schema version 2): the
//! committed object, by index, and the row offset in it. The position is saved after every batch the
//! publisher accepted, so a publication that is killed resumes there and sends each remaining event
//! once. Delivery stays at-least-once: the batch in flight at the kill may be sent again.
use super::message::EventMessage;
use super::port::{EventError, EventPublisher, PublishLimits};
use super::spec::EventSpec;
use crate::commit::{
    CasResult, CommitControlPort, CommitPointer, CommittedRun, HistoryAnchor, MAX_OBJECT_BYTES,
    ObjectRef, WriteMode, committed_runs_after, newest_committed_run, parse_pointer_object,
    pointer_path, stream_view_before_run,
};
use crate::digest::sha256_hex;
use crate::downstream_trigger::{CommitNotification, RUN_COMMITTED_EVENT_TYPE};
use crate::mapping::OutputIdentity;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::time::Duration;

mod run_blocks;

use run_blocks::{
    RunBlock, Start, blocks_within, durable_blocks, progress_of, run_blocks, validated_start,
};

/// The cursor format without a position. A cursor that holds none is written in this format, so it is
/// byte for byte what earlier builds wrote.
pub const CURSOR_SCHEMA_VERSION: u32 = 1;
/// The cursor format that carries a [`ResumePosition`]. It is written only while a run is partly published.
pub const CURSOR_SCHEMA_VERSION_POSITION: u32 = 2;
/// The cursor object's file name, under the connection's control prefix.
pub const EVENT_CURSOR_FILE: &str = "event-cursor.json";
/// The most committed objects one publication reads, unless a single run has more.
pub const DEFAULT_MAX_OBJECTS: usize = 256;
/// The most events one publication sends, checked between runs.
pub const DEFAULT_MAX_EVENTS: u64 = 50_000;
/// The longest any one control-store read or write may take.
const CONTROL_TIMEOUT: Duration = Duration::from_secs(60);

/// How much one publication may do. The defaults bound the work a run does before it returns.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PublicationBudget {
    /// The most committed objects read by one publication. A run is never split, so a run with
    /// more objects than this is still published whole, as the first run of the publication.
    pub max_objects: usize,
    /// The most events sent by one publication. Checked before each run starts.
    pub max_events: u64,
}

impl Default for PublicationBudget {
    fn default() -> Self {
        Self {
            max_objects: DEFAULT_MAX_OBJECTS,
            max_events: DEFAULT_MAX_EVENTS,
        }
    }
}

/// The control-store path of a connection's event cursor.
pub fn event_cursor_path(connection_id: &str) -> String {
    format!("connections/{connection_id}/{EVENT_CURSOR_FILE}")
}

/// Decodes one committed object of a stream into the rows it holds, with the `_runnel_*` columns.
/// The adapter reads the stream's schema from the control store; the core does not decode formats.
pub trait RowDecoder<C: CommitControlPort + ?Sized> {
    /// Prepare any control-store metadata (such as cached schemas) before decoding batches for `identity`.
    fn prepare(&mut self, _control: &mut C, _identity: &OutputIdentity) -> Result<(), EventError> {
        Ok(())
    }

    /// Stream decoded batches of `bytes` to `on_batch` without buffering the whole object.
    /// Returns `Ok(true)` if handled, or `Ok(false)` to fall back to [`rows`](Self::rows).
    fn decode_batches(
        &mut self,
        _stream: &str,
        _identity: &OutputIdentity,
        _object: &ObjectRef,
        _bytes: &[u8],
        _on_batch: &mut dyn FnMut(&[Value]) -> Result<(), EventError>,
    ) -> Result<bool, EventError> {
        Ok(false)
    }

    /// The rows of `bytes`, the committed object `object` of `stream`, whose view has `identity`.
    ///
    /// # Errors
    /// `DecodeFailed` when the object is not a committed object of that identity, or a read it needs fails.
    fn rows(
        &mut self,
        control: &mut C,
        stream: &str,
        identity: &OutputIdentity,
        object: &ObjectRef,
        bytes: &[u8],
    ) -> Result<Vec<Value>, EventError>;
}

/// What one publication did.
#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub struct EventReport {
    /// Events the publisher accepted in this call.
    pub published: u64,
    /// Rows whose event could not be built. Each was skipped and counted, and the cursor moved past it.
    pub skipped: u64,
    /// The first reason a row was skipped.
    pub skip_reason: Option<EventError>,
    /// Committed runs the cursor has not moved past. They stay pending for the next publication.
    pub pending_runs: u64,
    /// Rows in those runs, counted from the history without reading them. An upper bound on the events
    /// still owed, since a row may not match the condition.
    pub pending_rows: u64,
    /// The failure that stopped the publication. The cursor stays at the last run it fully covered.
    pub error: Option<EventError>,
    /// Whether the cursor moved in this call.
    pub cursor_advanced: bool,
    /// The SHA-256 of the committed object that stopped the publication, when an object did. The object is
    /// named by its digest because a path can carry a stream name, which logs never hold.
    pub error_object: Option<String>,
    /// The run whose committed history entry stopped the publication, when a read, decode or stream
    /// lookup did. Its events stay pending with the cursor before it.
    pub error_run: Option<String>,
    /// The run the cursor names after the call: the newest run it covers. `None` is the beginning of
    /// the history, or a cursor that could not be read.
    pub cursor_run_id: Option<String>,
    /// The position the publication resumed from, when the cursor held one: the run was partly published
    /// by an earlier publication that did not finish.
    pub resumed_from: Option<ResumePosition>,
}

/// A position inside a run that is partly published: the committed object of the run by index, with its
/// digest and record count so a stale position is detected, and the number of its rows already handled.
/// Every object before it is handled. The run's objects count in history order: its entries in commit
/// order, each entry's objects in order.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ResumePosition {
    /// The run, which is the first run the cursor has not covered.
    pub run_id: String,
    /// The index of the object in the run.
    pub object: usize,
    /// The SHA-256 of that object, from the history.
    pub object_sha256: String,
    /// The number of records the history gives that object.
    pub records: u64,
    /// The rows of the object already published, skipped or outside the delta.
    pub row: u64,
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct Cursor {
    schema_version: u32,
    connection_id: String,
    /// The newest run whose events are all published or skipped. Absent: the beginning of the history.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    run_id: Option<String>,
    /// The pointer generation of the commit that the cursor was last set at.
    pointer_generation: u64,
    /// Schema version 2 only: where the run after `run_id` was left when a publication stopped inside it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    position: Option<ResumePosition>,
}

/// Where the event cursor stood before a run, from the read [`prepare_run`] makes anyway.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CursorBefore {
    /// The newest run whose events were all published or skipped; `None` is the beginning of the
    /// history.
    At(Option<String>),
    /// The stored cursor could not be decoded, or another run created it meanwhile: a
    /// publication finds out.
    Unknown,
}

impl CursorBefore {
    /// Whether events wait for a publication, given the newest committed run of the history
    /// (`None` when it is not known): every case but a cursor at that very run.
    pub fn pending(&self, newest_committed_run: Option<&str>) -> bool {
        match (self, newest_committed_run) {
            (Self::At(Some(cursor)), Some(newest)) => cursor != newest,
            _ => true,
        }
    }
}

/// Before a run commits: makes sure the connection has an event cursor. When none exists, it is
/// created at the newest run in the history, or at the beginning of an empty history. A cursor that
/// exists, in any state, is left alone: a publication reports a bad one, and an operator repairs it.
/// Returns where the cursor stood, so a run that commits nothing can tell, without another read,
/// whether earlier events still wait.
///
/// # Errors
/// `CursorUnavailable` when the control store cannot read or create the cursor, and `ReadFailed` when
/// the commit history cannot be read. The run must not start, because its events could not be covered.
pub fn prepare_run<C>(control: &mut C, connection_id: &str) -> Result<CursorBefore, EventError>
where
    C: CommitControlPort + ?Sized,
{
    match control.read(&event_cursor_path(connection_id), CONTROL_TIMEOUT) {
        Err(_) => return Err(EventError::CursorUnavailable),
        Ok(Some(stored)) => {
            return Ok(serde_json::from_slice::<Cursor>(&stored.bytes)
                .ok()
                // A cursor that holds a position (the newer format) stands inside a run that is
                // partly published, so it reads as unknown here and the events count as pending.
                .filter(|cursor| {
                    cursor.schema_version == CURSOR_SCHEMA_VERSION
                        && cursor.position.is_none()
                        && cursor.connection_id == connection_id
                })
                .map_or(CursorBefore::Unknown, |cursor| {
                    CursorBefore::At(cursor.run_id)
                }));
        }
        Ok(None) => {}
    }
    let (anchor, generation) = match control.read(&pointer_path(connection_id), CONTROL_TIMEOUT) {
        Err(_) => return Err(EventError::ReadFailed),
        Ok(None) => (None, 0),
        Ok(Some(stored)) => {
            let pointer = parse_pointer_object(&stored).map_err(|_| EventError::ReadFailed)?;
            let newest = newest_committed_run(control, connection_id, &pointer, CONTROL_TIMEOUT)
                .map_err(|_| EventError::ReadFailed)?;
            (newest, stored.generation)
        }
    };
    match write_cursor(
        control,
        connection_id,
        anchor.clone(),
        generation,
        None,
        None,
    ) {
        Ok(_) => Ok(CursorBefore::At(anchor)),
        // Another run created it first: where it stands is not known without reading it again.
        Err(EventError::CursorConflict) => Ok(CursorBefore::Unknown),
        Err(error) => Err(error),
    }
}

/// Publishes the events the commit history holds after the cursor, within `budget`, then moves the
/// cursor past the runs it fully covered. Call only after the run's commit is durable and any table
/// snapshot the destination publishes is in place. A run that did not commit has no history entries, so
/// nothing is published for it.
///
/// `durable_through` is the newest run whose snapshot the destination reports in place, or `None` when
/// every committed run is durable. Only the runs up to and including that run are published. A run that
/// committed after the snapshot waits for a publication whose snapshot covers it, so none of its events goes
/// out before its rows are in the catalog.
///
/// A cursor that holds a position resumes inside its run. The cursor is saved after every batch the
/// publisher accepted, so a failure or a kill leaves it at the last accepted batch.
pub fn publish_after_commit<C, P, D>(
    control: &mut C,
    publisher: &mut P,
    decoder: &mut D,
    spec: &EventSpec,
    connection_id: &str,
    budget: PublicationBudget,
    durable_through: Option<&str>,
) -> EventReport
where
    C: CommitControlPort,
    P: EventPublisher,
    D: RowDecoder<C>,
{
    let mut report = EventReport::default();
    let (pointer, generation) = match read_pointer(control, connection_id) {
        Ok(read) => read,
        Err(error) => return failed(report, error),
    };
    let (runs, cursor, expected, has_older) = match read_cursor(control, connection_id) {
        Err(error) => return failed(report, error),
        Ok(None) => return failed(report, EventError::CursorInvalid),
        Ok(Some((cursor, object_generation))) => {
            report.cursor_run_id.clone_from(&cursor.run_id);
            let anchor = cursor
                .run_id
                .clone()
                .map_or(HistoryAnchor::Beginning, HistoryAnchor::AfterRun);
            let has_older = matches!(anchor, HistoryAnchor::AfterRun(_));
            match committed_runs_after(control, connection_id, &pointer, &anchor, CONTROL_TIMEOUT) {
                Ok(Some(runs)) => (runs, cursor, object_generation, has_older),
                Ok(None) => return failed(report, EventError::CursorInvalid),
                Err(_) => return failed(report, EventError::ReadFailed),
            }
        }
    };
    let blocks = run_blocks(&runs);
    let start = match &cursor.position {
        None => Start::default(),
        Some(position) => match validated_start(&blocks, position) {
            Some(start) => {
                report.resumed_from = Some(position.clone());
                start
            }
            None => {
                report.error_run = Some(position.run_id.clone());
                return failed(report, EventError::CursorPositionStale);
            }
        },
    };
    if blocks.is_empty() {
        return report;
    }
    let durable = durable_blocks(&blocks, durable_through);
    let this_time = blocks_within(&blocks[..durable], budget.max_objects);
    let limits = publisher.limits();
    let mut walker = Walker {
        control,
        publisher,
        decoder,
        spec,
        pointer: &pointer,
        connection_id,
        runs: &runs,
        blocks: &blocks[..this_time],
        has_older,
        limits,
        batch: Batch::default(),
        scan: Scan::default(),
        saver: Saver {
            connection_id,
            pointer_generation: generation,
            expected,
            base_run: cursor.run_id.clone(),
            last: (cursor.run_id.clone(), cursor.position.clone()),
        },
        carry: BTreeMap::new(),
        next: Next::default(),
    };
    walker.walk(budget.max_events, start);
    let Walker { scan, saver, .. } = walker;
    report.published = scan.published;
    report.skipped = scan.skipped;
    report.skip_reason = scan.skip_reason;
    report.error = scan.publish_error.or(scan.stop_error);
    report.error_object = scan.stop_object;
    // The run is named only when the walk stopped and no publish call failed, so the named run is the one
    // whose entry produced the reported error.
    report.error_run = if scan.publish_error.is_none() {
        scan.stop_run
    } else {
        None
    };
    let covered = scan.covered;
    report.pending_runs = (blocks.len() - covered) as u64;
    report.pending_rows = blocks[covered..].iter().map(|block| block.rows).sum();
    if saver.last.0 != cursor.run_id {
        report.cursor_advanced = true;
    }
    report.cursor_run_id = saver.last.0;
    report
}

/// The outcome of the events of the runs one publication takes.
#[derive(Default)]
struct Scan {
    published: u64,
    skipped: u64,
    skip_reason: Option<EventError>,
    /// Runs whose objects were all read.
    built_blocks: usize,
    /// Runs the cursor covers whole, as last saved.
    covered: usize,
    /// The first failed publish call. Nothing more is read or sent after it.
    publish_error: Option<EventError>,
    /// The read, decode or cursor failure that stopped the walk.
    stop_error: Option<EventError>,
    /// The digest of the object whose read or decode stopped the walk.
    stop_object: Option<String>,
    /// The run whose committed entry stopped the walk, for a stop that is not a failed publish call.
    stop_run: Option<String>,
    /// A failed publish call or cursor write: nothing more is sent or saved.
    halted: bool,
}

/// The next row the walk handles: the run (an index among the blocks of this publication), the object
/// of that run by index, and the row offset in the object.
#[derive(Clone, Copy, Debug, Default)]
struct Next {
    block: usize,
    object: usize,
    row: usize,
}

/// The keys of one table: each row's key, hashed to 128 bits, and the versions of the rows that have no
/// usable key. A row without a key is compared by its version instead, so an unchanged row with a bad key
/// is not counted as skipped on every run.
#[derive(Default)]
struct TableKeys {
    keys: HashSet<u128>,
    unkeyed: HashSet<u128>,
}

fn digest128(text: &str) -> u128 {
    let hex = sha256_hex(text.as_bytes());
    u128::from_str_radix(&hex[..32], 16).unwrap_or_default()
}

impl TableKeys {
    fn row_key(spec: &EventSpec, row: &Value) -> Result<u128, Option<u128>> {
        match spec.row_key(row) {
            Some(key) => Ok(digest128(&key)),
            None => Err(spec_version(spec, row).map(digest128)),
        }
    }

    fn insert(&mut self, spec: &EventSpec, row: &Value) {
        match Self::row_key(spec, row) {
            Ok(key) => {
                self.keys.insert(key);
            }
            Err(Some(version)) => {
                self.unkeyed.insert(version);
            }
            Err(None) => {}
        }
    }

    /// Whether the table holds the row: by key, or by version for a row with no usable key.
    fn holds(&self, spec: &EventSpec, row: &Value) -> bool {
        match Self::row_key(spec, row) {
            Ok(key) => self.keys.contains(&key),
            Err(Some(version)) => self.unkeyed.contains(&version),
            Err(None) => false,
        }
    }
}

fn spec_version<'a>(spec: &EventSpec, row: &'a Value) -> Option<&'a str> {
    row.get(&spec.raw_id_column)
        .and_then(Value::as_str)
        .filter(|version| !version.is_empty())
}

/// The table an entry is compared with: every row is an event when the entry is not a deduplicated
/// table, or when the previous table cannot be decoded under the current schema.
enum Previous {
    Everything,
    Table(TableKeys),
}

/// What one walk persists: the cursor, replaced after every accepted batch.
struct Saver<'a> {
    connection_id: &'a str,
    pointer_generation: u64,
    /// The cursor object's generation, moved by each write this publication made.
    expected: u64,
    /// The run the cursor named when the publication started.
    base_run: Option<String>,
    /// The run and position the cursor holds now.
    last: (Option<String>, Option<ResumePosition>),
}

struct Walker<'a, C, P, D> {
    control: &'a mut C,
    publisher: &'a mut P,
    decoder: &'a mut D,
    spec: &'a EventSpec,
    pointer: &'a CommitPointer,
    connection_id: &'a str,
    /// Every pending history entry, oldest first.
    runs: &'a [CommittedRun],
    /// The runs this publication takes.
    blocks: &'a [RunBlock<'a>],
    /// Whether the history holds entries before the pending ones.
    has_older: bool,
    limits: PublishLimits,
    batch: Batch,
    scan: Scan,
    saver: Saver<'a>,
    /// The keys of the table the last deduplicated entry of a stream held, for the stream's next entry.
    carry: BTreeMap<String, TableKeys>,
    next: Next,
}

/// Whether the walk goes on.
#[derive(PartialEq, Eq)]
enum Flow {
    Continue,
    Stop,
}

impl<C, P, D> Walker<'_, C, P, D>
where
    C: CommitControlPort,
    P: EventPublisher,
    D: RowDecoder<C>,
{
    /// Reads the objects of each run, builds its events and publishes them in batches within the
    /// publisher's limits. A row whose event cannot be built is skipped and counted. A failed publish call,
    /// a failed cursor write, or a read or decode failure stops the walk. The cursor is saved after every
    /// accepted batch, and once more at the end.
    fn walk(&mut self, max_events: u64, start: Start) {
        let blocks = self.blocks;
        for (index, block) in blocks.iter().enumerate() {
            if self.scan.built_blocks > 0 && self.scan.published + self.batch.len() >= max_events {
                break;
            }
            if self.spec.commit_notifications
                && self
                    .pointer
                    .active_run
                    .as_ref()
                    .is_some_and(|active| active.run_id == block.run_id)
            {
                // A checkpoint can be visible while the producer still holds its run lease.
                break;
            }
            let from = if index == 0 { start } else { Start::default() };
            if self.run_block(index, block, from) == Flow::Stop {
                break;
            }
            if self.spec.commit_notifications
                && self.queue_commit_notification(index, block) == Flow::Stop
            {
                break;
            }
            self.scan.built_blocks += 1;
            self.next = Next {
                block: index + 1,
                ..Next::default()
            };
        }
        // The events built so far are valid: they go out, and the cursor covers the runs they complete.
        self.flush_and_save();
    }

    fn queue_commit_notification(&mut self, index: usize, block: &RunBlock<'_>) -> Flow {
        // If we flush the row batch here, save its progress without covering this run's
        // notification. A retry can resume at the end of the last object's rows.
        self.next = Next {
            block: index,
            ..Next::default()
        };
        if let Some(last) = block
            .objects
            .checked_sub(1)
            .and_then(|last| block.object(last))
        {
            self.next.object = block.objects - 1;
            self.next.row = last.records as usize;
        }
        let streams: BTreeSet<_> = block
            .entries
            .iter()
            .map(|entry| entry.stream.clone())
            .collect();
        let notification = CommitNotification {
            connection_id: self.connection_id.to_owned(),
            run_id: block.run_id.clone(),
            streams: streams.into_iter().collect(),
        };
        let event_type = RUN_COMMITTED_EVENT_TYPE;
        let id = super::message::event_id(event_type, self.connection_id, &block.run_id);
        let message = serde_json::to_value(notification)
            .map_err(|_| EventError::RowInvalid)
            .and_then(|data| self.spec.domain_message(event_type, &id, &data));
        let message = match message {
            Ok(message) => message,
            Err(error) => {
                self.stop(error, None, block);
                return Flow::Stop;
            }
        };
        let encoded = self.publisher.encoded_bytes(&message);
        if !Batch::default().fits(encoded, self.limits) {
            self.stop(EventError::MessageTooLarge, None, block);
            return Flow::Stop;
        }
        if !self.batch.fits(encoded, self.limits) {
            self.flush_and_save();
            if self.scan.halted {
                return Flow::Stop;
            }
        }
        self.batch.push(message, encoded);
        Flow::Continue
    }

    fn stop(&mut self, error: EventError, object: Option<&ObjectRef>, block: &RunBlock<'_>) {
        self.scan.stop_error = Some(error);
        self.scan.stop_object = object.map(|object| object.sha256.clone());
        self.scan.stop_run = Some(block.run_id.clone());
    }

    fn run_block(&mut self, index: usize, block: &RunBlock<'_>, start: Start) -> Flow {
        let mut first_object = 0;
        for (offset, entry) in block.entries.iter().enumerate() {
            let first = first_object;
            first_object += entry.objects.len();
            if start.object > 0 && first_object <= start.object {
                continue;
            }
            let Some(view) = self.pointer.streams.get(&entry.stream) else {
                self.stop(EventError::StreamRemoved, None, block);
                return Flow::Stop;
            };
            let deduped = entry.mode == WriteMode::AppendDeduped;
            let previous = if deduped {
                match self.previous_table(block.first_entry + offset, entry, &view.identity) {
                    Ok(previous) => previous,
                    Err((error, object)) => {
                        self.stop(error, object.as_ref(), block);
                        return Flow::Stop;
                    }
                }
            } else {
                self.carry.remove(&entry.stream);
                Previous::Everything
            };
            let mut built = TableKeys::default();
            let mut complete = true;
            for (position, object) in entry.objects.iter().enumerate() {
                let object_index = first + position;
                if object_index < start.object {
                    complete = false;
                    continue;
                }
                let skip = if object_index == start.object {
                    start.row
                } else {
                    0
                };
                complete &= skip == 0;
                self.next = Next {
                    block: index,
                    object: object_index,
                    row: skip,
                };
                let mut row_index = 0usize;
                let mut stopped = false;
                let stream_name = &entry.stream;
                let spec = self.spec;
                let previous_ref = &previous;
                let bytes = match self.read_object_bytes(object) {
                    Ok(bytes) => bytes,
                    Err(error) => {
                        self.stop(error, Some(object), block);
                        return Flow::Stop;
                    }
                };
                if let Err(error) = self.decoder.prepare(self.control, &view.identity) {
                    self.stop(error, Some(object), block);
                    return Flow::Stop;
                }
                let handled = {
                    let mut process_batch = |rows: &[Value]| -> Result<(), EventError> {
                        for row in rows {
                            let current = row_index;
                            row_index += 1;
                            if current < skip {
                                continue;
                            }
                            self.next.row = current;
                            if deduped {
                                built.insert(spec, row);
                                if let Previous::Table(table) = previous_ref
                                    && table.holds(spec, row)
                                {
                                    continue;
                                }
                            }
                            if push_row_parts(
                                self.control,
                                self.publisher,
                                spec,
                                self.blocks,
                                self.limits,
                                &mut self.batch,
                                &mut self.scan,
                                &mut self.saver,
                                &self.next,
                                stream_name,
                                row,
                            ) == Flow::Stop
                            {
                                stopped = true;
                                return Ok(());
                            }
                        }
                        Ok(())
                    };
                    self.decoder.decode_batches(
                        stream_name,
                        &view.identity,
                        object,
                        &bytes,
                        &mut process_batch,
                    )
                };
                let handled = match handled {
                    Ok(handled) => handled,
                    Err(error) => {
                        self.stop(error, Some(object), block);
                        return Flow::Stop;
                    }
                };
                if !handled {
                    let rows = match self.decoder.rows(
                        self.control,
                        stream_name,
                        &view.identity,
                        object,
                        &bytes,
                    ) {
                        Ok(rows) => rows,
                        Err(error) => {
                            self.stop(error, Some(object), block);
                            return Flow::Stop;
                        }
                    };
                    for (idx, row) in rows.iter().enumerate().skip(skip) {
                        self.next.row = idx;
                        if deduped {
                            built.insert(spec, row);
                            if let Previous::Table(table) = previous_ref
                                && table.holds(spec, row)
                            {
                                continue;
                            }
                        }
                        if push_row_parts(
                            self.control,
                            self.publisher,
                            spec,
                            self.blocks,
                            self.limits,
                            &mut self.batch,
                            &mut self.scan,
                            &mut self.saver,
                            &self.next,
                            stream_name,
                            row,
                        ) == Flow::Stop
                        {
                            stopped = true;
                            break;
                        }
                    }
                }
                if stopped {
                    return Flow::Stop;
                }
                self.next = Next {
                    block: index,
                    object: object_index + 1,
                    row: 0,
                };
            }
            if deduped && complete {
                self.carry.insert(entry.stream.clone(), built);
            } else {
                self.carry.remove(&entry.stream);
            }
        }
        Flow::Continue
    }

    /// The event of one row goes into the batch. A row whose event cannot be built is skipped and counted.
    #[allow(dead_code)]
    fn push_row(&mut self, stream: &str, row: &Value) -> Flow {
        push_row_parts(
            self.control,
            self.publisher,
            self.spec,
            self.blocks,
            self.limits,
            &mut self.batch,
            &mut self.scan,
            &mut self.saver,
            &self.next,
            stream,
            row,
        )
    }

    /// Reads the raw bytes of one committed object within `MAX_OBJECT_BYTES`.
    fn read_object_bytes(&mut self, object: &ObjectRef) -> Result<Vec<u8>, EventError> {
        let max = usize::try_from(object.bytes)
            .ok()
            .filter(|bytes| *bytes <= MAX_OBJECT_BYTES)
            .ok_or(EventError::ObjectTooLarge)?;
        self.control
            .read_output(object, max, CONTROL_TIMEOUT)
            .map_err(|_| EventError::ReadFailed)
    }

    /// Reads and decodes one committed object of `stream`.
    fn read_rows(
        &mut self,
        stream: &str,
        identity: &OutputIdentity,
        object: &ObjectRef,
    ) -> Result<Vec<Value>, EventError> {
        let bytes = self.read_object_bytes(object)?;
        self.decoder
            .rows(self.control, stream, identity, object, &bytes)
    }

    /// The table the deduplicated entry at `global` is compared with: the stream's view just before it.
    /// The keys the walk built from the stream's previous entry are reused; otherwise the view is read.
    /// A previous table written under another schema cannot be decoded, and then every row of the entry
    /// is an event, once.
    fn previous_table(
        &mut self,
        global: usize,
        entry: &CommittedRun,
        identity: &OutputIdentity,
    ) -> Result<Previous, (EventError, Option<ObjectRef>)> {
        if let Some(table) = self.carry.remove(&entry.stream) {
            return Ok(Previous::Table(table));
        }
        let view = self
            .previous_view(global, &entry.stream)
            .map_err(|_| (EventError::ReadFailed, None))?;
        let mut table = TableKeys::default();
        for object in &view {
            match self.read_rows(&entry.stream, identity, object) {
                Ok(rows) => rows.iter().for_each(|row| table.insert(self.spec, row)),
                Err(EventError::SchemaMismatch) => return Ok(Previous::Everything),
                Err(error) => return Err((error, Some(object.clone()))),
            }
        }
        Ok(Previous::Table(table))
    }

    /// The objects the stream's view held just before the pending entry at `global`, oldest first.
    fn previous_view(
        &mut self,
        global: usize,
        stream: &str,
    ) -> Result<Vec<ObjectRef>, crate::commit::CommitError> {
        let mut newer: Vec<&[ObjectRef]> = Vec::new();
        let mut replaced = false;
        for entry in self.runs[..global]
            .iter()
            .rev()
            .filter(|entry| entry.stream == stream)
        {
            newer.push(&entry.objects);
            if entry.mode != WriteMode::Append {
                replaced = true;
                break;
            }
        }
        let mut view = Vec::new();
        if !replaced && self.has_older {
            view = stream_view_before_run(
                self.control,
                self.connection_id,
                self.pointer,
                &self.runs[0].run_id,
                stream,
                CONTROL_TIMEOUT,
            )?;
        }
        for objects in newer.iter().rev() {
            view.extend(objects.iter().cloned());
        }
        Ok(view)
    }

    /// Sends the batch, then saves the cursor at the next row. After a failed call nothing is sent and
    /// the cursor stays where the last accepted batch left it, so the batch counts as pending.
    fn flush_and_save(&mut self) {
        flush_and_save_parts(
            self.control,
            self.publisher,
            self.spec,
            self.blocks,
            &mut self.batch,
            &mut self.scan,
            &mut self.saver,
            &self.next,
        );
    }

    /// Writes the cursor for the next row, unless it already says so.
    #[allow(dead_code)]
    fn save(&mut self) -> Result<(), EventError> {
        save_cursor(
            self.control,
            self.blocks,
            &mut self.scan,
            &mut self.saver,
            &self.next,
        )
    }

    /// The runs covered whole before the next row, and the position inside the run that holds it.
    #[allow(dead_code)]
    fn progress(&self) -> (usize, Option<ResumePosition>) {
        progress_of(self.blocks, &self.next)
    }
}

#[allow(clippy::too_many_arguments)]
fn push_row_parts<C: CommitControlPort, P: EventPublisher>(
    control: &mut C,
    publisher: &mut P,
    spec: &EventSpec,
    blocks: &[RunBlock<'_>],
    limits: PublishLimits,
    batch: &mut Batch,
    scan: &mut Scan,
    saver: &mut Saver<'_>,
    next: &Next,
    stream: &str,
    row: &Value,
) -> Flow {
    let message = match spec.message(stream, row) {
        Ok(Some(message)) => message,
        Ok(None) => return Flow::Continue,
        Err(error) => {
            scan.skipped += 1;
            scan.skip_reason.get_or_insert(error);
            return Flow::Continue;
        }
    };
    let encoded = publisher.encoded_bytes(&message);
    if limits.request_overhead + encoded > limits.max_bytes {
        scan.skipped += 1;
        scan.skip_reason.get_or_insert(EventError::MessageTooLarge);
        return Flow::Continue;
    }
    if !batch.fits(encoded, limits) {
        flush_and_save_parts(control, publisher, spec, blocks, batch, scan, saver, next);
        if scan.halted {
            return Flow::Stop;
        }
    }
    batch.push(message, encoded);
    Flow::Continue
}

#[allow(clippy::too_many_arguments)]
fn flush_and_save_parts<C: CommitControlPort, P: EventPublisher>(
    control: &mut C,
    publisher: &mut P,
    spec: &EventSpec,
    blocks: &[RunBlock<'_>],
    batch: &mut Batch,
    scan: &mut Scan,
    saver: &mut Saver<'_>,
    next: &Next,
) {
    if scan.halted {
        batch.clear();
        return;
    }
    if !batch.is_empty() {
        match publisher.publish(spec.topic(), &batch.messages) {
            Ok(()) => scan.published += batch.len(),
            Err(failure) => {
                scan.publish_error = Some(EventError::Publish(failure));
                scan.halted = true;
                batch.clear();
                return;
            }
        }
        batch.clear();
    }
    if let Err(error) = save_cursor(control, blocks, scan, saver, next) {
        scan.stop_error.get_or_insert(error);
        scan.halted = true;
    }
}

fn save_cursor<C: CommitControlPort>(
    control: &mut C,
    blocks: &[RunBlock<'_>],
    scan: &mut Scan,
    saver: &mut Saver<'_>,
    next: &Next,
) -> Result<(), EventError> {
    let (covered, position) = progress_of(blocks, next);
    let run_id = match covered {
        0 => saver.base_run.clone(),
        covered => Some(blocks[covered - 1].run_id.clone()),
    };
    if (run_id.clone(), position.clone()) != saver.last {
        let generation = write_cursor(
            control,
            saver.connection_id,
            run_id.clone(),
            saver.pointer_generation,
            position.clone(),
            Some(saver.expected),
        )?;
        saver.expected = generation;
        saver.last = (run_id, position);
    }
    scan.covered = covered;
    Ok(())
}

/// The events waiting for one publish call.
#[derive(Default)]
struct Batch {
    messages: Vec<EventMessage>,
    bytes: usize,
}

impl Batch {
    fn len(&self) -> u64 {
        self.messages.len() as u64
    }

    fn is_empty(&self) -> bool {
        self.messages.is_empty()
    }

    /// Whether a message of `encoded` bytes keeps the request within the publisher's limits. The
    /// request body is the envelope plus each message's encoded bytes, so the sum is exact.
    fn fits(&self, encoded: usize, limits: PublishLimits) -> bool {
        self.messages.len() < limits.max_messages
            && limits.request_overhead + self.bytes + encoded <= limits.max_bytes
    }

    fn push(&mut self, message: EventMessage, encoded: usize) {
        self.bytes += encoded;
        self.messages.push(message);
    }

    fn clear(&mut self) {
        self.messages.clear();
        self.bytes = 0;
    }
}

fn failed(mut report: EventReport, error: EventError) -> EventReport {
    report.error = Some(error);
    report
}

fn read_pointer<C: CommitControlPort + ?Sized>(
    control: &mut C,
    connection_id: &str,
) -> Result<(CommitPointer, u64), EventError> {
    let stored = control
        .read(&pointer_path(connection_id), CONTROL_TIMEOUT)
        .map_err(|_| EventError::ReadFailed)?
        .ok_or(EventError::ReadFailed)?;
    let pointer = parse_pointer_object(&stored).map_err(|_| EventError::ReadFailed)?;
    Ok((pointer, stored.generation))
}

/// The cursor and its object generation. `Ok(None)` when the cursor is absent; the caller decides
/// what an absent cursor means. A store failure is transient, a bad content is not.
fn read_cursor<C: CommitControlPort + ?Sized>(
    control: &mut C,
    connection_id: &str,
) -> Result<Option<(Cursor, u64)>, EventError> {
    let Some(stored) = control
        .read(&event_cursor_path(connection_id), CONTROL_TIMEOUT)
        .map_err(|_| EventError::CursorUnavailable)?
    else {
        return Ok(None);
    };
    let cursor: Cursor =
        serde_json::from_slice(&stored.bytes).map_err(|_| EventError::CursorInvalid)?;
    let version_ok = match cursor.schema_version {
        CURSOR_SCHEMA_VERSION => cursor.position.is_none(),
        CURSOR_SCHEMA_VERSION_POSITION => true,
        _ => false,
    };
    if !version_ok || cursor.connection_id != connection_id {
        return Err(EventError::CursorInvalid);
    }
    Ok(Some((cursor, stored.generation)))
}

/// Writes the cursor: created when `expected` is `None`, otherwise replaced if its generation still
/// matches. Returns the object's new generation. A store failure is transient; a generation mismatch
/// means another writer moved the cursor.
fn write_cursor<C: CommitControlPort + ?Sized>(
    control: &mut C,
    connection_id: &str,
    run_id: Option<String>,
    pointer_generation: u64,
    position: Option<ResumePosition>,
    expected: Option<u64>,
) -> Result<u64, EventError> {
    // Only a cursor that holds a position needs the newer format; any other stays what earlier builds wrote.
    let schema_version = if position.is_some() {
        CURSOR_SCHEMA_VERSION_POSITION
    } else {
        CURSOR_SCHEMA_VERSION
    };
    let cursor = Cursor {
        schema_version,
        connection_id: connection_id.to_owned(),
        run_id,
        pointer_generation,
        position,
    };
    let bytes = serde_json::to_vec(&cursor).map_err(|_| EventError::CursorInvalid)?;
    match control.compare_and_swap(
        &event_cursor_path(connection_id),
        expected,
        bytes,
        CONTROL_TIMEOUT,
    ) {
        Ok(CasResult::Written { generation }) => Ok(generation),
        Ok(CasResult::Conflict) => Err(EventError::CursorConflict),
        Err(_) => Err(EventError::CursorUnavailable),
    }
}

//! A plan's streaming streams: the sessions it keeps from run to run, and how a run settles
//! them. The record side of the design is in [`crate::streaming`]; the read itself (one
//! micro-batch per run) is `runner::streaming`.
//!
//! A session is a [`Committer`] with its feed, made the first time a run reads the stream and kept
//! by the plan until the plan is dropped, so that one process makes many commits over one
//! connection. A run that ends settles the session: when it committed, the batch it read is
//! confirmed against the state it committed; when it failed, the batch is abandoned and the feed
//! delivers it again from the committed position.
use super::{ExecutionError, ExecutionPlan, Result, Stream};
use crate::streaming::{Committer, RecordFeed, StreamingSettings};
use serde_json::Value;
use std::{
    collections::BTreeMap,
    sync::{Mutex, MutexGuard},
};

/// The compiled `streaming` block of one stream.
#[derive(Clone, Debug)]
pub(super) struct StreamingPlan {
    pub(super) settings: StreamingSettings,
}

impl StreamingPlan {
    /// The field the position of each event is read from, as the drift check names the cursor of
    /// the stream; `None` where the position does not come from a named field.
    pub(super) fn position_field(&self) -> Option<String> {
        use crate::streaming::PositionSource;
        match &self.settings.position {
            PositionSource::Field(path) => Some(path.join(".")),
            PositionSource::EventId => Some("event id".to_owned()),
            PositionSource::None => None,
        }
    }
}

#[derive(Default)]
pub(super) struct StreamingSessions {
    sessions: Mutex<BTreeMap<usize, Committer<Box<dyn RecordFeed>>>>,
    /// Feeds a host attached for a stream before its first read.
    attached: Mutex<BTreeMap<usize, Box<dyn RecordFeed>>>,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

impl StreamingSessions {
    /// The session of stream `index`, made on first use from the feed attached for it or the
    /// feed its settings build.
    pub(super) fn session(
        &self,
        index: usize,
        settings: &StreamingSettings,
    ) -> Result<SessionGuard<'_>> {
        let mut sessions = lock(&self.sessions);
        if let std::collections::btree_map::Entry::Vacant(entry) = sessions.entry(index) {
            let feed = match lock(&self.attached).remove(&index) {
                Some(feed) => feed,
                None => settings.build_feed()?,
            };
            entry.insert(Committer::new(feed, settings.batch, settings.session));
        }
        Ok(SessionGuard { sessions, index })
    }
}

/// One session, locked for the length of a read.
pub(super) struct SessionGuard<'a> {
    sessions: MutexGuard<'a, BTreeMap<usize, Committer<Box<dyn RecordFeed>>>>,
    index: usize,
}

impl std::ops::Deref for SessionGuard<'_> {
    type Target = Committer<Box<dyn RecordFeed>>;
    fn deref(&self) -> &Self::Target {
        &self.sessions[&self.index]
    }
}

impl std::ops::DerefMut for SessionGuard<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.sessions
            .get_mut(&self.index)
            .expect("the session exists while it is locked")
    }
}

impl ExecutionPlan {
    /// Whether a selected stream is read as a stream the server keeps open: a run of this plan
    /// is then one micro-batch of a longer session, and the host runs again while the session
    /// has more (`windows_remaining` of the run's record).
    pub fn reads_streams(&self) -> bool {
        self.selected.iter().any(|&index| {
            self.streams
                .get(index)
                .is_some_and(|stream| stream.streaming.is_some())
        })
    }

    /// Give a streaming stream a feed Runnel did not open: a listener that receives records by
    /// inbound requests, for instance. It replaces the feed the stream's settings would build,
    /// and must be attached before the stream's first read. `stream_key` is the stream's key
    /// (`namespace/name`, or the name alone).
    pub fn attach_record_feed(&self, stream_key: &str, feed: Box<dyn RecordFeed>) -> Result<()> {
        let position = self
            .selected_stream_keys
            .iter()
            .position(|key| key == stream_key)
            .ok_or(ExecutionError::Configuration)?;
        let index = self.selected[position];
        if self
            .streams
            .get(index)
            .is_none_or(|stream| stream.streaming.is_none())
            || lock(&self.streaming.sessions).contains_key(&index)
        {
            return Err(ExecutionError::Configuration);
        }
        lock(&self.streaming.attached).insert(index, feed);
        Ok(())
    }

    /// Release the connections of every session. A later read opens them again from the
    /// committed position.
    pub fn close_streams(&self) {
        for session in lock(&self.streaming.sessions).values_mut() {
            session.close();
        }
    }

    /// A run ended. `committed` is what it committed (the next state of each stream), or none
    /// when it failed: each session settles the batch it handed out against it.
    pub(super) fn settle_streams(&self, committed: Option<&BTreeMap<usize, Value>>) {
        for (index, session) in lock(&self.streaming.sessions).iter_mut() {
            match committed {
                Some(states) => session.confirm_pending(
                    states
                        .get(index)
                        .and_then(|state| state.get("token"))
                        .and_then(Value::as_str)
                        .map(str::to_owned),
                ),
                None => session.abandon(),
            }
        }
    }
}

/// A streaming stream is read by a sync-token cursor and by nothing that reads it page by page.
pub(super) fn validate_stream(stream: &Stream, delegated: bool) -> Result<()> {
    if stream.streaming.is_none() {
        return Ok(());
    }
    if !stream
        .cursor
        .as_ref()
        .is_some_and(|cursor| cursor.kind == super::cursor::CursorKind::SyncToken)
        || stream.pagination.is_some()
        || stream.partition.is_some()
        || stream.async_retriever.is_some()
        || stream.pagination_reset.is_some()
        || stream.request_window_splitting.is_some()
        || stream.dynamic_schema.is_some()
        || stream.property_chunks().is_some()
        || stream.json_rpc
        || delegated
    {
        return Err(ExecutionError::Unsupported);
    }
    Ok(())
}

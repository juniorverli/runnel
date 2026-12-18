use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use serde_json::Value;

use super::cursor::{Cursor, CursorKind, integer_cursor_value, parse_cursor_datetime};
use crate::commit::MAX_BOUNDARY_RECORD_DIGESTS;
use crate::digest::canonical_sha256_hex;

/// Where a record or a committed value sits on its cursor: a date for a datetime cursor, a
/// number for an incrementing one.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum BoundaryPoint {
    Time(DateTime<Utc>),
    Count(i128),
}

/// The point `value` marks on `cursor`, or none when it is not a value of the cursor's kind (a
/// sync token has no order, so no boundary).
pub(super) fn boundary_point(cursor: &Cursor, value: &Value) -> Option<BoundaryPoint> {
    match cursor.kind {
        CursorKind::Datetime => parse_cursor_datetime(cursor, value)
            .ok()
            .map(BoundaryPoint::Time),
        CursorKind::Incrementing => integer_cursor_value(value).ok().map(BoundaryPoint::Count),
        CursorKind::SyncToken => None,
    }
}

#[derive(Default)]
pub(super) struct CursorBoundary {
    latest: Option<BoundaryPoint>,
    published: BTreeMap<String, u32>,
    replay_at: Option<BoundaryPoint>,
    remaining: BTreeMap<String, u32>,
    complete: bool,
}

impl CursorBoundary {
    pub(super) fn restore(timestamp: BoundaryPoint, published: BTreeMap<String, u32>) -> Self {
        Self {
            latest: Some(timestamp),
            replay_at: Some(timestamp),
            remaining: published.clone(),
            published,
            complete: true,
        }
    }

    pub(super) fn retain(&mut self, cursor: &Cursor, record: &Value, payload: &Value) -> bool {
        let Some(timestamp) = record
            .get(&cursor.field)
            .and_then(|value| boundary_point(cursor, value))
        else {
            return true;
        };
        // Pages may contain rows newer than the persisted boundary before they
        // contain all of its replays. Keep both timestamps independently.
        if self.latest.is_none_or(|latest| timestamp > latest) {
            self.latest = Some(timestamp);
            self.published.clear();
            self.complete = true;
        }
        if Some(timestamp) != self.latest && self.replay_at != Some(timestamp) {
            return true;
        }
        let digest = canonical_sha256_hex(payload).ok();
        if self.replay_at == Some(timestamp)
            && let Some(count) = digest
                .as_ref()
                .and_then(|digest| self.remaining.get_mut(digest))
            && *count > 0
        {
            *count -= 1;
            return false;
        }
        if Some(timestamp) == self.latest && self.complete {
            self.complete = digest.is_some_and(|digest| {
                if self.published.len() >= MAX_BOUNDARY_RECORD_DIGESTS
                    && !self.published.contains_key(&digest)
                {
                    return false;
                }
                let count = self.published.entry(digest).or_default();
                if let Some(next) = count.checked_add(1) {
                    *count = next;
                    true
                } else {
                    false
                }
            });
        }
        true
    }

    pub(super) fn records_at(&self, timestamp: BoundaryPoint) -> BTreeMap<String, u32> {
        if self.complete && self.latest == Some(timestamp) {
            self.published.clone()
        } else {
            BTreeMap::new()
        }
    }
}

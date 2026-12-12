//! The read-only object store port of a source that reads objects other writers put in a bucket.
//!
//! A source family names no storage provider. The composition root opens a store for a bucket and
//! hands it to the family, which lists the objects under a prefix and reads exact generations. A
//! generation identifies one incarnation of a name: a rewrite of the same name has another one.

use std::time::Duration;

use crate::commit::{CommitError, StagedListing};

/// Lists and reads the objects of one bucket.
pub trait SourceObjectStore: Send {
    /// Every object whose name starts with `prefix`, with its generation and last update, in any
    /// order. More than `max_objects` objects fail with [`CommitError::StagingLimitExceeded`] before
    /// more are retained.
    fn list(
        &mut self,
        prefix: &str,
        max_objects: usize,
        timeout: Duration,
    ) -> Result<Vec<StagedListing>, CommitError>;

    /// The bytes of exactly `generation` of `name`. `Ok(None)` when that generation is no longer
    /// the object: it was deleted or rewritten since it was listed. An object over `max_bytes`
    /// fails before more than `max_bytes` bytes are held.
    fn read_generation(
        &mut self,
        name: &str,
        generation: u64,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<Option<Vec<u8>>, CommitError>;
}

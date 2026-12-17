//! A reader that keeps the start of the body it reads, so a failed upload can begin again.
//!
//! The body of a raw file is a stream: it cannot be read twice. The upload of that body runs
//! through a small pipe in `runnel-gcs-client`, so by the time the store answers a refused session
//! the reader is already a few blocks ahead. [`ReplayReader`] keeps up to [`REPLAY_LIMIT_BYTES`] of
//! what it has read. [`ReplayReader::rewind`] starts the next attempt from the first byte while
//! everything read is still held; once more than the limit was read, nothing is held and the
//! rewind is refused, so a body is never sent twice from different positions.
use std::io::Read;

/// The most a [`ReplayReader`] keeps: three blocks of 256 KiB, which is what the client's pipe
/// reads ahead of the network (two blocks in the pipe and one the reader holds). A failure before
/// the first byte of the body is sent, or a body that fits in this, can be repeated.
pub(crate) const REPLAY_LIMIT_BYTES: usize = 3 * 256 * 1024;

/// Reads `inner` and keeps the first [`REPLAY_LIMIT_BYTES`] bytes it returns.
pub(crate) struct ReplayReader<'a> {
    inner: &'a mut (dyn Read + Send),
    /// Every byte read from `inner` so far, while the whole of it fits in `limit`.
    kept: Vec<u8>,
    /// How many of the kept bytes the caller has read in this pass.
    position: usize,
    limit: usize,
    /// More than `limit` bytes were read: nothing is kept and no pass can begin again.
    overflowed: bool,
    /// `inner` returned end of data; it is not read again.
    ended: bool,
}

impl<'a> ReplayReader<'a> {
    /// A reader over `inner` that keeps up to [`REPLAY_LIMIT_BYTES`].
    pub(crate) fn new(inner: &'a mut (dyn Read + Send)) -> Self {
        Self::with_limit(inner, REPLAY_LIMIT_BYTES)
    }

    /// A reader over `inner` that keeps up to `limit` bytes.
    pub(crate) fn with_limit(inner: &'a mut (dyn Read + Send), limit: usize) -> Self {
        Self {
            inner,
            kept: Vec::new(),
            position: 0,
            limit,
            overflowed: false,
            ended: false,
        }
    }

    /// Begin the next pass at the first byte. `false` when more than the limit was read, so some
    /// of the body is gone; the reader is then left as it was.
    pub(crate) fn rewind(&mut self) -> bool {
        if self.overflowed {
            return false;
        }
        self.position = 0;
        true
    }
}

impl Read for ReplayReader<'_> {
    fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
        if self.position < self.kept.len() {
            let count = buffer.len().min(self.kept.len() - self.position);
            buffer[..count].copy_from_slice(&self.kept[self.position..self.position + count]);
            self.position += count;
            return Ok(count);
        }
        if self.ended {
            return Ok(0);
        }
        let count = self.inner.read(buffer)?;
        if count == 0 {
            self.ended = true;
            return Ok(0);
        }
        if !self.overflowed {
            if self.kept.len() + count > self.limit {
                self.overflowed = true;
                self.kept = Vec::new();
                self.position = 0;
            } else {
                self.kept.extend_from_slice(&buffer[..count]);
                self.position = self.kept.len();
            }
        }
        Ok(count)
    }
}

#[cfg(test)]
#[path = "../tests/unit/upload_replay/tests.rs"]
mod tests;

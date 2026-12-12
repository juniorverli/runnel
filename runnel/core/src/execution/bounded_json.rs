//! Measure a JSON value without allocating its complete serialized form.
use serde::Serialize;
use std::io::{self, Write};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BoundedJsonSizeError {
    LimitExceeded,
    Serialization,
}

struct Counter {
    size: usize,
    limit: usize,
    exceeded: bool,
}

impl Write for Counter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        match self
            .size
            .checked_add(bytes.len())
            .filter(|size| *size <= self.limit)
        {
            Some(size) => {
                self.size = size;
                Ok(bytes.len())
            }
            None => {
                self.exceeded = true;
                Err(io::Error::other("JSON size limit"))
            }
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Count the serialized bytes up to `limit`, without retaining the JSON output.
/// This bounds output counting, not memory already occupied by `value` or its
/// serializer's own scratch space.
pub fn bounded_json_size<T: Serialize + ?Sized>(
    value: &T,
    limit: usize,
) -> Result<usize, BoundedJsonSizeError> {
    let mut counter = Counter {
        size: 0,
        limit,
        exceeded: false,
    };
    match serde_json::to_writer(&mut counter, value) {
        Ok(()) => Ok(counter.size),
        Err(_) if counter.exceeded => Err(BoundedJsonSizeError::LimitExceeded),
        Err(_) => Err(BoundedJsonSizeError::Serialization),
    }
}

#[cfg(test)]
#[path = "../../tests/unit/execution/bounded_json/tests.rs"]
mod tests;

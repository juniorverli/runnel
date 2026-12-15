use super::*;
use std::io::Cursor;

/// Read `reader` to its end in pieces of `piece` bytes.
fn drain(reader: &mut dyn Read, piece: usize) -> Vec<u8> {
    let mut all = Vec::new();
    let mut buffer = vec![0_u8; piece];
    loop {
        let count = reader.read(&mut buffer).unwrap();
        if count == 0 {
            return all;
        }
        all.extend_from_slice(&buffer[..count]);
    }
}

fn body(length: usize) -> Vec<u8> {
    (0..length)
        .map(|at| u8::try_from(at % 251).unwrap())
        .collect()
}

#[test]
fn a_pass_that_stopped_early_is_repeated_from_the_first_byte() {
    let data = body(1000);
    let mut source = Cursor::new(data.clone());
    let mut reader = ReplayReader::with_limit(&mut source, 4096);
    let mut head = [0_u8; 300];
    assert_eq!(reader.read(&mut head).unwrap(), 300);
    assert_eq!(head[..], data[..300]);
    assert!(reader.rewind());
    assert_eq!(
        drain(&mut reader, 64),
        data,
        "the second pass starts at byte 0 and goes on past what the first pass read"
    );
}

#[test]
fn a_whole_body_within_the_limit_is_repeated_and_ends_once() {
    let data = body(500);
    let mut source = Cursor::new(data.clone());
    let mut reader = ReplayReader::with_limit(&mut source, 500);
    assert_eq!(drain(&mut reader, 128), data);
    assert!(reader.rewind());
    assert_eq!(drain(&mut reader, 7), data);
    assert!(reader.rewind());
    assert_eq!(drain(&mut reader, 1024), data);
}

#[test]
fn the_source_is_read_only_once_for_each_byte() {
    struct Counting {
        left: usize,
        calls_after_end: usize,
    }
    impl Read for Counting {
        fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
            if self.left == 0 {
                self.calls_after_end += 1;
                return Ok(0);
            }
            let count = buffer.len().min(self.left);
            buffer[..count].fill(9);
            self.left -= count;
            Ok(count)
        }
    }
    let mut source = Counting {
        left: 100,
        calls_after_end: 0,
    };
    let mut reader = ReplayReader::with_limit(&mut source, 1000);
    assert_eq!(drain(&mut reader, 30).len(), 100);
    assert!(reader.rewind());
    assert_eq!(drain(&mut reader, 30).len(), 100);
    assert_eq!(source.left, 0);
    assert_eq!(
        source.calls_after_end, 1,
        "the end of the body is asked once, not on every pass"
    );
}

#[test]
fn a_body_past_the_limit_cannot_be_repeated_and_is_not_kept() {
    let data = body(1000);
    let mut source = Cursor::new(data.clone());
    let mut reader = ReplayReader::with_limit(&mut source, 400);
    let mut piece = [0_u8; 300];
    assert_eq!(reader.read(&mut piece).unwrap(), 300);
    assert!(reader.rewind(), "300 bytes are still all held");
    assert_eq!(
        reader.read(&mut piece).unwrap(),
        300,
        "the held bytes again"
    );
    assert_eq!(reader.read(&mut piece).unwrap(), 300, "bytes 300 to 600");
    // 600 bytes were read: more than the limit, so the start of the body is gone.
    assert!(!reader.rewind());
    assert!(reader.kept.is_empty(), "nothing is held once it overflowed");
    assert_eq!(
        drain(&mut reader, 300),
        data[600..],
        "a refused rewind leaves the reader where it was"
    );
}

#[test]
fn a_read_error_reaches_the_caller_and_keeps_what_was_read() {
    struct Failing {
        sent: bool,
    }
    impl Read for Failing {
        fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
            if self.sent {
                return Err(std::io::Error::other("source failed"));
            }
            self.sent = true;
            buffer[..4].copy_from_slice(b"data");
            Ok(4)
        }
    }
    let mut source = Failing { sent: false };
    let mut reader = ReplayReader::with_limit(&mut source, 64);
    let mut buffer = [0_u8; 16];
    assert_eq!(reader.read(&mut buffer).unwrap(), 4);
    assert!(reader.read(&mut buffer).is_err());
    assert!(reader.rewind());
    assert_eq!(reader.read(&mut buffer).unwrap(), 4);
    assert_eq!(&buffer[..4], b"data");
}

#[test]
fn the_default_limit_is_three_pipe_blocks() {
    assert_eq!(REPLAY_LIMIT_BYTES, 3 * 256 * 1024);
}

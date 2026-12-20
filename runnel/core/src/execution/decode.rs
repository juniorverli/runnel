//! Response decoders compiled from the manifest.
use super::compile::fields_of;
use super::response_probe::ProbeSink;
use super::{ExecutionError, MemoryBudget, MemoryPermit, Result};
use crate::protobuf::{Carry, MessageSchema, ProtobufFailure};
use crate::strict_json::{ParseFailure, RetainedGuard};
use base64::Engine as _;
use serde_json::Value;
use std::{
    cell::Cell,
    io::{BufRead, Cursor, Read},
    sync::Arc,
};

mod csv;
#[cfg(test)]
#[path = "../../tests/unit/execution/decode/empty_response_tests.rs"]
mod empty_response_tests;
#[cfg(test)]
#[path = "../../tests/unit/execution/decode/protobuf_tests.rs"]
mod protobuf_tests;
#[cfg(test)]
#[path = "../../tests/unit/execution/decode/selection_tests.rs"]
mod selection_tests;
mod xml;
#[cfg(test)]
#[path = "../../tests/unit/execution/decode/xml_tests.rs"]
mod xml_tests;

use csv::{CsvRows, csv_record, decode_csv, validate_csv_headers};
use xml::{XmlNamespaces, decode_xml};

#[derive(Clone)]
pub(super) enum Decoder {
    Json,
    JsonLines,
    JsonItems(Vec<String>),
    Xml(XmlNamespaces),
    Iterable,
    Csv {
        delimiter: u8,
        null_columns: Vec<String>,
        null_empty_cells: bool,
        default_na_tokens: bool,
    },
    /// The body is one protobuf message, read through its descriptor and handed on as one JSON
    /// document: the extractor then selects the records as it does for ordinary JSON.
    Protobuf {
        schema: MessageSchema,
        carry: Vec<Carry>,
    },
    Gzip(Box<Self>),
    Zip(Box<Self>),
}

impl Decoder {
    pub(super) fn streaming(&self) -> bool {
        match self {
            Self::JsonLines | Self::JsonItems(_) | Self::Iterable | Self::Csv { .. } => true,
            Self::Gzip(inner) | Self::Zip(inner) => inner.streaming(),
            Self::Json | Self::Xml(_) | Self::Protobuf { .. } => false,
        }
    }

    /// Whether `decode_each` can read this decoder's body without holding it whole, handing on
    /// the decoded records themselves. A ZIP archive needs its central directory, and plain
    /// JSON and XML are one document (plain JSON is read through [`selects`](Self::selects)).
    pub(super) fn incremental(&self) -> bool {
        match self {
            Self::JsonLines | Self::JsonItems(_) | Self::Iterable | Self::Csv { .. } => true,
            Self::Gzip(inner) => inner.incremental(),
            Self::Json | Self::Xml(_) | Self::Protobuf { .. } | Self::Zip(_) => false,
        }
    }

    /// Whether the body is one ordinary JSON document (optionally gzipped) that `decode_each`
    /// can read selectively: it hands on the records the extractor's static path selects,
    /// `StreamLimits::path`, and only validates the rest. The records are those
    /// `RecordExtractor::extract` finds in the document `decode` returns.
    pub(super) fn selects(&self) -> bool {
        match self {
            Self::Json => true,
            Self::Gzip(inner) => inner.selects(),
            _ => false,
        }
    }

    pub(super) fn decode(
        &self,
        body: &[u8],
        max_records: usize,
        max_bytes: usize,
        expanded: &mut usize,
    ) -> Result<Value> {
        self.decode_inner(
            body,
            max_records,
            max_bytes,
            expanded,
            &RetainedGuard::unlimited(),
        )
    }

    /// As [`decode`](Self::decode), charging the decoded value to `memory` as it is built. A
    /// document that would not fit fails when it crosses the bound, before the tree is whole.
    /// The permit must be kept for as long as the value is.
    pub(super) fn decode_budgeted(
        &self,
        body: &[u8],
        max_records: usize,
        max_bytes: usize,
        expanded: &mut usize,
        memory: &Arc<MemoryBudget>,
    ) -> Result<(Value, MemoryPermit)> {
        let guard = RetainedGuard::budgeted(memory, usize::MAX)?;
        let value = self.decode_inner(body, max_records, max_bytes, expanded, &guard)?;
        let permit = guard.into_permit()?.ok_or(ExecutionError::Budget)?;
        Ok((value, permit))
    }

    fn decode_inner(
        &self,
        body: &[u8],
        max_records: usize,
        max_bytes: usize,
        expanded: &mut usize,
        guard: &RetainedGuard,
    ) -> Result<Value> {
        let parse = |bytes: &[u8]| {
            crate::strict_json::parse_strict_json_guarded(bytes, guard).map_err(|failure| {
                match failure {
                    ParseFailure::Budget => ExecutionError::Budget,
                    ParseFailure::Invalid => ExecutionError::Response,
                }
            })
        };
        match self {
            // An absent payload (for example 204) yields {}.
            // Keep nonempty invalid JSON observable instead of its catch-all fallback.
            Self::Json if body.is_empty() => Ok(serde_json::json!({})),
            Self::Json => parse(body),
            Self::JsonLines => {
                let text = std::str::from_utf8(body).map_err(|_| ExecutionError::Response)?;
                let mut records = Vec::new();
                for line in text.lines() {
                    if line.trim().is_empty() {
                        continue;
                    }
                    if records.len() >= max_records {
                        return Err(ExecutionError::Budget);
                    }
                    records.push(parse(line.as_bytes())?);
                }
                Ok(Value::Array(records))
            }
            Self::JsonItems(path) => crate::strict_json::extract_strict_json_items_guarded(
                body,
                path,
                max_records,
                guard,
            )
            .map(Value::Array)
            .map_err(items_error),
            Self::Xml(namespaces) => {
                let value = decode_xml(body, *namespaces)?;
                guard.charge_value(&value)?;
                Ok(value)
            }
            Self::Protobuf { schema, carry } => {
                // The body is read whole, as an XML document is: it is one message. It may not
                // be larger than the response limit, and the JSON built from it is charged to
                // the run's budget as it is built, as the XML tree is.
                if body.len() > max_bytes {
                    return Err(ExecutionError::ProtobufBodyTooLarge);
                }
                let mut value = schema.decode(body).map_err(protobuf_error)?;
                for copy in carry {
                    if !copy.apply(&mut value) {
                        return Err(ExecutionError::Collision);
                    }
                }
                guard.charge_value(&value)?;
                Ok(value)
            }
            Self::Iterable => {
                let text = std::str::from_utf8(body).map_err(|_| ExecutionError::Response)?;
                let mut records = Vec::new();
                for line in text.lines() {
                    if records.len() >= max_records {
                        return Err(ExecutionError::Budget);
                    }
                    let record = serde_json::json!({"record": line});
                    guard.charge_value(&record)?;
                    records.push(record);
                }
                Ok(Value::Array(records))
            }
            Self::Csv {
                delimiter,
                null_columns,
                null_empty_cells,
                default_na_tokens,
            } => decode_csv(
                body,
                *delimiter,
                null_columns,
                *null_empty_cells,
                *default_na_tokens,
                max_records,
                guard,
            ),
            Self::Gzip(inner) => {
                // A body that does not open with the gzip magic bytes
                // goes to the inner decoder unchanged (the HTTP client may already have undone
                // a `Content-Encoding: gzip`), so a `GzipDecode` may also wrap another one.
                if !body.starts_with(&[0x1f, 0x8b]) {
                    return inner.decode_inner(body, max_records, max_bytes, expanded, guard);
                }
                // RFC 1952 permits concatenated gzip members. Decode all of
                // them under one expansion limit rather than silently
                // returning only the first member.
                let decoder = flate2::read::MultiGzDecoder::new(body);
                let remaining = max_bytes.saturating_sub(*expanded);
                let mut bounded = decoder.take(remaining.saturating_add(1) as u64);
                let mut decoded = Vec::with_capacity(body.len().min(remaining));
                bounded
                    .read_to_end(&mut decoded)
                    .map_err(|_| ExecutionError::Response)?;
                if decoded.len() > remaining {
                    return Err(ExecutionError::Budget);
                }
                *expanded += decoded.len();
                guard.charge_bytes(decoded.len())?;
                inner.decode_inner(&decoded, max_records, max_bytes, expanded, guard)
            }
            Self::Zip(inner) => {
                let mut archive = zip::ZipArchive::new(Cursor::new(body))
                    .map_err(|_| ExecutionError::Response)?;
                let mut records = Vec::new();
                for index in 0..archive.len() {
                    let mut entry = archive
                        .by_index(index)
                        .map_err(|_| ExecutionError::Response)?;
                    if entry.is_dir() {
                        continue;
                    }
                    let remaining_bytes = max_bytes.saturating_sub(*expanded);
                    let capacity = usize::try_from(entry.size())
                        .unwrap_or(usize::MAX)
                        .min(remaining_bytes);
                    let mut bounded = (&mut entry).take(remaining_bytes.saturating_add(1) as u64);
                    let mut decoded = Vec::with_capacity(capacity);
                    bounded
                        .read_to_end(&mut decoded)
                        .map_err(|_| ExecutionError::Response)?;
                    if decoded.len() > remaining_bytes {
                        return Err(ExecutionError::Budget);
                    }
                    *expanded += decoded.len();
                    guard.charge_bytes(decoded.len())?;
                    let remaining_records = max_records.saturating_sub(records.len());
                    let value = inner.decode_inner(
                        &decoded,
                        remaining_records,
                        max_bytes,
                        expanded,
                        guard,
                    )?;
                    match value {
                        Value::Array(items) => records.extend(items),
                        item => records.push(item),
                    }
                    if records.len() > max_records {
                        return Err(ExecutionError::Budget);
                    }
                }
                Ok(Value::Array(records))
            }
        }
    }

    /// Read the body incrementally and hand each decoded record to `emit` as it is parsed, so
    /// neither the body nor the records are held whole. The records are exactly those
    /// [`decode`](Self::decode) returns, in order; for a [`selects`](Self::selects) decoder, the
    /// ones `limits.path` addresses. Only for an [`incremental`](Self::incremental) or
    /// selecting decoder; a read failure is an [`ExecutionError::Response`] for the caller to
    /// refine.
    pub(super) fn decode_each(
        &self,
        reader: &mut dyn PeekRead,
        limits: &StreamLimits<'_>,
        expanded: &Cell<usize>,
        emit: &mut dyn FnMut(Value) -> Result<()>,
    ) -> Result<()> {
        match self {
            Self::JsonLines => {
                let guard = RetainedGuard::capped(limits.record_bytes);
                let mut count = 0usize;
                let mut line = Vec::new();
                while read_bounded_line(reader, &mut line, limits.record_bytes)? {
                    let text = std::str::from_utf8(&line).map_err(|_| ExecutionError::Response)?;
                    let text = text.strip_suffix('\n').unwrap_or(text);
                    let text = text.strip_suffix('\r').unwrap_or(text);
                    if text.trim().is_empty() {
                        continue;
                    }
                    if count >= limits.max_records {
                        return Err(ExecutionError::Budget);
                    }
                    guard.reset(limits.record_bytes);
                    let record =
                        crate::strict_json::parse_strict_json_guarded(text.as_bytes(), &guard)
                            .map_err(|failure| match failure {
                                ParseFailure::Budget => ExecutionError::Budget,
                                ParseFailure::Invalid => ExecutionError::Response,
                            })?;
                    count += 1;
                    emit(record)?;
                }
                Ok(())
            }
            Self::Iterable => {
                let mut count = 0usize;
                let mut line = Vec::new();
                while read_bounded_line(reader, &mut line, limits.record_bytes)? {
                    let text = std::str::from_utf8(&line).map_err(|_| ExecutionError::Response)?;
                    // As `str::lines`: a `\r` goes only with the `\n` it precedes, so a last
                    // line that ends in a bare one keeps it.
                    let text = match text.strip_suffix('\n') {
                        Some(text) => text.strip_suffix('\r').unwrap_or(text),
                        None => text,
                    };
                    if count >= limits.max_records {
                        return Err(ExecutionError::Budget);
                    }
                    count += 1;
                    emit(serde_json::json!({"record": text}))?;
                }
                Ok(())
            }
            Self::JsonItems(path) => {
                let guard = limits.json_guard();
                crate::strict_json::stream_strict_json_items(
                    reader,
                    path,
                    limits.max_records,
                    &guard,
                    Some(limits.record_bytes),
                    emit,
                )
                .map_err(items_error)
            }
            Self::Csv {
                delimiter,
                null_columns,
                null_empty_cells,
                default_na_tokens,
            } => {
                let mut rows = CsvRows {
                    reader,
                    delimiter: *delimiter,
                    row_cap: limits.record_bytes,
                };
                let Some(headers) = rows.next_row()? else {
                    return Ok(());
                };
                validate_csv_headers(&headers)?;
                let null_columns: std::collections::BTreeSet<&str> =
                    null_columns.iter().map(String::as_str).collect();
                let mut count = 0usize;
                while let Some(row) = rows.next_row()? {
                    if row.len() != headers.len() {
                        return Err(ExecutionError::Response);
                    }
                    if count >= limits.max_records {
                        return Err(ExecutionError::Budget);
                    }
                    let record = csv_record(
                        &headers,
                        row,
                        &null_columns,
                        *null_empty_cells,
                        *default_na_tokens,
                    );
                    if super::limits::retained_value_bytes(&record) > limits.record_bytes {
                        return Err(ExecutionError::Budget);
                    }
                    count += 1;
                    emit(record)?;
                }
                Ok(())
            }
            Self::Gzip(inner) => {
                // As in `decode`: a body that does not open with the gzip magic goes to the
                // inner decoder unchanged.
                let magic = reader
                    .peek_at_least(2)
                    .map_err(|_| ExecutionError::Response)?;
                if !magic.starts_with(&[0x1f, 0x8b]) {
                    return inner.decode_each(reader, limits, expanded, emit);
                }
                let over = Cell::new(false);
                let gzip = flate2::bufread::MultiGzDecoder::new(&mut *reader);
                let counted = ExpandedBytes {
                    inner: gzip,
                    expanded,
                    limit: limits.max_bytes,
                    over: &over,
                };
                let mut buffered = Buffered::new(counted, STREAM_BUFFER_BYTES);
                match inner.decode_each(&mut buffered, limits, expanded, emit) {
                    // The layer stopped reading because the body expanded past its limit.
                    Err(ExecutionError::Response) if over.get() => Err(ExecutionError::Budget),
                    other => other,
                }
            }
            Self::Json => {
                // An absent payload yields {}: nothing is selected.
                if reader
                    .peek_at_least(1)
                    .map_err(|_| ExecutionError::Response)?
                    .is_empty()
                {
                    return Ok(());
                }
                let guard = limits.json_guard();
                crate::strict_json::stream_strict_json_selection_probed(
                    reader,
                    limits.path,
                    limits.probes,
                    limits.max_records,
                    &guard,
                    Some(limits.record_bytes),
                    emit,
                )
                .map_err(items_error)
            }
            Self::Xml(_) | Self::Protobuf { .. } | Self::Zip(_) => Err(ExecutionError::Unsupported),
        }
    }
}

/// The buffer a streamed body is read through.
pub(super) const STREAM_BUFFER_BYTES: usize = 64 * 1024;

/// A buffered reader that can also be asked for a minimum look-ahead: a `BufRead` hands back
/// whatever its last read returned, which may be one byte of a gzip magic number.
pub(super) trait PeekRead: BufRead {
    /// The buffered bytes, after reading until at least `count` are held or the body ends.
    fn peek_at_least(&mut self, count: usize) -> std::io::Result<&[u8]>;
}

pub(super) struct Buffered<R> {
    inner: R,
    buffer: Box<[u8]>,
    position: usize,
    end: usize,
    finished: bool,
}

impl<R: Read> Buffered<R> {
    pub(super) fn new(inner: R, capacity: usize) -> Self {
        Self {
            inner,
            buffer: vec![0; capacity.max(16)].into_boxed_slice(),
            position: 0,
            end: 0,
            finished: false,
        }
    }

    fn fill_to(&mut self, count: usize) -> std::io::Result<()> {
        if self.end - self.position >= count || self.finished {
            return Ok(());
        }
        // Move what is left to the front, then read until the look-ahead is there.
        self.buffer.copy_within(self.position..self.end, 0);
        self.end -= self.position;
        self.position = 0;
        while self.end < count.min(self.buffer.len()) && !self.finished {
            match self.inner.read(&mut self.buffer[self.end..]) {
                Ok(0) => self.finished = true,
                Ok(read) => self.end += read,
                Err(error) if error.kind() == std::io::ErrorKind::Interrupted => {}
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }
}

impl<R: Read> Read for Buffered<R> {
    fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
        let available = self.fill_buf()?;
        let count = available.len().min(out.len());
        out[..count].copy_from_slice(&available[..count]);
        self.consume(count);
        Ok(count)
    }
}

impl<R: Read> BufRead for Buffered<R> {
    fn fill_buf(&mut self) -> std::io::Result<&[u8]> {
        self.fill_to(1)?;
        Ok(&self.buffer[self.position..self.end])
    }

    fn consume(&mut self, amount: usize) {
        self.position = (self.position + amount).min(self.end);
    }
}

impl<R: Read> PeekRead for Buffered<R> {
    fn peek_at_least(&mut self, count: usize) -> std::io::Result<&[u8]> {
        self.fill_to(count)?;
        Ok(&self.buffer[self.position..self.end])
    }
}

/// What one incremental decode may take.
pub(super) struct StreamLimits<'a> {
    pub(super) max_records: usize,
    /// The most a gzip layer may expand to, over every layer of the body.
    pub(super) max_bytes: usize,
    /// The most one record may retain; a larger, indivisible one is refused.
    pub(super) record_bytes: usize,
    /// Where an ordinary JSON document keeps its records: the extractor's static path. Read
    /// only by a [`selects`](Decoder::selects) decoder.
    pub(super) path: &'a [String],
    /// The run's budget, which the keys of the objects a JSON walk skips are charged to while
    /// each is checked for repeats. Without it they are not bounded.
    pub(super) memory: Option<&'a Arc<MemoryBudget>>,
    /// The probes whose values an ordinary JSON walk keeps beside the selected records. Read only
    /// by a [`selects`](Decoder::selects) decoder; `None` keeps nothing.
    pub(super) probes: Option<&'a ProbeSink>,
}

impl StreamLimits<'_> {
    /// What a streamed JSON walk parses under: one record at most `record_bytes`, and the keys
    /// of skipped objects charged to the run's budget.
    fn json_guard(&self) -> RetainedGuard {
        let guard = RetainedGuard::capped(self.record_bytes);
        match self.memory {
            Some(memory) => guard.with_scratch(memory),
            None => guard,
        }
    }
}

/// What a failed protobuf read is, as an execution error. A build without the feature fails the
/// run as unsupported, as a build without `grpc` does for a gRPC stream.
fn protobuf_error(failure: ProtobufFailure) -> ExecutionError {
    match failure {
        ProtobufFailure::Descriptor => ExecutionError::ProtobufDescriptor,
        ProtobufFailure::Message => ExecutionError::ProtobufMessage,
        ProtobufFailure::Body => ExecutionError::ProtobufBody,
        ProtobufFailure::NotCompiled => ExecutionError::Unsupported,
    }
}

/// The `carry` list of a `protobuf` decoder: the copies of a message value into the elements of one
/// of its repeated fields, each with a source path, a target path and a field name.
fn protobuf_carry(decoder: &Value) -> Result<Vec<Carry>> {
    let Some(list) = decoder.get("carry") else {
        return Ok(Vec::new());
    };
    let list = list.as_array().ok_or(ExecutionError::Configuration)?;
    if list.len() > MAX_CARRY {
        return Err(ExecutionError::Configuration);
    }
    let path = |value: Option<&Value>| -> Result<Vec<String>> {
        let segments = value
            .and_then(Value::as_array)
            .ok_or(ExecutionError::Configuration)?;
        if segments.is_empty() {
            return Err(ExecutionError::Configuration);
        }
        segments
            .iter()
            .map(|segment| {
                segment
                    .as_str()
                    .filter(|name| !name.is_empty())
                    .map(str::to_owned)
                    .ok_or(ExecutionError::Configuration)
            })
            .collect()
    };
    list.iter()
        .map(|entry| {
            let object = entry.as_object().ok_or(ExecutionError::Configuration)?;
            if object
                .keys()
                .any(|key| !["from", "into", "as"].contains(&key.as_str()))
            {
                return Err(ExecutionError::Configuration);
            }
            Ok(Carry {
                from: path(object.get("from"))?,
                into: path(object.get("into"))?,
                name: object
                    .get("as")
                    .and_then(Value::as_str)
                    .filter(|name| !name.is_empty())
                    .map(str::to_owned)
                    .ok_or(ExecutionError::Configuration)?,
            })
        })
        .collect()
}

/// The most copies a `protobuf` decoder may make.
const MAX_CARRY: usize = 8;

fn items_error(error: crate::strict_json::JsonItemsDecodeError) -> ExecutionError {
    use crate::strict_json::JsonItemsDecodeError as Failure;
    match error {
        Failure::RecordBudget | Failure::Oversized => ExecutionError::Budget,
        Failure::InvalidJson => ExecutionError::Response,
        Failure::Emit(error) => error,
    }
}

/// Counts what a gzip layer yields into the body's shared expansion total and stops past it.
struct ExpandedBytes<'a, R> {
    inner: R,
    expanded: &'a Cell<usize>,
    limit: usize,
    over: &'a Cell<bool>,
}

impl<R: Read> Read for ExpandedBytes<'_, R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let room = self.limit.saturating_sub(self.expanded.get());
        // One byte past the room lets the overrun show instead of silently truncating.
        let take = buf.len().min(room.saturating_add(1));
        let read = self.inner.read(&mut buf[..take])?;
        self.expanded.set(self.expanded.get() + read);
        if self.expanded.get() > self.limit {
            self.over.set(true);
            return Err(std::io::Error::other("expanded body exceeds its limit"));
        }
        Ok(read)
    }
}

/// Read one `\n`-terminated line (the terminator kept) into `line`, refusing one that grows
/// past `cap`. Returns `false` at the end of the body.
fn read_bounded_line(reader: &mut dyn PeekRead, line: &mut Vec<u8>, cap: usize) -> Result<bool> {
    line.clear();
    loop {
        let chunk = reader.fill_buf().map_err(|_| ExecutionError::Response)?;
        if chunk.is_empty() {
            return Ok(!line.is_empty());
        }
        let (taken, done) = match chunk.iter().position(|byte| *byte == b'\n') {
            Some(at) => (at + 1, true),
            None => (chunk.len(), false),
        };
        if line.len() + taken > cap {
            return Err(ExecutionError::Budget);
        }
        line.extend_from_slice(&chunk[..taken]);
        reader.consume(taken);
        if done {
            return Ok(true);
        }
    }
}

pub(super) fn json_decoder(v: &Value) -> Result<Decoder> {
    let Some(decoder) = v.get("decoder") else {
        return Ok(Decoder::Json);
    };
    let decoder_type = decoder
        .get("type")
        .and_then(Value::as_str)
        .ok_or(ExecutionError::Configuration)?;
    match decoder_type {
        "JsonDecode" => {
            // The schema's `JsonDecode` has no field; a copied `encoding` is dropped.
            fields_of(decoder, "JsonDecode")?;
            Ok(Decoder::Json)
        }
        "JsonlDecode" => {
            fields_of(decoder, "JsonlDecode")?;
            Ok(Decoder::JsonLines)
        }
        "JsonItemsDecode" => {
            fields_of(decoder, "JsonItemsDecode")?;
            let path = decoder
                .get("items_path")
                .and_then(Value::as_str)
                .ok_or(ExecutionError::Configuration)?;
            let segments: Vec<String> = path.split('.').map(str::to_owned).collect();
            if segments.is_empty() || segments.iter().any(String::is_empty) {
                return Err(ExecutionError::Configuration);
            }
            Ok(Decoder::JsonItems(segments))
        }
        "XmlDecode" => {
            fields_of(decoder, "XmlDecode")?;
            // An absent `namespaces` is `refuse`, what the decoder did before the field.
            let namespaces = match decoder.get("namespaces") {
                None => XmlNamespaces::Refuse,
                Some(word) => word
                    .as_str()
                    .and_then(XmlNamespaces::parse)
                    .ok_or(ExecutionError::Configuration)?,
            };
            Ok(Decoder::Xml(namespaces))
        }
        "IterableDecode" => {
            fields_of(decoder, "IterableDecode")?;
            Ok(Decoder::Iterable)
        }
        "ProtobufDecoder" => {
            fields_of(decoder, "ProtobufDecoder")?;
            // The loader has replaced `descriptor_file` with `descriptor`, the file's bytes in
            // base64, so a plan carries what it needs and nothing here reads a path.
            let descriptor = decoder
                .get("descriptor")
                .and_then(Value::as_str)
                .ok_or(ExecutionError::Configuration)?;
            let descriptor = base64::engine::general_purpose::STANDARD
                .decode(descriptor)
                .map_err(|_| ExecutionError::ProtobufDescriptor)?;
            let message = decoder
                .get("message")
                .and_then(Value::as_str)
                .filter(|name| !name.is_empty())
                .ok_or(ExecutionError::Configuration)?;
            let schema = MessageSchema::new(&descriptor, message).map_err(protobuf_error)?;
            Ok(Decoder::Protobuf {
                schema,
                carry: protobuf_carry(decoder)?,
            })
        }
        "CsvDecode" => {
            fields_of(decoder, "CsvDecode")?;
            if decoder
                .get("encoding")
                .and_then(Value::as_str)
                .is_some_and(|encoding| !encoding.eq_ignore_ascii_case("utf-8"))
            {
                return Err(ExecutionError::Unsupported);
            }
            // A tab is written `\t` in a plain YAML scalar, two characters; it is read as one.
            let delimiter = match decoder.get("delimiter").and_then(Value::as_str) {
                Some("\\t") => "\t",
                Some(other) => other,
                None => ",",
            };
            if delimiter.len() != 1
                || !delimiter.as_bytes()[0].is_ascii()
                || matches!(delimiter.as_bytes()[0], b'"' | b'\r' | b'\n')
            {
                return Err(ExecutionError::Unsupported);
            }
            let null_columns = decoder
                .get("set_values_to_none")
                .map(|value| {
                    value
                        .as_array()
                        .ok_or(ExecutionError::Configuration)?
                        .iter()
                        .map(|name| {
                            name.as_str()
                                .map(str::to_owned)
                                .ok_or(ExecutionError::Configuration)
                        })
                        .collect::<Result<Vec<_>>>()
                })
                .transpose()?
                .unwrap_or_default();
            Ok(Decoder::Csv {
                delimiter: delimiter.as_bytes()[0],
                null_columns,
                null_empty_cells: false,
                default_na_tokens: false,
            })
        }
        "ResponseToFileCsvDecoder" => {
            fields_of(decoder, "FileRecords")?;
            let preserve_na_values = decoder
                .get("preserve_na_values")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            Ok(Decoder::Csv {
                delimiter: b',',
                null_columns: Vec::new(),
                null_empty_cells: true,
                default_na_tokens: !preserve_na_values,
            })
        }
        "GzipDecode" => {
            fields_of(decoder, "GzipDecode")?;
            let inner = json_decoder(decoder)?;
            Ok(Decoder::Gzip(Box::new(inner)))
        }
        "ZipfileDecode" => {
            fields_of(decoder, "ZipfileDecode")?;
            let inner = json_decoder(decoder)?;
            if matches!(inner, Decoder::Zip(_))
                || matches!(inner, Decoder::Xml(_) | Decoder::Iterable)
            {
                return Err(ExecutionError::Unsupported);
            }
            Ok(Decoder::Zip(Box::new(inner)))
        }
        _ => Err(ExecutionError::Unsupported),
    }
}

#[cfg(test)]
#[path = "../../tests/unit/execution/decode/conformance_fixtures.rs"]
mod conformance_fixtures;

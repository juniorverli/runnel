//! Inspect native writer blocks/pages before their decompressors can allocate output.
use runnel_core::execution::{DeduplicationProgress, ExecutionError};

/// Bound work between lease, deadline and cancellation checks, including nested scans.
struct ScanProgress<'a> {
    progress: &'a mut dyn DeduplicationProgress,
    steps: usize,
}

impl<'a> ScanProgress<'a> {
    fn new(progress: &'a mut dyn DeduplicationProgress) -> Self {
        Self { progress, steps: 0 }
    }

    fn step(&mut self) -> Result<(), ExecutionError> {
        if self.steps.is_multiple_of(256) {
            self.progress.checkpoint()?;
        }
        self.steps = self.steps.wrapping_add(1);
        Ok(())
    }

    fn checkpoint(&mut self) -> Result<(), ExecutionError> {
        self.progress.checkpoint()
    }
}

fn take<'a>(bytes: &'a [u8], at: &mut usize, size: usize) -> Result<&'a [u8], ExecutionError> {
    let end = at
        .checked_add(size)
        .filter(|end| *end <= bytes.len())
        .ok_or(ExecutionError::Sink)?;
    let result = &bytes[*at..end];
    *at = end;
    Ok(result)
}

fn varint(bytes: &[u8], at: &mut usize) -> Result<u64, ExecutionError> {
    let mut value = 0u64;
    for shift in (0..70).step_by(7) {
        let byte = take(bytes, at, 1)?[0];
        if shift == 63 && byte > 1 {
            return Err(ExecutionError::Sink);
        }
        value |= u64::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            return Ok(value);
        }
    }
    Err(ExecutionError::Sink)
}

fn long(bytes: &[u8], at: &mut usize) -> Result<i64, ExecutionError> {
    let value = varint(bytes, at)?;
    Ok(((value >> 1) as i64) ^ -((value & 1) as i64))
}

// Compact integers must fit their declared width and use the shortest varint encoding.
fn compact_varint(bytes: &[u8], at: &mut usize, bits: u32) -> Result<u64, ExecutionError> {
    let mut value = 0u64;
    let limit = bits.div_ceil(7);
    for index in 0..limit {
        let byte = take(bytes, at, 1)?[0];
        let payload = u64::from(byte & 0x7f);
        let remaining = bits - index * 7;
        if remaining < 7 && payload >= (1 << remaining) {
            return Err(ExecutionError::Sink);
        }
        value |= payload << (index * 7);
        if byte & 0x80 == 0 {
            if index > 0 && payload == 0 {
                return Err(ExecutionError::Sink);
            }
            return Ok(value);
        }
    }
    Err(ExecutionError::Sink)
}

fn compact_integer(bytes: &[u8], at: &mut usize, bits: u32) -> Result<i64, ExecutionError> {
    let value = compact_varint(bytes, at, bits)?;
    Ok(((value >> 1) as i64) ^ -((value & 1) as i64))
}

// Validate compact-Thrift collection lengths against the actual remaining footer bytes
// before Parquet's metadata decoder reserves vectors from those lengths.
fn compact_value(
    bytes: &[u8],
    at: &mut usize,
    kind: u8,
    depth: usize,
    collection: bool,
    progress: &mut ScanProgress<'_>,
) -> Result<(), ExecutionError> {
    progress.step()?;
    if depth > 64 {
        return Err(ExecutionError::Budget);
    }
    match kind {
        1 | 2 if !collection => Ok(()),
        1..=3 => {
            take(bytes, at, 1)?;
            Ok(())
        }
        4..=6 => {
            let bits = match kind {
                4 => 16,
                5 => 32,
                _ => 64,
            };
            compact_varint(bytes, at, bits)?;
            Ok(())
        }
        7 => {
            take(bytes, at, 8)?;
            Ok(())
        }
        8 => {
            let size = usize::try_from(compact_varint(bytes, at, 32)?)
                .map_err(|_| ExecutionError::Budget)?;
            take(bytes, at, size)?;
            Ok(())
        }
        9 | 10 => {
            let header = take(bytes, at, 1)?[0];
            let mut count = usize::from(header >> 4);
            if count == 15 {
                count = usize::try_from(compact_varint(bytes, at, 32)?)
                    .map_err(|_| ExecutionError::Budget)?;
            }
            if count > bytes.len().saturating_sub(*at) {
                return Err(ExecutionError::Sink);
            }
            for _ in 0..count {
                compact_value(bytes, at, header & 15, depth + 1, true, progress)?;
            }
            Ok(())
        }
        11 => {
            let count = usize::try_from(compact_varint(bytes, at, 32)?)
                .map_err(|_| ExecutionError::Budget)?;
            if count == 0 {
                return Ok(());
            }
            let kinds = take(bytes, at, 1)?[0];
            if count > bytes.len().saturating_sub(*at) / 2 {
                return Err(ExecutionError::Sink);
            }
            for _ in 0..count {
                compact_value(bytes, at, kinds >> 4, depth + 1, true, progress)?;
                compact_value(bytes, at, kinds & 15, depth + 1, true, progress)?;
            }
            Ok(())
        }
        12 => compact_struct(bytes, at, depth + 1, progress),
        _ => Err(ExecutionError::Sink),
    }
}

fn compact_struct(
    bytes: &[u8],
    at: &mut usize,
    depth: usize,
    progress: &mut ScanProgress<'_>,
) -> Result<(), ExecutionError> {
    if depth > 64 {
        return Err(ExecutionError::Budget);
    }
    loop {
        progress.step()?;
        let header = take(bytes, at, 1)?[0];
        if header == 0 {
            return Ok(());
        }
        if header >> 4 == 0 {
            compact_integer(bytes, at, 16)?;
        }
        compact_value(bytes, at, header & 15, depth + 1, false, progress)?;
    }
}

/// Preflight the complete plaintext footer before Parquet parses its metadata.
pub(super) fn parquet_footer(
    bytes: &[u8],
    budget: usize,
    progress: &mut dyn DeduplicationProgress,
) -> Result<usize, ExecutionError> {
    let trailer = bytes
        .get(bytes.len().checked_sub(8).ok_or(ExecutionError::Sink)?..)
        .ok_or(ExecutionError::Sink)?;
    if &trailer[4..] != b"PAR1" {
        return Err(ExecutionError::Unsupported);
    }
    let size =
        u32::from_le_bytes(trailer[..4].try_into().map_err(|_| ExecutionError::Sink)?) as usize;
    let start = bytes
        .len()
        .checked_sub(8)
        .and_then(|n| n.checked_sub(size))
        .ok_or(ExecutionError::Sink)?;
    let footer = &bytes[start..bytes.len() - 8];
    let reserve = size
        .checked_mul(512)
        .filter(|size| *size <= budget)
        .ok_or(ExecutionError::Budget)?;
    let mut at = 0;
    compact_struct(footer, &mut at, 0, &mut ScanProgress::new(progress))?;
    if at != footer.len() {
        return Err(ExecutionError::Sink);
    }
    Ok(reserve)
}

fn avro_bytes<'a>(bytes: &'a [u8], at: &mut usize) -> Result<&'a [u8], ExecutionError> {
    let len = usize::try_from(long(bytes, at)?).map_err(|_| ExecutionError::Sink)?;
    take(bytes, at, len)
}

fn avro_cell(
    bytes: &[u8],
    at: &mut usize,
    schema: &apache_avro::Schema,
) -> Result<(), ExecutionError> {
    use apache_avro::Schema;
    match schema {
        Schema::Null => Ok(()),
        Schema::Boolean => {
            if take(bytes, at, 1)?[0] > 1 {
                return Err(ExecutionError::Sink);
            }
            Ok(())
        }
        Schema::Int
        | Schema::Long
        | Schema::Date
        | Schema::TimeMicros
        | Schema::TimestampMicros => {
            long(bytes, at)?;
            Ok(())
        }
        Schema::Float => {
            take(bytes, at, 4)?;
            Ok(())
        }
        Schema::Double => {
            take(bytes, at, 8)?;
            Ok(())
        }
        Schema::String => {
            avro_bytes(bytes, at)?;
            Ok(())
        }
        Schema::Union(union) => {
            let index = usize::try_from(long(bytes, at)?).map_err(|_| ExecutionError::Sink)?;
            let branch = union.variants().get(index).ok_or(ExecutionError::Sink)?;
            avro_cell(bytes, at, branch)
        }
        // Runnel's current mapper stores all complex columns as JSON strings.
        _ => Err(ExecutionError::Unsupported),
    }
}

fn avro_rows(
    bytes: &[u8],
    rows: usize,
    schema: &apache_avro::Schema,
    progress: &mut ScanProgress<'_>,
) -> Result<(), ExecutionError> {
    let apache_avro::Schema::Record(record) = schema else {
        return Err(ExecutionError::Unsupported);
    };
    let mut at = 0;
    for _ in 0..rows {
        progress.step()?;
        for field in &record.fields {
            progress.step()?;
            avro_cell(bytes, &mut at, &field.schema)?;
        }
    }
    if at != bytes.len() {
        return Err(ExecutionError::Sink);
    }
    Ok(())
}

/// Returns an allowance for the largest compressed and decompressed blocks in a native OCF.
pub(super) fn avro(
    bytes: &[u8],
    schema: &apache_avro::Schema,
    max_records: usize,
    budget: usize,
    progress: &mut dyn DeduplicationProgress,
) -> Result<usize, ExecutionError> {
    let mut progress = ScanProgress::new(progress);
    progress.checkpoint()?;
    // The native writer serializes exactly this verified schema into `avro.schema`.
    // Compare its bytes before Reader parses any untrusted embedded schema JSON.
    let expected_schema = serde_json::to_vec(schema).map_err(|_| ExecutionError::Configuration)?;
    if expected_schema.len() > budget {
        return Err(ExecutionError::Budget);
    }
    let mut at = 0;
    if take(bytes, &mut at, 4)? != b"Obj\x01" {
        return Err(ExecutionError::Sink);
    }
    let mut codec = None;
    let mut embedded_schema = None;
    loop {
        progress.step()?;
        let mut count = long(bytes, &mut at)?;
        if count == 0 {
            break;
        }
        if count < 0 {
            count = count.checked_neg().ok_or(ExecutionError::Sink)?;
            let _block_bytes = long(bytes, &mut at)?;
        }
        let count = usize::try_from(count).map_err(|_| ExecutionError::Sink)?;
        if count > bytes.len() {
            return Err(ExecutionError::Sink);
        }
        for _ in 0..count {
            progress.step()?;
            let key = avro_bytes(bytes, &mut at)?;
            let value = avro_bytes(bytes, &mut at)?;
            if key == b"avro.codec" {
                if codec.replace(value).is_some() {
                    return Err(ExecutionError::Sink);
                }
            } else if key == b"avro.schema" && embedded_schema.replace(value).is_some() {
                return Err(ExecutionError::Sink);
            }
        }
    }
    if embedded_schema != Some(expected_schema.as_slice()) {
        return Err(ExecutionError::Unsupported);
    }
    let schema_allowance = expected_schema.len();
    drop(expected_schema);
    let codec =
        AvroBlockCodec::named(codec.unwrap_or(b"null")).ok_or(ExecutionError::Unsupported)?;
    let marker = take(bytes, &mut at, 16)?;
    let mut count = 0usize;
    let mut maximum = schema_allowance;
    while at < bytes.len() {
        progress.step()?;
        let rows = usize::try_from(long(bytes, &mut at)?).map_err(|_| ExecutionError::Sink)?;
        if rows == 0 {
            return Err(ExecutionError::Sink);
        }
        count = count
            .checked_add(rows)
            .filter(|n| *n <= max_records)
            .ok_or(ExecutionError::Budget)?;
        let size = usize::try_from(long(bytes, &mut at)?).map_err(|_| ExecutionError::Sink)?;
        let block = take(bytes, &mut at, size)?;
        // `raw` is the block's decompressed size. Deflate and zstandard blocks declare none, so
        // they decompress under the budget that is left after the stored size.
        let (raw, decoded) = match codec {
            AvroBlockCodec::Null => (size, None),
            AvroBlockCodec::Snappy => (snappy_raw_len(block)?, None),
            AvroBlockCodec::Deflate | AvroBlockCodec::Zstandard => {
                let limit = budget.checked_sub(size).ok_or(ExecutionError::Budget)?;
                progress.checkpoint()?;
                let decoded = match codec {
                    AvroBlockCodec::Deflate => deflate_block(block, limit)?,
                    _ => zstandard_block(block, limit)?,
                };
                progress.checkpoint()?;
                (decoded.len(), Some(decoded))
            }
        };
        let live = size.checked_add(raw).ok_or(ExecutionError::Budget)?;
        if live > budget {
            return Err(ExecutionError::Budget);
        }
        maximum = maximum.max(live);
        match (codec, decoded) {
            (AvroBlockCodec::Snappy, _) => {
                let mut decoded = vec![0; raw];
                progress.checkpoint()?;
                let result =
                    snap::raw::Decoder::new().decompress(&block[..block.len() - 4], &mut decoded);
                progress.checkpoint()?;
                let written = result.map_err(|_| ExecutionError::Sink)?;
                if written != raw {
                    return Err(ExecutionError::Sink);
                }
                avro_rows(&decoded, rows, schema, &mut progress)?;
            }
            (_, Some(decoded)) => avro_rows(&decoded, rows, schema, &mut progress)?,
            (_, None) => avro_rows(block, rows, schema, &mut progress)?,
        }
        if take(bytes, &mut at, 16)? != marker {
            return Err(ExecutionError::Sink);
        }
    }
    Ok(maximum)
}

/// The codecs an Avro object may name: the four this crate's writers can produce.
#[derive(Clone, Copy, PartialEq, Eq)]
enum AvroBlockCodec {
    Null,
    Snappy,
    Deflate,
    Zstandard,
}

impl AvroBlockCodec {
    fn named(name: &[u8]) -> Option<Self> {
        match name {
            b"null" => Some(Self::Null),
            b"snappy" => Some(Self::Snappy),
            b"deflate" => Some(Self::Deflate),
            b"zstandard" => Some(Self::Zstandard),
            _ => None,
        }
    }
}

/// The decompressed length a Snappy block declares: the varint before its 4-byte CRC trailer.
fn snappy_raw_len(block: &[u8]) -> Result<usize, ExecutionError> {
    if block.len() < 4 {
        return Err(ExecutionError::Sink);
    }
    let mut offset = 0;
    usize::try_from(varint(&block[..block.len() - 4], &mut offset)?)
        .map_err(|_| ExecutionError::Budget)
}

/// A deflate block, inflated the way Avro writes it (raw deflate), to at most `limit` bytes.
/// The limit is checked while inflating, so an oversized block never fills memory.
fn deflate_block(block: &[u8], limit: usize) -> Result<Vec<u8>, ExecutionError> {
    miniz_oxide::inflate::decompress_to_vec_with_limit(block, limit).map_err(|failure| {
        if failure.status == miniz_oxide::inflate::TINFLStatus::HasMoreOutput {
            ExecutionError::Budget
        } else {
            ExecutionError::Sink
        }
    })
}

/// A zstandard block, decoded to at most `limit` bytes. The limit is checked while decoding.
fn zstandard_block(block: &[u8], limit: usize) -> Result<Vec<u8>, ExecutionError> {
    use std::io::Read;
    let decoder = zstd::stream::read::Decoder::new(block).map_err(|_| ExecutionError::Sink)?;
    let mut decoded = Vec::new();
    let read_limit = u64::try_from(limit).unwrap_or(u64::MAX).saturating_add(1);
    decoder
        .take(read_limit)
        .read_to_end(&mut decoded)
        .map_err(|_| ExecutionError::Sink)?;
    if decoded.len() > limit {
        return Err(ExecutionError::Budget);
    }
    Ok(decoded)
}

/// The page fields used to bound decompression and record counts.
struct PageHeader {
    uncompressed_page_size: i32,
    compressed_page_size: i32,
    value_counts: [Option<i32>; 3],
}

fn compact_field(
    bytes: &[u8],
    at: &mut usize,
    previous: &mut i16,
) -> Result<Option<(i16, u8)>, ExecutionError> {
    let header = take(bytes, at, 1)?[0];
    if header == 0 {
        return Ok(None);
    }
    let delta = header >> 4;
    let id = if delta == 0 {
        i16::try_from(compact_integer(bytes, at, 16)?).map_err(|_| ExecutionError::Sink)?
    } else {
        previous
            .checked_add(i16::from(delta))
            .ok_or(ExecutionError::Sink)?
    };
    *previous = id;
    Ok(Some((id, header & 15)))
}

fn page_value_count(
    bytes: &[u8],
    at: &mut usize,
    progress: &mut ScanProgress<'_>,
) -> Result<i32, ExecutionError> {
    let mut previous = 0;
    let mut count = None;
    while let Some((id, kind)) = compact_field(bytes, at, &mut previous)? {
        progress.step()?;
        if id == 1 {
            if kind != 5 || count.is_some() {
                return Err(ExecutionError::Sink);
            }
            count = Some(compact_integer(bytes, at, 32)? as i32);
        } else {
            compact_value(bytes, at, kind, 2, false, progress)?;
        }
    }
    count.ok_or(ExecutionError::Sink)
}

/// Validate the whole compact-Thrift header, then read only its bounded scalar fields.
fn parquet_page_header(
    bytes: &[u8],
    budget: usize,
    progress: &mut ScanProgress<'_>,
) -> Result<(PageHeader, usize, usize), ExecutionError> {
    let available = bytes.len().min(budget / 512);
    let mut header_len = 0;
    compact_struct(&bytes[..available], &mut header_len, 0, progress)?;
    let allowance = header_len
        .checked_mul(512)
        .filter(|size| *size <= budget)
        .ok_or(ExecutionError::Budget)?;
    let input = &bytes[..header_len];
    let mut at = 0;
    let mut previous = 0;
    let mut page_type = None;
    let mut uncompressed = None;
    let mut compressed = None;
    let mut value_counts = [None; 3];
    progress.checkpoint()?;
    while let Some((id, kind)) = compact_field(input, &mut at, &mut previous)? {
        progress.step()?;
        match id {
            1..=3 => {
                let target = match id {
                    1 => &mut page_type,
                    2 => &mut uncompressed,
                    _ => &mut compressed,
                };
                if kind != 5 || target.is_some() {
                    return Err(ExecutionError::Sink);
                }
                *target = Some(compact_integer(input, &mut at, 32)? as i32);
            }
            5 | 7 | 8 => {
                let index = match id {
                    5 => 0,
                    7 => 1,
                    _ => 2,
                };
                if kind != 12 || value_counts[index].is_some() {
                    return Err(ExecutionError::Sink);
                }
                value_counts[index] = Some(page_value_count(input, &mut at, progress)?);
            }
            _ => compact_value(input, &mut at, kind, 1, false, progress)?,
        }
    }
    progress.checkpoint()?;
    if at != input.len() || page_type.is_none() {
        return Err(ExecutionError::Sink);
    }
    Ok((
        PageHeader {
            uncompressed_page_size: uncompressed.ok_or(ExecutionError::Sink)?,
            compressed_page_size: compressed.ok_or(ExecutionError::Sink)?,
            value_counts,
        },
        header_len,
        allowance,
    ))
}

/// Inspect every page header, including dictionary pages, before Parquet opens a page.
pub(super) fn parquet(
    bytes: &[u8],
    metadata: &parquet::file::metadata::ParquetMetaData,
    max_records: usize,
    budget: usize,
    progress: &mut dyn DeduplicationProgress,
) -> Result<usize, ExecutionError> {
    let mut progress = ScanProgress::new(progress);
    progress.checkpoint()?;
    let mut total_raw = 0usize;
    let mut total_rows = 0usize;
    let mut maximum_header = 0usize;
    for group in metadata.row_groups() {
        progress.step()?;
        total_rows = total_rows
            .checked_add(usize::try_from(group.num_rows()).map_err(|_| ExecutionError::Sink)?)
            .filter(|n| *n <= max_records)
            .ok_or(ExecutionError::Budget)?;
        for column in group.columns() {
            progress.step()?;
            // The five codecs the destination option writes; each is decoded by the Parquet reader.
            if !matches!(
                column.compression(),
                parquet::basic::Compression::UNCOMPRESSED
                    | parquet::basic::Compression::SNAPPY
                    | parquet::basic::Compression::GZIP(_)
                    | parquet::basic::Compression::LZ4_RAW
                    | parquet::basic::Compression::ZSTD(_)
            ) {
                return Err(ExecutionError::Unsupported);
            }
            let (start, length) = column.byte_range();
            let mut at = usize::try_from(start).map_err(|_| ExecutionError::Sink)?;
            let length = usize::try_from(length).map_err(|_| ExecutionError::Sink)?;
            let end = at
                .checked_add(length)
                .filter(|end| *end <= bytes.len())
                .ok_or(ExecutionError::Sink)?;
            while at < end {
                progress.step()?;
                let (header, header_len, header_allowance) =
                    parquet_page_header(&bytes[at..end], budget, &mut progress)?;
                maximum_header = maximum_header.max(header_allowance);
                let compressed = usize::try_from(header.compressed_page_size)
                    .map_err(|_| ExecutionError::Sink)?;
                let raw = usize::try_from(header.uncompressed_page_size)
                    .map_err(|_| ExecutionError::Sink)?;
                for values in header.value_counts.into_iter().flatten() {
                    if usize::try_from(values).map_err(|_| ExecutionError::Sink)? > max_records {
                        return Err(ExecutionError::Budget);
                    }
                }
                total_raw = total_raw
                    .checked_add(raw)
                    .filter(|n| {
                        n.checked_add(maximum_header)
                            .is_some_and(|sum| sum <= budget)
                    })
                    .ok_or(ExecutionError::Budget)?;
                at = at
                    .checked_add(header_len)
                    .and_then(|n| n.checked_add(compressed))
                    .filter(|n| *n <= end)
                    .ok_or(ExecutionError::Sink)?;
            }
        }
    }
    total_raw
        .checked_add(maximum_header)
        .ok_or(ExecutionError::Budget)
}

#[cfg(test)]
#[path = "../tests/unit/repartition_bounds/tests.rs"]
mod tests;

#[cfg(test)]
#[path = "../tests/unit/repartition_bounds_page_tests.rs"]
mod page_tests;

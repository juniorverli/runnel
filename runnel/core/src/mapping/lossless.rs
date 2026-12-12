//! Lossless deterministic JSON text of a value, as a string or written to a sink.
use serde_json::Value;

/// Deterministic JSON without RFC 8785's conversion of numbers to IEEE 754.
/// `serde_json` retains arbitrary-precision number tokens; serializing those
/// tokens directly preserves integers outside both the f64 and u64 ranges.
pub(crate) fn lossless_json(value: &Value) -> Result<String, serde_json::Error> {
    let mut output = Vec::new();
    write_lossless(value, &mut output)?;
    into_text(output)
}

/// [`lossless_json`] of the object made of `entries`, without building that object: a record's
/// undeclared fields are written from where they sit, not cloned into a map first.
pub(crate) fn lossless_json_entries(
    entries: Vec<(&String, &Value)>,
) -> Result<String, serde_json::Error> {
    let mut output = Vec::new();
    write_entries(entries, &mut output)?;
    into_text(output)
}

fn into_text(output: Vec<u8>) -> Result<String, serde_json::Error> {
    // Everything written is `serde_json` output or ASCII punctuation, so this holds.
    String::from_utf8(output).map_err(|_| serde::ser::Error::custom("invalid UTF-8 in JSON"))
}

/// The bytes of [`lossless_json`], written to `output` as they are produced: a digest of a record
/// needs no copy of the record's text.
pub(crate) fn write_lossless_json<W: std::io::Write>(
    value: &Value,
    output: &mut W,
) -> Result<(), serde_json::Error> {
    write_lossless(value, output)
}

fn put<W: std::io::Write>(output: &mut W, bytes: &[u8]) -> Result<(), serde_json::Error> {
    output.write_all(bytes).map_err(serde_json::Error::io)
}

fn write_entries<W: std::io::Write>(
    mut entries: Vec<(&String, &Value)>,
    output: &mut W,
) -> Result<(), serde_json::Error> {
    if entries.len() > 1 {
        entries.sort_by(|(left, _), (right, _)| left.encode_utf16().cmp(right.encode_utf16()));
    }
    put(output, b"{")?;
    for (index, (key, value)) in entries.into_iter().enumerate() {
        if index != 0 {
            put(output, b",")?;
        }
        serde_json::to_writer(&mut *output, key)?;
        put(output, b":")?;
        write_lossless(value, output)?;
    }
    put(output, b"}")
}

fn write_lossless<W: std::io::Write>(
    value: &Value,
    output: &mut W,
) -> Result<(), serde_json::Error> {
    match value {
        Value::Object(object) => write_entries(object.iter().collect(), output)?,
        Value::Array(items) => {
            put(output, b"[")?;
            for (index, item) in items.iter().enumerate() {
                if index != 0 {
                    put(output, b",")?;
                }
                write_lossless(item, output)?;
            }
            put(output, b"]")?;
        }
        scalar => serde_json::to_writer(&mut *output, scalar)?,
    }
    Ok(())
}

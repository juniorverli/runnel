//! Where a connection publishes in the raw area of its destination:
//!
//! ```text
//! [<prefix>/]raw/<raw_path>/<raw_name>/...          a stream's committed data (layout: flat_parts)
//! [<prefix>/]raw/<raw_path>/_files/<raw_name>/...   a stream's landed files
//! ```
//!
//! `raw_path` is the destination's optional field (default: the connection ID) and `raw_name` the
//! connection stream entry's (default: the stream's name, percent-encoded outside
//! `[A-Za-z0-9_-]`, as its staged directory spells it). The manifest's own stream names are never
//! changed. A name is one path segment of letters, digits, `.`, `_` and `-` that starts with a
//! letter or a digit, so it can never be `_runnel`, `_files` or a dot segment.
use serde_json::Value;
use std::collections::BTreeMap;

/// The destination field naming the folder below `raw/` (default: the connection ID).
pub const RAW_PATH_FIELD: &str = "raw_path";
/// The connection stream entry field naming the stream's folder (default: the stream's name).
pub const RAW_NAME_FIELD: &str = "raw_name";
/// The longest raw path or raw name, in bytes.
pub const MAX_RAW_SEGMENT_BYTES: usize = 128;

/// Whether `name` may be a `raw_path` or a `raw_name`: 1 to 128 bytes of letters, digits, `.`, `_`
/// and `-`, starting with a letter or a digit.
pub fn valid_raw_segment(name: &str) -> bool {
    let bytes = name.as_bytes();
    !bytes.is_empty()
        && bytes.len() <= MAX_RAW_SEGMENT_BYTES
        && bytes[0].is_ascii_alphanumeric()
        && bytes
            .iter()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
}

/// The folder a stream publishes under when its entry names none: its name (or
/// `<namespace>.<name>`), percent-encoded outside `[A-Za-z0-9_-]`.
pub fn default_raw_name(namespace: Option<&str>, name: &str) -> String {
    let staged = crate::execution::named_stream_dir(namespace, name);
    staged
        .strip_prefix("stream=")
        .map_or(staged.clone(), str::to_owned)
}

/// The raw path of a destination document, or the connection ID when it names none.
pub fn raw_path_of(destination: &Value, connection_id: &str) -> String {
    destination
        .get(RAW_PATH_FIELD)
        .and_then(Value::as_str)
        .unwrap_or(connection_id)
        .to_owned()
}

/// The raw name a connection stream entry names, or the default for its stream.
pub fn raw_name_of(entry: Option<&Value>, namespace: Option<&str>, name: &str) -> String {
    entry
        .and_then(|entry| entry.get(RAW_NAME_FIELD))
        .and_then(Value::as_str)
        .map_or_else(|| default_raw_name(namespace, name), str::to_owned)
}

/// The connection's stream entry for a stream, matched by name and namespace.
pub fn stream_entry<'a>(
    connection: &'a Value,
    namespace: Option<&str>,
    name: &str,
) -> Option<&'a Value> {
    connection
        .get("streams")
        .and_then(Value::as_array)?
        .iter()
        .find(|entry| {
            entry.get("name").and_then(Value::as_str) == Some(name)
                && entry.get("namespace").and_then(Value::as_str) == namespace
        })
}

/// The control path of the owner marker of one raw folder, `raw/<raw_path>/<raw_name>/`: the
/// first connection and stream that publish there.
pub fn owner_marker_path(raw_path: &str, raw_name: &str) -> String {
    format!("owners/{raw_path}/{raw_name}.json")
}

/// Why a run may not publish to a raw folder: another connection or stream owns it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RawFolderClaim {
    /// `raw/<raw_path>/<raw_name>/` belongs to `owner` (connection ID and stream key).
    Owned {
        folder: String,
        owner_connection: String,
        owner_stream: String,
    },
    /// The control store could not be read or written, or holds an unreadable marker.
    Unavailable,
}

/// The run's error code when another connection or stream owns a raw folder it would publish to.
pub const RAW_FOLDER_OWNED: &str = "raw_folder_owned";

impl std::fmt::Display for RawFolderClaim {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Owned {
                folder,
                owner_connection,
                owner_stream,
            } => write!(
                f,
                "{RAW_FOLDER_OWNED}: raw/{folder}/ belongs to connection {owner_connection}, stream {owner_stream}; give this connection its own raw_path or the stream its own raw_name"
            ),
            Self::Unavailable => f.write_str("raw_folder_claim_unavailable"),
        }
    }
}

/// Claim each `(stream key, raw name)` of `connection_id` under `raw_path`, before the run writes:
/// a create-only owner marker in the control store per folder. A folder whose marker names this
/// connection and stream is already its own; one that names another is refused, and nothing is
/// written for the folders after it.
pub fn claim_raw_folders(
    store: &mut (impl crate::commit::CommitControlPort + ?Sized),
    connection_id: &str,
    raw_path: &str,
    names: &BTreeMap<String, String>,
    timeout: std::time::Duration,
) -> Result<(), RawFolderClaim> {
    for (stream, raw_name) in names {
        let path = owner_marker_path(raw_path, raw_name);
        let mine = serde_json::json!({"connection_id": connection_id, "stream": stream});
        let bytes = serde_json::to_vec(&mine).map_err(|_| RawFolderClaim::Unavailable)?;
        let owner = match store.read(&path, timeout) {
            Ok(Some(stored)) => stored.bytes,
            Ok(None) => match store.create_immutable(&path, bytes.clone(), timeout) {
                Ok(_) => continue,
                // Another run created it first: read what it says.
                Err(_) => {
                    store
                        .read(&path, timeout)
                        .ok()
                        .flatten()
                        .ok_or(RawFolderClaim::Unavailable)?
                        .bytes
                }
            },
            Err(_) => return Err(RawFolderClaim::Unavailable),
        };
        let owner: Value =
            serde_json::from_slice(&owner).map_err(|_| RawFolderClaim::Unavailable)?;
        if owner != mine {
            let text = |key: &str| {
                owner
                    .get(key)
                    .and_then(Value::as_str)
                    .unwrap_or("?")
                    .to_owned()
            };
            return Err(RawFolderClaim::Owned {
                folder: format!("{raw_path}/{raw_name}"),
                owner_connection: text("connection_id"),
                owner_stream: text("stream"),
            });
        }
    }
    Ok(())
}

#[cfg(test)]
#[path = "../tests/unit/raw_names/tests.rs"]
mod tests;

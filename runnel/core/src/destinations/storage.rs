//! Data and control storage requirements, independent of transport or provider.
use serde::Serialize;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum DataStorage {
    Objects,
    #[default]
    AdapterManaged,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ControlStorage {
    #[default]
    ObjectStore,
    AdapterManaged,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
pub struct StorageRequirements {
    pub data: DataStorage,
    pub control: ControlStorage,
}

/// The longest directory path a store namespace may hold, as an object namespace is bounded.
pub const MAX_DIRECTORY_PATH_BYTES: usize = 2048;

/// Whether `path` is the text of one absolute directory written one way: at most
/// [`MAX_DIRECTORY_PATH_BYTES`] bytes, no control character or backslash, no empty, `.` or `..`
/// segment and no trailing slash. A check of the text alone: it touches no file, so documents are
/// validated offline. The root directory itself is not a store directory.
pub fn valid_absolute_directory(path: &str) -> bool {
    path.starts_with('/')
        && path.len() > 1
        && path.len() <= MAX_DIRECTORY_PATH_BYTES
        && !path.chars().any(|c| c.is_control() || c == '\\')
        && path[1..]
            .split('/')
            .all(|segment| !matches!(segment, "" | "." | ".."))
}

#[cfg(test)]
#[path = "../../tests/unit/destinations/storage/tests.rs"]
mod tests;

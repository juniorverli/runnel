//! The file columns of the `runnel` column profile. A stream that declares `files` in its connection
//! gets these columns on the row of the record that owns the file, and no other stream does. The row
//! never holds the download URL.
//!
//! This module only names the columns and the statuses. Nothing here downloads or stores a file.

/// The `gs://` or `file://` URI of the landed object.
pub const FILE_PATH_COLUMN: &str = "_runnel_file_path";
/// The object generation, null for a destination that has none.
pub const FILE_GENERATION_COLUMN: &str = "_runnel_file_generation";
/// The size of the landed object in bytes.
pub const FILE_BYTES_COLUMN: &str = "_runnel_file_bytes";
/// The lowercase hex SHA-256 of the landed bytes.
pub const FILE_SHA256_COLUMN: &str = "_runnel_file_sha256";
/// The content type the source sent.
pub const FILE_CONTENT_TYPE_COLUMN: &str = "_runnel_file_content_type";
/// One of [`FileStatus`], as its [`FileStatus::as_str`] text.
pub const FILE_STATUS_COLUMN: &str = "_runnel_file_status";
/// Why the status is not `stored` or `reused`.
pub const FILE_REASON_COLUMN: &str = "_runnel_file_reason";
/// The HTTP status of the last download attempt, when there was one.
pub const FILE_HTTP_STATUS_COLUMN: &str = "_runnel_file_http_status";
/// The files of a record whose `file_uploader` lists them (`list_path`): a JSON array as text, one
/// element per file in list order, each element holding the columns above without their prefix.
/// Null when the list is missing or empty. A stream that lists its files has this column instead of
/// the eight single-file columns.
pub const FILE_LIST_COLUMN: &str = "_runnel_files";
/// The prefix every single-file column shares. An element of [`FILE_LIST_COLUMN`] names its keys
/// without it.
pub const FILE_COLUMN_PREFIX: &str = "_runnel_file_";

/// Every file column, in the order the profile adds them.
pub const FILE_COLUMNS: [&str; 8] = [
    FILE_PATH_COLUMN,
    FILE_GENERATION_COLUMN,
    FILE_BYTES_COLUMN,
    FILE_SHA256_COLUMN,
    FILE_CONTENT_TYPE_COLUMN,
    FILE_STATUS_COLUMN,
    FILE_REASON_COLUMN,
    FILE_HTTP_STATUS_COLUMN,
];

pub const FILE_STATUS_STORED: &str = "stored";
pub const FILE_STATUS_REUSED: &str = "reused";
pub const FILE_STATUS_SKIPPED: &str = "skipped";
pub const FILE_STATUS_MISSING: &str = "missing";
pub const FILE_STATUS_EXPIRED: &str = "expired";
pub const FILE_STATUS_AUTH_FAILED: &str = "auth_failed";
pub const FILE_STATUS_FAILED: &str = "failed";
pub const FILE_STATUS_DEFERRED: &str = "deferred";

/// The outcome of one file, as the `_runnel_file_status` column records it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum FileStatus {
    Stored,
    Reused,
    Skipped,
    Missing,
    Expired,
    AuthFailed,
    Failed,
    Deferred,
}

impl FileStatus {
    /// Every status, in the order the design lists them.
    pub const ALL: [Self; 8] = [
        Self::Stored,
        Self::Reused,
        Self::Skipped,
        Self::Missing,
        Self::Expired,
        Self::AuthFailed,
        Self::Failed,
        Self::Deferred,
    ];

    /// The text stored in the column.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Stored => FILE_STATUS_STORED,
            Self::Reused => FILE_STATUS_REUSED,
            Self::Skipped => FILE_STATUS_SKIPPED,
            Self::Missing => FILE_STATUS_MISSING,
            Self::Expired => FILE_STATUS_EXPIRED,
            Self::AuthFailed => FILE_STATUS_AUTH_FAILED,
            Self::Failed => FILE_STATUS_FAILED,
            Self::Deferred => FILE_STATUS_DEFERRED,
        }
    }

    /// The status a column value names, when it names one.
    #[must_use]
    pub fn parse(text: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|status| status.as_str() == text)
    }

    /// Whether an object exists at the path after this status.
    #[must_use]
    pub const fn has_object(self) -> bool {
        matches!(self, Self::Stored | Self::Reused)
    }
}

#[cfg(test)]
#[path = "../../tests/unit/mapping/file_columns/tests.rs"]
mod tests;

//! The folder of a recording, for `--record` and `--replay` of `runnel dry-run` and
//! `runnel check`. What a recording holds, and why it holds no credential, is in
//! `runnel_core::recording`; this module only reads and writes its files and names its
//! diagnostics.
use runnel_core::recording::{self, RecordingError, Replayer};
use std::io::Read;
use std::path::Path;

/// The largest file this build reads from a recording folder. A body is at most
/// `MAX_BODY_BYTES`, and a file holds it JSON-escaped, so twice the bound is room enough.
const MAX_FILE_BYTES: u64 = 2 * 2 * 1024 * 1024;

/// A refusal to record, replay or write, with its registered code.
pub(crate) struct Failure {
    pub(crate) code: &'static str,
    pub(crate) message: String,
}

impl Failure {
    fn io(message: impl Into<String>) -> Self {
        Self {
            code: "RNL-RECORDING-IO",
            message: message.into(),
        }
    }
}

impl From<&RecordingError> for Failure {
    fn from(error: &RecordingError) -> Self {
        let code = match error {
            RecordingError::Refused(_) => "RNL-RECORDING-REFUSED",
            RecordingError::Invalid(_) => "RNL-RECORDING-INVALID",
            RecordingError::Unmatched(_) => "RNL-RECORDING-UNMATCHED",
            RecordingError::Unused(_) => "RNL-RECORDING-UNUSED",
        };
        Self {
            code,
            message: error.message().to_owned(),
        }
    }
}

/// Write the files of a recording to the new folder `dir`. The folder must not exist: a recording
/// is never mixed with, or written over, another. The files are written to a folder beside it and
/// renamed, so a failure leaves no half of a recording.
pub(crate) fn write(dir: &Path, files: &[(String, Vec<u8>)]) -> Result<(), Failure> {
    if dir.exists() {
        return Err(Failure::io(
            "the recording folder exists already; give --record a folder that does not exist",
        ));
    }
    let name = dir
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or_else(|| Failure::io("the recording folder has no usable name"))?;
    let parent = dir
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    std::fs::create_dir_all(parent)
        .map_err(|_| Failure::io("the parent of the recording folder cannot be created"))?;
    let staging = parent.join(format!(".{name}.partial-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&staging)
        .map_err(|_| Failure::io("the recording folder cannot be created"))?;
    let written = files.iter().try_for_each(|(file, bytes)| {
        std::fs::write(staging.join(file), bytes)
            .map_err(|_| Failure::io("a recording file cannot be written"))
    });
    let result = written.and_then(|()| {
        std::fs::rename(&staging, dir)
            .map_err(|_| Failure::io("the recording folder cannot be put in place"))
    });
    if result.is_err() {
        let _ = std::fs::remove_dir_all(&staging);
    }
    result
}

fn read_file(path: &Path) -> Result<Vec<u8>, String> {
    let file = std::fs::File::open(path)
        .map_err(|_| "a file of the recording cannot be opened".to_owned())?;
    let mut bytes = Vec::new();
    file.take(MAX_FILE_BYTES + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| "a file of the recording cannot be read".to_owned())?;
    if bytes.len() as u64 > MAX_FILE_BYTES {
        return Err("a file of the recording is larger than a recording file can be".to_owned());
    }
    Ok(bytes)
}

/// The transport that answers from the recording in `dir`.
pub(crate) fn open(dir: &Path) -> Result<Replayer, Failure> {
    let (_, exchanges) = recording::from_files(|name| read_file(&dir.join(name)))
        .map_err(|error| Failure::from(&error))?;
    Replayer::new(exchanges).map_err(|error| Failure::from(&error))
}

/// The line a failure prints: its code and its text, or one JSON object with `--json`.
pub(crate) fn render(failure: &Failure, json: bool) -> String {
    if json {
        serde_json::json!({"error_code": failure.code, "message": failure.message}).to_string()
    } else {
        format!("{}: {}", failure.code, failure.message)
    }
}

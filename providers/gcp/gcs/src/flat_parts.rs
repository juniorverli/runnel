//! `layout: flat_parts`: after a commit, the committed objects of each stream are copied inside
//! the bucket to a flat, stable prefix that a plain external table can read,
//!
//! ```text
//! [<prefix>/]raw/<raw_path>/<raw_name>/[dt=YYYY-MM-DD/]part-<number>.<avro|parquet|csv>
//! ```
//!
//! (`raw_path` and `raw_name` default to the connection ID and the stream's name; see
//! `runnel_core::raw_names`), and only committed objects ever appear there. The commit pointer stays the one source of truth:
//! the published prefix mirrors each stream's committed view.
//!
//! Names are deterministic. The `<number>` counts within its folder: the stream's root, or one `dt=`
//! day. A stream's view is a list of objects, oldest first; an append adds to its end and every other
//! change (an overwrite, a deduplicating merge, a repartition) replaces it with new objects. Each new
//! object takes the next number of its own folder, so a new day starts at zero and a second part in a
//! day takes one. A folder's counter never goes back: a number is never reused, so a name a reader saw
//! never later holds other bytes, and a copy left behind by an earlier list cannot take a current name.
//! A small control record per stream (`connections/<connection>/flat-parts/<stream>.json`, written with
//! compare-and-swap) keeps each folder's counter, the numbers the current list holds, how many positions
//! are named and copied, and the identity of the last one, which is how a replaced list is told from a
//! longer one. See [`FlatPartsState`] for the fields; the earlier numbering is adopted as described in the layout
//! document, `docs/architecture/bigquery-readable-raw-layout-2026-11-20.md`.
//!
//! Every copy is server side, pinned to the committed generation and create-only. A copy that finds
//! its name taken checks that the object there holds exactly the committed bytes, so a retry, a
//! second publisher or a run that finishes what a crashed one began writes nothing twice and never
//! overwrites. Names of a replaced list are deleted only after the new list is complete, so a
//! reader can briefly see both, never neither.
use runnel_core::Diagnostic;
use runnel_core::commit::{
    CasResult, CommitControlPort, CommitError, CommitPointer, ObjectRef, StagedListing, StreamView,
    parse_pointer_object, pointer_path, view_len, view_objects_range,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;
use std::time::Duration;

/// The destination field that chooses where committed data is readable.
pub const LAYOUT_FIELD: &str = "layout";
/// The default layout: committed objects stay where they were staged, and only the commit
/// pointer names them.
pub const STAGING_LAYOUT: &str = "staging";
/// The opt-in layout this module publishes.
pub const FLAT_PARTS_LAYOUT: &str = "flat_parts";
/// The destination field that publishes a zero-row Parquet part when a stream commits an empty view.
pub const EMPTY_PART_FIELD: &str = "empty_part";
/// The directory published data lies under, beside the hidden area.
pub const RAW_AREA: &str = "raw";
/// The hive partition key of a date-partitioned stream's published objects.
pub const DAY_KEY: &str = "dt";
/// The deterministic hive partition day for a date-partitioned stream's zero-row empty part.
pub const EMPTY_PARTITION_DAY: &str = "1970-01-01";
/// Digits of a published part number. A larger number is written in full, so it stays unique.
const SEQUENCE_DIGITS: usize = 8;
/// The schema version of a stream's publication record: per-folder numbers and their counters.
const STATE_SCHEMA_VERSION: u32 = 2;
/// The schema version of a record written by the earlier numbering, where every part of a stream
/// took the stream's own sequence. Read and adopted, never written.
const SEQUENCE_SCHEMA_VERSION: u32 = 1;
/// View positions read and copied per batch, so a large view never sits in memory at once.
const COPY_WINDOW: u64 = 1_000;
/// The most objects one stream's published prefix may list when old names are retired.
pub(crate) const MAX_LISTED_OBJECTS: usize = 1_000_000;
/// The staged directory that carries a date-partitioned object's day.
const STAGED_DAY_PREFIX: &str = "partition_date=";
const LAYOUT_POINTER: &str = "/layout";
const EMPTY_PART_POINTER: &str = "/empty_part";
const LAYOUT_INVALID: &str = "RNL-DESTINATION-LAYOUT-INVALID";
const LAYOUT_WITH_ICEBERG: &str = "RNL-DESTINATION-LAYOUT-WITH-ICEBERG";
const EMPTY_PART_INVALID: &str = "RNL-DESTINATION-EMPTY-PART-INVALID";
const PREFIX_RESERVED: &str = "RNL-DESTINATION-PREFIX-RESERVED";

fn refusal(code: &'static str, path: &str, message: &'static str) -> Diagnostic {
    Diagnostic {
        http_error: None,
        code,
        document: "destination",
        path: path.to_owned(),
        message,
    }
}

/// Whether the destination asks for flat parts.
pub fn declares_flat_parts(destination: &Value) -> bool {
    destination.get(LAYOUT_FIELD).and_then(Value::as_str) == Some(FLAT_PARTS_LAYOUT)
}

/// Whether the destination asks for a zero-row Parquet part when a stream commits an empty view.
pub fn declares_empty_part(destination: &Value) -> bool {
    destination.get(EMPTY_PART_FIELD).and_then(Value::as_bool) == Some(true)
}

/// The rules of `layout`, `empty_part` and of a prefix that would collide with the hidden area.
pub fn validate_layout(destination: &Value) -> Vec<Diagnostic> {
    let mut errors = Vec::new();
    match destination.get(LAYOUT_FIELD) {
        None => {}
        Some(value) if value.as_str() == Some(STAGING_LAYOUT) => {}
        Some(value) if value.as_str() == Some(FLAT_PARTS_LAYOUT) => {
            if destination.get("table").and_then(Value::as_str) == Some("iceberg") {
                errors.push(refusal(
                    LAYOUT_WITH_ICEBERG,
                    LAYOUT_POINTER,
                    "layout flat_parts publishes plain files; an Iceberg table already makes the committed data readable, so the two are not combined.",
                ));
            }
        }
        Some(_) => errors.push(refusal(
            LAYOUT_INVALID,
            LAYOUT_POINTER,
            "layout must be staging or flat_parts.",
        )),
    }
    match destination.get(EMPTY_PART_FIELD) {
        None | Some(Value::Bool(false)) => {}
        Some(Value::Bool(true)) => {
            if !declares_flat_parts(destination)
                || destination.get("format").and_then(Value::as_str) != Some("parquet")
            {
                errors.push(refusal(
                    EMPTY_PART_INVALID,
                    EMPTY_PART_POINTER,
                    "empty_part requires layout flat_parts and format parquet.",
                ));
            }
        }
        Some(_) => errors.push(refusal(
            EMPTY_PART_INVALID,
            EMPTY_PART_POINTER,
            "empty_part must be a boolean and requires layout flat_parts and format parquet.",
        )),
    }
    if destination
        .get("prefix")
        .and_then(Value::as_str)
        .is_some_and(runnel_core::commit::hidden_area::reserved_prefix)
    {
        errors.push(refusal(
            PREFIX_RESERVED,
            "/prefix",
            "A prefix may not start with _runnel, the hidden area.",
        ));
    }
    errors
}

/// Zero-row Parquet payload to publish when `empty_part: true` and a stream's committed view is
/// empty.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EmptyPart {
    /// Whether the stream is date-partitioned (`dt=1970-01-01/part-<seq>.parquet`).
    pub partitioned: bool,
    pub bytes: Vec<u8>,
}

/// One selected stream to publish: its key in the commit pointer and its raw name.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FlatStream {
    pub key: String,
    /// The stream's folder below `raw/<raw_path>/`: its `raw_name`, or by default its
    /// percent-encoded name (`runnel_core::raw_names::default_raw_name`).
    pub dir: String,
    /// When `empty_part` is enabled, the zero-row Parquet part to publish for a committed empty view.
    pub empty_part: Option<EmptyPart>,
}

/// The default folder of a stream: its name, or `<namespace>.<name>`, percent-encoded outside
/// `[A-Za-z0-9_-]`, the same spelling the staged directory uses after its `stream=`.
pub fn raw_stream_dir(namespace: Option<&str>, name: &str) -> String {
    runnel_core::raw_names::default_raw_name(namespace, name)
}

/// `[<prefix>/]raw/<raw_path>/<raw_name>/`: everything a stream publishes lies under it.
pub fn raw_stream_prefix(prefix: &str, raw_path: &str, dir: &str) -> String {
    [prefix.trim_matches('/'), RAW_AREA, raw_path, dir]
        .into_iter()
        .filter(|segment| !segment.is_empty())
        .collect::<Vec<_>>()
        .join("/")
        + "/"
}

/// The published name of a zero-row Parquet part at `number`: under the stream prefix, and
/// under `dt=1970-01-01/` when the stream is date-partitioned so Hive-partitioned readers match it.
pub fn empty_part_name(stream_prefix: &str, partitioned: bool, number: u64) -> String {
    let day = if partitioned {
        format!("{DAY_KEY}={EMPTY_PARTITION_DAY}/")
    } else {
        String::new()
    };
    format!("{stream_prefix}{day}part-{number:0SEQUENCE_DIGITS$}.parquet")
}

/// The published name of a committed object at `number` within its folder: under the stream prefix,
/// its day directory when it was staged under one, and its own extension.
pub fn part_name(stream_prefix: &str, staged: &str, number: u64) -> Result<String, CommitError> {
    let folder = staged_folder(staged)?;
    let extension = staged_extension(staged)?;
    let day = if folder.is_empty() {
        String::new()
    } else {
        format!("{DAY_KEY}={folder}/")
    };
    Ok(format!(
        "{stream_prefix}{day}part-{number:0SEQUENCE_DIGITS$}.{extension}"
    ))
}

/// The folder a staged object publishes into, below the stream prefix: its day (`YYYY-MM-DD`), or
/// the empty string for an object staged without a day, which lies in the stream's root.
pub(crate) fn staged_folder(staged: &str) -> Result<String, CommitError> {
    let mut segments = staged.rsplit('/');
    segments.next().ok_or(CommitError::InvalidPointer)?;
    match segments
        .next()
        .and_then(|dir| dir.strip_prefix(STAGED_DAY_PREFIX))
    {
        Some(day) if valid_day(day) => Ok(day.to_owned()),
        Some(_) => Err(CommitError::InvalidPointer),
        None => Ok(String::new()),
    }
}

/// The extension of a staged object, which must be one this layout publishes.
fn staged_extension(staged: &str) -> Result<&str, CommitError> {
    let file = staged
        .rsplit('/')
        .next()
        .ok_or(CommitError::InvalidPointer)?;
    file.rsplit_once('.')
        .map(|(_, extension)| extension)
        .filter(|extension| matches!(*extension, "avro" | "parquet" | "csv" | "orc"))
        .ok_or(CommitError::InvalidPointer)
}

/// The number a folder takes next: its entry in `counters`, or `fresh` for a folder with none.
fn counter(counters: &BTreeMap<String, u64>, fresh: u64, folder: &str) -> u64 {
    counters.get(folder).copied().unwrap_or(fresh)
}

/// Takes the next number of `folder` and advances its counter.
fn take_number(
    counters: &mut BTreeMap<String, u64>,
    fresh: u64,
    folder: &str,
) -> Result<u64, CommitError> {
    let number = counter(counters, fresh, folder);
    let next = number.checked_add(1).ok_or(CommitError::InvalidManifest)?;
    counters.insert(folder.to_owned(), next);
    Ok(number)
}

/// Numbers one window of a list in view order: each object takes the next number of its folder,
/// and a folder new to the list records the number its first object takes in `first`.
fn number_objects(
    counters: &mut BTreeMap<String, u64>,
    fresh: u64,
    first: &mut BTreeMap<String, u64>,
    objects: &[ObjectRef],
) -> Result<(), CommitError> {
    for object in objects {
        let folder = staged_folder(&object.path)?;
        let number = take_number(counters, fresh, &folder)?;
        first.entry(folder).or_insert(number);
    }
    Ok(())
}

pub(crate) fn valid_day(day: &str) -> bool {
    let bytes = day.as_bytes();
    bytes.len() == 10
        && bytes.iter().enumerate().all(|(index, byte)| match index {
            4 | 7 => *byte == b'-',
            _ => byte.is_ascii_digit(),
        })
}

/// A published name under a stream prefix: its day directory, the numbers it holds (one for a
/// run's part, a range for a compacted file of the earlier form) and its extension.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PublishedName {
    pub day: Option<String>,
    pub first: u64,
    pub last: u64,
    pub extension: String,
}

impl PublishedName {
    /// The folder the name lies in: its day, or the empty string for the stream's root.
    pub(crate) fn folder(&self) -> String {
        self.day.clone().unwrap_or_default()
    }
}

/// The parts of a published name under `stream_prefix`, when it is one this layout writes:
/// `[dt=D/]part-<first>.<ext>` or `[dt=D/]part-<first>-<last>.<ext>`, the form an earlier compaction
/// wrote. Prune and the retirement of a replaced list use it; a compacted file of the current form
/// is named by the compaction record instead, and any other name is left alone.
pub fn published_name(stream_prefix: &str, name: &str) -> Option<PublishedName> {
    let rest = name.strip_prefix(stream_prefix)?;
    let (day, file) = match rest.split_once('/') {
        Some((day, file)) => (
            Some(
                day.strip_prefix(DAY_KEY)
                    .and_then(|day| day.strip_prefix('='))
                    .filter(|day| valid_day(day))?
                    .to_owned(),
            ),
            file,
        ),
        None => (None, rest),
    };
    let (stem, extension) = file.strip_prefix("part-")?.rsplit_once('.')?;
    if !matches!(extension, "avro" | "parquet" | "csv" | "orc") {
        return None;
    }
    let sequence = |digits: &str| {
        (digits.len() >= SEQUENCE_DIGITS && digits.bytes().all(|byte| byte.is_ascii_digit()))
            .then(|| digits.parse::<u64>().ok())
            .flatten()
    };
    let (first, last) = match stem.split_once('-') {
        Some((first, last)) => (sequence(first)?, sequence(last)?),
        None => (sequence(stem)?, sequence(stem)?),
    };
    (first <= last).then(|| PublishedName {
        day,
        first,
        last,
        extension: extension.to_owned(),
    })
}

/// The control path of a stream's publication record.
pub fn state_path(connection_id: &str, dir: &str) -> String {
    format!("connections/{connection_id}/flat-parts/{dir}.json")
}

/// Exact identity of one view object.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PublishedIdentity {
    pub path: String,
    pub generation: u64,
}

impl From<&ObjectRef> for PublishedIdentity {
    fn from(object: &ObjectRef) -> Self {
        Self {
            path: object.path.clone(),
            generation: object.generation,
        }
    }
}

/// What a stream has published, in the control store.
///
/// The current list's positions `0..count` are published under per-folder numbers, except the leading
/// `sequenced` positions, which keep the names of the earlier numbering. Each folder has a counter in
/// `next`: the number its next object takes, one above the highest number the folder ever held, so
/// no number is reused. `first` records where the current list starts in each folder it holds, so a
/// name of the list lies in `first..next` and any name below `first` belongs to an earlier list.
/// `cursor` is the counter at the copy's resume point, so a copy cut short numbers the rest the same
/// way when it resumes. The record is written before any copy that depends on it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FlatPartsState {
    pub schema_version: u32,
    pub connection_id: String,
    pub stream: String,
    /// The pointer generation the record was written from. A publisher holding an older pointer
    /// stops: a newer one already published.
    pub pointer_generation: u64,
    /// The run that committed that pointer's newest entry.
    pub run_id: Option<String>,
    /// The identity of the current list, which moves past the previous list's positions each time
    /// the list is replaced. Under the earlier numbering it was the sequence of the first object.
    pub base: u64,
    /// View positions named: the current list's objects at `0..count`.
    pub count: u64,
    /// The first `verified` of them are copied and checked.
    pub verified: u64,
    /// The view object at position `count - 1`, which tells a longer view from a replaced one.
    pub last: Option<PublishedIdentity>,
    /// Names of an earlier list may still exist and must be deleted.
    pub retire: bool,
    /// Whether `count == 1` names a zero-row Parquet empty part at `first` (with `last == None`)
    /// rather than a committed object in the stream's view.
    #[serde(default)]
    pub empty_part: bool,
    /// The leading positions named by the earlier numbering, `part-<base + position>`. Positions
    /// from here on take per-folder numbers.
    #[serde(default)]
    pub sequenced: u64,
    /// The number a folder without an entry in `next` takes first. Zero, except where an adopted
    /// earlier numbering could not be read in full and every folder must start above all of it.
    #[serde(default)]
    pub fresh: u64,
    /// Per folder (`""` for the stream's root, `YYYY-MM-DD` for a day): the number the folder's next
    /// object takes, after the positions `0..count`. Never lowered, so a number is never reused.
    #[serde(default)]
    pub next: BTreeMap<String, u64>,
    /// Per folder: the number the folder's next object takes at the copy's resume point, which is
    /// `max(verified, sequenced)`.
    #[serde(default)]
    pub cursor: BTreeMap<String, u64>,
    /// Per folder of the current list: the number its first object takes.
    #[serde(default)]
    pub first: BTreeMap<String, u64>,
    /// Per folder, the numbers `[from, to)` that a publication of an earlier list reserved and did
    /// not finish copying when the list was replaced. A copy that publication's client gave up on may
    /// still reach the store, under one of these names, below the current list's first number. The
    /// ranges are probed by name, by a later publication, and dropped once probed. Empty in the
    /// normal case, and then absent from the record.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub at_risk: BTreeMap<String, (u64, u64)>,
}

impl FlatPartsState {
    fn empty(connection_id: &str, stream: &str) -> Self {
        Self {
            schema_version: STATE_SCHEMA_VERSION,
            connection_id: connection_id.to_owned(),
            stream: stream.to_owned(),
            pointer_generation: 0,
            run_id: None,
            base: 0,
            count: 0,
            verified: 0,
            last: None,
            retire: false,
            empty_part: false,
            sequenced: 0,
            fresh: 0,
            next: BTreeMap::new(),
            cursor: BTreeMap::new(),
            first: BTreeMap::new(),
            at_risk: BTreeMap::new(),
        }
    }

    /// Whether every named object is copied, no old name is left and no range of a replaced
    /// list's unfinished copies is left to probe.
    pub fn complete(&self) -> bool {
        self.verified == self.count && !self.retire && self.at_risk.is_empty()
    }

    /// The numbers the publication of this record had reserved and not yet copied, per folder: what
    /// a copy cut short may still deliver once the list is replaced.
    fn unfinished_ranges(&self) -> BTreeMap<String, (u64, u64)> {
        if self.verified >= self.count {
            return BTreeMap::new();
        }
        self.next
            .iter()
            .filter_map(|(folder, to)| {
                let from = counter(&self.cursor, self.fresh, folder);
                (from < *to).then(|| (folder.clone(), (from, *to)))
            })
            .collect()
    }

    /// Whether a published name belongs to the current list. A record of the earlier numbering
    /// names the list by its sequences `base..base + count`.
    pub(crate) fn holds_current(&self, name: &PublishedName) -> bool {
        if self.schema_version == SEQUENCE_SCHEMA_VERSION {
            return self.base <= name.first && name.last < self.base.saturating_add(self.count);
        }
        let folder = name.folder();
        self.first
            .get(&folder)
            .is_some_and(|start| *start <= name.first && name.last < self.counter_of(&folder))
    }

    /// The number a folder's list ends before: the names of a folder below this number that are not
    /// the current list's belong to an earlier list and may be deleted. A folder the list does not
    /// hold has no current names, so everything below its counter is earlier.
    pub(crate) fn superseded_below(&self, folder: &str) -> u64 {
        self.first
            .get(folder)
            .copied()
            .unwrap_or_else(|| self.counter_of(folder))
    }

    /// The counter of a folder: the number its next object takes.
    fn counter_of(&self, folder: &str) -> u64 {
        counter(&self.next, self.fresh, folder)
    }

    /// Whether every folder key is the stream's root or a valid day.
    fn folders_valid(&self) -> bool {
        [&self.first, &self.next, &self.cursor]
            .into_iter()
            .flat_map(|map| map.keys())
            .chain(self.at_risk.keys())
            .all(|folder| folder.is_empty() || valid_day(folder))
    }
}

/// Copies and deletions in the bucket that holds the committed objects.
pub trait PublishedObjectPort {
    /// Copy exactly the committed `source` to `name` inside the store, only when nothing is at
    /// `name`. `Some(generation)` when it was created; `None` when `name` already existed.
    fn copy_create_only(
        &mut self,
        source: &ObjectRef,
        name: &str,
        timeout: Duration,
    ) -> Result<Option<u64>, CommitError>;

    /// Whether the object at `name` holds exactly `bytes` bytes with this SHA-256.
    fn holds_exactly(
        &mut self,
        name: &str,
        bytes: u64,
        sha256: &str,
        timeout: Duration,
    ) -> Result<bool, CommitError>;

    /// Every object under `prefix`, failing past `max_objects`.
    fn list_published(
        &mut self,
        prefix: &str,
        max_objects: usize,
        timeout: Duration,
    ) -> Result<Vec<StagedListing>, CommitError>;

    /// Delete exactly this generation; `false` when it is already gone.
    fn delete_published(
        &mut self,
        name: &str,
        generation: u64,
        timeout: Duration,
    ) -> Result<bool, CommitError>;

    /// The bytes of exactly this generation of `name`, `None` when it is gone. Compaction reads
    /// the files it merges with it.
    fn read_published(
        &mut self,
        _name: &str,
        _generation: u64,
        _max_bytes: usize,
        _timeout: Duration,
    ) -> Result<Option<Vec<u8>>, CommitError> {
        Err(CommitError::StoreFailure)
    }

    /// Create `name` with `bytes`, only when nothing is there, and return its generation. An
    /// object already holding exactly these bytes is the result of an earlier attempt and is
    /// returned as it is; any other object at `name` is an error.
    fn put_create_only(
        &mut self,
        _name: &str,
        _bytes: Vec<u8>,
        _timeout: Duration,
    ) -> Result<u64, CommitError> {
        Err(CommitError::StoreFailure)
    }
}

impl<C: runnel_gcs_client::StorageClient> PublishedObjectPort for crate::GcsObjectStore<C> {
    fn copy_create_only(
        &mut self,
        source: &ObjectRef,
        name: &str,
        timeout: Duration,
    ) -> Result<Option<u64>, CommitError> {
        let bucket = self.bucket().to_owned();
        self.client_mut().copy_object_create_only(
            &bucket,
            &source.path,
            source.generation,
            name,
            timeout,
        )
    }

    fn holds_exactly(
        &mut self,
        name: &str,
        bytes: u64,
        sha256: &str,
        timeout: Duration,
    ) -> Result<bool, CommitError> {
        let bucket = self.bucket().to_owned();
        self.client_mut()
            .existing_object(&bucket, name, bytes, sha256, timeout)
            .map(|generation| generation.is_some())
    }

    fn list_published(
        &mut self,
        prefix: &str,
        max_objects: usize,
        timeout: Duration,
    ) -> Result<Vec<StagedListing>, CommitError> {
        let bucket = self.bucket().to_owned();
        self.client_mut()
            .list_objects_limited(&bucket, prefix, max_objects, timeout)
    }

    fn delete_published(
        &mut self,
        name: &str,
        generation: u64,
        timeout: Duration,
    ) -> Result<bool, CommitError> {
        let bucket = self.bucket().to_owned();
        self.client_mut()
            .delete_generation(&bucket, name, generation, timeout)
    }

    fn read_published(
        &mut self,
        name: &str,
        generation: u64,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<Option<Vec<u8>>, CommitError> {
        let bucket = self.bucket().to_owned();
        self.client_mut()
            .read_generation(&bucket, name, generation, max_bytes, timeout)
    }

    fn put_create_only(
        &mut self,
        name: &str,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<u64, CommitError> {
        // The object port's put is create-only and already accepts an identical object.
        runnel_core::execution::ObjectPort::put(self, name, bytes, timeout)
            .map_err(|_| CommitError::StoreFailure)
    }
}

/// Where a connection publishes.
#[derive(Clone, Copy, Debug)]
pub struct FlatPartsTarget<'a> {
    pub connection_id: &'a str,
    pub prefix: &'a str,
    /// The folder below `raw/` the connection publishes under.
    pub raw_path: &'a str,
    pub streams: &'a [FlatStream],
}

/// What one stream's publication did.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FlatPartsOutcome {
    /// The published prefix now mirrors the committed view.
    Published {
        copied: u64,
        /// Names a copy found already holding the committed bytes.
        reused: u64,
        /// Names of a replaced view that were deleted.
        retired: u64,
    },
    /// Nothing was left to do.
    AlreadyPublished,
    /// Another publisher already published a newer pointer; this one wrote nothing.
    Stale,
}

/// One stream's outcome. An error names the reason class only.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StreamPublication {
    pub stream: String,
    pub outcome: Result<FlatPartsOutcome, &'static str>,
}

/// Publish every stream of `target` from the connection's current commit pointer. The pointer is
/// read once; a failure before any stream is touched is the error, and one stream's failure is
/// that stream's outcome while the others still publish.
pub fn publish_flat_parts<C, D>(
    control: &mut C,
    data: &mut D,
    target: FlatPartsTarget<'_>,
    timeout: Duration,
) -> Result<Vec<StreamPublication>, CommitError>
where
    C: CommitControlPort + ?Sized,
    D: PublishedObjectPort + ?Sized,
{
    let stored = control
        .read(&pointer_path(target.connection_id), timeout)?
        .ok_or(CommitError::InvalidPointer)?;
    let pointer = parse_pointer_object(&stored)?;
    let committed = Committed {
        pointer: &pointer,
        generation: stored.generation,
        run_id: pointer.history.last().map(|run| run.run_id.clone()),
    };
    Ok(target
        .streams
        .iter()
        .map(|stream| StreamPublication {
            stream: stream.key.clone(),
            outcome: publish_stream(control, data, target, stream, &committed, timeout).map_err(
                |error| match error {
                    Failure::NameTaken => NAME_TAKEN,
                    Failure::Commit(error) => runnel_core::commit::safe_commit_error(&error),
                },
            ),
        })
        .collect())
}

/// Whether a run that committed nothing still has a publication to finish: a stream whose record
/// is missing, incomplete or from another run than `newest_committed_run`. One control read per
/// stream; an unreadable record counts as pending, so the publication reports it.
pub fn flat_parts_pending<C: CommitControlPort + ?Sized>(
    control: &mut C,
    target: FlatPartsTarget<'_>,
    newest_committed_run: Option<&str>,
    timeout: Duration,
) -> bool {
    target.streams.iter().any(|stream| {
        match read_state(control, target.connection_id, stream, timeout) {
            Ok((state, Some(_))) => {
                !state.complete() || state.run_id.as_deref() != newest_committed_run
            }
            Ok((_, None)) => newest_committed_run.is_some(),
            Err(_) => true,
        }
    })
}

struct Committed<'a> {
    pointer: &'a CommitPointer,
    generation: u64,
    run_id: Option<String>,
}

/// A stream's record and its generation, or an empty record when none was written yet.
pub(crate) fn read_state<C: CommitControlPort + ?Sized>(
    control: &mut C,
    connection_id: &str,
    stream: &FlatStream,
    timeout: Duration,
) -> Result<(FlatPartsState, Option<u64>), CommitError> {
    let Some(stored) = control.read(&state_path(connection_id, &stream.dir), timeout)? else {
        return Ok((FlatPartsState::empty(connection_id, &stream.key), None));
    };
    let state: FlatPartsState =
        serde_json::from_slice(&stored.bytes).map_err(|_| CommitError::InvalidManifest)?;
    if !matches!(
        state.schema_version,
        SEQUENCE_SCHEMA_VERSION | STATE_SCHEMA_VERSION
    ) || state.connection_id != connection_id
        || state.stream != stream.key
        || state.verified > state.count
        || state.sequenced > state.count
        || !state.folders_valid()
        || (state.empty_part && (state.count != 1 || state.last.is_some()))
    {
        return Err(CommitError::InvalidManifest);
    }
    Ok((state, Some(stored.generation)))
}

fn write_state<C: CommitControlPort + ?Sized>(
    control: &mut C,
    path: &str,
    expected: Option<u64>,
    state: &FlatPartsState,
    timeout: Duration,
) -> Result<u64, CommitError> {
    let bytes = serde_json::to_vec(state).map_err(|_| CommitError::InvalidManifest)?;
    match control.compare_and_swap(path, expected, bytes, timeout)? {
        CasResult::Written { generation } => Ok(generation),
        CasResult::Conflict => Err(CommitError::ConcurrentModification),
    }
}

/// The reason a stream reports when a published name holds other bytes than the committed object.
pub const NAME_TAKEN: &str = "published_name_taken";

/// Why one stream's publication stopped.
enum Failure {
    /// A published name holds other bytes; it is never overwritten.
    NameTaken,
    Commit(CommitError),
}

impl From<CommitError> for Failure {
    fn from(error: CommitError) -> Self {
        Self::Commit(error)
    }
}

fn publish_empty_part_object<D: PublishedObjectPort + ?Sized>(
    data: &mut D,
    name: &str,
    bytes: &[u8],
    created: &mut Vec<(String, u64)>,
    timeout: Duration,
) -> Result<(u64, u64), Failure> {
    let expected_len = bytes.len() as u64;
    let expected_sha = runnel_core::digest::sha256_hex(bytes);
    if data.holds_exactly(name, expected_len, &expected_sha, timeout)? {
        return Ok((0, 1));
    }
    match data.put_create_only(name, bytes.to_vec(), timeout) {
        Ok(generation) => {
            created.push((name.to_owned(), generation));
            Ok((1, 0))
        }
        Err(CommitError::ConcurrentModification | CommitError::StoreFailure) => {
            if data.holds_exactly(name, expected_len, &expected_sha, timeout)? {
                Ok((0, 1))
            } else if data
                .list_published(name, 2, timeout)?
                .iter()
                .any(|listed| listed.path == name)
            {
                Err(Failure::NameTaken)
            } else {
                Err(CommitError::StoreFailure.into())
            }
        }
        Err(error) => Err(error.into()),
    }
}

fn publish_stream<C, D>(
    control: &mut C,
    data: &mut D,
    target: FlatPartsTarget<'_>,
    stream: &FlatStream,
    committed: &Committed<'_>,
    timeout: Duration,
) -> Result<FlatPartsOutcome, Failure>
where
    C: CommitControlPort + ?Sized,
    D: PublishedObjectPort + ?Sized,
{
    let path = state_path(target.connection_id, &stream.dir);
    let (stored, mut expected) = read_state(control, target.connection_id, stream, timeout)?;
    if stored.pointer_generation > committed.generation {
        return Ok(FlatPartsOutcome::Stale);
    }
    let empty = StreamView {
        identity: runnel_core::mapping::OutputIdentity {
            schema: String::new(),
            format: String::new(),
        },
        objects: Vec::new(),
        segments: Vec::new(),
        previous_identities: Vec::new(),
        identity_reset: false,
    };
    let committed_view = committed.pointer.streams.get(&stream.key);
    let view = committed_view.unwrap_or(&empty);
    let length = view_len(view).ok_or(CommitError::InvalidPointer)?;
    let publish_empty = committed_view.is_some() && length == 0 && stream.empty_part.is_some();
    let target_count = if publish_empty { 1 } else { length };
    let read = |control: &mut C, from: u64, to: u64| {
        view_objects_range(
            control,
            target.connection_id,
            &stream.key,
            view,
            from,
            to,
            timeout,
        )
    };
    let stream_prefix = raw_stream_prefix(target.prefix, target.raw_path, &stream.dir);
    // The view continues the published list when it is at least as long and still holds the last
    // published object at its position (or both are the synthetic empty part); otherwise it was
    // replaced and starts a new list.
    let continues = if publish_empty {
        stored.empty_part && stored.count == 1
    } else {
        !stored.empty_part
            && stored.count <= length
            && match (&stored.last, stored.count) {
                (_, 0) => true,
                (Some(last), count) => read(control, count - 1, count)?
                    .first()
                    .is_some_and(|object| PublishedIdentity::from(object) == *last),
                (None, _) => false,
            }
    };
    // A record of the earlier numbering is adopted before anything else, and written, so every
    // later step, and every replay, numbers from the same record.
    let state = if stored.schema_version == SEQUENCE_SCHEMA_VERSION {
        let adopted = adopt_sequence(
            control,
            data,
            &read,
            &stored,
            continues,
            &stream_prefix,
            timeout,
        )?;
        expected = Some(write_state(control, &path, expected, &adopted, timeout)?);
        adopted
    } else {
        stored
    };
    let last = match length {
        0 => None,
        _ => read(control, length - 1, length)?
            .first()
            .map(PublishedIdentity::from),
    };
    // What an earlier replacement left to probe, and what this publication adds when it replaces.
    let owed = state.at_risk.clone();
    let mut fresh_at_risk = BTreeMap::new();
    let mut next = FlatPartsState {
        pointer_generation: committed.generation,
        run_id: committed.run_id.clone(),
        count: target_count,
        last,
        empty_part: publish_empty,
        ..state.clone()
    };
    if continues {
        // The new positions take the next numbers of their folders. Nothing is written yet: the
        // copy resumes at `verified` under the record's cursor, so a replay numbers them the same.
        let mut counters = state.next.clone();
        let mut first = state.first.clone();
        let mut from = state.count;
        while from < length {
            let to = from.saturating_add(COPY_WINDOW).min(length);
            number_objects(
                &mut counters,
                state.fresh,
                &mut first,
                &read(control, from, to)?,
            )?;
            from = to;
        }
        next.next = counters;
        next.first = first;
        // The new positions' numbers are recorded before any copy of them, as a replaced list's are.
        // A copy that a deadline cut and the store carried out later, and a prune running beside
        // this publication, then both meet numbers the record already holds: the stream's next list
        // starts above them, and prune keeps them.
        if next.count != state.count
            || next.next != state.next
            || next.first != state.first
            || next.last != state.last
        {
            expected = Some(write_state(control, &path, expected, &next, timeout)?);
        }
    } else {
        next.base = state
            .base
            .checked_add(state.count)
            .ok_or(CommitError::InvalidManifest)?;
        next.sequenced = 0;
        next.verified = 0;
        next.retire = state.count > 0 || state.retire;
        // What the replaced list had reserved and not copied is probed by name later, and what an
        // earlier replacement left to probe stays until it is.
        fresh_at_risk = state.unfinished_ranges();
        next.at_risk = merge_ranges(&state.at_risk, &fresh_at_risk);
        // The new list starts above every number the stream has used, so no name an earlier list
        // holds, or a copy of one still in flight, is taken.
        next.cursor = state.next.clone();
        let mut counters = state.next.clone();
        let mut first = BTreeMap::new();
        if publish_empty {
            let empty_spec = stream
                .empty_part
                .as_ref()
                .expect("publish_empty requires empty_part");
            let folder = if empty_spec.partitioned {
                EMPTY_PARTITION_DAY.to_owned()
            } else {
                String::new()
            };
            let number = take_number(&mut counters, state.fresh, &folder)?;
            first.insert(folder, number);
        } else {
            let mut from = 0;
            while from < length {
                let to = from.saturating_add(COPY_WINDOW).min(length);
                number_objects(
                    &mut counters,
                    state.fresh,
                    &mut first,
                    &read(control, from, to)?,
                )?;
                from = to;
            }
        }
        next.next = counters;
        next.first = first;
        // The new list's names are fixed before any copy, so a crash leaves them reproducible.
        expected = Some(write_state(control, &path, expected, &next, timeout)?);
    }
    let unchanged = FlatPartsState {
        pointer_generation: state.pointer_generation,
        ..next.clone()
    } == state;
    if unchanged && next.complete() {
        return Ok(FlatPartsOutcome::AlreadyPublished);
    }
    let (mut copied, mut reused) = (0_u64, 0_u64);
    let mut created = Vec::new();
    if publish_empty {
        if next.verified < next.count {
            let empty_spec = stream
                .empty_part
                .as_ref()
                .expect("publish_empty requires empty_part");
            let folder = if empty_spec.partitioned {
                EMPTY_PARTITION_DAY
            } else {
                ""
            };
            let number = *next.first.get(folder).ok_or(CommitError::InvalidManifest)?;
            let name = empty_part_name(&stream_prefix, empty_spec.partitioned, number);
            let (c, r) =
                publish_empty_part_object(data, &name, &empty_spec.bytes, &mut created, timeout)?;
            copied += c;
            reused += r;
        }
    } else {
        // The counters the copy walks, from the record's resume point, must end at the list's end.
        let mut cursor = next.cursor.clone();
        let mut from = next.verified;
        while from < next.count {
            let to = from.saturating_add(COPY_WINDOW).min(next.count);
            for (offset, object) in (from..).zip(read(control, from, to)?) {
                let number = if offset < next.sequenced {
                    next.base
                        .checked_add(offset)
                        .ok_or(CommitError::InvalidManifest)?
                } else {
                    let folder = staged_folder(&object.path)?;
                    take_number(&mut cursor, next.fresh, &folder)?
                };
                let name = part_name(&stream_prefix, &object.path, number)?;
                match data.copy_create_only(&object, &name, timeout)? {
                    Some(generation) => {
                        copied += 1;
                        created.push((name, generation));
                    }
                    None if data.holds_exactly(&name, object.bytes, &object.sha256, timeout)? => {
                        reused += 1;
                    }
                    // Something else holds the name: never overwrite it.
                    None => return Err(Failure::NameTaken),
                }
            }
            from = to;
        }
        if cursor != next.next {
            // The walk and the counters of the list disagree: the record is not written, and the stream
            // stays pending for a publisher that reads it again.
            return Err(CommitError::InvalidManifest.into());
        }
    }
    next.verified = next.count;
    next.cursor = next.next.clone();
    match write_state(control, &path, expected, &next, timeout) {
        Ok(generation) => expected = Some(generation),
        Err(CommitError::ConcurrentModification) => {
            remove_if_superseded(control, data, target, stream, &next, &created, timeout);
            return Err(CommitError::ConcurrentModification.into());
        }
        Err(error) => return Err(error.into()),
    }
    // Cleanup comes after the record says the copies are verified, so a cleanup that fails or runs
    // out of time never keeps a list unverified: the stream is pending for it, and the next
    // publication repeats it.
    let mut retired = 0;
    if next.retire || !owed.is_empty() {
        if next.retire {
            retired += retire_below_first(data, &stream_prefix, &next, timeout)?;
            // Compacted files of the replaced list are named by the compaction record, not by name.
            retired +=
                compaction::retire_outputs(control, data, target.connection_id, stream, timeout)?;
            next.retire = false;
        }
        let mut keep = fresh_at_risk;
        if !owed.is_empty() {
            let (deleted, left) = sweep_at_risk(data, &stream_prefix, &next, &owed, timeout)?;
            retired += deleted;
            keep = merge_ranges(&keep, &left);
        }
        next.at_risk = keep;
        write_state(control, &path, expected, &next, timeout)?;
    }
    Ok(FlatPartsOutcome::Published {
        copied,
        reused,
        retired,
    })
}

/// Brings a record of the earlier numbering to this one. Its names stay where they are: when the
/// list continues, its positions keep their sequence names (`sequenced`), and each folder's counter
/// starts one above the highest number the folder holds. That number is the larger of the highest
/// name listed in the folder and the highest sequence the list's own positions name there, so a copy
/// the earlier publisher had not finished is covered too. When the list was replaced, the listing
/// alone decides. A stream whose listing is past [`MAX_LISTED_OBJECTS`] starts every folder above the
/// whole earlier sequence instead. Written before any copy, so every replay numbers the same way.
fn adopt_sequence<C, D, R>(
    control: &mut C,
    data: &mut D,
    read: &R,
    stored: &FlatPartsState,
    continues: bool,
    stream_prefix: &str,
    timeout: Duration,
) -> Result<FlatPartsState, CommitError>
where
    C: CommitControlPort + ?Sized,
    D: PublishedObjectPort + ?Sized,
    R: Fn(&mut C, u64, u64) -> Result<Vec<ObjectRef>, CommitError>,
{
    let mut state = stored.clone();
    state.schema_version = STATE_SCHEMA_VERSION;
    state.sequenced = if continues { stored.count } else { 0 };
    state.first = BTreeMap::new();
    let mut counters = BTreeMap::new();
    let mut listed_all = true;
    match data.list_published(stream_prefix, MAX_LISTED_OBJECTS, timeout) {
        Ok(listed) => {
            for object in listed {
                if let Some(name) = published_name(stream_prefix, &object.path) {
                    let end = name
                        .last
                        .checked_add(1)
                        .ok_or(CommitError::InvalidManifest)?;
                    let floor = counters.entry(name.folder()).or_insert(0);
                    *floor = (*floor).max(end);
                }
            }
        }
        Err(CommitError::StagingLimitExceeded) => {
            listed_all = false;
            counters.clear();
            state.fresh = stored
                .base
                .checked_add(stored.count)
                .ok_or(CommitError::InvalidManifest)?;
        }
        Err(error) => return Err(error),
    }
    if continues {
        let mut from = 0;
        while from < stored.count {
            let to = from.saturating_add(COPY_WINDOW).min(stored.count);
            for (offset, object) in (from..).zip(read(control, from, to)?) {
                let sequence = stored
                    .base
                    .checked_add(offset)
                    .ok_or(CommitError::InvalidManifest)?;
                let folder = staged_folder(&object.path)?;
                state.first.entry(folder.clone()).or_insert(sequence);
                if listed_all {
                    let end = sequence
                        .checked_add(1)
                        .ok_or(CommitError::InvalidManifest)?;
                    let floor = counters.entry(folder).or_insert(0);
                    *floor = (*floor).max(end);
                }
            }
            from = to;
        }
    }
    state.next = counters.clone();
    state.cursor = counters;
    Ok(state)
}

pub mod compaction;
pub mod prune;
mod sweep;

use sweep::{merge_ranges, remove_if_superseded, retire_below_first, sweep_at_risk};

pub use prune::{PruneOutcome, prune_flat_parts, prune_flat_parts_counted};

#[cfg(test)]
#[path = "../tests/unit/flat_parts/tests.rs"]
pub(crate) mod tests;

//! Arrow batches kept on local disk between the steps of a derived run.
//!
//! The input run reads its whole origin increment before the stage starts, because the digest of
//! those rows names the run's window, and every output's query reads the rows again. Each output
//! is produced whole before the first one commits, so that a refusal commits nothing. Held in
//! memory, both grow with the number of rows. A [`SpoolWriter`] writes the batches to a file
//! instead, as a compressed Arrow IPC stream, and a [`Spooled`] relation reads them back one batch
//! at a time, as often as it is scanned. Memory is then one batch, whatever the number of rows.
//!
//! The files hold row data, and only row data. They live in a subdirectory created `0700` with
//! files `0600`, named from a digest of the run's identity, the process id and a number of the
//! session in the process. A file is removed
//! when its last reader is dropped and the subdirectory when the session is: after success,
//! failure or cancellation.
//!
//! A run with no usable directory keeps its batches in memory ([`SpoolWriter::held`]), against the
//! memory budget its caller checks.

use std::fs::{self, File, OpenOptions};
use std::io::{self, BufReader, BufWriter, Write};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use arrow::array::RecordBatch;
use arrow::datatypes::SchemaRef;
use arrow::ipc::CompressionType;
use arrow::ipc::reader::StreamReader;
use arrow::ipc::writer::{IpcWriteOptions, StreamWriter};

/// The read and write buffer of one spool file.
const IO_BLOCK_BYTES: usize = 64 * 1024;

/// Where a derived run may spool its batches, and the most bytes its files may hold at once.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SpoolConfig {
    /// An existing absolute directory on local storage. Each run spools to its own subdirectory.
    pub dir: PathBuf,
    /// The most bytes the run's spool files may hold at once.
    pub max_bytes: u64,
}

impl SpoolConfig {
    /// The directory the process spills to: the one the environment names for the deduplicating
    /// merge, or the system's temporary directory when that is usable. `None` when neither is.
    pub fn from_environment() -> Option<Self> {
        #[cfg(any(feature = "gcs", feature = "localfs"))]
        {
            crate::resources::dedup_spill()
                .or_else(crate::resources::default_dedup_spill)
                .map(|spill| Self {
                    dir: spill.dir,
                    max_bytes: spill.max_bytes,
                })
        }
        #[cfg(not(any(feature = "gcs", feature = "localfs")))]
        {
            None
        }
    }
}

/// Why a batch was not spooled, or not read back. No variant holds a value of a row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SpoolError {
    /// The run's spool files would pass the byte cap.
    CapExceeded { bytes: u64, max_bytes: u64 },
    /// A batch has another schema than the first batch of its relation.
    Schema,
    /// The file could not be created, written or read. The text is the operating system's.
    Io(String),
}

impl std::fmt::Display for SpoolError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::CapExceeded { bytes, max_bytes } => write!(
                formatter,
                "the spool files reached {bytes} bytes, and the spool limit is {max_bytes} bytes"
            ),
            Self::Schema => formatter.write_str("the batches do not share one schema"),
            Self::Io(message) => write!(formatter, "the spool file is unusable: {message}"),
        }
    }
}

fn io_error(error: impl std::fmt::Display) -> SpoolError {
    SpoolError::Io(error.to_string())
}

/// One run's spool subdirectory and the bytes its files hold.
pub struct SpoolSession {
    dir: PathBuf,
    max_bytes: u64,
    used_bytes: AtomicU64,
    next_file: AtomicU64,
}

impl SpoolSession {
    /// Creates the run's subdirectory (`0700`) under `config.dir`. `identity` names the run; its
    /// digest, the process id and the session's number in the process name the subdirectory.
    pub fn create(config: &SpoolConfig, identity: &str) -> Result<Arc<Self>, SpoolError> {
        if config.max_bytes == 0 || !config.dir.is_absolute() {
            return Err(SpoolError::Io(
                "the spool directory is not absolute, or its limit is zero".to_owned(),
            ));
        }
        // The sessions of one process are numbered, so two runs of one identity in one process
        // each take their own subdirectory.
        static SESSIONS: AtomicU64 = AtomicU64::new(0);
        let digest = runnel_core::digest::sha256_hex(identity.as_bytes());
        let dir = config.dir.join(format!(
            "runnel-spool-{}-{}-{}",
            &digest[..24],
            std::process::id(),
            SESSIONS.fetch_add(1, Ordering::Relaxed)
        ));
        let mut builder = fs::DirBuilder::new();
        #[cfg(unix)]
        std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o700);
        builder.create(&dir).map_err(io_error)?;
        Ok(Arc::new(Self {
            dir,
            max_bytes: config.max_bytes,
            used_bytes: AtomicU64::new(0),
            next_file: AtomicU64::new(0),
        }))
    }

    /// The bytes the session's files hold now.
    pub fn used_bytes(&self) -> u64 {
        self.used_bytes.load(Ordering::Relaxed)
    }

    fn create_file(self: &Arc<Self>) -> Result<(SpoolFile, File), SpoolError> {
        let index = self.next_file.fetch_add(1, Ordering::Relaxed);
        let path = self.dir.join(format!("{index:06}.arrows"));
        let mut options = OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
        let file = options.open(&path).map_err(io_error)?;
        Ok((
            SpoolFile {
                path,
                bytes: AtomicU64::new(0),
                session: Arc::clone(self),
            },
            file,
        ))
    }
}

impl Drop for SpoolSession {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.dir);
    }
}

/// A spool file, the bytes written to it, and the session that counts them. Dropping it removes
/// the file.
struct SpoolFile {
    path: PathBuf,
    bytes: AtomicU64,
    session: Arc<SpoolSession>,
}

impl Drop for SpoolFile {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.path);
        self.session
            .used_bytes
            .fetch_sub(self.bytes.load(Ordering::Relaxed), Ordering::Relaxed);
    }
}

/// Counts what is written to a spool file against its session.
struct Counted {
    out: BufWriter<File>,
    file: Arc<SpoolFile>,
}

impl Write for Counted {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        let written = self.out.write(buffer)?;
        self.file.bytes.fetch_add(written as u64, Ordering::Relaxed);
        self.file
            .session
            .used_bytes
            .fetch_add(written as u64, Ordering::Relaxed);
        Ok(written)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.out.flush()
    }
}

/// A spool file that is being written.
struct OpenFile {
    file: Arc<SpoolFile>,
    writer: StreamWriter<Counted>,
}

enum Sink {
    Held(Vec<RecordBatch>),
    /// The session, and the open file once the first batch gave the relation its schema.
    File(Arc<SpoolSession>, Option<Box<OpenFile>>),
}

/// Takes the batches of one relation, in order, and keeps them until [`SpoolWriter::finish`].
pub struct SpoolWriter {
    sink: Sink,
    schema: Option<SchemaRef>,
    rows: u64,
    array_bytes: u64,
}

impl SpoolWriter {
    /// A writer that keeps its batches in memory. The caller bounds them ([`Self::array_bytes`]).
    pub fn held() -> Self {
        Self {
            sink: Sink::Held(Vec::new()),
            schema: None,
            rows: 0,
            array_bytes: 0,
        }
    }

    /// A writer that keeps its batches in a file of `session`.
    pub fn spooling(session: &Arc<SpoolSession>) -> Self {
        Self {
            sink: Sink::File(Arc::clone(session), None),
            schema: None,
            rows: 0,
            array_bytes: 0,
        }
    }

    /// A writer in `session` when the run has one, and in memory when it has none.
    pub fn for_session(session: Option<&Arc<SpoolSession>>) -> Self {
        session.map_or_else(Self::held, Self::spooling)
    }

    /// Whether the batches stay in memory.
    pub fn is_held(&self) -> bool {
        matches!(self.sink, Sink::Held(_))
    }

    /// The rows taken so far.
    pub fn rows(&self) -> u64 {
        self.rows
    }

    /// The bytes of Arrow arrays taken so far: what a held writer keeps in memory.
    pub fn array_bytes(&self) -> u64 {
        self.array_bytes
    }

    /// Takes one batch. The first batch gives the relation its schema; a batch with no row is
    /// kept, so a relation with no row still has one.
    pub fn push(&mut self, batch: &RecordBatch) -> Result<(), SpoolError> {
        let schema = self.schema.get_or_insert_with(|| batch.schema());
        if batch.schema() != *schema {
            return Err(SpoolError::Schema);
        }
        match &mut self.sink {
            Sink::Held(batches) => batches.push(batch.clone()),
            Sink::File(session, open) => {
                if open.is_none() {
                    let (file, handle) = session.create_file()?;
                    let file = Arc::new(file);
                    let options = IpcWriteOptions::default()
                        .try_with_compression(Some(CompressionType::ZSTD))
                        .map_err(io_error)?;
                    let writer = StreamWriter::try_new_with_options(
                        Counted {
                            out: BufWriter::with_capacity(IO_BLOCK_BYTES, handle),
                            file: Arc::clone(&file),
                        },
                        schema,
                        options,
                    )
                    .map_err(io_error)?;
                    *open = Some(Box::new(OpenFile { file, writer }));
                }
                let open = open.as_mut().ok_or(SpoolError::Schema)?;
                open.writer.write(batch).map_err(io_error)?;
                let used = session.used_bytes();
                if used > session.max_bytes {
                    return Err(SpoolError::CapExceeded {
                        bytes: used,
                        max_bytes: session.max_bytes,
                    });
                }
            }
        }
        self.rows += batch.num_rows() as u64;
        self.array_bytes = self
            .array_bytes
            .saturating_add(batch.get_array_memory_size() as u64);
        Ok(())
    }

    /// The relation of the batches taken, or `None` when no batch was: it has no schema then.
    pub fn finish(self) -> Result<Option<Spooled>, SpoolError> {
        let Some(schema) = self.schema else {
            return Ok(None);
        };
        let store = match self.sink {
            Sink::Held(batches) => Store::Held(batches.into()),
            Sink::File(_, None) => Store::Held(Arc::from(Vec::new())),
            Sink::File(_, Some(open)) => {
                let OpenFile { file, mut writer } = *open;
                writer.finish().map_err(io_error)?;
                writer.flush().map_err(io_error)?;
                drop(writer);
                Store::File(file)
            }
        };
        Ok(Some(Spooled {
            schema,
            rows: self.rows,
            array_bytes: self.array_bytes,
            store,
        }))
    }
}

#[derive(Clone)]
enum Store {
    Held(Arc<[RecordBatch]>),
    File(Arc<SpoolFile>),
}

/// The batches of one relation, kept in memory or in a spool file, and read as often as needed.
#[derive(Clone)]
pub struct Spooled {
    schema: SchemaRef,
    rows: u64,
    array_bytes: u64,
    store: Store,
}

/// One pass over the batches of a [`Spooled`] relation, in the order they were taken.
pub type Scan = Box<dyn Iterator<Item = Result<RecordBatch, SpoolError>> + Send>;

impl Spooled {
    /// Batches the caller already holds, as a relation. `None` when there is no batch.
    pub fn held(batches: Vec<RecordBatch>) -> Option<Self> {
        let schema = batches.first()?.schema();
        Some(Self {
            schema,
            rows: batches.iter().map(|batch| batch.num_rows() as u64).sum(),
            array_bytes: batches
                .iter()
                .map(|batch| batch.get_array_memory_size() as u64)
                .sum(),
            store: Store::Held(batches.into()),
        })
    }

    /// The schema of every batch.
    pub fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    /// The rows of the relation.
    pub fn rows(&self) -> u64 {
        self.rows
    }

    /// The bytes of Arrow arrays of the relation: what holding it whole takes.
    pub fn array_bytes(&self) -> u64 {
        self.array_bytes
    }

    /// Whether the batches are in memory, not in a file.
    pub fn is_held(&self) -> bool {
        matches!(self.store, Store::Held(_))
    }

    /// Opens one pass over the batches. Every pass gives the same batches.
    pub fn scan(&self) -> Scan {
        match &self.store {
            Store::Held(batches) => {
                let batches = Arc::clone(batches);
                Box::new((0..batches.len()).map(move |index| Ok(batches[index].clone())))
            }
            Store::File(file) => {
                // The pass keeps the file, so it outlives a relation dropped while it is read.
                let file = Arc::clone(file);
                let opened = File::open(&file.path).map_err(io_error).and_then(|handle| {
                    StreamReader::try_new(BufReader::with_capacity(IO_BLOCK_BYTES, handle), None)
                        .map_err(io_error)
                });
                let schema = self.schema.clone();
                match opened {
                    Err(error) => Box::new(std::iter::once(Err(error))),
                    Ok(reader) => Box::new(reader.map(move |batch| {
                        let _kept = &file;
                        let batch = batch.map_err(io_error)?;
                        // The stream's schema is the one written; the relation's is the same
                        // value, shared, so that every batch compares equal by pointer.
                        RecordBatch::try_new(schema.clone(), batch.columns().to_vec())
                            .map_err(|_| SpoolError::Schema)
                    })),
                }
            }
        }
    }

    /// Every batch of the relation, in memory.
    pub fn load(&self) -> Result<Vec<RecordBatch>, SpoolError> {
        self.scan().collect()
    }
}

#[cfg(test)]
#[path = "../../tests/unit/derived/spool/tests.rs"]
mod tests;

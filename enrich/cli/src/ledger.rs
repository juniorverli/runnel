//! The installation's token ledger: one total of input plus output tokens for every Pipeline that
//! one person or machine hosts, set by environment variables of the deployment contract.
//!
//! - `RUNNEL_TOKEN_LIMIT`: the total. Without it there is no installation total.
//! - `RUNNEL_TOKEN_LIMIT_PERIOD`: `day` or `month` (UTC), optional. Without it the total never restarts.
//! - `RUNNEL_TOKEN_LEDGER`: where the running total lives, an absolute directory or
//!   `gs://<bucket>[/<prefix>]`. Required when the limit is set.
//!
//! One record per invocation, `enrich/shared/tokens/<period key>/<invocation id>.json` under the ledger's
//! control area (`<ledger>/[<prefix>/]_runnel/control/`), holds `{reserved, used}`. Only the
//! invocation that owns a record writes it, with compare-and-swap, except `runnel-enrich ledger release`.
//!
//! **Reservation.** Before a call the invocation adds the call's estimate to `reserved` and writes
//! it, then lists the period's records and sums `used + reserved` over all of them. When the sum
//! passes the limit it takes its reservation back and refuses. After the call it moves the estimate
//! from `reserved` to the actual usage in `used`. Because every invocation writes its reservation
//! before it lists, two invocations that race each see the other's reservation, and neither
//! proceeds on a total that omits it.
//!
//! **The bound on overshoot** is the estimation error only. Output never exceeds the reserved
//! `max_output_tokens_per_item`, so the total can be passed by at most the sum, over the calls in
//! flight at once, of what each call's actual input exceeds its estimate. (Each call reserves on its
//! own: one write per call, not one per batch of `rate.max_concurrency`; the bound is the same.)
//! A batch job holds its own entry, `job-<job id>.json` in the same folder: before the job is sent its
//! upper bound (the input it carries and the most output it may return) is written as `reserved`,
//! the period's total is read, and the hold is taken back when the total would pass the limit. Two
//! jobs submitted at the same moment therefore see one another's hold. Whichever invocation collects
//! the job (or sees it fail) settles the entry: `reserved` becomes zero and `used` the tokens the job
//! reported. The entry is keyed by the job, so the invocation that submitted it may be long gone.
//! A job that failed leaves no readable usage and settles at zero; a charge the provider made for it
//! is not visible to Runnel Enrich. `runnel-enrich ledger release --entry job-<id>` takes back a hold
//! that nobody settled.
//!
//! **A crash** leaves its reservation counted at its estimate: the ledger over-counts a crashed call
//! rather than losing it. `runnel-enrich ledger release --entry ID` takes a dead invocation's
//! reservations back.
//!
//! **Unreachable.** When the limit is set and the ledger cannot be read or written, no call is made
//! (`ENR-TOKEN-LEDGER-UNREACHABLE`).

use runnel_core::destinations::DestinationStore;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::{Arc, Mutex, PoisonError};

use chrono::{DateTime, Datelike, Utc};
use runnel_core::commit::CommitControlPort;
use runnel_enrich::{GlobalError, GlobalTokens, Level, LimitReached, Period};
use runnel_runtime::exit::{EXIT_NOT_STARTED, EXIT_RUN_FAILED, EXIT_SUCCESS};
use runnel_runtime::result::{Console, Process};
use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::documents::{GCS, LOCAL};
use crate::notice;
use crate::store::{ProcessStores, ResultStore};

pub const ENV_LIMIT: &str = runnel_core::product::env::TOKEN_LIMIT;
pub const ENV_PERIOD: &str = runnel_core::product::env::TOKEN_LIMIT_PERIOD;
pub const ENV_LEDGER: &str = runnel_core::product::env::TOKEN_LEDGER;

/// The name a batch job's entry starts with: `job-<job id>`.
pub const JOB_ENTRY_PREFIX: &str = "job-";

/// How many times a reservation re-reads its own record when the write finds it changed. Only an
/// operator command changes a record its invocation owns.
const SWAPS: usize = 4;

/// Where the ledger lives.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Location {
    Directory(PathBuf),
    Gcs { bucket: String, prefix: String },
}

impl Location {
    fn parse(text: &str) -> Option<Self> {
        if let Some(rest) = text.strip_prefix("gs://") {
            let (bucket, prefix) = rest.split_once('/').unwrap_or((rest, ""));
            let prefix = prefix.trim_matches('/');
            return (!bucket.is_empty()).then(|| Self::Gcs {
                bucket: bucket.to_owned(),
                prefix: prefix.to_owned(),
            });
        }
        let path = PathBuf::from(text);
        path.is_absolute().then_some(Self::Directory(path))
    }

    /// The location as the person wrote it.
    pub fn text(&self) -> String {
        match self {
            Self::Directory(path) => path.display().to_string(),
            Self::Gcs { bucket, prefix } if prefix.is_empty() => format!("gs://{bucket}"),
            Self::Gcs { bucket, prefix } => format!("gs://{bucket}/{prefix}"),
        }
    }

    fn open(&self) -> Result<ResultStore<DestinationStore>, &'static str> {
        let (kind, bucket, prefix) = match self {
            Self::Directory(path) => (LOCAL, path.to_string_lossy().into_owned(), String::new()),
            Self::Gcs { bucket, prefix } => (GCS, bucket.clone(), prefix.clone()),
        };
        let store = ProcessStores::open_document(kind, b"{}", &bucket, &prefix)?;
        // The ledger is a control store of its own: no local paid-result directory beside it.
        Ok(ResultStore::new(store, &prefix))
    }
}

/// The installation's total, as the environment states it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GlobalConfig {
    pub limit: u64,
    pub period: Option<Period>,
    pub location: Location,
}

/// A refusal to start: a registered code and what to change.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Refusal {
    pub code: &'static str,
    pub message: String,
}

impl GlobalConfig {
    /// Reads the three variables through `get`. `None` when `RUNNEL_TOKEN_LIMIT` is not set.
    ///
    /// # Errors
    /// A variable that cannot be read (`ENR-TOKEN-LEDGER-INVALID`), or a limit with no ledger
    /// (`ENR-TOKEN-LEDGER-REQUIRED`).
    pub fn from_env(get: impl Fn(&str) -> Option<String>) -> Result<Option<Self>, Refusal> {
        let invalid = |name: &str, expected: &str| Refusal {
            code: "ENR-TOKEN-LEDGER-INVALID",
            message: format!("{name} must be {expected}."),
        };
        let Some(limit) = get(ENV_LIMIT) else {
            return Ok(None);
        };
        let limit = limit
            .trim()
            .parse::<u64>()
            .ok()
            .filter(|limit| (1..=(1 << 50)).contains(limit))
            .ok_or_else(|| invalid(ENV_LIMIT, "an integer of tokens, at least 1"))?;
        let period = match get(ENV_PERIOD).as_deref().map(str::trim) {
            None | Some("") => None,
            Some("day") => Some(Period::Day),
            Some("month") => Some(Period::Month),
            Some(_) => return Err(invalid(ENV_PERIOD, "`day` or `month`")),
        };
        let Some(ledger) = get(ENV_LEDGER).filter(|text| !text.trim().is_empty()) else {
            return Err(Refusal {
                code: "ENR-TOKEN-LEDGER-REQUIRED",
                message: format!(
                    "{ENV_LIMIT} is set but {ENV_LEDGER} is not: set it to an absolute directory or a gs:// location, the same one for every Pipeline that shares the limit."
                ),
            });
        };
        let location = Location::parse(ledger.trim())
            .ok_or_else(|| invalid(ENV_LEDGER, "an absolute directory or a gs:// location"))?;
        Ok(Some(Self {
            limit,
            period,
            location,
        }))
    }

    /// Reads the process environment.
    ///
    /// # Errors
    /// As [`Self::from_env`].
    pub fn from_process_env() -> Result<Option<Self>, Refusal> {
        Self::from_env(|name| std::env::var(name).ok())
    }
}

/// The key of the period `at` belongs to: the name of the folder that holds its records.
pub fn period_key(period: Option<Period>, at: DateTime<Utc>) -> String {
    match period {
        Some(Period::Day) => format!("dt={}", at.date_naive()),
        Some(Period::Month) => format!("mo={:04}-{:02}", at.year(), at.month()),
        None => "total".to_owned(),
    }
}

fn folder(key: &str) -> String {
    format!("enrich/shared/tokens/{key}/")
}

/// What one invocation holds in the ledger.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
struct Record {
    reserved: u64,
    used: u64,
}

impl Record {
    fn total(self) -> u64 {
        self.reserved.saturating_add(self.used)
    }
}

/// One invocation's view of the ledger.
pub struct Ledger<C> {
    store: Arc<ResultStore<C>>,
    config: GlobalConfig,
    key: String,
    path: String,
    /// What this invocation has written, and the generation it wrote it at.
    own: Mutex<(Record, Option<u64>)>,
}

impl<C> std::fmt::Debug for Ledger<C> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Ledger")
            .field("path", &self.path)
            .finish_non_exhaustive()
    }
}

/// The ledger of this process, opened at the location the environment names. A location that
/// cannot be opened is a ledger that cannot be reached: the first call is refused with
/// `ENR-TOKEN-LEDGER-UNREACHABLE`, so a run that needs no call still ends, and one that needs a call
/// stops before it.
pub fn open(config: &GlobalConfig, invocation: &str, now: DateTime<Utc>) -> Arc<dyn GlobalTokens> {
    match config.location.open() {
        Ok(store) => Arc::new(Ledger::new(Arc::new(store), config, invocation, now)),
        Err(code) => Arc::new(Unopened(format!(
            "the ledger {} cannot be opened ({code})",
            config.location.text()
        ))),
    }
}

/// Opens the installation's ledger when `RUNNEL_TOKEN_LIMIT` is set, and prints the entry's id, which
/// `runnel-enrich ledger release` takes.
///
/// # Errors
/// A variable that cannot be read, or a limit with no ledger.
pub fn open_from_env() -> Result<Option<Arc<dyn GlobalTokens>>, Refusal> {
    let Some(config) = GlobalConfig::from_process_env()? else {
        return Ok(None);
    };
    let entry = uuid::Uuid::new_v4().simple().to_string();
    let global = open(&config, &entry, Utc::now());
    notice::ledger_entry(&entry);
    Ok(Some(global))
}

/// A ledger whose location could not be opened.
#[derive(Debug)]
struct Unopened(String);

impl GlobalTokens for Unopened {
    fn reserve(&self, _: u64) -> Result<(), GlobalError> {
        Err(GlobalError::Unreachable(self.0.clone()))
    }

    fn settle(&self, _: u64, _: u64) -> Result<(), String> {
        Err(self.0.clone())
    }

    fn check(&self, _: u64) -> Result<(), GlobalError> {
        Err(GlobalError::Unreachable(self.0.clone()))
    }

    fn record(&self, _: u64) -> Result<(), String> {
        Err(self.0.clone())
    }
}

impl<C: CommitControlPort + Send> Ledger<C> {
    pub fn new(
        store: Arc<ResultStore<C>>,
        config: &GlobalConfig,
        invocation: &str,
        now: DateTime<Utc>,
    ) -> Self {
        let key = period_key(config.period, now);
        Self {
            store,
            config: config.clone(),
            path: format!("{}{invocation}.json", folder(&key)),
            key,
            own: Mutex::new((Record::default(), None)),
        }
    }

    fn reached(&self, used: u64, needed: u64) -> LimitReached {
        LimitReached {
            level: Level::Global,
            key: ENV_LIMIT.to_owned(),
            pointer: String::new(),
            used,
            limit: self.config.limit,
            needed,
            period: self.config.period,
            ledger: self.config.location.text(),
        }
    }

    /// Writes `next` as this invocation's record. A record an operator changed is read again.
    fn write(&self, own: &mut (Record, Option<u64>), next: Record) -> Result<(), String> {
        let text = serde_json::to_string(&next).map_err(|error| error.to_string())?;
        for _ in 0..SWAPS {
            match self.store.swap_object(&self.path, own.1, &text)? {
                Some(generation) => {
                    *own = (next, Some(generation));
                    return Ok(());
                }
                None => {
                    // Another writer got there first: `runnel-enrich ledger release`. Its record is the
                    // base; this invocation's own figures are the ones it wrote last.
                    own.1 = self.store.read_versioned(&self.path)?.map(|(_, g)| g);
                }
            }
        }
        Err(format!("{} kept changing under this invocation", self.path))
    }

    /// The sum of `used + reserved` over every record of the period.
    fn total(&self) -> Result<u64, String> {
        let mut total = 0u64;
        for path in self.store.list_objects(&folder(&self.key))? {
            let Some((text, _)) = self.store.read_versioned(&path)? else {
                continue;
            };
            let record: Record = serde_json::from_str(&text)
                .map_err(|_| format!("{path} is not a ledger record"))?;
            total = total.saturating_add(record.total());
        }
        Ok(total)
    }

    /// The installation's tokens used and reserved in the current period, for display.
    ///
    /// # Errors
    /// The store's failure.
    pub fn used(&self) -> Result<u64, String> {
        self.total()
    }
}

impl<C: CommitControlPort + Send> GlobalTokens for Ledger<C> {
    fn reserve(&self, tokens: u64) -> Result<(), GlobalError> {
        let unreachable = GlobalError::Unreachable;
        let mut own = self.own.lock().unwrap_or_else(PoisonError::into_inner);
        let before = own.0;
        let mut next = before;
        next.reserved = next.reserved.saturating_add(tokens);
        self.write(&mut own, next).map_err(unreachable)?;
        let total = match self.total() {
            Ok(total) => total,
            Err(message) => {
                // The reservation stays counted: it is the safe side of a ledger that cannot be read.
                return Err(GlobalError::Unreachable(message));
            }
        };
        if total > self.config.limit {
            self.write(&mut own, before)
                .map_err(GlobalError::Unreachable)?;
            return Err(GlobalError::Over(
                self.reached(total.saturating_sub(tokens), tokens),
            ));
        }
        Ok(())
    }

    fn settle(&self, reserved: u64, used: u64) -> Result<(), String> {
        let mut own = self.own.lock().unwrap_or_else(PoisonError::into_inner);
        let mut next = own.0;
        next.reserved = next.reserved.saturating_sub(reserved);
        next.used = next.used.saturating_add(used);
        self.write(&mut own, next)
    }

    fn check(&self, tokens: u64) -> Result<(), GlobalError> {
        let total = self.total().map_err(GlobalError::Unreachable)?;
        if total.saturating_add(tokens) > self.config.limit {
            return Err(GlobalError::Over(self.reached(total, tokens)));
        }
        Ok(())
    }

    fn record(&self, used: u64) -> Result<(), String> {
        self.settle(0, used)
    }

    fn reserve_job(&self, job: &str, tokens: u64) -> Result<String, GlobalError> {
        let path = job_path(&self.key, job);
        let held = serde_json::to_string(&Record {
            reserved: tokens,
            used: 0,
        })
        .map_err(|error| GlobalError::Unreachable(error.to_string()))?;
        // Create-only: a hold that is already there is this job's own, from a submission that was
        // retried, and it counts once.
        let Some(generation) = self
            .store
            .swap_object(&path, None, &held)
            .map_err(GlobalError::Unreachable)?
        else {
            return Ok(self.key.clone());
        };
        // The hold stays counted when the ledger cannot be read: the safe side.
        let total = self.total().map_err(GlobalError::Unreachable)?;
        if total > self.config.limit {
            let released = serde_json::to_string(&Record::default())
                .map_err(|error| GlobalError::Unreachable(error.to_string()))?;
            self.store
                .swap_object(&path, Some(generation), &released)
                .map_err(GlobalError::Unreachable)?;
            return Err(GlobalError::Over(
                self.reached(total.saturating_sub(tokens), tokens),
            ));
        }
        Ok(self.key.clone())
    }

    fn settle_job(&self, job: &str, handle: &str, used: u64) -> Result<(), String> {
        let key = if handle.is_empty() {
            self.key.as_str()
        } else {
            handle
        };
        let path = job_path(key, job);
        for _ in 0..SWAPS {
            let Some((text, generation)) = self.store.read_versioned(&path)? else {
                // No hold was made for this job (it was submitted before holds existed): its
                // usage is counted on this invocation's entry.
                return self.record(used);
            };
            let mut record: Record = serde_json::from_str(&text)
                .map_err(|_| format!("{path} is not a ledger record"))?;
            record.reserved = 0;
            // The job's whole figure: settling twice leaves the same record.
            record.used = used;
            let next = serde_json::to_string(&record).map_err(|error| error.to_string())?;
            if self
                .store
                .swap_object(&path, Some(generation), &next)?
                .is_some()
            {
                return Ok(());
            }
        }
        Err(format!("{path} kept changing under this invocation"))
    }
}

/// The entry of the batch job `job` in the period folder `key`.
fn job_path(key: &str, job: &str) -> String {
    format!("{}{JOB_ENTRY_PREFIX}{job}.json", folder(key))
}

/// What an entry of the ledger holds, for display.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EntryView {
    /// The name of the record without `.json`: the invocation's id, or `job-<id>` for a batch job.
    pub entry: String,
    pub reserved: u64,
    pub used: u64,
}

impl EntryView {
    /// The entry holds a batch job's reservation.
    pub fn is_job(&self) -> bool {
        self.entry.starts_with(JOB_ENTRY_PREFIX)
    }
}

/// Every entry of the period `now` belongs to, in name order, read without writing.
///
/// # Errors
/// The ledger cannot be opened or read, or a record is not a ledger record.
pub fn entries(config: &GlobalConfig, now: DateTime<Utc>) -> Result<Vec<EntryView>, String> {
    let store = config
        .location
        .open()
        .map_err(|code| format!("the ledger cannot be opened ({code})"))?;
    entries_in(&store, &period_key(config.period, now))
}

/// [`entries`] over an open store, for the period folder `key`.
///
/// # Errors
/// The ledger cannot be read, or a record is not a ledger record.
pub fn entries_in<C: CommitControlPort + Send>(
    store: &ResultStore<C>,
    key: &str,
) -> Result<Vec<EntryView>, String> {
    let prefix = folder(key);
    let mut found = Vec::new();
    for path in store.list_objects(&prefix)? {
        let Some((text, _)) = store.read_versioned(&path)? else {
            continue;
        };
        let record: Record =
            serde_json::from_str(&text).map_err(|_| format!("{path} is not a ledger record"))?;
        let entry = path
            .strip_prefix(&prefix)
            .and_then(|name| name.strip_suffix(".json"))
            .unwrap_or(&path)
            .to_owned();
        found.push(EntryView {
            entry,
            reserved: record.reserved,
            used: record.used,
        });
    }
    found.sort_by(|a, b| a.entry.cmp(&b.entry));
    Ok(found)
}

/// The ledger's figures for display: the installation's use in the current period, and what is left.
pub struct Usage {
    pub config: GlobalConfig,
    pub used: u64,
}

impl Usage {
    pub fn remaining(&self) -> u64 {
        self.config.limit.saturating_sub(self.used)
    }
}

/// Reads the installation's use in the period `now` belongs to.
///
/// # Errors
/// The ledger cannot be opened or read.
pub fn usage(config: &GlobalConfig, now: DateTime<Utc>) -> Result<Usage, String> {
    let store = config
        .location
        .open()
        .map_err(|code| format!("the ledger cannot be opened ({code})"))?;
    let ledger = Ledger::new(Arc::new(store), config, "display", now);
    Ok(Usage {
        config: config.clone(),
        used: ledger.used()?,
    })
}

#[derive(clap::Subcommand)]
pub enum LedgerCommand {
    /// Take back the reservations of a run that died, so they stop counting against the installation
    /// total. Tokens it really used stay counted.
    Release(ReleaseArgs),
}

/// The process entry of `runnel-enrich ledger`.
pub fn ledger(command: &LedgerCommand) -> ExitCode {
    match command {
        LedgerCommand::Release(args) => release(args),
    }
}

/// The flags of `runnel-enrich ledger release`.
#[derive(clap::Args, Clone)]
pub struct ReleaseArgs {
    /// The ledger entry whose reservations are taken back: the name of its record, without `.json`,
    /// as `runnel-enrich run` prints it on standard error when it starts.
    #[arg(long, value_name = "ID")]
    pub entry: String,
    /// Print the result as JSON.
    #[arg(long)]
    pub json: bool,
}

/// Takes back the reservations of an invocation that died: its `reserved` becomes zero in every
/// period it wrote, and its `used` stays. Nothing else is written. Effect: `changes_state`.
pub fn release(args: &ReleaseArgs) -> ExitCode {
    ExitCode::from(release_with(args, &mut Process, |name| {
        std::env::var(name).ok()
    }))
}

fn release_with(
    args: &ReleaseArgs,
    console: &mut dyn Console,
    get: impl Fn(&str) -> Option<String>,
) -> u8 {
    let refuse = |console: &mut dyn Console, code: &str, message: &str| {
        if args.json {
            console.err(&json!({"code": code, "message": message}).to_string());
        } else {
            console.err(&format!("enrich: {code}: {message}"));
        }
    };
    let config = match GlobalConfig::from_env(&get) {
        Ok(Some(config)) => config,
        Ok(None) => {
            // Releasing needs only the ledger's location.
            let Some(location) = get(ENV_LEDGER).as_deref().and_then(Location::parse) else {
                refuse(
                    console,
                    "ENR-TOKEN-LEDGER-REQUIRED",
                    "Set RUNNEL_TOKEN_LEDGER to the ledger to release from.",
                );
                return EXIT_NOT_STARTED;
            };
            GlobalConfig {
                limit: 1,
                period: None,
                location,
            }
        }
        Err(refusal) => {
            refuse(console, refusal.code, &refusal.message);
            return EXIT_NOT_STARTED;
        }
    };
    let store = match config.location.open() {
        Ok(store) => store,
        Err(code) => {
            refuse(
                console,
                "ENR-TOKEN-LEDGER-UNREACHABLE",
                &format!("The ledger cannot be opened ({code})."),
            );
            return EXIT_RUN_FAILED;
        }
    };
    match release_in(&store, &args.entry) {
        Ok(released) => {
            if args.json {
                console.out(&json!({"entry": args.entry, "released_tokens": released}).to_string());
            } else {
                console.out(&format!(
                    "Released {released} reserved token(s) of ledger entry {}.",
                    args.entry
                ));
            }
            EXIT_SUCCESS
        }
        Err(message) => {
            refuse(console, "ENR-TOKEN-LEDGER-UNREACHABLE", &message);
            EXIT_RUN_FAILED
        }
    }
}

/// Sets `reserved` to zero in every record of `invocation`, and returns the tokens released.
pub fn release_in<C: CommitControlPort + Send>(
    store: &ResultStore<C>,
    invocation: &str,
) -> Result<u64, String> {
    let suffix = format!("/{invocation}.json");
    let mut released = 0u64;
    for path in store.list_objects("enrich/shared/tokens/")? {
        if !path.ends_with(&suffix) {
            continue;
        }
        for _ in 0..SWAPS {
            let Some((text, generation)) = store.read_versioned(&path)? else {
                break;
            };
            let mut record: Record = serde_json::from_str(&text)
                .map_err(|_| format!("{path} is not a ledger record"))?;
            let was = record.reserved;
            record.reserved = 0;
            let next = serde_json::to_string(&record).map_err(|error| error.to_string())?;
            if store.swap_object(&path, Some(generation), &next)?.is_some() {
                released = released.saturating_add(was);
                break;
            }
        }
    }
    Ok(released)
}

#[cfg(test)]
#[path = "../tests/unit/ledger/tests.rs"]
mod tests;

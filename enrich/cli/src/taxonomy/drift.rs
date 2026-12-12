//! `runnel-enrich taxonomy drift`: the next taxonomy version, when the labels stop covering the items.
//!
//! Every committed run leaves the stats of its classifications in the store ([`crate::stats`]). The
//! check sums the stats of the active taxonomy version over the configured window, and acts only
//! when at least `min_items` items were classified and the share labelled `other` is greater than
//! `other_threshold`. It then writes `v<N+1>.draft.yaml` beside the other drafts, create-only,
//! seeded with the current labels and the model's suggestions for the `other` items, and announces
//! it with a `taxonomy.proposed` event when the destination has an `events` block. It never
//! approves or activates anything: the active version stays the one in the configuration
//! repository, and the next run still writes its `<op>_taxonomy_version`.
//!
//! The command exits with `0` when the check ran (a draft was written, one was already there, or
//! there was nothing to do), `2` when it refuses before reading the store (invalid documents, no
//! approved taxonomy yet), and `3` when the store fails or the event could not be sent after the
//! draft was written. `runnel-enrich run` makes the same check after a commit for each classification that
//! sets `drift`, and only warns when it fails.

use std::sync::Arc;

use chrono::{DateTime, Utc};
use runnel_core::ValidatedConfiguration;
use runnel_core::commit::CommitControlPort;
use runnel_enrich::drift::{Sums, Verdict, judge, seed_draft, sum, window_days};
use runnel_enrich::{CreateOutcome, Diagnostic, Drift, Taxonomy};
use runnel_runtime::result::{Console, start_failed};
use serde_json::{Value, json};

use super::{Documents, Target, failed, refuse, select};
use crate::stats::read_days;
use crate::store::{ProcessStores, ResultStore};
use crate::validate::{self, Failure, Valid};

/// The `ce-type` of the event that announces a drift draft.
pub const EVENT_TYPE: &str = "taxonomy.proposed";
/// The threshold, the window and the minimum when neither a flag nor the block gives one.
const DEFAULT_OTHER_THRESHOLD: f64 = 0.15;
const DEFAULT_WINDOW_DAYS: u32 = 7;
const DEFAULT_MIN_ITEMS: u32 = 200;
const DEFAULT_MAX_LABELS: u32 = 20;
const DAY_FORMAT: &str = "%Y-%m-%d";

fn threshold_in_range(text: &str) -> Result<f64, String> {
    let value: f64 = text
        .parse()
        .map_err(|_| "a number from 0 to 1".to_owned())?;
    if (0.0..=1.0).contains(&value) {
        Ok(value)
    } else {
        Err("a number from 0 to 1".to_owned())
    }
}

#[derive(clap::Args, Clone, Default)]
pub struct DriftArgs {
    #[command(flatten)]
    pub documents: Documents,
    /// The classification to check, when the connection has several with a taxonomy file.
    #[arg(long)]
    pub operation: Option<String>,
    /// The taxonomy's name. Default: the name in the approved file.
    #[arg(long)]
    pub name: Option<String>,
    /// Act when the share of `other` is greater than this (0 to 1). Default: `drift.other_threshold`
    /// of the block, else 0.15.
    #[arg(long, value_parser = threshold_in_range)]
    pub threshold: Option<f64>,
    /// Act only when at least this many items were classified in the window. Default:
    /// `drift.min_items` of the block, else 200.
    #[arg(long, value_parser = clap::value_parser!(u32).range(1..=10_000_000))]
    pub min_items: Option<u32>,
    /// The days the stats are summed over, today included. Default: `drift.window_days` of the
    /// block, else 7.
    #[arg(long, value_parser = clap::value_parser!(u32).range(1..=365))]
    pub window_days: Option<u32>,
    /// The most labels of the draft. Default: `propose.max_labels` of the block, else 20.
    #[arg(long, value_parser = clap::value_parser!(u32).range(2..=128))]
    pub max_labels: Option<u32>,
    /// Print the result as JSON.
    #[arg(long)]
    pub json: bool,
}

/// What the check sums over and compares with.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Settings {
    pub drift: Drift,
    pub max_labels: u32,
}

impl Settings {
    /// The flags over the block's `drift` and `propose`, over the defaults.
    fn of(args: &DriftArgs, target: &Target<'_>) -> Self {
        let block = target.classification.drift;
        Self {
            drift: Drift {
                other_threshold: args
                    .threshold
                    .or(block.map(|d| d.other_threshold))
                    .unwrap_or(DEFAULT_OTHER_THRESHOLD),
                window_days: args
                    .window_days
                    .or(block.map(|d| d.window_days))
                    .unwrap_or(DEFAULT_WINDOW_DAYS),
                min_items: args
                    .min_items
                    .or(block.map(|d| d.min_items))
                    .unwrap_or(DEFAULT_MIN_ITEMS),
            },
            max_labels: args
                .max_labels
                .or(target.classification.propose.map(|p| p.max_labels))
                .unwrap_or(DEFAULT_MAX_LABELS),
        }
    }

    /// The block's own settings, for the check after a run.
    fn of_block(target: &Target<'_>) -> Option<Self> {
        Some(Self {
            drift: target.classification.drift?,
            max_labels: target
                .classification
                .propose
                .map_or(DEFAULT_MAX_LABELS, |p| p.max_labels),
        })
    }
}

/// How the check ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Status {
    /// Fewer items than `min_items` in the window: nothing was done.
    BelowMinItems,
    /// The share of `other` does not pass the threshold: nothing was done.
    WithinThreshold,
    /// This call wrote the draft.
    Proposed,
    /// The draft of the next version was already there: nothing was done.
    Exists,
}

impl Status {
    fn name(self) -> &'static str {
        match self {
            Self::BelowMinItems => "below_min_items",
            Self::WithinThreshold => "within_threshold",
            Self::Proposed => "proposed",
            Self::Exists => "exists",
        }
    }
}

/// What became of the `taxonomy.proposed` event of a draft this call wrote.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Event {
    /// No draft was written, so there is nothing to announce.
    NotDue,
    /// The destination has no `events` block, or this build cannot publish.
    NotConfigured,
    Sent,
    /// The draft is written but the topic did not take the event: the code says why.
    Failed(String),
}

impl Event {
    fn name(&self) -> &'static str {
        match self {
            Self::NotDue => "not_due",
            Self::NotConfigured => "not_configured",
            Self::Sent => "sent",
            Self::Failed(_) => "failed",
        }
    }
}

/// The result of one check.
#[derive(Clone, Debug, PartialEq)]
pub struct Checked {
    pub status: Status,
    pub event: Event,
    /// The version in use, and the version the draft has (or would have).
    pub version: u32,
    pub next_version: u32,
    pub sums: Sums,
    pub from: String,
    pub to: String,
    pub settings: Settings,
    /// The draft's object, relative to the store's root.
    pub store_object: String,
}

/// Sends the event of a draft: `Ok(true)` when the topic took it, `Ok(false)` when there is no
/// `events` block, and the code of the failure otherwise. The arguments are the event's key and
/// version, which name its identity, and its data.
pub type Announcer<'a> =
    &'a mut dyn FnMut(&ValidatedConfiguration, &str, &str, &Value) -> Result<bool, String>;

/// The announcer of this build: Pub/Sub through the destination's `events` block, or nothing when the
/// build has no `events` feature.
pub fn production_announcer()
-> impl FnMut(&ValidatedConfiguration, &str, &str, &Value) -> Result<bool, String> {
    |loaded, key, version, data| {
        #[cfg(feature = "events")]
        {
            runnel_runtime::events::announce(loaded, EVENT_TYPE, key, version, data)
                .map(|sent| sent == runnel_runtime::events::Announced::Sent)
                .map_err(|error| error.code().to_owned())
        }
        #[cfg(not(feature = "events"))]
        {
            let _ = (loaded, key, version, data);
            Ok(false)
        }
    }
}

fn store_failed(detail: impl Into<String>) -> Diagnostic {
    Diagnostic::new(
        "ENR-RESULT-CACHE-FAILED",
        "taxonomy",
        "",
        "The store that holds the result cache or the taxonomy locks failed, so the run stopped: it never pays for a result it cannot keep.",
    )
    .with_detail(detail)
}

fn write_failed(detail: impl Into<String>) -> Diagnostic {
    Diagnostic::new(
        "ENR-TAXONOMY-WRITE-FAILED",
        "taxonomy",
        "",
        "A taxonomy or backfill file could not be written.",
    )
    .with_detail(detail)
}

/// The data of the event: where the draft is and why, never the texts it was made from.
fn event_data(
    loaded: &ValidatedConfiguration,
    target: &Target<'_>,
    approved: &Taxonomy,
    checked: &Checked,
    rate: f64,
    at: &str,
) -> Value {
    json!({
        "event_type": EVENT_TYPE,
        "connection": loaded.connection_id,
        "table": target.table,
        "operation": target.operation.name,
        "taxonomy": approved.name,
        "version": checked.next_version,
        "parent_version": approved.version,
        "reason": "drift",
        "other_rate": rate,
        "items": checked.sums.classified,
        "window_days": checked.settings.drift.window_days,
        "draft": checked.store_object,
        "proposed_at": at,
    })
}

/// Runs the check of `target` against the stats in `store` at `now`. `approved` is the taxonomy in
/// use. The draft is written at most once: a second check finds it and does nothing.
///
/// # Errors
/// A diagnostic when the store fails. A failed event is not an error: the result carries it.
pub fn check<C: CommitControlPort + Send>(
    loaded: &ValidatedConfiguration,
    target: &Target<'_>,
    approved: &Taxonomy,
    store: &ResultStore<C>,
    settings: Settings,
    now: DateTime<Utc>,
    announce: Announcer<'_>,
) -> Result<Checked, Diagnostic> {
    let today = now.format(DAY_FORMAT).to_string();
    let days = window_days(&today, settings.drift.window_days).unwrap_or_default();
    let next_version = approved.version.saturating_add(1);
    let store_object =
        runnel_enrich::draft_path(&loaded.connection_id, &approved.name, next_version);
    let mut checked = Checked {
        status: Status::Exists,
        event: Event::NotDue,
        version: approved.version,
        next_version,
        sums: Sums::default(),
        from: days.first().cloned().unwrap_or_default(),
        to: today,
        settings,
        store_object,
    };
    // Create-only: a draft that is there is the answer, and nothing else is read.
    if store
        .read_object(&checked.store_object)
        .map_err(write_failed)?
        .is_some()
    {
        return Ok(checked);
    }
    let stats = read_days(store, &loaded.connection_id, &days).map_err(store_failed)?;
    let version = format!("{}@{}", approved.name, approved.version);
    checked.sums = sum(&stats, target.table, &target.operation.name, &version);
    let rate = match judge(&checked.sums, &settings.drift) {
        Verdict::TooFew { .. } => {
            checked.status = Status::BelowMinItems;
            return Ok(checked);
        }
        Verdict::Within { .. } => {
            checked.status = Status::WithinThreshold;
            return Ok(checked);
        }
        Verdict::Drifted { rate } => rate,
    };
    let at = now.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    let draft = seed_draft(approved, &checked.sums, settings.max_labels, &at)?;
    match store
        .create_object(&checked.store_object, &draft.to_yaml())
        .map_err(write_failed)?
    {
        // Another check wrote it while this one read: it stays, and this one announces nothing.
        CreateOutcome::AlreadyExists => return Ok(checked),
        CreateOutcome::Created => checked.status = Status::Proposed,
    }
    let data = event_data(loaded, target, approved, &checked, rate, &at);
    let key = format!("{}/{}", loaded.connection_id, approved.name);
    checked.event = match announce(loaded, &key, &format!("v{next_version}"), &data) {
        Ok(true) => Event::Sent,
        Ok(false) => Event::NotConfigured,
        Err(code) => Event::Failed(code),
    };
    Ok(checked)
}

/// The check after a committed run, for each smart classification that sets `drift`. A failure is
/// reported on stderr and changes nothing: the run committed.
pub(crate) fn after_run<C: CommitControlPort + Send>(
    valid: &Valid,
    store: &ResultStore<C>,
    now: DateTime<Utc>,
    announce: Announcer<'_>,
) {
    for (table, operation, classification, file) in super::all(&valid.block) {
        let target = Target {
            table,
            operation,
            classification,
            file,
        };
        let (Some(settings), Some(approved)) = (
            Settings::of_block(&target),
            valid
                .files
                .taxonomies
                .get(&(table.to_owned(), operation.name.clone())),
        ) else {
            continue;
        };
        match check(
            &valid.loaded,
            &target,
            approved,
            store,
            settings,
            now,
            announce,
        ) {
            Ok(checked) => report(&operation.name, &checked),
            Err(diagnostic) => {
                eprintln!(
                    "enrich: the drift check of {}: {diagnostic}",
                    operation.name
                )
            }
        }
    }
}

fn report(operation: &str, checked: &Checked) {
    if checked.status == Status::Proposed {
        eprintln!(
            "enrich: {operation} drifted ({:.1}% other over {} item(s)): drafted version {}, {}",
            checked.sums.other_rate() * 100.0,
            checked.sums.classified,
            checked.next_version,
            checked.store_object
        );
    }
    if let Event::Failed(code) = &checked.event {
        eprintln!("enrich: the taxonomy.proposed event of {operation} was not sent: {code}");
    }
}

/// The JSON of a check, as the command prints it.
fn result_value(loaded: &ValidatedConfiguration, target: &Target<'_>, checked: &Checked) -> Value {
    let mut value = json!({
        "connection": loaded.connection_id,
        "operation": target.operation.name,
        "version": checked.version,
        "next_version": checked.next_version,
        "status": checked.status.name(),
        "event": checked.event.name(),
        "store_object": checked.store_object,
        "window": {"days": checked.settings.drift.window_days, "from": checked.from, "to": checked.to},
        "threshold": checked.settings.drift.other_threshold,
        "min_items": checked.settings.drift.min_items,
        "runs": checked.sums.runs,
        "classified": checked.sums.classified,
        "other": checked.sums.other,
        "other_rate": checked.sums.other_rate(),
    });
    if let Event::Failed(code) = &checked.event {
        value["event_error"] = json!(code);
    }
    value
}

fn print(console: &mut dyn Console, json: bool, value: &Value, checked: &Checked) {
    if json {
        console.out(&value.to_string());
        return;
    }
    let next = checked.next_version;
    match checked.status {
        Status::BelowMinItems => console.out(&format!(
            "No drift check: {} item(s) were classified in the last {} day(s), fewer than {}.",
            checked.sums.classified,
            checked.settings.drift.window_days,
            checked.settings.drift.min_items
        )),
        Status::WithinThreshold => console.out(&format!(
            "No drift: {:.1}% of {} item(s) are other, at most {:.1}%.",
            checked.sums.other_rate() * 100.0,
            checked.sums.classified,
            checked.settings.drift.other_threshold * 100.0
        )),
        Status::Proposed => console.out(&format!(
            "Drift: {:.1}% of {} item(s) are other. Drafted version {next}, not active.",
            checked.sums.other_rate() * 100.0,
            checked.sums.classified
        )),
        Status::Exists => console.out(&format!(
            "The draft of version {next} is already there: nothing was done."
        )),
    }
    console.out(&format!("Store object: {}", checked.store_object));
    match &checked.event {
        Event::Sent => console.out("Sent the taxonomy.proposed event."),
        Event::Failed(code) => {
            console.err(&format!("The taxonomy.proposed event was not sent: {code}"))
        }
        Event::NotDue | Event::NotConfigured => {}
    }
}

/// Runs the command on `console` and returns its exit code. See the module documentation.
pub fn execute(args: &DriftArgs, console: &mut dyn Console) -> u8 {
    execute_with(args, console, &mut production_announcer(), Utc::now())
}

/// [`execute`] with the announcer and the time given, as the tests drive it.
pub fn execute_with(
    args: &DriftArgs,
    console: &mut dyn Console,
    announce: Announcer<'_>,
    now: DateTime<Utc>,
) -> u8 {
    let json = args.json;
    let valid = match validate::check(&args.documents.validate_args()) {
        Ok(valid) => valid,
        Err(failure) => return refuse(console, json, &failure),
    };
    let loaded = &valid.loaded;
    let target = match select(
        &valid.block,
        args.operation.as_deref(),
        args.name.as_deref(),
    ) {
        Ok(target) => target,
        Err(failure) => return refuse(console, json, &failure),
    };
    let Some(approved) = valid
        .files
        .taxonomies
        .get(&(target.table.to_owned(), target.operation.name.clone()))
    else {
        return refuse(
            console,
            json,
            &Failure(vec![
                Diagnostic::new(
                    "ENR-TAXONOMY-NOT-APPROVED-YET",
                    "connection",
                    format!(
                        "/enrich/outputs/{}/operations/{}/taxonomy/file",
                        target.table, target.operation.name
                    ),
                    "The classification has no approved taxonomy yet, so there is no version to check for drift.",
                )
                .with_detail(target.file),
            ]),
        );
    };
    let (bucket, prefix) = loaded
        .plan
        .destination()
        .map(|destination| (destination.bucket.clone(), destination.prefix.clone()))
        .unwrap_or_default();
    crate::store::remember_prefix(loaded, &prefix);
    let results = match ProcessStores::open(loaded, &bucket, &prefix) {
        Ok(store) => Arc::new(ResultStore::for_process(store, &prefix)),
        Err(code) => return start_failed(console, json, None, None, code, None),
    };
    let settings = Settings::of(args, &target);
    let checked = match check(loaded, &target, approved, &results, settings, now, announce) {
        Ok(checked) => checked,
        Err(diagnostic) => return failed(console, json, diagnostic),
    };
    print(
        console,
        json,
        &result_value(loaded, &target, &checked),
        &checked,
    );
    match checked.event {
        Event::Failed(_) => super::EXIT_FAILED,
        _ => runnel_runtime::exit::EXIT_SUCCESS,
    }
}

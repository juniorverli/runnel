//! The drift check: when the taxonomy in use stops covering the items.
//!
//! A classification labels an item `other` when no label fits. A rising share of `other` means the
//! labels no longer describe the data. [`sum`] adds the stats of the runs in the configured window,
//! [`judge`] compares the share with the threshold, and [`seed_draft`] builds the next version as a
//! draft: the current labels, plus a label for each suggestion the model gave for the `other` rows.
//! A person edits the draft and approves it; nothing here activates a version.
//!
//! This module reads no store and calls no model, so a drift draft costs nothing to make.

use std::collections::BTreeMap;

use chrono::{Days, NaiveDate};

use crate::block::Drift;
use crate::diagnostics::Diagnostic;
use crate::prompt::OTHER_LABEL;
use crate::propose::{clip_bytes, identifier};
use crate::stats::{OperationRunStats, suggestions_digest};
use crate::taxonomy::{Label, MAX_LABELS, Proposed, Taxonomy, TaxonomyStatus, parse_yaml};

const MAX_DESCRIPTION_BYTES: usize = 500;
const MAX_EXAMPLE_BYTES: usize = 300;
const MAX_LABEL_ID_BYTES: usize = 64;

/// The days (`YYYY-MM-DD`) of a window of `days` days that ends on `today`, oldest first. `None`
/// when `today` is not a date.
pub fn window_days(today: &str, days: u32) -> Option<Vec<String>> {
    let end = NaiveDate::parse_from_str(today, "%Y-%m-%d").ok()?;
    let mut found: Vec<String> = (0..days.max(1))
        .filter_map(|back| end.checked_sub_days(Days::new(u64::from(back))))
        .map(|day| day.format("%Y-%m-%d").to_string())
        .collect();
    found.reverse();
    Some(found)
}

/// What one operation paid in a day, from its stats: USD, and input plus output tokens.
pub fn spent(stats: &[OperationRunStats]) -> (f64, u64) {
    stats.iter().fold((0.0, 0u64), |(usd, tokens), s| {
        (
            usd + s.cost_usd,
            tokens
                .saturating_add(s.input_tokens)
                .saturating_add(s.output_tokens),
        )
    })
}

/// The stats of one classification over a window, for one taxonomy version.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Sums {
    /// The runs that counted.
    pub runs: u64,
    pub classified: u64,
    pub other: u64,
    pub labels: BTreeMap<String, u64>,
    /// Every suggestion kept by the runs, with its summed count.
    pub suggestions: BTreeMap<String, u64>,
}

impl Sums {
    /// The share of classified items that are `other`; zero when nothing was classified.
    pub fn other_rate(&self) -> f64 {
        if self.classified == 0 {
            return 0.0;
        }
        self.other as f64 / self.classified as f64
    }
}

/// Adds the stats of `operation` of `table` that were made against `taxonomy_version`
/// (`name@version`). The stats of another version, table, operation or kind are left out: a version
/// that is no longer in use has nothing to say about the one that is.
pub fn sum(
    stats: &[OperationRunStats],
    table: &str,
    operation: &str,
    taxonomy_version: &str,
) -> Sums {
    let mut sums = Sums::default();
    for stat in stats
        .iter()
        .filter(|s| s.table == table && s.operation == operation)
    {
        let Some(c) = stat
            .classification
            .as_ref()
            .filter(|c| c.taxonomy_version == taxonomy_version)
        else {
            continue;
        };
        sums.runs += 1;
        sums.classified += c.classified;
        sums.other += c.other;
        for (label, count) in &c.labels {
            *sums.labels.entry(label.clone()).or_default() += count;
        }
        for suggestion in &c.suggestions {
            *sums.suggestions.entry(suggestion.text.clone()).or_default() += suggestion.count;
        }
    }
    sums
}

/// What the check decided.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Verdict {
    /// Fewer classified items than `min_items`: too few to say.
    TooFew { classified: u64 },
    /// The `other` share does not pass the threshold.
    Within { rate: f64 },
    /// The `other` share passes the threshold: a new version is due.
    Drifted { rate: f64 },
}

/// Compares the share of `other` with `drift`: it acts only when `min_items` items were classified and
/// the share is greater than the threshold.
pub fn judge(sums: &Sums, drift: &Drift) -> Verdict {
    if sums.classified < u64::from(drift.min_items) {
        return Verdict::TooFew {
            classified: sums.classified,
        };
    }
    let rate = sums.other_rate();
    if rate > drift.other_threshold {
        Verdict::Drifted { rate }
    } else {
        Verdict::Within { rate }
    }
}

/// The draft of the next version of `current`, seeded with its labels and with a label for each
/// distinct suggestion, the most frequent first, until `max_labels` labels are held. `at` is the
/// RFC 3339 time of the proposal. The draft is checked like any taxonomy document.
///
/// # Errors
/// A diagnostic when the draft does not read back as a taxonomy.
pub fn seed_draft(
    current: &Taxonomy,
    sums: &Sums,
    max_labels: u32,
    at: &str,
) -> Result<Taxonomy, Diagnostic> {
    let room = (max_labels as usize).min(MAX_LABELS);
    let mut labels = current.labels.clone();
    let mut suggestions: Vec<(&String, &u64)> = sums.suggestions.iter().collect();
    suggestions.sort_by(|a, b| b.1.cmp(a.1).then_with(|| a.0.cmp(b.0)));
    for (text, _) in suggestions {
        if labels.len() >= room {
            break;
        }
        let id = identifier(text);
        let id = clip_bytes(&id, MAX_LABEL_ID_BYTES);
        if id.is_empty() || id == OTHER_LABEL || labels.iter().any(|l| l.id == id) {
            continue;
        }
        labels.push(Label {
            description: clip_bytes(
                &format!("Suggested by the model for items that fit no label: {text}"),
                MAX_DESCRIPTION_BYTES,
            ),
            examples: vec![clip_bytes(text, MAX_EXAMPLE_BYTES)],
            id,
        });
    }
    let draft = Taxonomy {
        name: current.name.clone(),
        version: current.version.saturating_add(1),
        status: TaxonomyStatus::Draft,
        parent_version: Some(current.version),
        proposed: Some(Proposed {
            reason: "drift".to_owned(),
            other_rate: Some(sums.other_rate()),
            model: None,
            sample_digest: Some(suggestions_digest(&sums.suggestions)),
            cost_usd: Some(0.0),
            at: Some(at.to_owned()),
        }),
        approved: None,
        labels,
    };
    parse_yaml(&draft.to_yaml()).map_err(|found| {
        Diagnostic::new(
            "OUZ-TAXONOMY-PROPOSE-FAILED",
            "taxonomy",
            "",
            "The model could not propose a taxonomy.",
        )
        .with_detail(
            found
                .first()
                .map_or_else(|| "the draft is not valid".to_owned(), ToString::to_string),
        )
    })?;
    Ok(draft)
}

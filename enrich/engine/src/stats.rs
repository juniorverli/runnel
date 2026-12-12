//! The stats of one run, kept after its output commit.
//!
//! After a run commits, `runnel-enrich run` writes one small object for each operation of each output
//! table: what the operation paid (calls, tokens, USD) and, for a classification, how its rows were
//! labelled. The drift check reads these objects; they are written
//! create-only under the connection's control area, so a repeat of the same run changes nothing.
//!
//! The date comes first in the name, `stats/dt=<day>/<table>/<operation>/<run_id>.json`, so one
//! listing by prefix finds the objects of a day, and the drift check reads only the days in its window.
//!
//! This module reads no store: it names the objects, builds the document from a run's rows and
//! reads it back.

use std::collections::BTreeMap;

use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};

use crate::block::{Operation, OperationKind};
use crate::digest::canonical_json;
use crate::executor::{EnrichedRow, OperationStats};
use crate::prompt::OTHER_LABEL;
use crate::propose::clip_bytes;

const API_VERSION: &str = "enrich/v1";
const KIND: &str = "run-stats";
/// The most distinct `other` suggestions one stats object keeps, most frequent first. The digest
/// covers all of them.
pub const MAX_KEPT_SUGGESTIONS: usize = 100;
/// The longest kept suggestion, in bytes.
const MAX_SUGGESTION_BYTES: usize = 200;

/// The directory of the stats of one day, relative to the connection's area:
/// `stats/dt=<day>/`. `day` is `YYYY-MM-DD`.
pub fn day_prefix(connection: &str, day: &str) -> String {
    crate::paths::stats_dir(connection, day)
}

/// Where the stats of `operation` of `table` in `run_id` live.
pub fn stats_path(
    connection: &str,
    day: &str,
    table: &str,
    operation: &str,
    run_id: &str,
) -> String {
    format!(
        "{}{table}/{operation}/{run_id}.json",
        day_prefix(connection, day)
    )
}

/// One `other` suggestion and how many rows it came from.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Suggestion {
    pub text: String,
    pub count: u64,
}

/// How the rows of one classification were labelled in a run.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClassificationStats {
    /// `name@version` of the taxonomy the rows were classified against.
    pub taxonomy_version: String,
    /// Rows that got a label.
    pub classified: u64,
    /// Rows per label id. A row of a multi-label classification counts once for each label.
    pub labels: BTreeMap<String, u64>,
    /// Rows whose label is `other`.
    pub other: u64,
    /// The most frequent suggestions of the `other` rows, at most [`MAX_KEPT_SUGGESTIONS`].
    pub suggestions: Vec<Suggestion>,
    /// `sha256:<hex>` over every suggestion and its count, so a repeat is recognised without the list.
    pub suggestions_digest: String,
}

/// What one operation did in one committed run.
#[derive(Clone, Debug, PartialEq)]
pub struct OperationRunStats {
    pub table: String,
    pub operation: String,
    pub run_id: String,
    /// `YYYY-MM-DD` (UTC) of the run.
    pub day: String,
    /// The RFC 3339 time the stats were made.
    pub at: String,
    pub provider_calls: u64,
    pub cache_hits: u64,
    pub input_tokens: u64,
    pub output_tokens: u64,
    pub cost_usd: f64,
    /// Rows the operation gave a result.
    pub items: u64,
    /// Present for a classification.
    pub classification: Option<ClassificationStats>,
}

fn string_of<'a>(row: &'a EnrichedRow, column: &str) -> Option<&'a str> {
    row.columns.get(column).and_then(Value::as_str)
}

/// The label ids of a classified row: the one label, or the list of a multi-label row.
fn row_labels(row: &EnrichedRow, operation: &str, multi_label: bool) -> Vec<String> {
    if multi_label {
        let listed: Option<Vec<String>> = string_of(row, &format!("{operation}_labels_json"))
            .and_then(|text| serde_json::from_str::<Vec<String>>(text).ok());
        if let Some(listed) = listed {
            return listed;
        }
    }
    string_of(row, operation)
        .map(|label| vec![label.to_owned()])
        .unwrap_or_default()
}

/// Accumulates row statistics while the executor releases each batch.
#[derive(Default)]
pub struct OperationRows {
    items: u64,
    version: Option<String>,
    labels: BTreeMap<String, u64>,
    other: u64,
    suggestions: BTreeMap<String, u64>,
}

impl OperationRows {
    pub fn add(&mut self, operation: &Operation, rows: &[EnrichedRow]) {
        let name = &operation.name;
        let OperationKind::Classification(classification) = &operation.kind else {
            self.items += rows
                .iter()
                .filter(|row| row.columns.get(name).is_some_and(|val| !val.is_null()))
                .count() as u64;
            return;
        };
        let version_column = format!("{name}_taxonomy_version");
        let suggestion_column = format!("{name}_other_suggestion");
        for row in rows {
            let Some(version) = string_of(row, &version_column) else {
                continue;
            };
            if self.version.get_or_insert_with(|| version.to_owned()) != version {
                continue;
            }
            let found = row_labels(row, name, classification.multi_label);
            if found.is_empty() {
                continue;
            }
            self.items += 1;
            if found.iter().any(|label| label == OTHER_LABEL) {
                self.other += 1;
                if let Some(text) = string_of(row, &suggestion_column) {
                    let text = clip_bytes(text.trim(), MAX_SUGGESTION_BYTES);
                    if !text.is_empty() {
                        *self.suggestions.entry(text).or_default() += 1;
                    }
                }
            }
            for label in found {
                *self.labels.entry(label).or_default() += 1;
            }
        }
    }

    fn classification(self) -> Option<ClassificationStats> {
        let taxonomy_version = self.version?;
        let suggestions_digest = suggestions_digest(&self.suggestions);
        Some(ClassificationStats {
            taxonomy_version,
            classified: self.items,
            labels: self.labels,
            other: self.other,
            suggestions: most_frequent(self.suggestions, MAX_KEPT_SUGGESTIONS),
            suggestions_digest,
        })
    }
}

/// The digest of a suggestion count: the pairs in text order.
pub fn suggestions_digest(counted: &BTreeMap<String, u64>) -> String {
    let pairs: Vec<Value> = counted.iter().map(|(text, n)| json!([text, n])).collect();
    format!(
        "sha256:{}",
        hex::encode(Sha256::digest(
            canonical_json(&Value::Array(pairs)).as_bytes()
        ))
    )
}

/// The `limit` most frequent suggestions, ties in text order.
pub fn most_frequent(counted: BTreeMap<String, u64>, limit: usize) -> Vec<Suggestion> {
    let mut all: Vec<Suggestion> = counted
        .into_iter()
        .map(|(text, count)| Suggestion { text, count })
        .collect();
    all.sort_by(|a, b| b.count.cmp(&a.count).then_with(|| a.text.cmp(&b.text)));
    all.truncate(limit);
    all
}

impl OperationRunStats {
    /// The stats of `operation` in the run `run_id`, from what the executor reported (`paid`) and
    /// the rows of the table. `at` is an RFC 3339 time in UTC: its date is the run's day.
    pub fn of_run(
        table: &str,
        operation: &Operation,
        run_id: &str,
        at: &str,
        paid: &OperationStats,
        rows: &[EnrichedRow],
    ) -> Self {
        let mut counts = OperationRows::default();
        counts.add(operation, rows);
        Self::of_batches(table, operation, run_id, at, paid, counts)
    }

    /// Builds the committed operation stats from the batches already counted.
    pub fn of_batches(
        table: &str,
        operation: &Operation,
        run_id: &str,
        at: &str,
        paid: &OperationStats,
        counts: OperationRows,
    ) -> Self {
        let items = counts.items;
        let classification = counts.classification();
        Self {
            table: table.to_owned(),
            operation: operation.name.clone(),
            run_id: run_id.to_owned(),
            day: at.chars().take(10).collect(),
            at: at.to_owned(),
            provider_calls: paid.provider_calls,
            cache_hits: paid.cache_hits,
            input_tokens: paid.input_tokens,
            output_tokens: paid.output_tokens,
            cost_usd: paid.cost_usd,
            items,
            classification,
        }
    }

    /// The object text, one JSON document.
    pub fn to_json(&self) -> String {
        let mut document = Map::new();
        let mut put = |key: &str, value: Value| {
            document.insert(key.to_owned(), value);
        };
        put("api_version", json!(API_VERSION));
        put("kind", json!(KIND));
        put("table", json!(self.table));
        put("operation", json!(self.operation));
        put("run_id", json!(self.run_id));
        put("day", json!(self.day));
        put("at", json!(self.at));
        put("provider_calls", json!(self.provider_calls));
        put("cache_hits", json!(self.cache_hits));
        put("input_tokens", json!(self.input_tokens));
        put("output_tokens", json!(self.output_tokens));
        put("cost_usd", json!(self.cost_usd));
        put("items", json!(self.items));
        if let Some(c) = &self.classification {
            put(
                "classification",
                json!({
                    "taxonomy_version": c.taxonomy_version,
                    "classified": c.classified,
                    "labels": c.labels,
                    "other": c.other,
                    "other_suggestions": c.suggestions.iter()
                        .map(|s| json!({"text": s.text, "count": s.count}))
                        .collect::<Vec<_>>(),
                    "other_suggestions_digest": c.suggestions_digest,
                }),
            );
        }
        canonical_json(&Value::Object(document))
    }

    /// Reads an object back. `None` when the text is not run stats: a reader skips it.
    pub fn from_json(text: &str) -> Option<Self> {
        let document: Value = serde_json::from_str(text).ok()?;
        if document.get("kind").and_then(Value::as_str) != Some(KIND) {
            return None;
        }
        let text_of = |key: &str| document.get(key).and_then(Value::as_str).map(str::to_owned);
        let number = |key: &str| document.get(key).and_then(Value::as_u64);
        let classification = match document.get("classification") {
            Some(c) => Some(read_classification(c)?),
            None => None,
        };
        Some(Self {
            table: text_of("table")?,
            operation: text_of("operation")?,
            run_id: text_of("run_id")?,
            day: text_of("day")?,
            at: text_of("at")?,
            provider_calls: number("provider_calls")?,
            cache_hits: number("cache_hits")?,
            input_tokens: number("input_tokens")?,
            output_tokens: number("output_tokens")?,
            cost_usd: document
                .get("cost_usd")
                .and_then(Value::as_f64)
                .filter(|c| c.is_finite() && *c >= 0.0)?,
            items: number("items")?,
            classification,
        })
    }
}

fn read_classification(value: &Value) -> Option<ClassificationStats> {
    let labels = value
        .get("labels")?
        .as_object()?
        .iter()
        .map(|(id, n)| Some((id.clone(), n.as_u64()?)))
        .collect::<Option<BTreeMap<_, _>>>()?;
    let suggestions = value
        .get("other_suggestions")?
        .as_array()?
        .iter()
        .map(|s| {
            Some(Suggestion {
                text: s.get("text")?.as_str()?.to_owned(),
                count: s.get("count")?.as_u64()?,
            })
        })
        .collect::<Option<Vec<_>>>()?;
    Some(ClassificationStats {
        taxonomy_version: value.get("taxonomy_version")?.as_str()?.to_owned(),
        classified: value.get("classified")?.as_u64()?,
        labels,
        other: value.get("other")?.as_u64()?,
        suggestions,
        suggestions_digest: value.get("other_suggestions_digest")?.as_str()?.to_owned(),
    })
}

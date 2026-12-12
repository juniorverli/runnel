//! The taxonomy document: a versioned label set, `kind: taxonomy`.
//!
//! A taxonomy is proposed as a `draft` and becomes `approved` when a person approves it. Runnel Enrich
//! classifies only with an approved one. The label set is the contract: `runnel-enrich validate` and the
//! version lock read it through [`label_set_digest`].

use std::fmt;

use chrono::DateTime;
use serde_json::Value;

use crate::diagnostics::Diagnostic;
use crate::read::{Reader, is_identifier};

/// The `api_version` of a taxonomy document.
pub const API_VERSION: &str = "enrich/v1";
/// The most labels a taxonomy may hold.
pub const MAX_LABELS: usize = 128;
const MAX_EXAMPLES: usize = 10;
const MAX_TEXT_BYTES: usize = 500;
const MAX_EXAMPLE_BYTES: usize = 300;

/// One label: an identifier the model returns, what it means and optional examples.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Label {
    pub id: String,
    pub description: String,
    pub examples: Vec<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TaxonomyStatus {
    Draft,
    Approved,
}

/// Where a version came from. Only the reason is required: a person may write a taxonomy by hand.
#[derive(Clone, Debug, PartialEq)]
pub struct Proposed {
    /// `initial` or `drift`.
    pub reason: String,
    pub other_rate: Option<f64>,
    pub model: Option<String>,
    pub sample_digest: Option<String>,
    pub cost_usd: Option<f64>,
    pub at: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Approved {
    pub by: String,
    pub at: String,
}

/// A checked taxonomy document.
#[derive(Clone, Debug, PartialEq)]
pub struct Taxonomy {
    pub name: String,
    pub version: u32,
    pub status: TaxonomyStatus,
    pub parent_version: Option<u32>,
    pub proposed: Option<Proposed>,
    pub approved: Option<Approved>,
    pub labels: Vec<Label>,
}

/// What a classification result cites: the taxonomy and its version (`growth-topic@3`), and the digest
/// of the label set the version stood for.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TaxonomyIdentity {
    pub name: String,
    pub version: u32,
    pub labels_digest: String,
}

impl fmt::Display for TaxonomyIdentity {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}@{}", self.name, self.version)
    }
}

impl Taxonomy {
    pub fn identity(&self) -> TaxonomyIdentity {
        TaxonomyIdentity {
            name: self.name.clone(),
            version: self.version,
            labels_digest: crate::digest::label_set_digest(&self.labels),
        }
    }
}

/// Whether `text` is a taxonomy name: lower-case letters, digits, hyphens and underscores.
pub fn is_taxonomy_name(text: &str) -> bool {
    text.len() <= 64
        && text.starts_with(|c: char| c.is_ascii_lowercase())
        && text
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-' || c == '_')
}

fn is_timestamp(text: &str) -> bool {
    DateTime::parse_from_rfc3339(text).is_ok()
}

/// Reads a `labels` array at `at`: between 1 and [`MAX_LABELS`] labels, each with a unique
/// identifier that is not `other` and a description.
pub(crate) fn read_labels(reader: &mut Reader, value: &Value, at: &str) -> Vec<Label> {
    let Some(items) = value
        .as_array()
        .filter(|a| !a.is_empty() && a.len() <= MAX_LABELS)
    else {
        reader.invalid(at, "a list of 1 to 128 labels");
        return Vec::new();
    };
    let mut labels: Vec<Label> = Vec::new();
    for (index, item) in items.iter().enumerate() {
        let at = format!("{at}/{index}");
        let Some(map) = reader.object(item, &at) else {
            continue;
        };
        reader.only(map, &["id", "description", "examples"], &at);
        let id = reader.required_string(
            map,
            "id",
            &at,
            64,
            |id| is_identifier(id, 64),
            "a lower-case identifier of letters, digits and underscores",
        );
        if let Some(id) = &id {
            if id == "other" {
                reader.push(
                    "ENR-LABEL-INVALID",
                    &format!("{at}/id"),
                    "`other` is the label of an item that fits no label: it is not a label of a taxonomy.",
                );
            } else if labels.iter().any(|label| &label.id == id) {
                reader.push(
                    "ENR-LABEL-INVALID",
                    &format!("{at}/id"),
                    "A label identifier appears twice.",
                );
            }
        }
        let description = reader.required_string(
            map,
            "description",
            &at,
            MAX_TEXT_BYTES,
            |_| true,
            "a text of 1 to 500 bytes",
        );
        let mut examples = Vec::new();
        if let Some(value) = map.get("examples") {
            match value.as_array().filter(|a| a.len() <= MAX_EXAMPLES) {
                Some(items) => {
                    for (position, example) in items.iter().enumerate() {
                        match example
                            .as_str()
                            .filter(|e| !e.is_empty() && e.len() <= MAX_EXAMPLE_BYTES)
                        {
                            Some(text) => examples.push(text.to_owned()),
                            None => reader.invalid(
                                &format!("{at}/examples/{position}"),
                                "a text of 1 to 300 bytes",
                            ),
                        }
                    }
                }
                None => reader.invalid(&format!("{at}/examples"), "a list of at most 10 texts"),
            }
        }
        if let (Some(id), Some(description)) = (id, description) {
            labels.push(Label {
                id,
                description,
                examples,
            });
        }
    }
    labels
}

/// Parses and checks a taxonomy document that is a JSON value.
pub fn parse(document: &Value) -> Result<Taxonomy, Vec<Diagnostic>> {
    let mut reader = Reader::new("taxonomy");
    let Some(map) = reader.object(document, "") else {
        return Err(reader.errors);
    };
    reader.only(
        map,
        &[
            "api_version",
            "kind",
            "name",
            "version",
            "status",
            "parent_version",
            "proposed",
            "approved",
            "labels",
        ],
        "",
    );
    for (key, expected) in [("api_version", API_VERSION), ("kind", "taxonomy")] {
        match map.get(key) {
            None => reader.required(&format!("/{key}")),
            Some(value) if value.as_str() == Some(expected) => {}
            Some(_) => reader.invalid(&format!("/{key}"), &format!("`{expected}`")),
        }
    }
    let name = reader.required_string(
        map,
        "name",
        "",
        64,
        is_taxonomy_name,
        "a lower-case name of letters, digits, hyphens and underscores",
    );
    let version = if map.contains_key("version") {
        reader.integer(map, "version", "", 1, u64::from(u32::MAX))
    } else {
        reader.required("/version");
        None
    };
    let status = match map.get("status").map(|v| v.as_str()) {
        None => {
            reader.required("/status");
            None
        }
        Some(Some("draft")) => Some(TaxonomyStatus::Draft),
        Some(Some("approved")) => Some(TaxonomyStatus::Approved),
        Some(_) => {
            reader.invalid("/status", "`draft` or `approved`");
            None
        }
    };
    let parent_version = reader.integer(map, "parent_version", "", 1, u64::from(u32::MAX));
    if let (Some(parent), Some(version)) = (parent_version, version)
        && parent >= version
    {
        reader.invalid("/parent_version", "a version below this one");
    }
    let proposed = map
        .get("proposed")
        .and_then(|value| read_proposed(&mut reader, value));
    let approved = match map.get("approved") {
        Some(value) => read_approved(&mut reader, value),
        None => {
            if status == Some(TaxonomyStatus::Approved) {
                reader.required("/approved");
            }
            None
        }
    };
    let labels = match map.get("labels") {
        Some(value) => read_labels(&mut reader, value, "/labels"),
        None => {
            reader.required("/labels");
            Vec::new()
        }
    };
    if !reader.errors.is_empty() {
        return Err(reader.errors);
    }
    Ok(Taxonomy {
        name: name.unwrap_or_default(),
        version: u32::try_from(version.unwrap_or_default()).unwrap_or_default(),
        status: status.unwrap_or(TaxonomyStatus::Draft),
        parent_version: parent_version.and_then(|v| u32::try_from(v).ok()),
        proposed,
        approved,
        labels,
    })
}

fn read_proposed(reader: &mut Reader, value: &Value) -> Option<Proposed> {
    let map = reader.object(value, "/proposed")?;
    reader.only(
        map,
        &[
            "reason",
            "other_rate",
            "model",
            "sample_digest",
            "cost_usd",
            "at",
        ],
        "/proposed",
    );
    let at = "/proposed";
    let reason = match map.get("reason").map(|v| v.as_str()) {
        None => {
            reader.required("/proposed/reason");
            None
        }
        Some(Some(reason @ ("initial" | "drift"))) => Some(reason.to_owned()),
        Some(_) => {
            reader.invalid("/proposed/reason", "`initial` or `drift`");
            None
        }
    };
    let other_rate = reader.number(map, "other_rate", at, 0.0, Some(1.0));
    let model = reader.string(map, "model", at, 128, |_| true, "a model name");
    let sample_digest = reader.string(map, "sample_digest", at, 128, |_| true, "a digest");
    let cost_usd = reader.number(map, "cost_usd", at, 0.0, None);
    let when = reader.string(map, "at", at, 64, is_timestamp, "an RFC 3339 timestamp");
    Some(Proposed {
        reason: reason?,
        other_rate,
        model,
        sample_digest,
        cost_usd,
        at: when,
    })
}

fn read_approved(reader: &mut Reader, value: &Value) -> Option<Approved> {
    let map = reader.object(value, "/approved")?;
    reader.only(map, &["by", "at"], "/approved");
    let by = reader.required_string(map, "by", "/approved", 128, |_| true, "a name");
    let at = reader.required_string(
        map,
        "at",
        "/approved",
        64,
        is_timestamp,
        "an RFC 3339 timestamp",
    );
    Some(Approved { by: by?, at: at? })
}

/// Parses and checks a taxonomy document from YAML (or JSON) text.
pub fn parse_yaml(text: &str) -> Result<Taxonomy, Vec<Diagnostic>> {
    match serde_saphyr::from_str::<Value>(text) {
        Ok(document) => parse(&document),
        Err(_) => Err(vec![Diagnostic::new(
            "ENR-FIELD-INVALID",
            "taxonomy",
            "",
            "The document is not valid YAML.",
        )]),
    }
}

impl Taxonomy {
    /// The document as YAML text, in the order a person reads it: identity, provenance, labels.
    /// [`parse_yaml`] reads the text back to an equal taxonomy.
    pub fn to_yaml(&self) -> String {
        use crate::yaml::Node;
        let status = match self.status {
            TaxonomyStatus::Draft => "draft",
            TaxonomyStatus::Approved => "approved",
        };
        let number = |value: f64| Node::Scalar(Value::from(value));
        let mut entries = vec![
            ("api_version".to_owned(), Node::text(API_VERSION)),
            ("kind".to_owned(), Node::text("taxonomy")),
            ("name".to_owned(), Node::text(&self.name)),
            (
                "version".to_owned(),
                Node::Scalar(Value::from(self.version)),
            ),
            ("status".to_owned(), Node::text(status)),
        ];
        if let Some(parent) = self.parent_version {
            entries.push((
                "parent_version".to_owned(),
                Node::Scalar(Value::from(parent)),
            ));
        }
        if let Some(proposed) = &self.proposed {
            let mut fields = vec![("reason".to_owned(), Node::text(&proposed.reason))];
            if let Some(rate) = proposed.other_rate {
                fields.push(("other_rate".to_owned(), number(rate)));
            }
            if let Some(model) = &proposed.model {
                fields.push(("model".to_owned(), Node::text(model)));
            }
            if let Some(digest) = &proposed.sample_digest {
                fields.push(("sample_digest".to_owned(), Node::text(digest)));
            }
            if let Some(cost) = proposed.cost_usd {
                fields.push(("cost_usd".to_owned(), number(cost)));
            }
            if let Some(at) = &proposed.at {
                fields.push(("at".to_owned(), Node::text(at)));
            }
            entries.push(("proposed".to_owned(), Node::Map(fields)));
        }
        if let Some(approved) = &self.approved {
            entries.push((
                "approved".to_owned(),
                Node::Map(vec![
                    ("by".to_owned(), Node::text(&approved.by)),
                    ("at".to_owned(), Node::text(&approved.at)),
                ]),
            ));
        }
        let labels = self
            .labels
            .iter()
            .map(|label| {
                let mut fields = vec![
                    ("id".to_owned(), Node::text(&label.id)),
                    ("description".to_owned(), Node::text(&label.description)),
                ];
                if !label.examples.is_empty() {
                    fields.push((
                        "examples".to_owned(),
                        Node::List(label.examples.iter().map(Node::text).collect()),
                    ));
                }
                Node::Map(fields)
            })
            .collect();
        entries.push(("labels".to_owned(), Node::List(labels)));
        Node::Map(entries).emit()
    }
}

/// The longest name of a person who approves, in bytes: the schema's limit.
const MAX_APPROVER_BYTES: usize = 128;

/// The approved version of a draft: the same document with `status: approved` and `approved` set to
/// `by` and `at`. The draft is checked again, so an approval never writes a document that
/// [`parse`] refuses. A taxonomy that is already approved is refused: a version is approved once.
pub fn approve(draft: &Taxonomy, by: &str, at: &str) -> Result<Taxonomy, Vec<Diagnostic>> {
    if draft.status == TaxonomyStatus::Approved {
        return Err(vec![
            Diagnostic::new(
                "ENR-TAXONOMY-ALREADY-APPROVED",
                "taxonomy",
                "/status",
                "The taxonomy is already approved: a version is approved once. Edit a draft of the next version.",
            )
            .with_detail(format!("{}@{}", draft.name, draft.version)),
        ]);
    }
    let mut found = Vec::new();
    if by.trim().is_empty() || by.len() > MAX_APPROVER_BYTES {
        found.push(Diagnostic::new(
            "ENR-FIELD-INVALID",
            "taxonomy",
            "/approved/by",
            "Expected a name of 1 to 128 bytes.",
        ));
    }
    if !is_timestamp(at) {
        found.push(Diagnostic::new(
            "ENR-FIELD-INVALID",
            "taxonomy",
            "/approved/at",
            "Expected an RFC 3339 timestamp.",
        ));
    }
    if !found.is_empty() {
        return Err(found);
    }
    let approved = Taxonomy {
        status: TaxonomyStatus::Approved,
        approved: Some(Approved {
            by: by.trim().to_owned(),
            at: at.to_owned(),
        }),
        ..draft.clone()
    };
    parse_yaml(&approved.to_yaml())?;
    Ok(approved)
}

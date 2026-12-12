//! The curation file: which endpoints the rules would generate that are left out (`deny`), which are
//! generated with a different name, parameters, page size or key, or admitted although a rule would
//! skip them (`allow`), and which are read incrementally (`incremental`). Every entry must still match
//! the document, so the lists can only hold entries that do something.
use serde::Deserialize;
use std::collections::BTreeMap;

/// The page size a generated stream asks for when the document names no smaller maximum.
pub const DEFAULT_PAGE_SIZE: u64 = 100;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Curation {
    /// The prefix every generated path starts with, and that a stream name leaves out
    /// (`/garden/v1/`).
    pub path_prefix: String,
    /// The page size of a stream whose document names no smaller maximum.
    #[serde(default = "default_page_size")]
    pub default_page_size: u64,
    #[serde(default)]
    pub deny: Vec<DenyRule>,
    #[serde(default)]
    pub allow: Vec<AllowRule>,
    #[serde(default)]
    pub incremental: Vec<IncrementalRule>,
}

fn default_page_size() -> u64 {
    DEFAULT_PAGE_SIZE
}

/// One left-out endpoint or family. Exactly one of `path`, `prefix` and `suffix` is set.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DenyRule {
    #[serde(default)]
    pub path: Option<String>,
    #[serde(default)]
    pub prefix: Option<String>,
    #[serde(default)]
    pub suffix: Option<String>,
    pub reason: String,
}

impl DenyRule {
    /// Whether the rule names `path`.
    #[must_use]
    pub fn matches(&self, path: &str) -> bool {
        self.path.as_deref().is_some_and(|exact| exact == path)
            || self.prefix.as_deref().is_some_and(|p| path.starts_with(p))
            || self.suffix.as_deref().is_some_and(|s| path.ends_with(s))
    }

    /// The rule as written, for messages.
    #[must_use]
    pub fn label(&self) -> String {
        match (&self.path, &self.prefix, &self.suffix) {
            (Some(path), None, None) => format!("path {path}"),
            (None, Some(prefix), None) => format!("prefix {prefix}"),
            (None, None, Some(suffix)) => format!("suffix {suffix}"),
            _ => "an entry with not exactly one of path, prefix and suffix".to_owned(),
        }
    }

    fn well_formed(&self) -> bool {
        [&self.path, &self.prefix, &self.suffix]
            .iter()
            .filter(|field| field.is_some())
            .count()
            == 1
            && !self.reason.trim().is_empty()
    }
}

/// One endpoint generated with overrides, or admitted although a rule would skip it.
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AllowRule {
    pub path: String,
    /// The stream name, instead of the one made from the path.
    #[serde(default)]
    pub name: Option<String>,
    /// Query parameters every request sends (for example `include` and `stage`).
    #[serde(default)]
    pub request_parameters: BTreeMap<String, String>,
    /// The page size, instead of the one read from the document.
    #[serde(default)]
    pub page_size: Option<u64>,
    /// The primary key, instead of `id` when the records have one.
    #[serde(default)]
    pub primary_key: Option<Vec<String>>,
    /// Admit an endpoint that answers one object (one record per run).
    #[serde(default)]
    pub single: bool,
    /// Why the entry exists.
    pub reason: String,
}

/// How a generated stream reads only what changed since the last run.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum IncrementalMode {
    /// The server filters by the time field: the request sends `<field>=greaterthan:<window start>`.
    Filter,
    /// The server lists the newest first by the time field (`sortBy`, descending): the client stops
    /// paging at the first page that ends before the window.
    DataFeed,
}

/// One endpoint read incrementally. The document is checked for the time field, and for the sort
/// the data feed asks for; a filter is proven by the live probes recorded beside the manifest.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IncrementalRule {
    pub path: String,
    /// The record field the cursor reads, and the field the server filters or sorts by.
    pub cursor_field: String,
    pub mode: IncrementalMode,
    /// Why the endpoint reads incrementally, and what the probes showed.
    pub reason: String,
}

impl Curation {
    /// The incremental entry for `path`.
    #[must_use]
    pub fn incremental_for(&self, path: &str) -> Option<&IncrementalRule> {
        self.incremental.iter().find(|rule| rule.path == path)
    }

    /// Read the curation file.
    ///
    /// # Errors
    /// The file is not YAML of this shape, or an entry is malformed.
    pub fn parse(text: &str) -> Result<Self, Vec<String>> {
        let curation: Self =
            serde_saphyr::from_str(text).map_err(|error| vec![error.to_string()])?;
        let mut errors = Vec::new();
        if !curation.path_prefix.starts_with('/') || !curation.path_prefix.ends_with('/') {
            errors.push("path_prefix must start and end with '/'".to_owned());
        }
        if curation.default_page_size == 0 {
            errors.push("default_page_size must be at least 1".to_owned());
        }
        for rule in &curation.deny {
            if !rule.well_formed() {
                errors.push(format!(
                    "deny: {} needs exactly one of path, prefix and suffix, and a reason",
                    rule.label()
                ));
            }
        }
        let mut seen = std::collections::BTreeSet::new();
        for rule in &curation.allow {
            if !seen.insert(rule.path.as_str()) {
                errors.push(format!("allow: {} is listed twice", rule.path));
            }
            if rule.reason.trim().is_empty() {
                errors.push(format!("allow: {} needs a reason", rule.path));
            }
            if rule.page_size == Some(0) {
                errors.push(format!("allow: {} page_size must be at least 1", rule.path));
            }
            if rule.primary_key.as_ref().is_some_and(Vec::is_empty) {
                errors.push(format!(
                    "allow: {} primary_key must not be empty",
                    rule.path
                ));
            }
        }
        let mut incremental_paths = std::collections::BTreeSet::new();
        for rule in &curation.incremental {
            if !incremental_paths.insert(rule.path.as_str()) {
                errors.push(format!("incremental: {} is listed twice", rule.path));
            }
            if rule.cursor_field.trim().is_empty()
                || rule.cursor_field.contains(char::is_whitespace)
            {
                errors.push(format!("incremental: {} needs a cursor_field", rule.path));
            }
            if rule.reason.trim().is_empty() {
                errors.push(format!("incremental: {} needs a reason", rule.path));
            }
        }
        if errors.is_empty() {
            Ok(curation)
        } else {
            Err(errors)
        }
    }

    /// The allow entry for `path`.
    #[must_use]
    pub fn allowed(&self, path: &str) -> Option<&AllowRule> {
        self.allow.iter().find(|rule| rule.path == path)
    }

    /// The first deny entry that names `path`.
    #[must_use]
    pub fn denied(&self, path: &str) -> Option<&DenyRule> {
        self.deny.iter().find(|rule| rule.matches(path))
    }
}

#[cfg(test)]
#[path = "../tests/unit/curation/tests.rs"]
mod tests;

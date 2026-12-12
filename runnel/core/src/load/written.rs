//! Where a diagnostic of the merged values belongs in the documents as they were written.
//!
//! The loader merges the Source's `config`, `secrets`, `budget_group` and `network` into the
//! connection value, and what each item of the Connection's `streams` says about how it is written
//! into the destination value, under `stream_schemas` and `stream_overrides` keyed by stream name.
//! The checks that follow report against those merged values. This step names the document the
//! author wrote and the path inside it, so no diagnostic of a load carries a merged name.
use super::*;
use crate::documents::pointer_segment;

/// The stream names of a Connection document, in the order of its `streams` list.
pub(super) struct Written {
    streams: Vec<String>,
    /// For a Connection with blocks: the names written under `destination.secrets`. `None` for the
    /// three-document form, where each document keeps the fields it was written with.
    destination_secrets: Option<Vec<String>>,
}

impl Written {
    pub(super) fn of(connection: &Value) -> Self {
        let streams = connection
            .get("streams")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .map(|stream| {
                let name = match stream {
                    Value::String(name) => name.as_str(),
                    other => other.get("name").and_then(Value::as_str).unwrap_or(""),
                };
                pointer_segment(name)
            })
            .collect();
        Self {
            streams,
            destination_secrets: None,
        }
    }

    /// The same, for a Connection with blocks, which writes `secrets` under `destination`.
    pub(super) fn with_blocks(mut self, destination_secrets: Vec<String>) -> Self {
        self.destination_secrets = Some(destination_secrets);
        self
    }

    /// `failure` with every diagnostic of a merged value moved to the document it was written in.
    pub(super) fn locate(&self, mut failure: ValidationFailure) -> ValidationFailure {
        for diagnostic in &mut failure.0 {
            self.locate_one(diagnostic);
        }
        failure
    }

    fn locate_one(&self, diagnostic: &mut Diagnostic) {
        if self.destination_secrets.is_some() {
            self.locate_in_blocks(diagnostic);
            return;
        }
        let first = diagnostic
            .path
            .strip_prefix('/')
            .map_or("", |rest| rest.split('/').next().unwrap_or(""));
        match (diagnostic.document, first) {
            ("connection", "config" | "secrets" | "budget_group" | "network") => {
                diagnostic.document = "source";
            }
            ("destination", "stream_schemas") => {
                diagnostic.document = "connection";
                diagnostic.path = self.stream_path(&diagnostic.path, "/stream_schemas", "/schema");
            }
            ("destination", "stream_overrides") => {
                diagnostic.document = "connection";
                diagnostic.path = self.stream_path(&diagnostic.path, "/stream_overrides", "");
            }
            _ => {}
        }
    }

    /// A Connection with blocks is one document: a value of the source moves under `/source`, a value
    /// of the destination under `/destination/config` or `/destination/secrets`, and a field the
    /// Connection owns stays where it is written, under `/output` or in its item of `streams`.
    fn locate_in_blocks(&self, diagnostic: &mut Diagnostic) {
        let first = diagnostic
            .path
            .strip_prefix('/')
            .map_or("", |rest| rest.split('/').next().unwrap_or(""));
        match (diagnostic.document, first) {
            ("connection", "config" | "secrets" | "budget_group" | "network")
            | ("source", "config" | "secrets") => {
                // The manifest checks of the source report a value of `config` or `secrets` in
                // the source's own terms; the value is written in the Connection's source block.
                diagnostic.document = "connection";
                diagnostic.path = format!("/source{}", diagnostic.path);
            }
            ("destination", "stream_schemas") => {
                diagnostic.document = "connection";
                diagnostic.path = self.stream_path(&diagnostic.path, "/stream_schemas", "/schema");
            }
            ("destination", "stream_overrides") => {
                diagnostic.document = "connection";
                diagnostic.path = self.stream_path(&diagnostic.path, "/stream_overrides", "");
            }
            ("destination", "") => {
                diagnostic.document = "connection";
                diagnostic.path = "/destination".to_owned();
            }
            ("destination", "type") => {
                diagnostic.document = "connection";
                diagnostic.path = "/destination/manifest".to_owned();
            }
            ("destination", field) if crate::documents::OUTPUT_FIELDS.contains(&field) => {
                diagnostic.document = "connection";
                diagnostic.path = format!("/output{}", diagnostic.path);
            }
            ("destination", field) => {
                let secret = self
                    .destination_secrets
                    .iter()
                    .flatten()
                    .any(|name| crate::documents::pointer_segment(name) == field);
                diagnostic.document = "connection";
                diagnostic.path = format!(
                    "/destination/{}{}",
                    if secret { "secrets" } else { "config" },
                    diagnostic.path
                );
            }
            _ => {}
        }
    }

    /// `/<merged>/<name>/<rest>` as `/streams/<index><field>/<rest>`, or `/streams` when the path
    /// names no stream of the list.
    fn stream_path(&self, path: &str, merged: &str, field: &str) -> String {
        let rest = path
            .strip_prefix(merged)
            .and_then(|rest| rest.strip_prefix('/'));
        let Some(rest) = rest else {
            return "/streams".to_owned();
        };
        let (name, below) = match rest.split_once('/') {
            Some((name, below)) => (name, format!("/{below}")),
            None => (rest, String::new()),
        };
        match self.streams.iter().position(|stream| stream == name) {
            Some(index) => format!("/streams/{index}{field}{below}"),
            None => "/streams".to_owned(),
        }
    }
}

#[cfg(test)]
#[path = "../../tests/unit/load/written/tests.rs"]
mod tests;

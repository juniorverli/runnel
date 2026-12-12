//! The raw folders of a loaded connection (see `crate::raw_names`): its raw path and each selected
//! stream's raw name, read from its documents.
use crate::ValidatedConfiguration;
use crate::raw_names::{raw_name_of, raw_path_of, stream_entry};
use serde_json::Value;
use std::collections::BTreeMap;

impl ValidatedConfiguration {
    /// The folder below `raw/` this connection publishes under.
    pub fn raw_path(&self) -> String {
        let destination = crate::destinations::destination_document(&self.destination_bytes)
            .unwrap_or(Value::Null);
        raw_path_of(&destination, &self.connection_id)
    }

    /// Each selected stream's raw name, by stream key.
    pub fn raw_names(&self) -> BTreeMap<String, String> {
        self.raw_names_where(|_| true)
            .into_iter()
            .map(|(_, key, dir)| (key, dir))
            .collect()
    }

    /// Each selected stream's `(source_index, stream_key, raw_name)`, ordered by stream key.
    pub fn selected_raw_streams(&self) -> Vec<(usize, String, String)> {
        self.raw_names_where(|_| true)
    }

    /// The raw name of each selected stream whose connection entry declares a `files` block, by
    /// stream key: the folders below `raw/<raw_path>/_files/` this connection lands files in.
    pub fn file_raw_names(&self) -> BTreeMap<String, String> {
        self.raw_names_where(|entry| {
            entry.is_some_and(|entry| entry.get(crate::files::FILES_FIELD).is_some())
        })
        .into_iter()
        .map(|(_, key, dir)| (key, dir))
        .collect()
    }

    fn raw_names_where(
        &self,
        keep: impl Fn(Option<&Value>) -> bool,
    ) -> Vec<(usize, String, String)> {
        // The bytes are the document as read: YAML in the three-document form, so a JSON-only
        // parse would see no stream entry and with it no `files` block and no custom raw name.
        let connection = crate::document::parse_document(
            &self.connection_bytes,
            "connection",
            std::path::Path::new("connection"),
        )
        .unwrap_or(Value::Null);
        let discovered = self.plan.discover_streams_by_index();
        let mut streams = self
            .plan
            .selected_stream_descriptors()
            .into_iter()
            .filter_map(|stream| {
                let found = discovered.get(&stream.source_index)?;
                let entry = stream_entry(&connection, found.namespace.as_deref(), &found.name);
                keep(entry).then(|| {
                    (
                        stream.source_index,
                        stream.stream_key,
                        raw_name_of(entry, found.namespace.as_deref(), &found.name),
                    )
                })
            })
            .collect::<Vec<_>>();
        streams.sort_by(|a, b| a.1.cmp(&b.1));
        streams
    }
}

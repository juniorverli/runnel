//! Write the selected streams as manifest YAML and splice them into a manifest between its markers.
//!
//! Each stream is a definition named `<name>_stream` that references one of the shared retrievers
//! the manifest writes by hand, so the generated text holds only what differs per endpoint: the
//! path, the name, the key, the parameters and a page size the endpoint caps lower. The list of
//! streams references each definition.
use crate::curation::IncrementalMode;
use crate::select::{DESCENDING, Incremental, Paging, Shape, Stream};
use std::collections::BTreeMap;
use std::fmt::Write as _;

/// The lookback an incremental stream reads again from its cursor: a record changed inside it is
/// read twice, and the consumer keeps one row per `id`.
pub const INCREMENTAL_LOOKBACK: &str = "P1D";
/// The first moment an incremental stream reads when its cursor is new. It is the start of time, so
/// the first run reads every record, however long ago it changed; a `modified_since_start` config
/// key sets a later one.
pub const INCREMENTAL_START: &str =
    "{{ config.get('modified_since_start') or '1970-01-01T00:00:00Z' }}";

/// The markers around the generated definitions, inside `definitions:`.
pub const DEFINITIONS_BEGIN: &str = "  # BEGIN GENERATED STREAM DEFINITIONS";
pub const DEFINITIONS_END: &str = "  # END GENERATED STREAM DEFINITIONS";
/// The markers around the generated entries of `streams:`.
pub const STREAMS_BEGIN: &str = "  # BEGIN GENERATED STREAM LIST";
pub const STREAMS_END: &str = "  # END GENERATED STREAM LIST";

/// The shared retriever a stream references, by paging, shape and page-size parameter.
#[must_use]
pub fn retriever(stream: &Stream) -> &'static str {
    match (
        stream.paging,
        stream.shape,
        stream.page_size_parameter.as_deref(),
    ) {
        (Paging::PageCount, _, _) => "page_count_retriever",
        (Paging::PageIncrement, _, _) => "page_increment_retriever",
        (Paging::NextUri, _, Some("limit")) => "next_uri_limit_retriever",
        (Paging::NextUri, _, Some(_)) => "next_uri_retriever",
        (Paging::NextUri, _, None) => "next_uri_unsized_retriever",
        (Paging::None, Shape::Entities, _) => "entities_retriever",
        (Paging::None, Shape::Array, _) => "array_retriever",
        (Paging::None, Shape::Single, _) => "object_retriever",
    }
}

/// The shared paginator and strategy a page-size override replaces, by retriever.
fn paginator(retriever: &str) -> Option<(&'static str, &'static str)> {
    match retriever {
        "page_count_retriever" => Some(("page_count_paginator", "page_count_strategy")),
        "page_increment_retriever" => Some(("page_increment_paginator", "page_increment_strategy")),
        "next_uri_retriever" => Some(("next_uri_paginator", "next_uri_strategy")),
        "next_uri_limit_retriever" => Some(("next_uri_limit_paginator", "next_uri_strategy")),
        _ => None,
    }
}

/// A YAML double-quoted scalar.
fn quoted(text: &str) -> String {
    let mut out = String::with_capacity(text.len() + 2);
    out.push('"');
    for character in text.chars() {
        match character {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\t' => out.push_str("\\t"),
            other if other.is_control() => {
                let _ = write!(out, "\\u{:04x}", u32::from(other));
            }
            other => out.push(other),
        }
    }
    out.push('"');
    out
}

/// A plain scalar when it is a safe word, else quoted.
fn scalar(text: &str) -> String {
    let plain = !text.is_empty()
        && text
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '/' | '.' | '-'))
        && text
            .chars()
            .next()
            .is_some_and(|c| c.is_ascii_alphabetic() || c == '/')
        && !matches!(
            text.to_ascii_lowercase().as_str(),
            "true" | "false" | "yes" | "no" | "on" | "off" | "null" | "y" | "n"
        );
    if plain { text.to_owned() } else { quoted(text) }
}

/// The query parameters an incremental read adds to the stream's own. A filter sends the time field
/// as `greaterthan:` the window start; a data feed sorts by the field, newest first.
fn incremental_parameters(incremental: &Incremental) -> Vec<(String, String)> {
    match incremental.mode {
        IncrementalMode::Filter => vec![(
            incremental.cursor_field.clone(),
            "greaterthan:{{ stream_interval.start_time }}".to_owned(),
        )],
        IncrementalMode::DataFeed => vec![
            ("sortBy".to_owned(), incremental.cursor_field.clone()),
            ("sortOrder".to_owned(), DESCENDING.to_owned()),
        ],
    }
}

/// The cursor of an incremental stream: the record's time field, read from the window start and
/// lookback. A data feed also stops paging at the first page older than the window.
fn incremental_sync(incremental: &Incremental, out: &mut String) {
    out.push_str("    incremental_sync:\n");
    out.push_str("      type: DatetimeBasedCursor\n");
    let _ = writeln!(
        out,
        "      cursor_field: {}",
        scalar(&incremental.cursor_field)
    );
    out.push_str("      datetime_format: \"%Y-%m-%dT%H:%M:%S.%_msZ\"\n");
    out.push_str("      cursor_datetime_formats:\n");
    out.push_str("        - \"%Y-%m-%dT%H:%M:%S.%_msZ\"\n");
    out.push_str("        - \"%Y-%m-%dT%H:%M:%SZ\"\n");
    out.push_str("      start_datetime:\n");
    out.push_str("        type: MinMaxDatetime\n");
    let _ = writeln!(out, "        datetime: \"{INCREMENTAL_START}\"");
    out.push_str("        datetime_format: \"%Y-%m-%dT%H:%M:%SZ\"\n");
    let _ = writeln!(out, "      lookback_window: {INCREMENTAL_LOOKBACK}");
    if incremental.mode == IncrementalMode::DataFeed {
        out.push_str("      is_data_feed: true\n");
    }
}

/// One stream definition, indented for `definitions:`.
fn definition(stream: &Stream, out: &mut String) {
    let retriever = retriever(stream);
    let _ = writeln!(out, "  {}_stream:", stream.name);
    out.push_str("    type: DeclarativeStream\n");
    let _ = writeln!(out, "    name: {}", scalar(&stream.name));
    if !stream.primary_key.is_empty() {
        let keys: Vec<String> = stream.primary_key.iter().map(|key| scalar(key)).collect();
        let _ = writeln!(out, "    primary_key: [{}]", keys.join(", "));
    }
    if let Some(incremental) = &stream.incremental {
        incremental_sync(incremental, out);
    }
    out.push_str("    retriever:\n");
    let _ = writeln!(out, "      $ref: \"#/definitions/{retriever}\"");
    out.push_str("      requester:\n");
    out.push_str("        $ref: \"#/definitions/base_requester\"\n");
    let _ = writeln!(out, "        path: {}", scalar(&stream.path));
    let mut parameters: BTreeMap<String, String> = stream.request_parameters.clone();
    if let Some(incremental) = &stream.incremental {
        parameters.extend(incremental_parameters(incremental));
    }
    if !parameters.is_empty() {
        out.push_str("        request_parameters:\n");
        for (name, value) in &parameters {
            let _ = writeln!(out, "          {}: {}", scalar(name), quoted(value));
        }
    }
    if let (Some(size), Some((paginator, strategy))) =
        (stream.page_size_override, paginator(retriever))
    {
        out.push_str("      paginator:\n");
        let _ = writeln!(out, "        $ref: \"#/definitions/{paginator}\"");
        out.push_str("        pagination_strategy:\n");
        let _ = writeln!(out, "          $ref: \"#/definitions/{strategy}\"");
        let _ = writeln!(out, "          page_size: {size}");
    }
    out.push_str("    schema_loader:\n");
    let loader = if stream.primary_key == ["id"] {
        "id_schema_loader"
    } else {
        "open_schema_loader"
    };
    let _ = writeln!(out, "      $ref: \"#/definitions/{loader}\"");
}

/// The generated definitions block, with its markers. `provenance` is one comment line.
#[must_use]
pub fn definitions_block(streams: &[Stream], provenance: &str) -> String {
    let mut out = String::new();
    out.push_str(DEFINITIONS_BEGIN);
    out.push('\n');
    let _ = writeln!(out, "  # {provenance}");
    for stream in streams {
        definition(stream, &mut out);
    }
    out.push_str(DEFINITIONS_END);
    out
}

/// The generated stream list block, with its markers.
#[must_use]
pub fn streams_block(streams: &[Stream]) -> String {
    let mut out = String::new();
    out.push_str(STREAMS_BEGIN);
    out.push('\n');
    for stream in streams {
        let _ = writeln!(out, "  - \"#/definitions/{}_stream\"", stream.name);
    }
    out.push_str(STREAMS_END);
    out
}

/// Replace the text from the line `begin` through the line `end` with `block`.
fn replace_between(text: &str, begin: &str, end: &str, block: &str) -> Result<String, String> {
    let start =
        find_line(text, begin).ok_or_else(|| format!("the manifest has no line `{begin}`"))?;
    let stop = find_line(&text[start..], end)
        .map(|offset| start + offset + end.len())
        .ok_or_else(|| format!("the manifest has no line `{end}` after `{begin}`"))?;
    if find_line(&text[stop..], begin).is_some() {
        return Err(format!("the manifest has `{begin}` twice"));
    }
    Ok(format!("{}{}{}", &text[..start], block, &text[stop..]))
}

/// The byte offset of a line equal to `line`.
fn find_line(text: &str, line: &str) -> Option<usize> {
    let mut offset = 0;
    for candidate in text.split_inclusive('\n') {
        if candidate.trim_end_matches(['\n', '\r']) == line {
            return Some(offset);
        }
        offset += candidate.len();
    }
    None
}

/// The manifest with both generated blocks replaced.
///
/// # Errors
/// A marker is missing or repeated.
pub fn splice(manifest: &str, streams: &[Stream], provenance: &str) -> Result<String, String> {
    let text = replace_between(
        manifest,
        DEFINITIONS_BEGIN,
        DEFINITIONS_END,
        &definitions_block(streams, provenance),
    )?;
    replace_between(&text, STREAMS_BEGIN, STREAMS_END, &streams_block(streams))
}

#[cfg(test)]
#[path = "../tests/unit/emit/tests.rs"]
mod tests;

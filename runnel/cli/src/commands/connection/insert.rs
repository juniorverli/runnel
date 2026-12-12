//! The textual insertion of a stage into a Connection file.
//!
//! `connection add` never reformats the file: it inserts the stage's lines, at the end of the file
//! when the tool's key is absent, or after the last line of the key's block when the key holds
//! other stages. Comments, order and every other byte stay. A tool key written in flow style cannot
//! be extended line by line, so it is refused.

/// Why a stage could not be inserted.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct Refused {
    pub(super) code: &'static str,
    pub(super) message: &'static str,
}

const FLOW_STYLE: Refused = Refused {
    code: "RNL-CONNECTION-ADD-FLOW-STYLE",
    message: "The file writes this tool's stages in flow style, which `connection add` does not extend: add the stage by hand, or write the stages as a block.",
};

const STEP: &str = "  ";

/// `text` with the stage `id`, whose keys and compact JSON values are `fields`, inserted under the
/// key `tool`.
pub(super) fn insert_stage(
    text: &str,
    tool: &str,
    id: &str,
    fields: &[(String, String)],
) -> Result<String, Refused> {
    if text.trim_start().starts_with('{') {
        return Err(FLOW_STYLE);
    }
    let newline = if text.contains("\r\n") { "\r\n" } else { "\n" };
    let lines: Vec<&str> = text.split_inclusive('\n').collect();
    let key = format!("{tool}:");
    let at = lines.iter().position(|line| line.starts_with(&key));
    let Some(at) = at else {
        let mut out = text.to_owned();
        if !out.is_empty() && !out.ends_with('\n') {
            out.push_str(newline);
        }
        out.push_str(&format!("{tool}:{newline}"));
        for line in stage_lines(STEP, id, fields) {
            out.push_str(&line);
            out.push_str(newline);
        }
        return Ok(out);
    };
    let rest = lines[at][key.len()..].trim();
    if !(rest.is_empty() || rest.starts_with('#')) {
        return Err(FLOW_STYLE);
    }
    // The block runs while lines are indented, blank or comments; it ends at the next line that
    // starts a key. Its last line is the last indented one that holds something.
    let mut last = at;
    let mut indent: Option<String> = None;
    for (index, line) in lines.iter().enumerate().skip(at + 1) {
        let content = line.trim_end_matches(['\r', '\n']);
        if content.trim().is_empty() || content.trim_start().starts_with('#') {
            continue;
        }
        if !content.starts_with([' ', '\t']) {
            break;
        }
        indent.get_or_insert_with(|| {
            content
                .chars()
                .take_while(|c| *c == ' ' || *c == '\t')
                .collect()
        });
        last = index;
    }
    let indent = indent.unwrap_or_else(|| STEP.to_owned());
    // The block nests one level; the stage's own keys one level more, by the file's own step.
    let mut out = String::with_capacity(text.len() + 256);
    for (index, line) in lines.iter().enumerate() {
        out.push_str(line);
        if index == last {
            if !line.ends_with('\n') {
                out.push_str(newline);
            }
            for added in stage_lines(&indent, id, fields) {
                out.push_str(&added);
                out.push_str(newline);
            }
        }
    }
    Ok(out)
}

/// The lines of the stage: its id at `indent`, and each field one `indent` deeper.
fn stage_lines(indent: &str, id: &str, fields: &[(String, String)]) -> Vec<String> {
    let mut lines = vec![format!("{indent}{id}:")];
    lines.extend(
        fields
            .iter()
            .map(|(key, value)| format!("{indent}{indent}{key}: {value}")),
    );
    lines
}

#[cfg(test)]
#[path = "../../../tests/unit/commands/connection/insert/tests.rs"]
mod tests;

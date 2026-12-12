//! `{% if %}` and `{% set %}` blocks of a request template, whitespace control, and how a
//! template renders its parts.
use super::{Context, Expr, Page, Part, Result, Template, invalid, scalar, truthy};
use serde_json::Value;
use std::cell::RefCell;

thread_local! {
    /// The `{% set name = expression %}` variables of the template being parsed.
    static VARIABLES: RefCell<Vec<(String, Expr)>> = const { RefCell::new(Vec::new()) };
}

/// The expression a `{% set %}` name stands for while a template is parsed.
pub(super) fn variable(name: &str) -> Option<Expr> {
    VARIABLES.with(|variables| {
        variables
            .borrow()
            .iter()
            .rev()
            .find(|(known, _)| known == name)
            .map(|(_, expression)| expression.clone())
    })
}

const RESERVED: &[&str] = &[
    "config",
    "stream_partition",
    "stream_slice",
    "stream_interval",
    "stream_state",
    "today_utc",
    "now_utc",
    "true",
    "false",
    "none",
    "True",
    "False",
    "None",
    "not",
    "and",
    "or",
    "if",
    "else",
    "in",
    "is",
];

/// Jinja's `{%-`, `-%}`, `{{-` and `-}}`: the whitespace beside the marker is dropped.
pub(super) fn strip_whitespace_control(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut rest = s;
    while !rest.is_empty() {
        if let Some(tail) = rest
            .strip_prefix("{%-")
            .map(|t| ("{%", t))
            .or_else(|| rest.strip_prefix("{{-").map(|t| ("{{", t)))
        {
            out.truncate(out.trim_end().len());
            out.push_str(tail.0);
            rest = tail.1;
        } else if let Some(tail) = rest
            .strip_prefix("-%}")
            .map(|t| ("%}", t))
            .or_else(|| rest.strip_prefix("-}}").map(|t| ("}}", t)))
        {
            out.push_str(tail.0);
            rest = tail.1.trim_start();
        } else {
            let c = rest.chars().next().unwrap_or_default();
            out.push(c);
            rest = &rest[c.len_utf8()..];
        }
    }
    out
}

impl Template {
    /// Text with `{% if %}` blocks: `{% if c %}a{% else %}b{% endif %}` or without the `else`,
    /// each block holding text and `{{ }}` expressions and no other block. The condition is
    /// an expression of the request grammar.
    pub(super) fn parse_blocks(s: &str) -> Result<Self> {
        // A render evaluates every condition: the count is bounded.
        if s.matches("{%").count() > 32 {
            return Err(invalid());
        }
        VARIABLES.with(|variables| variables.borrow_mut().clear());
        let parsed = Self::parse_block_parts(s);
        VARIABLES.with(|variables| variables.borrow_mut().clear());
        parsed
    }

    fn parse_block_parts(s: &str) -> Result<Self> {
        // The first `{% tag %}`: the text before it, the trimmed tag, and the text after.
        fn tag(s: &str) -> Result<(&str, &str, &str)> {
            let (before, after) = s.split_once("{%").ok_or_else(invalid)?;
            let (tag, rest) = after.split_once("%}").ok_or_else(invalid)?;
            Ok((before, tag.trim(), rest))
        }
        let mut parts = Vec::new();
        let mut rest = s;
        while rest.contains("{%") {
            let (before, opening, after) = tag(rest)?;
            parts.extend(Self::parse_text(before, false, false)?.0);
            // `{% set name = expression %}`: a pure expression, so it stands in where read.
            if let Some(definition) = opening.strip_prefix("set ") {
                let (name, expression) = definition.split_once('=').ok_or_else(invalid)?;
                let name = name.trim();
                let plain = name.starts_with(|c: char| c.is_ascii_alphabetic() || c == '_')
                    && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_');
                if !plain || RESERVED.contains(&name) {
                    return Err(invalid());
                }
                let value = Expr::parse_depth(expression.trim(), 0, false)?;
                VARIABLES.with(|variables| variables.borrow_mut().push((name.to_owned(), value)));
                rest = after;
                continue;
            }
            let condition = opening
                .strip_prefix("if ")
                .map(str::trim)
                .filter(|c| !c.is_empty())
                .ok_or_else(invalid)?;
            let condition = Expr::parse_depth(condition, 0, false)?;
            let (then, closing, after) = tag(after)?;
            let (otherwise, after) = match closing {
                "endif" => ("", after),
                "else" => {
                    let (otherwise, closing, after) = tag(after)?;
                    if closing != "endif" {
                        return Err(invalid());
                    }
                    (otherwise, after)
                }
                _ => return Err(invalid()),
            };
            parts.push(Part::If(
                condition,
                Self::parse_text(then, false, false)?.0,
                Self::parse_text(otherwise, false, false)?.0,
            ));
            rest = after;
        }
        parts.extend(Self::parse_text(rest, false, false)?.0);
        Ok(Self(parts))
    }
}

/// Append what `parts` render to `out`; a block renders the branch its condition selects.
pub(super) fn render_parts(
    parts: &[Part],
    ctx: &Context<'_>,
    page: Option<&Page<'_>>,
    out: &mut String,
    undefined_is_empty: bool,
) -> Result<()> {
    for part in parts {
        match part {
            Part::Text(text) => out.push_str(text),
            // A request option reads an absent key as the CDK does: undefined, an empty text.
            Part::Expression(e) => match e.eval(ctx, page)? {
                // A slice key the stream does not hold is undefined in the CDK, which renders it empty
                // in a path as anywhere else.
                Value::Null
                    if undefined_is_empty
                        || matches!(e, Expr::Partition(_) | Expr::Interval(_)) => {}
                value => out.push_str(&scalar(&value)?),
            },
            Part::Engine(engine) => out.push_str(&engine.render(ctx, page)?),
            Part::If(condition, then, otherwise) => {
                let branch = if truthy(&condition.eval(ctx, page)?) {
                    then
                } else {
                    otherwise
                };
                render_parts(branch, ctx, page, out, undefined_is_empty)?;
            }
        }
        if out.len() > 16_384 {
            return Err(invalid());
        }
    }
    Ok(())
}

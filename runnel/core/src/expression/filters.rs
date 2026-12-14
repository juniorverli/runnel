//! A bounded set of Jinja forms the real manifests write: `~` concatenation, the filters
//! `trim`, `length`, `string`, `lower`, `upper`, `first`, `last`, `base64encode` and `join`,
//! `.split('sep')`, a list of expressions, and the `is string` test. Every argument is a
//! literal, every chain and list is bounded, and every operand stays an ordinary expression, so
//! the config reads inside still count for each secret check.
use super::{Context, Expr, Page, Result, invalid, quoted, scalar, top_level_keyword};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use serde_json::Value;

const MAX_LIST_ITEMS: usize = 8;
const MAX_FILTERS: usize = 6;
const MAX_ARGUMENT_BYTES: usize = 16;
const MAX_PIECES: usize = 1024;
const MAX_JSON_BYTES: usize = 64 * 1024;
const MAX_TEXT_BYTES: usize = 16_384;

/// The `is <type>` tests, as Jinja has them: a boolean is a number but not an integer.
/// `mapping` is an object only; `sequence` is an array, a string or an object, as Jinja's is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum TypeTest {
    String,
    Integer,
    Number,
    Boolean,
    Mapping,
    Sequence,
}

impl TypeTest {
    pub(super) fn parse(name: &str) -> Option<Self> {
        match name {
            "string" => Some(Self::String),
            "integer" => Some(Self::Integer),
            "number" => Some(Self::Number),
            "boolean" => Some(Self::Boolean),
            "mapping" => Some(Self::Mapping),
            "sequence" => Some(Self::Sequence),
            _ => None,
        }
    }

    fn holds(self, value: &Value) -> bool {
        match self {
            Self::String => value.is_string(),
            Self::Boolean => value.is_boolean(),
            Self::Integer => value.as_i64().is_some() || value.as_u64().is_some(),
            Self::Number => value.is_boolean() || value.is_number(),
            Self::Mapping => value.is_object(),
            Self::Sequence => value.is_array() || value.is_string() || value.is_object(),
        }
    }
}

/// The text tests of a string method whose argument is an expression: `.startswith(x)` and
/// `.endswith(x)`. Both sides must be text.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum TextTest {
    StartsWith,
    EndsWith,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Filter {
    Base64Encode,
    Trim(Option<String>),
    Length,
    Str,
    Lower,
    Upper,
    First,
    Last,
    /// `.startswith('x')` and `.endswith('x')`: a test on text, never on another type.
    StartsWith(String),
    EndsWith(String),
    /// `.replace('old', 'new')`: every occurrence of a non-empty `old`.
    Replace(String, String),
    /// `| int` and `| float` with no argument: Python's `int(value)` in base 10 and `float(value)`.
    Int,
    Float,
    /// `| regex_search('<pattern>')`: the first group of the first match, or ''. The pattern is
    /// compiled when the template parses, and again at each evaluation.
    RegexSearch(String),
    /// The list of `'<sep>'.join(<list>)`: every item must be text, as the engine's `join`
    /// method requires.
    TextItems,
}

/// The Python string methods read as filters, with the arguments each takes. `strip`, `lower`
/// and `upper` take none.
const STRING_METHODS: [&str; 6] = [
    ".startswith(",
    ".endswith(",
    ".replace(",
    ".strip(",
    ".lower(",
    ".upper(",
];

/// The last occurrence of `keyword` outside quotes, parentheses and brackets.
fn last_top_level(text: &str, keyword: &str) -> Option<usize> {
    let bytes = text.as_bytes();
    let (mut depth, mut quote, mut escaped) = (0usize, None, false);
    let mut found = None;
    let mut i = 0;
    while i + keyword.len() <= bytes.len() {
        let byte = bytes[i];
        if let Some(q) = quote {
            if escaped {
                escaped = false;
            } else if byte == b'\\' {
                escaped = true;
            } else if byte == q {
                quote = None;
            }
        } else if matches!(byte, b'\'' | b'"') {
            quote = Some(byte);
        } else if matches!(byte, b'(' | b'[') {
            depth += 1;
        } else if matches!(byte, b')' | b']') {
            depth = depth.saturating_sub(1);
        } else if depth == 0 && bytes[i..].starts_with(keyword.as_bytes()) {
            found = Some(i);
        }
        i += 1;
    }
    found
}

/// The comma-separated items of a list literal, outside quotes and nested groups.
fn split_items(inner: &str) -> Option<Vec<&str>> {
    let bytes = inner.as_bytes();
    let (mut depth, mut quote, mut escaped, mut start) = (0usize, None, false, 0);
    let mut items = Vec::new();
    for (i, &byte) in bytes.iter().enumerate() {
        if let Some(q) = quote {
            if escaped {
                escaped = false;
            } else if byte == b'\\' {
                escaped = true;
            } else if byte == q {
                quote = None;
            }
        } else if matches!(byte, b'\'' | b'"') {
            quote = Some(byte);
        } else if matches!(byte, b'(' | b'[') {
            depth += 1;
        } else if matches!(byte, b')' | b']') {
            depth = depth.checked_sub(1)?;
        } else if byte == b',' && depth == 0 {
            items.push(inner[start..i].trim());
            start = i + 1;
        }
    }
    if depth != 0 || quote.is_some() {
        return None;
    }
    let last = inner[start..].trim();
    if !last.is_empty() {
        items.push(last);
    }
    Some(items)
}

/// The index of the `)` that closes an opening parenthesis already consumed, outside quotes.
fn matching_paren(text: &str) -> Option<usize> {
    let (mut depth, mut quote, mut escaped) = (1usize, None, false);
    for (i, byte) in text.bytes().enumerate() {
        if let Some(q) = quote {
            if escaped {
                escaped = false;
            } else if byte == b'\\' {
                escaped = true;
            } else if byte == q {
                quote = None;
            }
        } else if matches!(byte, b'\'' | b'"') {
            quote = Some(byte);
        } else if byte == b'(' {
            depth += 1;
        } else if byte == b')' {
            depth -= 1;
            if depth == 0 {
                return Some(i);
            }
        }
    }
    None
}

/// A literal argument: quoted, short, free of control characters.
fn literal_argument(text: &str) -> Option<&str> {
    quoted(text.trim()).filter(|argument| {
        !argument.is_empty()
            && argument.len() <= MAX_ARGUMENT_BYTES
            && !argument.chars().any(char::is_control)
    })
}

/// A regular-expression literal, as the native grammar reads it: quoted, with no quote or control
/// character inside, and with only the backslash escapes Python keeps as written (`\d`, `\/`, ...).
/// Python reads `\b`, `\1` and the other escapes as characters, so a pattern with one stays with
/// the engine.
fn regex_literal(text: &str) -> Option<String> {
    let text = text.trim();
    let quote = text.chars().next().filter(|c| matches!(c, '\'' | '"'))?;
    if text.len() < 2 || !text.ends_with(quote) {
        return None;
    }
    let inner = &text[1..text.len() - 1];
    let mut chars = inner.chars();
    while let Some(c) = chars.next() {
        if c == quote || c.is_control() {
            return None;
        }
        if c == '\\' {
            match chars.next() {
                Some(next) if "dDwWsSABZ/.()[]{}*+?|^$-:#&~=!<>,@%".contains(next) => {}
                _ => return None,
            }
        }
    }
    (!inner.is_empty() && inner.len() <= 512).then(|| inner.to_owned())
}

/// `'<key>'` with a default of `[]` inside `config.get('<key>', [])`: the key of an absent list
/// that reads as an empty one.
fn config_get_empty_list(text: &str) -> Option<String> {
    let (key, default) = text
        .trim()
        .strip_prefix("config.get(")?
        .strip_suffix(')')?
        .split_once(',')?;
    let key = quoted(key.trim()).filter(|key| super::key(key))?;
    (default.trim() == "[]").then(|| key.to_owned())
}

fn build_filter(head: Box<Expr>, text: &str) -> Result<Expr> {
    let (name, argument) = match text.split_once('(') {
        Some((name, rest)) => (
            name.trim(),
            Some(rest.strip_suffix(')').ok_or_else(invalid)?),
        ),
        None => (text.trim(), None),
    };
    let literal = |argument: Option<&str>| {
        argument
            .and_then(literal_argument)
            .map(str::to_owned)
            .ok_or_else(invalid)
    };
    let filter = match (name, argument) {
        ("join", argument) => {
            // An empty separator is a plain concatenation.
            let separator = argument
                .and_then(|argument| quoted(argument.trim()))
                .filter(|separator| {
                    separator.len() <= MAX_ARGUMENT_BYTES
                        && !separator.chars().any(char::is_control)
                })
                .ok_or_else(invalid)?;
            return Ok(Expr::Join(head, separator.to_owned()));
        }
        ("trim", None) => Filter::Trim(None),
        ("trim", argument) => Filter::Trim(Some(literal(argument)?)),
        ("base64encode", None) => Filter::Base64Encode,
        ("length" | "count", None) => Filter::Length,
        ("string", None) => Filter::Str,
        ("lower", None) => Filter::Lower,
        ("upper", None) => Filter::Upper,
        ("first", None) => Filter::First,
        ("last", None) => Filter::Last,
        ("int", None) => Filter::Int,
        ("float", None) => Filter::Float,
        ("regex_search", Some(argument)) => {
            let pattern = regex_literal(argument).ok_or_else(invalid)?;
            // A pattern the regular-expression engine refuses is the engine's error to give.
            crate::pycompat::compile_pattern(&pattern).map_err(|_| invalid())?;
            Filter::RegexSearch(pattern)
        }
        _ => return Err(invalid()),
    };
    Ok(Expr::Filter(head, filter))
}

fn build_string_method(
    head: Box<Expr>,
    method: &str,
    arguments: &str,
    depth: usize,
    page: bool,
) -> Result<Expr> {
    let arguments = split_items(arguments).ok_or_else(invalid)?;
    let literal = |text: &str| {
        literal_argument(text)
            .map(str::to_owned)
            .ok_or_else(invalid)
    };
    let filter = match (method, arguments.as_slice()) {
        (".startswith(" | ".endswith(", [argument]) => {
            let test = if method == ".startswith(" {
                TextTest::StartsWith
            } else {
                TextTest::EndsWith
            };
            // A literal argument stays a filter; any other argument is an expression of its own.
            return Ok(match literal_argument(argument) {
                Some(text) => Expr::Filter(
                    head,
                    match test {
                        TextTest::StartsWith => Filter::StartsWith(text.to_owned()),
                        TextTest::EndsWith => Filter::EndsWith(text.to_owned()),
                    },
                ),
                None => Expr::TextTest(
                    head,
                    test,
                    Box::new(Expr::parse_depth(argument.trim(), depth + 1, page)?),
                ),
            });
        }
        (".replace(", [old, new]) => {
            // The replacement may be empty; the text it replaces may not.
            let new = quoted(new.trim())
                .filter(|new| new.len() <= MAX_ARGUMENT_BYTES && !new.chars().any(char::is_control))
                .ok_or_else(invalid)?;
            Filter::Replace(literal(old)?, new.to_owned())
        }
        (".strip(", []) => Filter::Trim(None),
        (".lower(", []) => Filter::Lower,
        (".upper(", []) => Filter::Upper,
        _ => return Err(invalid()),
    };
    Ok(Expr::Filter(head, filter))
}

/// Python's `str()` of a scalar, as Jinja's text filters read their input.
fn soft_str(value: Value) -> Result<String> {
    match value {
        Value::Null => Ok("None".into()),
        Value::Bool(flag) => Ok(if flag { "True" } else { "False" }.into()),
        other => scalar(&other),
    }
}

/// `'<sep>'.join(<list>)`: the text items of a list joined by a literal separator. The list is one
/// expression, or `config.get('<key>', [])`, which reads an absent key as an empty list. Any other
/// shape is `None`, and a refused one an error: both stay with the engine.
fn text_join(s: &str, depth: usize, page: bool) -> Result<Option<Expr>> {
    let Some(quote @ ('\'' | '"')) = s.chars().next() else {
        return Ok(None);
    };
    let Some(close) = s[1..].find(quote).map(|at| at + 1) else {
        return Ok(None);
    };
    let separator = &s[1..close];
    let Some(arguments) = s[close + 1..]
        .strip_prefix(".join(")
        .and_then(|rest| rest.strip_suffix(')'))
    else {
        return Ok(None);
    };
    if separator.len() > MAX_ARGUMENT_BYTES
        || separator.chars().any(|c| c.is_control() || c == '\\')
    {
        return Err(invalid());
    }
    let items = split_items(arguments).ok_or_else(invalid)?;
    let [list] = items.as_slice() else {
        return Err(invalid());
    };
    let list = match config_get_empty_list(list) {
        Some(key) => Expr::ConfigOr(key, Value::Array(Vec::new())),
        None => Expr::parse_depth(list, depth + 1, page)?,
    };
    Ok(Some(Expr::Join(
        Box::new(Expr::Filter(Box::new(list), Filter::TextItems)),
        separator.to_owned(),
    )))
}

impl Expr {
    /// `a ~ b`, `x | filter`, `x.split('sep')` and `[a, b]`, in that order of looseness.
    pub(super) fn parse_filter_chain(s: &str, depth: usize, page: bool) -> Result<Option<Self>> {
        let next = |text: &str| Self::parse_depth(text.trim(), depth + 1, page).map(Box::new);
        if let Some(at) = top_level_keyword(s, " ~ ") {
            return Ok(Some(Self::Concat(next(&s[..at])?, next(&s[at + 3..])?)));
        }
        if let Some(join) = text_join(s, depth, page)? {
            return Ok(Some(join));
        }
        if let Some(at) = last_top_level(s, " | ") {
            // A chain of at most six filters.
            if s.matches(" | ").count() > MAX_FILTERS {
                return Err(invalid());
            }
            let head = next(&s[..at])?;
            return build_filter(head, s[at + 3..].trim()).map(Some);
        }
        if s.ends_with(')')
            && let Some(at) = s.rfind(".split(")
            && let Some(separator) = literal_argument(&s[at + ".split(".len()..s.len() - 1])
        {
            return Ok(Some(Self::Split(next(&s[..at])?, separator.to_owned())));
        }
        // `<expression>.startswith('x')`, `.replace(' ', '_')`, `.lower()`: the method that ends
        // the text, applied to everything before it.
        if s.ends_with(')')
            && let Some((at, method)) = STRING_METHODS
                .iter()
                .filter_map(|method| {
                    let at = last_top_level(s, method)?;
                    // The call must close exactly at the end of the text.
                    (matching_paren(&s[at + method.len()..])? == s.len() - at - method.len() - 1)
                        .then_some((at, *method))
                })
                .max_by_key(|(at, _)| *at)
            && at > 0
        {
            let arguments = &s[at + method.len()..s.len() - 1];
            let head = next(&s[..at])?;
            return build_string_method(head, method, arguments, depth, page).map(Some);
        }
        // `<group>.get('key'[, default])` after a parenthesised or filtered value: a path with
        // `.get` segments is read as a path, anything else as this form.
        if s.ends_with(')')
            && let Some(at) = last_top_level(s, ".get(")
            && s[..at].ends_with(')')
        {
            let head_text = &s[..at];
            let arguments = &s[at + ".get(".len()..s.len() - 1];
            let (key, default) = match arguments.split_once(',') {
                None => (arguments, Value::Null),
                Some((key, default)) => (
                    key,
                    super::syntax::default_literal(default.trim()).ok_or_else(invalid)?,
                ),
            };
            if let Some(key) = literal_argument(key) {
                let head = next(head_text)?;
                // A parenthesised conditional or concatenation takes `.get` too; nothing else new does.
                let parenthesised = matches!(*head, Self::Conditional(..) | Self::Concat(..))
                    && super::syntax::outer_parens(head_text).is_some();
                // Only a computed value takes `.get`: a path read already has its own `.get`
                // segments, and a path with a scalar default may not step further.
                if !(parenthesised
                    || matches!(
                        *head,
                        Self::Filter(..) | Self::Get(..) | Self::JsonField(..)
                    ))
                {
                    return Err(invalid());
                }
                return Ok(Some(Self::Get(head, key.to_owned(), default)));
            }
        }
        // `json_loads(<expression>)['field']`
        if let Some(rest) = s.strip_prefix("json_loads(")
            && let Some(close) = matching_paren(rest)
            && let Some(field) = rest[close + 1..]
                .trim()
                .strip_prefix('[')
                .and_then(|tail| tail.strip_suffix(']'))
                .and_then(|tail| quoted(tail.trim()))
                .filter(|field| {
                    !field.is_empty()
                        && field.len() <= 64
                        && field
                            .bytes()
                            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
                })
        {
            return Ok(Some(Self::JsonField(
                next(&rest[..close])?,
                field.to_owned(),
            )));
        }
        if let Some(inner) = s.strip_prefix('[').and_then(|rest| rest.strip_suffix(']')) {
            let items = split_items(inner).ok_or_else(invalid)?;
            if items.is_empty() || items.len() > MAX_LIST_ITEMS {
                return Err(invalid());
            }
            let items = items
                .into_iter()
                .map(|item| Self::parse_depth(item, depth + 1, page))
                .collect::<Result<Vec<_>>>()?;
            // Scalars and reads only: a list inside a list is not a form real manifests use.
            if items.iter().any(|item| {
                matches!(
                    item,
                    Self::List(_) | Self::Literal(Value::Array(_) | Value::Object(_))
                )
            }) {
                return Err(invalid());
            }
            return Ok(Some(Self::List(items)));
        }
        Ok(None)
    }

    /// The evaluation of the forms above.
    pub(super) fn eval_filter_chain(
        &self,
        ctx: &Context<'_>,
        page: Option<&Page<'_>>,
    ) -> Result<Value> {
        let text = |value: Value| match value {
            Value::String(text) => Ok(text),
            // Python prints a boolean as `True` or `False`.
            Value::Bool(flag) => Ok((if flag { "True" } else { "False" }).to_owned()),
            Value::Number(_) => scalar(&value),
            _ => Err(invalid()),
        };
        Ok(match self {
            Self::Concat(left, right) => {
                let joined = text(left.eval(ctx, page)?)? + &text(right.eval(ctx, page)?)?;
                if joined.len() > MAX_TEXT_BYTES {
                    return Err(invalid());
                }
                joined.into()
            }
            Self::Split(value, separator) => {
                let pieces: Vec<Value> = text(value.eval(ctx, page)?)?
                    .split(separator.as_str())
                    .take(MAX_PIECES + 1)
                    .map(Value::from)
                    .collect();
                if pieces.len() > MAX_PIECES {
                    return Err(invalid());
                }
                Value::Array(pieces)
            }
            Self::List(items) => Value::Array(
                items
                    .iter()
                    .map(|item| item.eval(ctx, page))
                    .collect::<Result<Vec<_>>>()?,
            ),
            Self::IsType(value, test) => test.holds(&value.eval(ctx, page)?).into(),
            Self::Get(value, key, default) => match value.eval(ctx, page)? {
                Value::Object(mut object) => object.remove(key).unwrap_or_else(|| default.clone()),
                _ => return Err(invalid()),
            },
            Self::JsonField(value, field) => {
                let Value::String(text) = value.eval(ctx, page)? else {
                    return Err(invalid());
                };
                if text.len() > MAX_JSON_BYTES {
                    return Err(invalid());
                }
                // Nothing of the text or the object goes into the error.
                match crate::parse_strict_json(text.as_bytes()) {
                    Ok(Value::Object(mut object)) => object.remove(field).ok_or_else(invalid)?,
                    _ => return Err(invalid()),
                }
            }
            Self::Filter(value, filter) => {
                let value = value.eval(ctx, page)?;
                match filter {
                    Filter::Length => match &value {
                        Value::String(text) => text.chars().count().into(),
                        Value::Array(items) => items.len().into(),
                        Value::Object(object) => object.len().into(),
                        Value::Null => 0.into(),
                        _ => return Err(invalid()),
                    },
                    Filter::Str => match value {
                        Value::Null => "None".into(),
                        Value::Bool(flag) => (if flag { "True" } else { "False" }).into(),
                        // The CDK's `string` of a list or a dict is the JSON text Python writes.
                        other @ (Value::Array(_) | Value::Object(_)) => {
                            crate::pycompat::json_dumps(&other).into()
                        }
                        other => text(other)?.into(),
                    },
                    Filter::First | Filter::Last => match value {
                        Value::Array(items) => {
                            let item = if matches!(filter, Filter::First) {
                                items.first()
                            } else {
                                items.last()
                            };
                            item.cloned().unwrap_or(Value::Null)
                        }
                        Value::String(text) => {
                            let ch = if matches!(filter, Filter::First) {
                                text.chars().next()
                            } else {
                                text.chars().last()
                            };
                            ch.map_or(Value::Null, |ch| ch.to_string().into())
                        }
                        Value::Null => Value::Null,
                        _ => return Err(invalid()),
                    },
                    Filter::Base64Encode => STANDARD.encode(text(value)?.as_bytes()).into(),
                    // A Python method call on a value that is not text is an error.
                    Filter::StartsWith(prefix) => match &value {
                        Value::String(text) => text.starts_with(prefix.as_str()).into(),
                        _ => return Err(invalid()),
                    },
                    Filter::EndsWith(suffix) => match &value {
                        Value::String(text) => text.ends_with(suffix.as_str()).into(),
                        _ => return Err(invalid()),
                    },
                    Filter::Replace(old, new) => match &value {
                        Value::String(text) => {
                            let replaced = text.replace(old.as_str(), new);
                            if replaced.len() > MAX_TEXT_BYTES {
                                return Err(invalid());
                            }
                            replaced.into()
                        }
                        _ => return Err(invalid()),
                    },
                    // Jinja's `lower` and `upper` read `soft_str(value)`: `True` is `True`, so
                    // `config['flag'] | lower` is `true` (clickup).
                    Filter::Lower => soft_str(value)?.to_lowercase().into(),
                    Filter::Upper => soft_str(value)?.to_uppercase().into(),
                    Filter::Trim(None) => text(value)?.trim().to_owned().into(),
                    Filter::Trim(Some(chars)) => text(value)?
                        .trim_matches(|c| chars.contains(c))
                        .to_owned()
                        .into(),
                    Filter::Int => crate::pycompat::int_of(&value)
                        .map_err(|_| invalid())?
                        .into(),
                    Filter::Float => {
                        let float = crate::pycompat::float_of(&value).map_err(|_| invalid())?;
                        // `inf` and `nan` have no JSON number.
                        serde_json::Number::from_f64(float)
                            .map(Value::Number)
                            .ok_or_else(invalid)?
                    }
                    Filter::RegexSearch(pattern) => match &value {
                        Value::String(text) => {
                            let regex =
                                crate::pycompat::compile_pattern(pattern).map_err(|_| invalid())?;
                            regex
                                .captures(text)
                                .and_then(|captures| captures.get(1))
                                .map_or_else(String::new, |group| group.as_str().to_owned())
                                .into()
                        }
                        _ => return Err(invalid()),
                    },
                    Filter::TextItems => match value {
                        Value::Array(items) if items.iter().all(Value::is_string) => {
                            Value::Array(items)
                        }
                        _ => return Err(invalid()),
                    },
                }
            }
            _ => return Err(invalid()),
        })
    }
}

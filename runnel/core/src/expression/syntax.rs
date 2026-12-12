//! The parsing helpers of the expression grammar: quote- and parenthesis-aware scanning,
//! the comparison table, and the config/page path reader.
use super::{Context, Expr, Op, Page, PageRoot, Result, Segment, invalid, key, number, quoted};
use serde_json::{Map, Value};

pub(super) fn top_level_keyword(s: &str, keyword: &str) -> Option<usize> {
    let mut depth = 0usize;
    let mut quote = None;
    let bytes = s.as_bytes();
    let mut i = 0;
    while i + keyword.len() <= bytes.len() {
        let byte = bytes[i];
        if let Some(q) = quote {
            if byte == q {
                quote = None;
            } else if byte == b'\\' {
                i += 1;
            }
        } else if matches!(byte, b'\'' | b'"') {
            quote = Some(byte);
        } else if byte == b'(' {
            depth += 1;
        } else if byte == b')' {
            depth = depth.saturating_sub(1);
        } else if depth == 0 && bytes[i..].starts_with(keyword.as_bytes()) {
            return Some(i);
        }
        i += 1;
    }
    None
}
/// Rewrites every `(X or {})` group to `X`, innermost first, when the result is a path
/// that continues with `.` or `[` after the group. `None` when nothing was rewritten or
/// when the text is not a balanced, bounded run of such groups.
pub(super) fn without_or_empty(s: &str) -> Option<String> {
    const TAIL: &str = " or {})";
    let (mut out, mut open, mut quote, mut escaped) = (String::new(), Vec::new(), None, false);
    let mut rest = s;
    let mut groups = 0;
    while let Some(c) = rest.chars().next() {
        if let Some(q) = quote {
            if escaped {
                escaped = false;
            } else if c == '\\' {
                escaped = true;
            } else if c == q {
                quote = None;
            }
        } else if matches!(c, '\'' | '"') {
            quote = Some(c);
        } else if c == '('
            && out.is_empty() | !out.ends_with(|p: char| p.is_ascii_alphanumeric() || p == '_')
        {
            open.push(out.len());
        } else if c == '(' {
            // A call such as `.get(`: not a group, but it still nests.
            open.push(usize::MAX);
        } else if rest.starts_with(TAIL) && open.last().is_some_and(|at| *at != usize::MAX) {
            let at = open.pop()?;
            let after = &rest[TAIL.len()..];
            if !after.starts_with(['.', '[']) && !after.is_empty() && !after.starts_with([')', ' '])
            {
                return None;
            }
            out.remove(at);
            rest = after;
            groups += 1;
            if groups > 8 {
                return None;
            }
            continue;
        } else if c == ')' {
            open.pop()?;
        }
        out.push(c);
        rest = &rest[c.len_utf8()..];
    }
    (groups > 0 && open.is_empty() && quote.is_none()).then_some(out)
}
/// `(inner)` when the first parenthesis closes at the very end, quote-aware.
pub(super) fn outer_parens(s: &str) -> Option<&str> {
    let inner = s.strip_prefix('(')?.strip_suffix(')')?;
    let (mut depth, mut quote, mut escaped) = (0usize, None, false);
    for byte in inner.bytes() {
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
            depth = depth.checked_sub(1)?;
        }
    }
    (depth == 0 && quote.is_none()).then_some(inner)
}
pub(super) const COMPARISONS: [(&str, Op); 8] = [
    (" not in ", Op::NotIn),
    (" in ", Op::In),
    (" == ", Op::Eq),
    (" != ", Op::Ne),
    (" <= ", Op::Le),
    (" >= ", Op::Ge),
    (" < ", Op::Lt),
    (" > ", Op::Gt),
];
// Python dict methods shadow same-named keys in Jinja attribute access.
pub(super) const DICT_METHODS: [&str; 11] = [
    "items",
    "keys",
    "values",
    "get",
    "pop",
    "popitem",
    "update",
    "copy",
    "clear",
    "setdefault",
    "fromkeys",
];
pub(super) fn comparison(s: &str) -> bool {
    COMPARISONS
        .iter()
        .map(|(keyword, _)| *keyword)
        .chain([" is "])
        .any(|keyword| top_level_keyword(s, keyword).is_some())
}
pub(super) fn page_path(s: &str) -> Option<Expr> {
    let (root, mut rest) = [
        ("response", PageRoot::Response),
        ("headers", PageRoot::Headers),
        ("last_record", PageRoot::LastRecord),
        ("parameters", PageRoot::Parameters),
        ("record", PageRoot::Record),
        ("raw_schema", PageRoot::RawSchema),
        ("config", PageRoot::Config),
        ("stream_partition", PageRoot::Partition),
        ("stream_slice", PageRoot::Slice),
        ("stream_interval", PageRoot::Interval),
    ]
    .into_iter()
    .find_map(|(name, root)| s.strip_prefix(name).map(|rest| (root, rest)))?;
    if !rest.is_empty() && !rest.starts_with(['.', '[']) {
        return None;
    }
    let mut segments = Vec::new();
    while !rest.is_empty() {
        if let Some(tail) = rest.strip_prefix(".get(") {
            let (argument, tail) = tail.split_once(')')?;
            segments.push(match argument.split_once(',') {
                // `config.get('k')` is optional: a missing key reads `null`. It is a defaulted
                // read, so it is never a key the configuration must hold.
                None if root == PageRoot::Config => Segment::KeyOr(
                    quoted(argument.trim()).filter(|k| key(k))?.into(),
                    Value::Null,
                ),
                None => Segment::Key(quoted(argument.trim()).filter(|k| key(k))?.into()),
                Some((name, default)) => Segment::KeyOr(
                    quoted(name.trim()).filter(|k| key(k))?.into(),
                    default_literal(default.trim())?,
                ),
            });
            rest = tail;
        } else if let Some(tail) = rest.strip_prefix('.') {
            let end = tail.find(['.', '[']).unwrap_or(tail.len());
            let name = &tail[..end];
            if !name.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_')
                || !name.starts_with(|c: char| c.is_ascii_alphabetic() || c == '_')
                || DICT_METHODS.contains(&name)
            {
                return None;
            }
            segments.push(Segment::Key(name.into()));
            rest = &tail[end..];
        } else {
            let (argument, tail) = rest.strip_prefix('[')?.split_once(']')?;
            let argument = argument.trim();
            segments.push(if let Some(name) = quoted(argument) {
                if name.is_empty() || name.chars().any(char::is_control) {
                    return None;
                }
                Segment::Key(name.into())
            } else if !argument.is_empty() && argument.bytes().all(|c| c.is_ascii_digit()) {
                Segment::Index(argument.parse().ok()?)
            } else if let Some(digits) = argument.strip_prefix('-').map(str::trim)
                && !digits.is_empty()
                && digits.bytes().all(|c| c.is_ascii_digit())
            {
                Segment::FromEnd(digits.parse().ok().filter(|n| *n > 0)?)
            } else {
                return None;
            });
            rest = tail;
        }
        if segments.len() > 16 {
            return None;
        }
    }
    // `stream_slice` also carries the interval bounds, which this grammar does not read.
    if s.starts_with("stream_slice")
        && matches!(
            segments.first(),
            Some(Segment::Key(key)) if matches!(key.as_str(), "start_time" | "end_time")
        )
    {
        return None;
    }
    // An object or array default only steps toward a deeper key; it is never the value.
    if root == PageRoot::Config
        && matches!(
            segments.last(),
            Some(Segment::KeyOr(_, default)) if default.is_object() || default.is_array()
        )
    {
        return None;
    }
    // The configuration, partition and interval roots read one plain key first.
    if matches!(
        root,
        PageRoot::Config | PageRoot::Partition | PageRoot::Slice | PageRoot::Interval
    ) && match segments.first() {
        Some(Segment::FromEnd(_)) => true,
        // `config.get('k', {}).get('j')`: an object default is only a stepping stone
        // to a deeper key, so it is never read out as a value on its own.
        Some(Segment::KeyOr(_, default)) => {
            root != PageRoot::Config
                || !(default.is_null() || (default.is_object() && segments.len() >= 2))
        }
        _ => false,
    } {
        return None;
    }
    Some(Expr::Page(root, segments))
}
/// The literal a `.get(key, default)` may fall back to.
pub(super) fn default_literal(s: &str) -> Option<Value> {
    match s {
        "{}" => Some(Value::Object(serde_json::Map::new())),
        "[]" => Some(Value::Array(Vec::new())),
        // The one non-empty list default real manifests write: a list with one empty object,
        // so that a following `| first` has an item to read.
        "[{}]" => Some(Value::Array(vec![Value::Object(serde_json::Map::new())])),
        "None" | "none" => Some(Value::Null),
        "True" | "true" => Some(Value::Bool(true)),
        "False" | "false" => Some(Value::Bool(false)),
        _ => number(s).or_else(|| quoted(s).map(|text| Value::String(text.into()))),
    }
}
/// `{'type': ['null', 'string']}`: a Python dict literal of constants (strings, numbers,
/// `True`, `False`, `None`, and nested lists and dicts, to a bounded depth), which a
/// manifest writes to give a field a constant object value.
pub(super) fn dict_literal(s: &str) -> Option<Value> {
    if !s.starts_with('{') || s.len() > 2048 {
        return None;
    }
    let (value, rest) = constant(s, 0)?;
    // An empty `{}` is only ever a stepping stone (`x or {}`), never a value on its own.
    (rest.trim().is_empty() && value.as_object().is_some_and(|o| !o.is_empty())).then_some(value)
}
/// A text that is wholly a dict or list literal (`{ "a": [1] }`, `[ 'x' ]`), as Python's
/// `ast.literal_eval` reads it; the CDK hands a rendered body value through it.
pub(super) fn literal_text(s: &str) -> Option<Value> {
    // `{{ x | tojson }}` of a string renders a double-quoted JSON string, which `literal_eval`
    // reads back as the string itself.
    if s.starts_with('"')
        && let Ok(unquoted) = serde_json::from_str::<String>(s)
    {
        return Some(Value::String(unquoted));
    }
    let text = s.trim();
    if !(text.starts_with('{') || text.starts_with('[')) || text.len() > 8192 {
        return None;
    }
    let (value, rest) = constant(text, 0)?;
    rest.trim().is_empty().then_some(value)
}
/// Scalar counterpart of `literal_text`, for fields which literal-evaluate rendered text.
pub(super) fn scalar_literal_text(s: &str) -> Option<Value> {
    if s.len() > 8192 {
        return None;
    }
    let mut text = s.trim();
    let mut depth = 0;
    while let Some(inner) = outer_parens(text) {
        depth += 1;
        if depth > 8 {
            return None;
        }
        text = inner.trim();
    }
    match text {
        "None" => return Some(Value::Null),
        "True" => return Some(Value::Bool(true)),
        "False" => return Some(Value::Bool(false)),
        _ => {}
    }
    if text.starts_with('"')
        && let Ok(value) = serde_json::from_str::<String>(text)
    {
        return Some(Value::String(value));
    }
    if let Some((value, rest)) = quoted_prefix(text) {
        return rest.trim().is_empty().then(|| Value::String(value.into()));
    }
    let unsigned = text.strip_prefix(['+', '-']).unwrap_or(text);
    let has_radix_prefix = ["0x", "0X", "0o", "0O", "0b", "0B"]
        .iter()
        .any(|prefix| unsigned.starts_with(*prefix));
    // `float()` accepts spellings such as `nan` and `inf`, but literal_eval
    // does not. Only use the float parser for decimal literal syntax.
    if !has_radix_prefix && text.contains(['.', 'e', 'E']) {
        if !text
            .bytes()
            .all(|c| c.is_ascii_digit() || matches!(c, b'_' | b'+' | b'-' | b'.' | b'e' | b'E'))
        {
            return None;
        }
        let value = crate::pycompat::float_string(text)?;
        return serde_json::Number::from_f64(value).map(Value::Number);
    }
    crate::pycompat::radix_integer(text, Some(0))
        .ok()
        .flatten()
        .map(Value::from)
}
fn constant(s: &str, depth: usize) -> Option<(Value, &str)> {
    if depth > 8 {
        return None;
    }
    let s = s.trim_start();
    if let Some(mut rest) = s.strip_prefix('{') {
        let mut object = serde_json::Map::new();
        loop {
            rest = rest.trim_start();
            if let Some(tail) = rest.strip_prefix('}') {
                return Some((Value::Object(object), tail));
            }
            let (name, tail) = quoted_prefix(rest)?;
            let (value, tail) = constant(tail.trim_start().strip_prefix(':')?, depth + 1)?;
            if object.insert(name.into(), value).is_some() || object.len() > 64 {
                return None;
            }
            rest = tail.trim_start();
            if let Some(tail) = rest.strip_prefix(',') {
                rest = tail;
            } else if !rest.starts_with('}') {
                return None;
            }
        }
    }
    if let Some(mut rest) = s.strip_prefix('[') {
        let mut items = Vec::new();
        loop {
            rest = rest.trim_start();
            if let Some(tail) = rest.strip_prefix(']') {
                return Some((Value::Array(items), tail));
            }
            let (value, tail) = constant(rest, depth + 1)?;
            items.push(value);
            if items.len() > 64 {
                return None;
            }
            rest = tail.trim_start();
            if let Some(tail) = rest.strip_prefix(',') {
                rest = tail;
            } else if !rest.starts_with(']') {
                return None;
            }
        }
    }
    if let Some((text, tail)) = quoted_prefix(s) {
        return Some((Value::String(text.into()), tail));
    }
    let end = s.find([',', '}', ']']).unwrap_or(s.len());
    let value = default_literal(s[..end].trim())
        .filter(|v| !matches!(v, Value::Object(_) | Value::Array(_)))?;
    Some((value, &s[end..]))
}
/// A quoted string at the start of `s`, and the text after it.
fn quoted_prefix(s: &str) -> Option<(&str, &str)> {
    let quote = s.chars().next().filter(|c| matches!(c, '\'' | '"'))?;
    let end = s[1..].find(quote)? + 1;
    let text = &s[1..end];
    (!text.contains(['\\', '\n'])).then_some((text, &s[end + 1..]))
}
/// `['a', 'b', 1]`: a list of at most 64 scalar literals, as the right side of
/// a membership test.
pub(super) fn list_literal(s: &str) -> Option<Value> {
    let inner = s.strip_prefix('[')?.strip_suffix(']')?;
    let mut items = Vec::new();
    let mut start = 0;
    let mut quote = None;
    for (index, c) in inner.char_indices() {
        match (quote, c) {
            (None, '\'' | '"') => quote = Some(c),
            (Some(open), c) if c == open => quote = None,
            (None, ',') => {
                items.push(&inner[start..index]);
                start = index + 1;
            }
            _ => {}
        }
    }
    if quote.is_some() {
        return None;
    }
    if !inner[start..].trim().is_empty() {
        items.push(&inner[start..]);
    } else if start != 0 && !items.is_empty() {
        // A trailing comma is allowed in Python lists.
    } else if !inner.trim().is_empty() {
        return None;
    }
    if items.len() > 64 {
        return None;
    }
    items
        .into_iter()
        .map(|item| {
            default_literal(item.trim())
                .filter(|v| !matches!(v, Value::Object(_) | Value::Array(_)))
        })
        .collect::<Option<Vec<_>>>()
        .map(Value::Array)
}

impl Expr {
    /// `a == b`, `a != b`, `a in b`, ...: one comparison of two operands, of the page grammar
    /// or the request grammar alike. `'key' in config` asks whether the config holds a key.
    pub(super) fn parse_comparison(s: &str, depth: usize, page: bool) -> Result<Option<Self>> {
        let next = |s: &str| Self::parse_depth(s.trim(), depth + 1, page).map(Box::new);
        for (keyword, op) in COMPARISONS {
            if let Some(index) = top_level_keyword(s, keyword) {
                let (left, right) = (&s[..index], &s[index + keyword.len()..]);
                if comparison(left) || comparison(right) {
                    return Err(invalid());
                }
                if op == Op::In
                    && right.trim() == "config"
                    && let Some(name) = quoted(left.trim()).filter(|k| key(k))
                {
                    return Ok(Some(Self::ConfigHas(name.into())));
                }
                if !page
                    && matches!(op, Op::Eq | Op::Ne)
                    && [left, right].iter().any(|side| is_none_text(side))
                {
                    return none_comparison(left, right, op, depth).map(Some);
                }
                return Ok(Some(Self::Binary(next(left)?, op, next(right)?)));
            }
        }
        Ok(None)
    }
}

/// Whether an operand is Python's `None` (or Jinja's `none`).
fn is_none_text(s: &str) -> bool {
    matches!(s.trim(), "None" | "none")
}

/// `left == None` or `left != None` in the request grammar, where `None` is a literal only beside
/// these two operators. Jinja gives `None` for an absent key read by `config.get('k')`, so
/// `config.get('k') == None` holds for it. A bracket read of an absent key is Jinja's Undefined,
/// which is not `None`, so the native grammar takes no `None` comparison beside one: the template
/// goes to the engine, which reads it as Jinja does. Only a literal and `config.get` are
/// accepted beside `None`; every other operand is refused.
fn none_comparison(left: &str, right: &str, op: Op, depth: usize) -> Result<Expr> {
    let operand = |s: &str| -> Result<Expr> {
        if is_none_text(s) {
            Ok(Expr::Literal(Value::Null))
        } else {
            Expr::parse_depth(s.trim(), depth + 1, false)
        }
    };
    let (left, right) = (operand(left)?, operand(right)?);
    let accepted = |expr: &Expr| {
        matches!(
            expr,
            Expr::Literal(_) | Expr::OptionalConfig(_) | Expr::ConfigOr(..)
        )
    };
    if !accepted(&left) || !accepted(&right) {
        return Err(invalid());
    }
    Ok(Expr::Binary(Box::new(left), op, Box::new(right)))
}
/// The index of the `}}` that closes the expression `after` starts: the first one outside a
/// quoted string and outside a `{...}` dict literal, so `{{ {'a': {'b': 1}} }}` ends at the
/// last pair.
pub(super) fn expression_end(after: &str) -> Option<usize> {
    let mut depth = 0usize;
    let mut quote = None;
    for (index, c) in after.char_indices() {
        match (quote, c) {
            (None, '\'' | '"') => quote = Some(c),
            (Some(open), c) if c == open => quote = None,
            (None, '{') => depth += 1,
            (None, '}') if depth > 0 => depth -= 1,
            (None, '}') if after[index..].starts_with("}}") => return Some(index),
            _ => {}
        }
    }
    None
}

/// One partition field, or a dotted path into an object value (`parent_slice.doc_id`).
pub(super) fn partition_value(partition: &Map<String, Value>, key: &str) -> Option<Value> {
    let mut path = key.split('.');
    let first = partition.get(path.next()?)?;
    path.try_fold(first, |value, name| value.get(name)).cloned()
}

/// `a.b` of `stream_partition.a.b`: a path into an object partition value. The slice's own
/// `extra_fields` and `cursor_slice` have their own readers.
pub(super) fn partition_path(s: &str) -> Option<&str> {
    ["stream_partition.", "stream_slice."]
        .into_iter()
        .find_map(|prefix| s.strip_prefix(prefix))
        .filter(|rest| {
            rest.contains('.')
                && rest.split('.').all(key)
                && !rest.starts_with("extra_fields.")
                && !rest.starts_with("cursor_slice.")
        })
}

/// A page path ending in `.get('k')` with no default reads None for an absent key, and that is a
/// defined value. The path's last step is a key that always resolves, so `is defined` holds of it.
pub(super) fn get_last_step(text: &str, operand: Expr) -> Expr {
    let Expr::Page(root, mut segments) = operand else {
        return operand;
    };
    let get_key = text
        .trim()
        .strip_suffix(')')
        .and_then(|head| head.rsplit_once(".get("))
        .and_then(|(_, argument)| quoted(argument.trim()))
        .filter(|name| key(name));
    match (get_key, segments.last()) {
        (Some(name), Some(Segment::Key(last))) if last == name => {
            *segments.last_mut().unwrap() = Segment::KeyOr(name.to_owned(), Value::Null);
            Expr::Page(root, segments)
        }
        _ => Expr::Page(root, segments),
    }
}

/// What a page path reads: `None` when the path is undefined, as a key, an index or a config key
/// that is not there is, and once a step is undefined every later step is too. A `.get(key,
/// default)` step is always defined: it reads the default, or Null where the value it reads is not
/// a mapping.
pub(super) fn page_read(
    root: PageRoot,
    segments: &[Segment],
    ctx: &Context<'_>,
    page: &Page<'_>,
) -> Option<Value> {
    static NULL: Value = Value::Null;
    let (mut value, segments): (Option<&Value>, &[Segment]) = match root {
        PageRoot::Response => (Some(page.response), segments),
        PageRoot::Headers => (Some(page.headers), segments),
        PageRoot::LastRecord => (Some(page.last_record), segments),
        PageRoot::Parameters => (Some(page.parameters), segments),
        PageRoot::Record | PageRoot::RawSchema => (Some(page.record), segments),
        PageRoot::Config => match segments.first()? {
            Segment::Key(key) => (ctx.config.get(key), &segments[1..]),
            Segment::KeyOr(key, default) => {
                (Some(ctx.config.get(key).unwrap_or(default)), &segments[1..])
            }
            _ => return None,
        },
        PageRoot::Partition | PageRoot::Slice => match segments.first()? {
            Segment::Key(key) => (ctx.partition.get(key), &segments[1..]),
            _ => return None,
        },
        PageRoot::Interval => match segments.first()? {
            Segment::Key(key) => (ctx.interval.get(key), &segments[1..]),
            _ => return None,
        },
    };
    for (i, segment) in segments.iter().enumerate() {
        let headers = i == 0 && root == PageRoot::Headers;
        value = match (segment, value?) {
            (Segment::Key(k), Value::Object(o)) if headers => o.get(&k.to_ascii_lowercase()),
            (Segment::Key(k), Value::Object(o)) => o.get(k),
            (Segment::KeyOr(k, default), Value::Object(o)) => {
                let found = if headers {
                    o.get(&k.to_ascii_lowercase())
                } else {
                    o.get(k)
                };
                Some(found.unwrap_or(default))
            }
            (Segment::KeyOr(..), _) => Some(&NULL),
            (Segment::Index(n), Value::Array(a)) => a.get(*n),
            (Segment::FromEnd(n), Value::Array(a)) => {
                a.len().checked_sub(*n).and_then(|index| a.get(index))
            }
            _ => None,
        };
    }
    value.cloned()
}

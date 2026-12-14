//! Explicit expression grammar: never delegates to a scripting runtime.
use crate::execution::ExecutionError;
use chrono::{DateTime, NaiveDate, Utc};
use serde_json::{Map, Value};

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Expr {
    Literal(Value),
    Config(String),
    OptionalConfig(String),
    /// `config.get('key', default)`: the default stands in only when the key is
    /// absent. The default is a scalar literal.
    ConfigOr(String, Value),
    /// `config['a']['b']`: a walk of two to four plain keys into an object-valued field.
    /// The first key is the one every secret check looks at.
    ConfigPath(Vec<String>),
    Partition(String),
    /// `stream_slice.extra_fields.name`: a field a parent record carried into the slice,
    /// outside the partition's identity.
    SliceExtra(String),
    /// `components_values.name.id`: a value of the record a dynamic stream's component
    /// resolver read. A walk of one to four keys.
    Component(Vec<String>),
    Interval(String),
    State(String),
    Today,
    /// The full UTC timestamp, `now_utc()`.
    Now,
    IntervalPresent,
    StateEmpty,
    Format(Box<Expr>, String),
    /// `day_delta(<days>[, '<format>'])`: the run clock moved by whole days, in UTC, written with
    /// a format `datetime_format_ok` accepts. The days are an integer literal of at most 36500.
    DayDelta(i64, String),
    /// `(today_utc() - duration('P1D'))`: the clock moved by a fixed ISO-8601 duration, in
    /// microseconds (negative to go back).
    Shift(Box<Expr>, Shift),
    /// `'key' in config`: whether the config holds the key.
    ConfigHas(String),
    /// `str_to_datetime(<expression>)`: a date or datetime text read as a UTC timestamp.
    StrToDatetime(Box<Expr>),
    /// `<expression>[:n]`: the first `n` characters of a string.
    Head(Box<Expr>, usize),
    Conditional(Box<Expr>, Box<Expr>, Box<Expr>),
    // The page grammar below parses only in cursor pagination fields.
    Page(PageRoot, Vec<Segment>),
    LastPageSize,
    /// The CDK's `last_page_token_value`: the token that requested the page, null on the first.
    LastPageTokenValue,
    PageSize,
    Not(Box<Expr>),
    /// `<path>.split("sep")[n]`: the n-th piece of a string value.
    SplitAt(Box<Expr>, String, usize),
    /// `<list> | join('sep')`: the scalar items of a list value (a grouped partition) joined
    /// by a literal separator.
    Join(Box<Expr>, String),
    /// The forms of `expression/filters.rs`.
    Filter(Box<Expr>, filters::Filter),
    Concat(Box<Expr>, Box<Expr>),
    Split(Box<Expr>, String),
    List(Vec<Expr>),
    IsType(Box<Expr>, filters::TypeTest),
    /// `json_loads(<expression>)['field']`: one field of a JSON object held in a string.
    JsonField(Box<Expr>, String),
    /// `<page path> is [not] defined`: whether the path reads a value. A key or index that is not
    /// there is undefined; a null is defined. The operand is always an `Expr::Page`.
    IsDefined(Box<Expr>),
    /// `request_url`: the URL of the request that received the response. Only a response predicate
    /// may read it (`Template::parse_response_predicate`).
    RequestUrl,
    /// `<text>.startswith(<expression>)` and `.endswith(<expression>)`: a non-literal argument.
    TextTest(Box<Expr>, filters::TextTest, Box<Expr>),
    /// `<expression>.get('key'[, default])`: a key of an object value, or its default.
    Get(Box<Expr>, String, Value),
    Binary(Box<Expr>, Op, Box<Expr>),
}
/// Datetime output formats a template may request.
const APPROVED_DATETIME_FORMATS: &[&str] = &[
    "%Y-%m-%d",
    "%Y-%m-%dT%H:%M:%SZ",
    "%Y-%m-%dT%H:%M:%S.%fZ",
    "%Y-%m-%d %H:%M:%S",
    "%Y-%m-%dT%H:%M:%S",
    "%s",
    "%Y-%m",
];

/// Whether a datetime format is one a template may request: an approved one, or one the native
/// `strftime` reads the way the engine does.
pub(crate) fn datetime_format_ok(format: &str) -> bool {
    APPROVED_DATETIME_FORMATS.contains(&format) || crate::pycompat::native_format_ok(format)
}

/// The arguments of `day_delta(...)`: an integer literal of at most 36500 days (no sign but `-`),
/// then, optionally, a quoted format, positional or as `format=`. The default format is the
/// CDK's `%Y-%m-%dT%H:%M:%S.%f%z`.
fn day_delta_call(args: &str) -> Result<Expr> {
    let (days, format) = match args.split_once(',') {
        Some((days, format)) => (days, Some(format.trim())),
        None => (args, None),
    };
    let days = days.trim();
    if days.starts_with('+') {
        return Err(invalid());
    }
    let days: i64 = days.parse().map_err(|_| invalid())?;
    if days.abs() > 36_500 {
        return Err(invalid());
    }
    let format = match format {
        None => "%Y-%m-%dT%H:%M:%S.%f%z",
        Some(format) => {
            let text = match format.strip_prefix("format") {
                Some(rest) => rest
                    .trim_start()
                    .strip_prefix('=')
                    .ok_or_else(invalid)?
                    .trim(),
                None => format,
            };
            quoted(text).ok_or_else(invalid)?
        }
    };
    if !datetime_format_ok(format) {
        return Err(invalid());
    }
    Ok(Expr::DayDelta(days, format.into()))
}

/// The partition key a parent's `extra_fields` travel under. It is read by
/// `stream_slice.extra_fields.<name>` and is never part of a partition's identity.
pub(crate) const EXTRA_FIELDS: &str = "extra_fields";
/// The slice of the parent a record was read under, as the CDK carries it into the child slice.
pub(crate) const PARENT_SLICE: &str = "parent_slice";
/// The key under which a parent record carries that slice to its router; never emitted.
pub(crate) const PARENT_SLICE_TAG: &str = "__runnel_parent_slice";
/// The key a dynamic stream's resolver record travels under while a component mapping value
/// is rendered, so `components_values.<key>` reads it.
pub(crate) const COMPONENTS_VALUES: &str = "components_values";
/// The key under which the page token of the request being built travels in the partition, so a
/// request template reads it as the CDK's `next_page_token.next_page_token`; never emitted.
pub(crate) const NEXT_PAGE_TOKEN: &str = "__runnel_next_page_token";
/// The key under which a response predicate's request URL travels in the partition it is
/// evaluated with, so `Expr::RequestUrl` reads it. The partition of a predicate is otherwise empty.
pub(crate) const REQUEST_URL: &str = "__runnel_request_url";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PageRoot {
    Response,
    Headers,
    LastRecord,
    Parameters,
    Record,
    /// `raw_schema`: the schema definition a `DynamicSchemaLoader` type mapping reads. It is
    /// evaluated against the same value as `record` and is allowed in no other grammar.
    RawSchema,
    Config,
    Partition,
    /// `stream_slice`, the CDK's older name for the partition: read like `Partition`, but
    /// it is not part of the pagination grammar.
    Slice,
    Interval,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Segment {
    Key(String),
    /// `.get('key', default)`: the default stands in only when the key is absent.
    KeyOr(String, Value),
    Index(usize),
    /// `[-n]`: the n-th element from the end.
    FromEnd(usize),
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Op {
    And,
    Or,
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
    In,
    NotIn,
}
/// The response a cursor pagination expression reads. `headers` has
/// lower-case names, and `link` holds the parsed `Link` header.
pub(crate) struct Page<'a> {
    pub response: &'a Value,
    pub headers: &'a Value,
    pub last_record: &'a Value,
    pub record: &'a Value,
    pub last_page_size: usize,
    /// The token that requested this page, as it was injected (a string or a number, or for
    /// `RequestPath` the resolved URL); `None` for the first page, which had no token.
    pub last_page_token_value: Option<&'a Value>,
    pub page_size: Option<usize>,
    pub parameters: &'a Value,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Template(Vec<Part>);
#[derive(Clone, Debug, PartialEq, Eq)]
enum Part {
    Text(String),
    Expression(Expr),
    /// `{% if condition %}then{% else %}otherwise{% endif %}`: one level, request-side only.
    If(Expr, Vec<Part>, Vec<Part>),
    /// The whole template, for one the grammar above does not recognise: the engine reads it, and
    /// only when every `config` key it reads can be named.
    Engine(EnginePart),
}
pub(crate) struct Context<'a> {
    pub config: &'a Map<String, Value>,
    pub partition: &'a Map<String, Value>,
    pub interval: &'a Map<String, Value>,
    pub state: &'a Map<String, Value>,
    pub now: DateTime<Utc>,
}
type Result<T> = std::result::Result<T, ExecutionError>;
fn invalid() -> ExecutionError {
    ExecutionError::Template
}
fn key(s: &str) -> bool {
    !s.is_empty()
        && s.bytes()
            .all(|c| c.is_ascii_alphanumeric() || c == b'_' || c == b'-')
}
fn quoted(s: &str) -> Option<&str> {
    let q = s.chars().next()?;
    if !matches!(q, '\'' | '"') || s.len() < 2 || !s.ends_with(q) {
        return None;
    }
    let inner = &s[1..s.len() - 1];
    (!inner.contains([q, '\\'])).then_some(inner)
}
mod blocks;
mod clock;
mod contexts;
mod engine_part;
mod filters;
mod numbers;
mod reads;
pub(crate) use numbers::decimal_number_is_integer;
use numbers::{DecimalNumber, number};
pub(crate) use reads::SecretReads;
#[cfg(test)]
#[path = "../tests/unit/expression/fixed_read_tests.rs"]
mod fixed_read_tests;
#[cfg(test)]
#[path = "../tests/unit/expression/native_parity_tests.rs"]
mod native_parity_tests;
#[cfg(test)]
#[path = "../tests/unit/expression/property_tests.rs"]
mod property_tests;
#[cfg(test)]
#[path = "../tests/unit/expression/repo_manifest_tests.rs"]
mod repo_manifest_tests;
mod syntax;

use crate::template_engine::Profile;
use blocks::render_parts;
pub(crate) use clock::{Shift, parse_datetime};
use engine_part::EnginePart;
use syntax::DICT_METHODS;
use syntax::{
    comparison, default_literal, dict_literal, expression_end, get_last_step, list_literal,
    outer_parens, page_path, page_read, top_level_keyword, without_or_empty,
};
fn equal(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Number(left), Value::Number(right)) => {
            DecimalNumber::parse(left).compare(&DecimalNumber::parse(right))
                == std::cmp::Ordering::Equal
        }
        _ => a == b,
    }
}
fn order(a: &Value, b: &Value) -> Result<std::cmp::Ordering> {
    match (a, b) {
        (Value::Number(x), Value::Number(y)) => {
            Some(DecimalNumber::parse(x).compare(&DecimalNumber::parse(y)))
        }
        (Value::String(x), Value::String(y)) => Some(x.cmp(y)),
        _ => None,
    }
    .ok_or(ExecutionError::Response)
}
fn contains(haystack: &Value, needle: &Value) -> Result<bool> {
    match (haystack, needle) {
        // A missing container holds nothing.
        (Value::Null, _) => Ok(false),
        (Value::String(h), Value::String(n)) => Ok(h.contains(n.as_str())),
        (Value::Array(items), _) => Ok(items.iter().any(|item| equal(item, needle))),
        (Value::Object(o), Value::String(k)) => Ok(o.contains_key(k)),
        _ => Err(ExecutionError::Response),
    }
}
impl Expr {
    fn parse_page(s: &str, depth: usize) -> Result<Option<Self>> {
        let next = |s: &str| Self::parse_depth(s.trim(), depth + 1, true).map(Box::new);
        if let Some(comparison) = Self::parse_comparison(s, depth, true)? {
            return Ok(Some(comparison));
        }
        if let Some(index) = top_level_keyword(s, " is ") {
            let left = &s[..index];
            let (op, test) = match s[index + 4..].trim().strip_prefix("not ") {
                Some(test) => (Op::Ne, test.trim()),
                None => (Op::Eq, s[index + 4..].trim()),
            };
            if test == "defined" {
                let operand = next(left)?;
                if !matches!(*operand, Self::Page(..)) {
                    return Err(invalid());
                }
                let defined = Self::IsDefined(Box::new(get_last_step(left, *operand)));
                return Ok(Some(if op == Op::Ne {
                    Self::Not(Box::new(defined))
                } else {
                    defined
                }));
            }
            if let Some(kind) = filters::TypeTest::parse(test) {
                let type_test = Self::IsType(next(left)?, kind);
                return Ok(Some(if op == Op::Ne {
                    Self::Not(Box::new(type_test))
                } else {
                    type_test
                }));
            }
            let value = match test {
                "none" | "None" => Value::Null,
                "true" | "True" => true.into(),
                "false" | "False" => false.into(),
                _ => return Err(invalid()),
            };
            if comparison(left) {
                return Err(invalid());
            }
            return Ok(Some(Self::Binary(
                next(left)?,
                op,
                Box::new(Self::Literal(value)),
            )));
        }
        // `(config.get('k') or {}).get('j')` reads the same path as `config.get('k').get('j')`:
        // a missing or empty `k` has nothing under `j` either way. Groups may nest.
        if s.starts_with('(')
            && let Some(path) = without_or_empty(s)
            && let Some(path @ Self::Page(..)) = page_path(&path)
        {
            return Ok(Some(path));
        }
        if let Some(split) = s.rfind(".split(") {
            let head = s[..split].trim_end();
            let tail = &s[split + ".split(".len()..];
            if let Some((separator, index)) = tail.split_once(")[")
                && let Some(index) = index.strip_suffix(']')
                && let Some(separator) = quoted(separator.trim())
                && !separator.is_empty()
                && !separator.chars().any(char::is_control)
                && !index.is_empty()
                && index.bytes().all(|c| c.is_ascii_digit())
                && let Some(path @ Self::Page(..)) = page_path(head)
            {
                return Ok(Some(Self::SplitAt(
                    Box::new(path),
                    separator.into(),
                    index.parse().map_err(|_| invalid())?,
                )));
            }
        }
        Ok(match s {
            "last_page_size" => Some(Self::LastPageSize),
            "last_page_token_value" => Some(Self::LastPageTokenValue),
            "page_size" => Some(Self::PageSize),
            "request_url" => Some(Self::RequestUrl),
            "none" | "None" => Some(Self::Literal(Value::Null)),
            _ => number(s)
                .or_else(|| list_literal(s))
                .or_else(|| dict_literal(s))
                .map(Self::Literal)
                .or_else(|| page_path(s)),
        })
    }
    fn parse_depth(s: &str, depth: usize, page: bool) -> Result<Self> {
        if depth > if page { 16 } else { 8 } || s.len() > 4096 {
            return Err(invalid());
        }
        if s == "not stream_state" {
            return Ok(Self::StateEmpty);
        }
        if s == "[]" {
            return Ok(Self::Literal(Value::Array(Vec::new())));
        }
        let next = |s: &str| Self::parse_depth(s.trim(), depth + 1, page).map(Box::new);
        // A conditional binds loosest: `a if b and c else d` tests `b and c`.
        if let Some(index) = top_level_keyword(s, " if ") {
            let yes = &s[..index];
            let rest = &s[index + 4..];
            let else_index = top_level_keyword(rest, " else ").ok_or_else(invalid)?;
            let condition = &rest[..else_index];
            let no = &rest[else_index + 6..];
            if top_level_keyword(no, " if ").is_some() {
                return Err(invalid());
            }
            return Ok(Self::Conditional(
                Box::new(Self::parse_depth(condition.trim(), depth + 1, page)?),
                Box::new(Self::parse_depth(yes.trim(), depth + 1, page)?),
                Box::new(Self::parse_depth(no.trim(), depth + 1, page)?),
            ));
        }
        for (keyword, op) in [(" or ", Op::Or), (" and ", Op::And)] {
            if let Some(index) = top_level_keyword(s, keyword) {
                let (left, right) = (&s[..index], &s[index + keyword.len()..]);
                return Ok(Self::Binary(next(left)?, op, next(right)?));
            }
        }
        if let Some(rest) = s.strip_prefix("not ") {
            return Ok(Self::Not(next(rest)?));
        }
        if let Some(inner) = outer_parens(s) {
            return Self::parse_depth(inner.trim(), depth + 1, page);
        }
        if !page && let Some(comparison) = Self::parse_comparison(s, depth, false)? {
            return Ok(comparison);
        }
        if page && let Some(expr) = Self::parse_page(s, depth)? {
            return Ok(expr);
        }
        if let Some(expr) = Self::parse_filter_chain(s, depth, page)? {
            return Ok(expr);
        }
        if let Some(expr) = Self::parse_shift(s, depth, page)? {
            return Ok(expr);
        }
        if let Some(expr) = Self::parse_date_forms(s, depth, page)? {
            return Ok(expr);
        }
        if s == "today_utc()" {
            return Ok(Self::Today);
        }
        if s == "now_utc()" {
            return Ok(Self::Now);
        }
        if let Some(args) = s
            .strip_prefix("day_delta(")
            .and_then(|s| s.strip_suffix(')'))
        {
            return day_delta_call(args);
        }
        // `now_utc().strftime('<format>')`, limited to the approved formats.
        if let Some(format) = s
            .strip_prefix("now_utc().strftime(")
            .and_then(|s| s.strip_suffix(')'))
            .and_then(|s| quoted(s.trim()))
        {
            if !datetime_format_ok(format) {
                return Err(invalid());
            }
            return Ok(Self::Format(Box::new(Self::Now), format.into()));
        }
        if s == "stream_interval" {
            return Ok(Self::IntervalPresent);
        }
        if let Some(number) = number(s) {
            return Ok(Self::Literal(number));
        }
        if let Some(args) = s
            .strip_prefix("format_datetime(")
            .and_then(|s| s.strip_suffix(')'))
        {
            let (value, format) = args.rsplit_once(',').ok_or_else(invalid)?;
            let format = quoted(format.trim()).ok_or_else(invalid)?;
            if !datetime_format_ok(format) {
                return Err(invalid());
            }
            return Ok(Self::Format(
                Box::new(Self::parse_depth(value.trim(), depth + 1, page)?),
                format.into(),
            ));
        }
        if let Some((name, default)) = s
            .strip_prefix("config.get(")
            .and_then(|s| s.strip_suffix(')'))
            .and_then(|inner| inner.split_once(','))
            && let Some(name) = quoted(name.trim()).filter(|k| key(k))
            && let Some(default) = default_literal(default.trim())
                .filter(|default| !default.is_object() && !default.is_array())
        {
            return Ok(Self::ConfigOr(name.into(), default));
        }
        if (s.starts_with("config[") || s.starts_with("config."))
            && let Some(Self::Page(PageRoot::Config, segments)) = page_path(s)
            && (2..=4).contains(&segments.len())
            && let Some(keys) = segments
                .iter()
                .map(|segment| match segment {
                    Segment::Key(key) | Segment::KeyOr(key, Value::Null) => Some(key.clone()),
                    _ => None,
                })
                .collect::<Option<Vec<_>>>()
        {
            return Ok(Self::ConfigPath(keys));
        }
        for (prefix, suffix, constructor) in [
            ("config[", "]", Self::Config as fn(String) -> Self),
            ("config.get(", ")", Self::OptionalConfig),
            ("stream_state[", "]", Self::State),
            // `stream_slice` is the CDK's older name for the partition.
            ("stream_partition[", "]", Self::Partition),
            ("stream_slice[", "]", Self::slice_key),
        ] {
            if let Some(k) = s
                .strip_prefix(prefix)
                .and_then(|s| s.strip_suffix(suffix))
                .and_then(quoted)
                .filter(|s| key(s))
            {
                return Ok(constructor(k.into()));
            }
        }
        // A field of an object partition value (`stream_partition.parent.project_id`) or of the
        // parent's own partition (`stream_partition.parent_slice.doc_id`).
        if let Some(path) = syntax::partition_path(s) {
            return Ok(Self::Partition(path.into()));
        }
        for (prefix, constructor) in [
            ("stream_partition.", Self::Partition as fn(String) -> Self),
            ("stream_interval.", Self::Interval),
        ] {
            if let Some(k) = s.strip_prefix(prefix).filter(|s| key(s)) {
                if prefix == "stream_interval." && !matches!(k, "start_time" | "end_time") {
                    return Err(invalid());
                }
                return Ok(constructor(k.into()));
            }
        }
        if let Some(mut rest) = s.strip_prefix("components_values") {
            let mut path = Vec::new();
            while !rest.is_empty() {
                let (name, tail) = if let Some(tail) = rest.strip_prefix('.') {
                    let end = tail.find(['.', '[']).unwrap_or(tail.len());
                    // The attribute form is a Jinja identifier; `['a-b']` reads any other key.
                    (
                        Some(&tail[..end]).filter(|name| {
                            key(name)
                                && !name.contains('-')
                                && !name.starts_with(|c: char| c.is_ascii_digit())
                        }),
                        &tail[end..],
                    )
                } else if let Some(tail) = rest.strip_prefix('[') {
                    let (inner, tail) = tail.split_once(']').ok_or_else(invalid)?;
                    (quoted(inner.trim()).filter(|name| key(name)), tail)
                } else {
                    return Err(invalid());
                };
                path.push(name.ok_or_else(invalid)?.to_owned());
                rest = tail;
            }
            return if (1..=4).contains(&path.len()) {
                Ok(Self::Component(path))
            } else {
                Err(invalid())
            };
        }
        // `stream_slice.extra_fields.name` or `stream_slice.extra_fields['a.b']`: the field is
        // named by its path in the parent record, joined with dots.
        if let Some(rest) = s.strip_prefix("stream_slice.extra_fields") {
            let name = rest
                .strip_prefix('.')
                .filter(|name| key(name))
                .or_else(|| {
                    rest.strip_prefix('[')
                        .and_then(|rest| rest.strip_suffix(']'))
                        .and_then(|rest| quoted(rest.trim()))
                        .filter(|name| {
                            !name.is_empty()
                                && name.len() <= 128
                                && !name.chars().any(char::is_control)
                        })
                })
                .ok_or_else(invalid)?;
            return Ok(Self::SliceExtra(name.into()));
        }
        // `stream_slice.<key>` is a partition key, or the interval bound when it
        // names `start_time` or `end_time`.
        if let Some(k) = s.strip_prefix("stream_slice.").filter(|s| key(s)) {
            return Ok(if matches!(k, "start_time" | "end_time") {
                Self::Interval(k.into())
            } else {
                Self::Partition(k.into())
            });
        }
        // `config.name`: Jinja's attribute form of `config['name']`.
        if let Some(name) = s.strip_prefix("config.").filter(|name| {
            key(name)
                && !name.starts_with("__")
                && !DICT_METHODS.contains(name)
                && !name.contains('-')
                && !name.starts_with(|c: char| c.is_ascii_digit())
        }) {
            return Ok(Self::Config(name.into()));
        }
        if let Some(expression) = blocks::variable(s) {
            return Ok(expression);
        }
        if let Some(literal) = quoted(s) {
            return Ok(Self::Literal(literal.into()));
        }
        if matches!(s, "true" | "True") {
            return Ok(Self::Literal(true.into()));
        }
        if matches!(s, "false" | "False") {
            return Ok(Self::Literal(false.into()));
        }
        Err(invalid())
    }
    fn eval(&self, ctx: &Context<'_>, page: Option<&Page<'_>>) -> Result<Value> {
        Ok(match self {
            Self::Literal(v) => v.clone(),
            Self::Config(k) | Self::OptionalConfig(k) => {
                ctx.config.get(k).cloned().unwrap_or(Value::Null)
            }
            Self::ConfigOr(k, default) => ctx.config.get(k).unwrap_or(default).clone(),
            Self::ConfigPath(keys) => {
                let mut value = keys.first().and_then(|key| ctx.config.get(key));
                for key in keys.iter().skip(1) {
                    value = value.and_then(|value| value.as_object()?.get(key));
                }
                value.cloned().unwrap_or(Value::Null)
            }
            // A key the slice does not hold reads as nothing, as an undefined name does in the CDK.
            Self::Partition(k) => syntax::partition_value(ctx.partition, k).unwrap_or(Value::Null),
            Self::SliceExtra(k) => ctx
                .partition
                .get(EXTRA_FIELDS)
                .and_then(|extras| extras.get(k))
                .cloned()
                .ok_or_else(invalid)?,
            Self::Component(path) => {
                let mut value = ctx.partition.get(COMPONENTS_VALUES);
                for key in path {
                    value = value.and_then(|value| value.get(key));
                }
                value.cloned().ok_or_else(invalid)?
            }
            Self::Interval(k) => ctx.interval.get(k).cloned().ok_or_else(invalid)?,
            Self::State(k) => ctx.state.get(k).cloned().unwrap_or(Value::Null),
            Self::Today => ctx.now.format("%Y-%m-%d").to_string().into(),
            // A datetime renders as Python's `str(datetime)`, as the CDK writes it.
            Self::Now => crate::pycompat::datetime_text(&ctx.now.fixed_offset()).into(),
            Self::DayDelta(days, format) => {
                let moved = ctx
                    .now
                    .checked_add_signed(chrono::Duration::days(*days))
                    .ok_or_else(invalid)?;
                crate::pycompat::strftime(&moved.fixed_offset(), format)
                    .map_err(|_| invalid())?
                    .into()
            }
            Self::IntervalPresent => (!ctx.interval.is_empty()).into(),
            Self::StateEmpty => ctx.state.is_empty().into(),
            Self::ConfigHas(key) => ctx.config.contains_key(key).into(),
            Self::StrToDatetime(e) => {
                let text = scalar(&e.eval(ctx, page)?)?;
                // `isoparse` reads eight digits as a date and has no epoch reading.
                let date = if text.bytes().all(|b| b.is_ascii_digit()) {
                    NaiveDate::parse_from_str(&text, "%Y%m%d")
                        .ok()
                        .filter(|_| text.len() == 8)
                        .and_then(|d| d.and_hms_opt(0, 0, 0))
                        .map(|d| d.and_utc())
                        .ok_or_else(invalid)?
                } else {
                    parse_datetime(&text)?
                };
                crate::pycompat::datetime_text(&date.fixed_offset()).into()
            }
            Self::Head(e, count) => match e.eval(ctx, page)? {
                Value::String(text) => text.chars().take(*count).collect::<String>().into(),
                _ => return Err(invalid()),
            },
            Self::Shift(e, shift) => {
                let date = shift
                    .apply(parse_datetime(&scalar(&e.eval(ctx, page)?)?)?)
                    .ok_or_else(invalid)?;
                // A date moved by a duration is still a date (Python's `date - timedelta`),
                // and a datetime still a datetime.
                if matches!(e.as_ref(), Self::Today) {
                    date.format("%Y-%m-%d").to_string().into()
                } else {
                    crate::pycompat::datetime_text(&date.fixed_offset()).into()
                }
            }
            Self::Format(e, fmt) => {
                let value = e.eval(ctx, page)?;
                let date = parse_datetime(&scalar(&value)?)?;
                // `%f` is six digits of microseconds, as the engine writes it.
                crate::pycompat::strftime(&date.fixed_offset(), fmt)
                    .map_err(|_| invalid())?
                    .into()
            }
            Self::Conditional(c, y, n) => {
                if truthy(&c.eval(ctx, page)?) {
                    y.eval(ctx, page)?
                } else {
                    n.eval(ctx, page)?
                }
            }
            Self::Page(root, segments) => {
                let page = page.ok_or_else(invalid)?;
                page_read(*root, segments, ctx, page).unwrap_or(Value::Null)
            }
            Self::IsDefined(operand) => match operand.as_ref() {
                Self::Page(root, segments) => {
                    let page = page.ok_or_else(invalid)?;
                    page_read(*root, segments, ctx, page).is_some().into()
                }
                _ => return Err(invalid()),
            },
            Self::RequestUrl => ctx
                .partition
                .get(REQUEST_URL)
                .cloned()
                .ok_or_else(invalid)?,
            Self::TextTest(value, test, argument) => {
                match (value.eval(ctx, page)?, argument.eval(ctx, page)?) {
                    (Value::String(text), Value::String(affix)) => match test {
                        filters::TextTest::StartsWith => text.starts_with(affix.as_str()),
                        filters::TextTest::EndsWith => text.ends_with(affix.as_str()),
                    }
                    .into(),
                    _ => return Err(invalid()),
                }
            }
            Self::LastPageSize => page.ok_or_else(invalid)?.last_page_size.into(),
            Self::LastPageTokenValue => page
                .ok_or_else(invalid)?
                .last_page_token_value
                .cloned()
                .unwrap_or(Value::Null),
            Self::PageSize => page
                .and_then(|page| page.page_size)
                .ok_or_else(invalid)?
                .into(),
            Self::Concat(..)
            | Self::Split(..)
            | Self::List(..)
            | Self::IsType(..)
            | Self::JsonField(..)
            | Self::Get(..)
            | Self::Filter(..) => self.eval_filter_chain(ctx, page)?,
            Self::Not(e) => (!truthy(&e.eval(ctx, page)?)).into(),
            Self::Join(e, separator) => {
                let Value::Array(items) = e.eval(ctx, page)? else {
                    return Err(invalid());
                };
                items
                    .iter()
                    .map(scalar)
                    .collect::<Result<Vec<_>>>()?
                    .join(separator)
                    .into()
            }
            Self::SplitAt(e, separator, index) => match e.eval(ctx, page)? {
                Value::String(text) => text
                    .split(separator.as_str())
                    .nth(*index)
                    .map_or(Value::Null, |piece| piece.into()),
                _ => Value::Null,
            },
            Self::Binary(a, op, b) => {
                let left = a.eval(ctx, page)?;
                match op {
                    Op::And if !truthy(&left) => left,
                    Op::Or if truthy(&left) => left,
                    Op::And | Op::Or => b.eval(ctx, page)?,
                    _ => {
                        let right = b.eval(ctx, page)?;
                        match op {
                            Op::Eq => equal(&left, &right),
                            Op::Ne => !equal(&left, &right),
                            Op::Lt => order(&left, &right)?.is_lt(),
                            Op::Le => order(&left, &right)?.is_le(),
                            Op::Gt => order(&left, &right)?.is_gt(),
                            Op::Ge => order(&left, &right)?.is_ge(),
                            Op::In => contains(&right, &left)?,
                            Op::NotIn => !contains(&right, &left)?,
                            Op::And | Op::Or => unreachable!("handled above"),
                        }
                        .into()
                    }
                }
            }
        })
    }
    /// This expression and every expression nested in it, in pre-order.
    fn walk<'a>(&'a self, out: &mut Vec<&'a Expr>) {
        out.push(self);
        match self {
            Self::Format(e, _)
            | Self::Not(e)
            | Self::SplitAt(e, _, _)
            | Self::Join(e, _)
            | Self::Shift(e, _)
            | Self::StrToDatetime(e)
            | Self::Head(e, _)
            | Self::Filter(e, _)
            | Self::JsonField(e, _)
            | Self::Get(e, _, _)
            | Self::Split(e, _)
            | Self::IsType(e, _)
            | Self::IsDefined(e) => {
                e.walk(out);
            }
            Self::Concat(a, b) | Self::TextTest(a, _, b) => {
                a.walk(out);
                b.walk(out);
            }
            Self::List(items) => {
                for item in items {
                    item.walk(out);
                }
            }
            Self::Conditional(c, y, n) => {
                c.walk(out);
                y.walk(out);
                n.walk(out);
            }
            Self::Binary(a, _, b) => {
                a.walk(out);
                b.walk(out);
            }
            _ => {}
        }
    }
}
/// The CDK's `InterpolatedBoolean`: a condition's value is false when it is one of `FALSE_VALUES`,
/// and a text the template rendered (a statement template such as amazon-ads' `{% set %}` filter
/// renders text, not a value) is read the same way.
pub(crate) fn condition_holds(v: &Value) -> bool {
    match v {
        Value::String(text) => !matches!(
            text.trim(),
            "" | "False" | "false" | "0" | "0.0" | "{}" | "[]" | "()"
        ),
        other => truthy(other),
    }
}
/// The value a rendered request body text stands for when it is a whole dict or list literal.
pub(crate) fn python_literal(text: &str) -> Option<Value> {
    syntax::literal_text(text)
}
pub(crate) fn python_scalar_literal(text: &str) -> Option<Value> {
    syntax::scalar_literal_text(text)
}
pub(crate) fn truthy(v: &Value) -> bool {
    match v {
        Value::Null => false,
        Value::Bool(b) => *b,
        Value::String(s) => !s.is_empty(),
        Value::Array(a) => !a.is_empty(),
        Value::Number(n) => !DecimalNumber::parse(n).is_zero(),
        Value::Object(o) => !o.is_empty(),
    }
}
impl Template {
    pub(crate) fn static_text(&self) -> Option<String> {
        let mut text = String::new();
        for part in &self.0 {
            match part {
                Part::Text(value) => text.push_str(value),
                Part::Expression(_) | Part::If(..) | Part::Engine(_) => return None,
            }
        }
        Some(text)
    }

    /// The dotted path of a template that is exactly one config read: `api_key`, or
    /// `credentials.client_secret` for a walk into an object field.
    pub(crate) fn sole_config_path(&self) -> Option<String> {
        match self.0.as_slice() {
            [Part::Expression(Expr::Config(k) | Expr::OptionalConfig(k))] => Some(k.clone()),
            [Part::Expression(Expr::ConfigPath(keys))] => Some(keys.join(".")),
            [Part::Engine(engine)] => engine.sole_chain_path(),
            _ => None,
        }
    }
    /// The key of a template that is exactly one config read, with or without a literal
    /// default: `config['k']`, `config.get('k')` or `config.get('k', 'default')`.
    pub(crate) fn sole_config_read(&self) -> Option<&str> {
        match self.0.as_slice() {
            [
                Part::Expression(Expr::Config(k) | Expr::OptionalConfig(k) | Expr::ConfigOr(k, _)),
            ] => Some(k),
            _ => None,
        }
    }
    pub(crate) fn sole_config_key(&self) -> Option<&str> {
        match self.0.as_slice() {
            [Part::Expression(Expr::Config(k) | Expr::OptionalConfig(k))] => Some(k),
            _ => None,
        }
    }
    pub(super) fn nodes(&self) -> Vec<&Expr> {
        fn collect<'a>(parts: &'a [Part], nodes: &mut Vec<&'a Expr>) {
            for part in parts {
                match part {
                    Part::Text(_) | Part::Engine(_) => {}
                    Part::Expression(e) => e.walk(nodes),
                    Part::If(condition, then, otherwise) => {
                        condition.walk(nodes);
                        collect(then, nodes);
                        collect(otherwise, nodes);
                    }
                }
            }
        }
        let mut nodes = Vec::new();
        collect(&self.0, &mut nodes);
        nodes
    }
    pub(crate) fn parse(s: &str) -> Result<Self> {
        Self::parse_with(s, false)
    }
    pub(crate) fn parse_record_value(s: &str) -> Result<Self> {
        let template = Self::parse_with(s, true)?;
        if !template.record_value_context_ok() {
            return Err(invalid());
        }
        Ok(template)
    }
    /// As [`Template::parse_record_value`], for an event's key and attributes: no clock and no
    /// random macro is registered, so such a template is refused and never reads a made-up time.
    #[cfg(feature = "events")]
    pub(crate) fn parse_event_value(s: &str) -> Result<Self> {
        let template = Self::parse_with_profile(s, true, Profile::Record)?;
        if !template.record_value_context_ok() {
            return Err(invalid());
        }
        Ok(template)
    }
    /// Whether the template parses a JSON text (`json_loads`): its value exists only once
    /// the real secret is resolved, so an offline check cannot render it.
    pub(crate) fn reads_json(&self) -> bool {
        self.nodes()
            .into_iter()
            .any(|e| matches!(e, Expr::JsonField(..)))
    }
    /// The config path and field of a template that is exactly `json_loads(config...)['field']`.
    pub(crate) fn sole_json_field(&self) -> Option<(String, &str)> {
        match self.0.as_slice() {
            [Part::Expression(Expr::JsonField(inner, field))] => {
                let path = match inner.as_ref() {
                    Expr::Config(key) | Expr::OptionalConfig(key) => key.clone(),
                    Expr::ConfigPath(keys) => keys.join("."),
                    _ => return None,
                };
                Some((path, field.as_str()))
            }
            _ => None,
        }
    }
    /// The engine's template, when the whole template is one.
    fn engine(&self) -> Option<&EnginePart> {
        match self.0.as_slice() {
            [Part::Engine(engine)] => Some(engine),
            _ => None,
        }
    }
    /// Whether any part of the template is evaluated by the engine.
    pub(crate) fn uses_engine(&self) -> bool {
        self.0.iter().any(|part| matches!(part, Part::Engine(_)))
    }
    /// Evaluate a template from [`Template::parse_page`] against one page.
    pub(crate) fn page_value(&self, ctx: &Context<'_>, page: &Page<'_>) -> Result<Value> {
        match self.0.as_slice() {
            [Part::Expression(e)] => e.eval(ctx, Some(page)),
            [Part::Engine(engine)] => engine.evaluate(ctx, Some(page)),
            _ if self.is_text_and_expressions() => self.render_page(ctx, page).map(Value::from),
            _ => Err(invalid()),
        }
    }
    /// Evaluate a record transformation template. A sole expression keeps its
    /// native JSON type; mixed text and expressions produce a string.
    pub(crate) fn record_value(&self, ctx: &Context<'_>, page: &Page<'_>) -> Result<Value> {
        if let [Part::Expression(expression)] = self.0.as_slice() {
            return expression.eval(ctx, Some(page));
        }
        if let [Part::Engine(engine)] = self.0.as_slice() {
            return engine.evaluate(ctx, Some(page));
        }
        let mut rendered = String::new();
        render_parts(&self.0, ctx, Some(page), &mut rendered, false)?;
        Ok(Value::String(rendered))
    }
    /// The `parameters` keys this template reads.
    pub(crate) fn parameter_keys(&self) -> Vec<String> {
        if let Some(engine) = self.engine() {
            return engine.parameter_keys().to_vec();
        }
        self.nodes()
            .into_iter()
            .filter_map(|e| match e {
                Expr::Page(PageRoot::Parameters, segments) => match segments.first() {
                    Some(Segment::Key(k) | Segment::KeyOr(k, _)) => Some(k.clone()),
                    _ => None,
                },
                _ => None,
            })
            .collect()
    }
    pub(crate) fn reads_page_size(&self) -> bool {
        self.nodes()
            .into_iter()
            .any(|e| matches!(e, Expr::PageSize))
    }
    /// Parse a GraphQL query: a `}}` outside an expression is literal text, as
    /// in Jinja, so a compact query such as `{viewer{login}}` is sent as
    /// written. Every other template keeps the strict parser.
    pub(crate) fn parse_graphql_query(s: &str) -> Result<Self> {
        // A query with statements (a provider's `{% if next_page_token %}`) is an engine
        // template; the others keep the strict reading.
        Self::parse_text(s, false, true).or_else(|error| {
            EnginePart::parse(s, false)
                .map(|part| Self(vec![Part::Engine(part)]))
                .map_err(|refusal| engine_part::refused(error, refusal))
        })
    }
    /// Whether the template reads a reserved partition key. The request's page token and URL travel
    /// under such keys, which the engine reads as undefined, so such a template is left to it.
    fn reads_reserved_key(&self) -> bool {
        self.nodes().into_iter().any(
            |expression| matches!(expression, Expr::Partition(key) if key.starts_with("__runnel_")),
        )
    }
    fn parse_with(s: &str, page: bool) -> Result<Self> {
        Self::parse_with_profile(s, page, Profile::Request)
    }
    fn parse_with_profile(s: &str, page: bool, profile: Profile) -> Result<Self> {
        // A template the grammar does not recognise goes to the engine, which keeps the secret
        // rule by naming every `config` key it reads (see `engine_part`).
        let template = match Self::parse_text(s, page, false) {
            Ok(template) if !template.reads_reserved_key() => template,
            parsed => EnginePart::parse_with(s, page, profile)
                .map(|part| Self(vec![Part::Engine(part)]))
                .map_err(|refusal| {
                    engine_part::refused(parsed.err().unwrap_or_else(invalid), refusal)
                })?,
        };
        // `request_url` is read by a response predicate alone (`parse_response_predicate`).
        if template
            .nodes()
            .into_iter()
            .any(|expression| matches!(expression, Expr::RequestUrl))
        {
            return Err(invalid());
        }
        Ok(template)
    }
    fn parse_text(s: &str, page: bool, literal_close: bool) -> Result<Self> {
        if s.len() > 16_384 || s.contains("{#") {
            return Err(invalid());
        }
        let controlled;
        let s = if !literal_close && ["{%-", "{{-", "-%}", "-}}"].iter().any(|m| s.contains(m)) {
            controlled = blocks::strip_whitespace_control(s);
            controlled.as_str()
        } else {
            s
        };
        if s.contains("{%") {
            return if page || literal_close {
                Err(invalid())
            } else {
                Self::parse_blocks(s)
            };
        }
        let mut parts = Vec::new();
        let mut rest = s;
        while let Some((prefix, after)) = rest.split_once("{{") {
            if !literal_close && prefix.contains("}}") {
                return Err(invalid());
            }
            if !prefix.is_empty() {
                parts.push(Part::Text(prefix.into()));
            }
            let end = expression_end(after).ok_or_else(invalid)?;
            let (expr, tail) = (&after[..end], &after[end + 2..]);
            parts.push(Part::Expression(Expr::parse_depth(expr.trim(), 0, page)?));
            rest = tail;
        }
        if !literal_close && rest.contains("}}") {
            return Err(invalid());
        }
        if !rest.is_empty() {
            parts.push(Part::Text(rest.into()));
        }
        Ok(Self(parts))
    }
    pub(crate) fn value(&self, ctx: &Context<'_>) -> Result<Value> {
        if let [Part::Expression(e)] = self.0.as_slice() {
            return e.eval(ctx, None);
        }
        if let [Part::Engine(engine)] = self.0.as_slice() {
            return engine.evaluate(ctx, None);
        }
        Ok(self.render(ctx)?.into())
    }
    pub(crate) fn render(&self, ctx: &Context<'_>) -> Result<String> {
        let mut out = String::new();
        render_parts(&self.0, ctx, None, &mut out, false)?;
        Ok(out)
    }
    /// As `render`, for a request parameter or header: an absent key renders as an empty text.
    pub(crate) fn render_option(&self, ctx: &Context<'_>) -> Result<String> {
        let mut out = String::new();
        render_parts(&self.0, ctx, None, &mut out, true).map(|()| out)
    }
    /// The config paths a Jinja template reads as values (see `Analysis::whole_config_reads`),
    /// or `None` for the older grammar, whose reads the first key names exactly.
    pub(crate) fn whole_config_reads(&self) -> Option<Vec<String>> {
        self.engine().map(EnginePart::whole_config_reads)
    }
    pub(crate) fn config_keys(&self) -> Vec<String> {
        if let Some(engine) = self.engine() {
            return engine.config_keys().to_vec();
        }
        self.nodes()
            .into_iter()
            .filter_map(|expression| match expression {
                Expr::Config(key)
                | Expr::OptionalConfig(key)
                | Expr::ConfigOr(key, _)
                | Expr::ConfigHas(key) => Some(key.clone()),
                Expr::ConfigPath(keys) => keys.first().cloned(),
                Expr::Page(PageRoot::Config, segments) => match segments.first() {
                    Some(Segment::Key(key) | Segment::KeyOr(key, _)) => Some(key.clone()),
                    _ => None,
                },
                _ => None,
            })
            .collect()
    }
    /// The config keys a render cannot do without. What an `{% if %}` block guards is not
    /// required: only its condition is, unless that asks `'k' in config`.
    pub(crate) fn required_config_keys(&self) -> Vec<String> {
        let mut nodes = Vec::new();
        for part in &self.0 {
            match part {
                Part::Text(_) | Part::Engine(_) => {}
                Part::Expression(e) => e.walk_required(&mut nodes),
                // A condition that asks `'k' in config` guards the reads beside it.
                Part::If(e, _, _) => {
                    let mut condition = Vec::new();
                    e.walk(&mut condition);
                    if !condition.iter().any(|n| matches!(n, Expr::ConfigHas(_))) {
                        nodes.extend(condition);
                    }
                }
            }
        }
        nodes
            .into_iter()
            .filter_map(|expression| match expression {
                Expr::Config(key) => Some(key.clone()),
                Expr::ConfigPath(keys) => keys.first().cloned(),
                Expr::Page(PageRoot::Config, segments) => match segments.first() {
                    Some(Segment::Key(key)) => Some(key.clone()),
                    _ => None,
                },
                _ => None,
            })
            .collect()
    }
}
/// A scalar as text, as the CDK's Python makes one (`str()`): a boolean is `True` or `False`,
/// as a rendered template, a request parameter or a header carries it.
pub(crate) fn scalar(v: &Value) -> Result<String> {
    match v {
        Value::String(s) => Ok(s.clone()),
        Value::Bool(flag) => Ok((if *flag { "True" } else { "False" }).to_owned()),
        Value::Number(_) => Ok(v.to_string()),
        _ => Err(invalid()),
    }
}

#[cfg(test)]
#[path = "../tests/unit/expression/tests.rs"]
mod tests;

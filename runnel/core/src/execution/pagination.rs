//! The paginator: compiled from the manifest's `paginator`, it decides which
//! request options each page carries and when the page loop stops.
//!
//! `PageIncrement` and `OffsetIncrement` count pages or records.
//! `CursorPagination` follows a token read from the decoded response, its
//! headers, or the last record, injected as a request option, a top-level
//! JSON body field, or (`RequestPath`) as the whole next-page URL. Token and
//! URL values never appear in errors: diagnostics name the failure only.
use super::compile::{fields_of, option, optional_option, string};
use super::request::OptionField;
use super::{ExecutionError, ProbeSet, Result};
use crate::expression::{Context, Page, Template, scalar, truthy};
use serde_json::{Map, Value};
use sha2::Digest;
use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone)]
pub(super) struct Pagination {
    size: Option<usize>,
    size_option: Option<OptionField>,
    strategy: Strategy,
    reduction: Option<PageSizeReduction>,
}

/// The retriever's `page_size_reduction`: how a page the API refuses as too big is asked for
/// again, smaller, at the same position. Only strategies whose position does not depend on the
/// page size can have one (see [`PageSizeReduction::compile`]).
#[derive(Clone, Debug, PartialEq)]
pub(super) struct PageSizeReduction {
    factor: f64,
    minimum: usize,
    max_attempts: u32,
    backoff: std::time::Duration,
    retries_at_minimum: u32,
    restore_after_success: bool,
}

/// What a page the API refused as too big does next.
pub(super) enum Reduction {
    /// Ask for the same position again after `wait`.
    Reissue { wait: std::time::Duration },
    /// No reduction or retry is left.
    Exhausted,
}

#[derive(Clone)]
enum Strategy {
    Increment {
        start: usize,
        offset: bool,
        first: bool,
        /// None when the manifest names no `page_token_option`: the count is never sent, so
        /// a second page would repeat the request (the cursor's `Unsent`).
        token: Option<OptionField>,
        /// A `stop_condition` that ends the pagination after the page it holds for (a total
        /// the response reports), as a cursor's does.
        stop: Option<Template>,
    },
    Cursor {
        value: Template,
        stop: Option<Template>,
        parameters: Value,
        token: TokenOption,
    },
}

/// Where a cursor token goes in the next request.
#[derive(Clone)]
enum TokenOption {
    Field(OptionField),
    /// A JSON body field: one name, or a path of names (`variables.after`).
    Body(Vec<String>, bool),
    Path,
    /// No `page_token_option`: the token is never sent, so a second page would repeat the
    /// request. Only a first page (or a stop) is possible; asking for more fails the run.
    Unsent,
}

/// Where the page loop stands within one stream partition.
#[derive(Default)]
pub(super) struct PageState {
    page: usize,
    offset: usize,
    // A string or number; for `RequestPath`, the resolved next-page URL.
    token: Option<Value>,
    // Digests of every token seen in this partition, never the tokens.
    seen: BTreeSet<[u8; 32]>,
    /// The page size after a reduction; `None` is the configured one.
    size: Option<usize>,
    /// Reductions made in a row without a page succeeding.
    reductions: u32,
    /// Times the same page was asked for again at the minimum size.
    floor_retries: u32,
    /// The last [`TRAIL_DIGESTS`] token digests in arrival order: what a saved position keeps of
    /// `seen`, so a resumed run still refuses a short token loop.
    trail: Vec<[u8; 32]>,
}

pub use super::continuation::PageSnapshot;
use super::continuation::{MAX_TOKEN_BYTES, TRAIL_DIGESTS};

impl PageState {
    /// The position after the page just read, or `None` when no token follows it.
    pub(super) fn snapshot(&self) -> Option<PageSnapshot> {
        Some(PageSnapshot {
            page: self.page,
            offset: self.offset,
            token: self.token.clone()?,
            trail: self.trail.iter().map(hex::encode).collect(),
        })
    }

    /// The state a saved position stands for.
    pub(super) fn restore(snapshot: &PageSnapshot) -> Result<Self> {
        if !snapshot.is_valid() {
            return Err(ExecutionError::SourceJobControl);
        }
        let trail = snapshot
            .trail
            .iter()
            .map(|digest| {
                let mut bytes = [0_u8; 32];
                hex::decode_to_slice(digest, &mut bytes)
                    .map(|()| bytes)
                    .map_err(|_| ExecutionError::SourceJobControl)
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(Self {
            page: snapshot.page,
            offset: snapshot.offset,
            token: Some(snapshot.token.clone()),
            seen: trail.iter().copied().collect(),
            trail,
            ..Self::default()
        })
    }
}

impl PageState {
    /// A state past the first page, for the offline request preflight.
    pub(super) fn preflight() -> Self {
        Self {
            page: 1,
            offset: 1,
            token: Some(Value::String("1".into())),
            seen: BTreeSet::new(),
            size: None,
            reductions: 0,
            floor_retries: 0,
            trail: Vec::new(),
        }
    }

    /// As `preflight`, with a token that is a number: a cursor strategy's token has the type of
    /// the value it was read from, which an offline check cannot know, so it tries both.
    pub(super) fn preflight_numeric() -> Self {
        Self {
            token: Some(Value::from(1)),
            ..Self::preflight()
        }
    }

    pub(super) fn is_followup(&self) -> bool {
        self.page > 0
    }

    pub(super) fn reset(&mut self) {
        *self = Self::default();
    }
}

/// The page just read, as cursor pagination expressions see it.
pub(super) struct PageResponse<'a> {
    pub(super) body: &'a Value,
    pub(super) headers: &'a BTreeMap<String, String>,
    pub(super) last_record: &'a Value,
    /// The records the extractor yielded (after an expander fanned the items out).
    pub(super) records: usize,
    /// The items the response held before an expander: what count-based strategies measure a
    /// page and an offset by. Equal to `records` for a stream without an expander.
    pub(super) items: usize,
    /// The stream's resolved base URL, which a `RequestPath` token joins.
    pub(super) base: &'a url::Url,
}

/// Whether a `stop_condition` result is true, with the boolean
/// falsy set: `false`, null, zero, empty values, and
/// exactly the strings `False`, `false`, `0`, `0.0`, `{}`, `[]`, `()`, and ``.
fn stop_holds(value: &Value) -> bool {
    match value {
        Value::String(s) => !matches!(
            s.as_str(),
            "False" | "false" | "0" | "0.0" | "{}" | "[]" | "()" | ""
        ),
        other => truthy(other),
    }
}

/// Compile the retriever's `paginator`, if any.
pub(super) fn compile(
    retriever: &Value,
    context: &Context<'_>,
    secrets: &super::secret_refs::SecretRefs,
) -> Result<Option<Pagination>> {
    let Some(p) = retriever.get("paginator") else {
        return Ok(None);
    };
    if p["type"] == "NoPagination" {
        fields_of(p, "NoPagination")?;
        return Ok(None);
    }
    fields_of(p, "DefaultPaginator")?;
    let s = &p["pagination_strategy"];
    let cursor = s["type"] == "CursorPagination";
    if cursor {
        fields_of(s, "CursorPagination")?;
    } else {
        fields_of(s, "PageIncrement")?;
    }
    let size = s
        .get("page_size")
        .map(|v| {
            Template::parse(&scalar(v)?)?
                .render(context)?
                .parse::<usize>()
                .ok()
                .filter(|n| *n > 0)
                .ok_or(ExecutionError::Configuration)
        })
        .transpose()?;
    // A page size is a number in a JSON body.
    // An option named by a config key nothing sets reads as undefined, the empty name: a template engine
    // would send a nameless parameter the API ignores, and Runnel sends no page size at all.
    let unnamed = p["page_size_option"]["field_name"]
        .as_str()
        .and_then(|name| crate::expression::Template::parse(name).ok())
        .is_some_and(|template| {
            template.config_only()
                && !template.config_keys().is_empty()
                && template
                    .config_keys()
                    .iter()
                    .all(|key| !context.config.contains_key(key))
                // Nothing but the read itself: no text around it that would name a parameter.
                && p["page_size_option"]["field_name"]
                    .as_str()
                    .is_some_and(|name| template.sole_config_read().is_some() && name.starts_with("{{"))
        });
    let size_option = if unnamed {
        None
    } else {
        optional_option(p, "page_size_option")?.map(|o| OptionField {
            number: !o.body.is_empty() && !o.form,
            ..o
        })
    };
    let strategy = if cursor {
        cursor_strategy(p, s, size, secrets)?
    } else {
        let token = optional_option(p, "page_token_option")?;
        // A page or an offset is a number in a JSON body.
        let token = token.map(|token| OptionField {
            number: !token.body.is_empty() && !token.form,
            ..token
        });
        let stop = count_stop(s, size, secrets)?;
        Strategy::Increment {
            start: s["start_from_page"].as_u64().unwrap_or(0) as usize,
            offset: s["type"] == "OffsetIncrement",
            first: s["inject_on_first_request"].as_bool().unwrap_or(false),
            token,
            stop,
        }
    };
    let reduction = retriever
        .get("page_size_reduction")
        .map(|policy| PageSizeReduction::compile(policy, size, size_option.is_some(), &strategy))
        .transpose()?;
    Ok(Some(Pagination {
        size,
        size_option,
        strategy,
        reduction,
    }))
}

impl PageSizeReduction {
    /// `page_size_reduction` of the `runnel/v1` manifest schema. A smaller page must leave the position
    /// where it is, so only a cursor token (which does not depend on the size) or an offset
    /// (counted in records) qualifies: `PageIncrement` would move every later page boundary and
    /// skip records, and a `RequestPath` token is a URL the API built with the old size in it.
    fn compile(
        policy: &Value,
        size: Option<usize>,
        size_sent: bool,
        strategy: &Strategy,
    ) -> Result<Self> {
        fields_of(policy, "PageSizeReduction")?;
        if policy.get("type").and_then(Value::as_str) != Some("PageSizeReduction") {
            return Err(ExecutionError::Unsupported);
        }
        let position_independent = match strategy {
            Strategy::Cursor { token, .. } => !matches!(token, TokenOption::Path),
            Strategy::Increment { offset, .. } => *offset,
        };
        let Some(size) = size.filter(|_| size_sent && position_independent) else {
            return Err(ExecutionError::Unsupported);
        };
        let number = |name: &str, default: f64| -> Result<f64> {
            match policy.get(name) {
                None => Ok(default),
                Some(value) => value
                    .as_f64()
                    .filter(|value| value.is_finite())
                    .ok_or(ExecutionError::Configuration),
            }
        };
        let count = |name: &str, default: u32, minimum: u32| -> Result<u32> {
            match policy.get(name) {
                None => Ok(default),
                Some(value) => value
                    .as_u64()
                    .and_then(|value| u32::try_from(value).ok())
                    .filter(|value| (minimum..=1_000).contains(value))
                    .ok_or(ExecutionError::Configuration),
            }
        };
        let factor = number("reduction_factor", 2.0)?;
        let minimum = usize::try_from(count("minimum_page_size", 1, 1)?)
            .map_err(|_| ExecutionError::Configuration)?;
        let backoff = number("backoff_seconds", 0.5)?;
        if factor <= 1.0 || !(0.0..=60.0).contains(&backoff) || minimum >= size {
            return Err(ExecutionError::Configuration);
        }
        if let Some(message) = policy.get("failure_message")
            && !message.as_str().is_some_and(|message| {
                message.len() <= 256 && !message.contains(['\r', '\n', '{', '}'])
            })
        {
            return Err(ExecutionError::Unsupported);
        }
        let restore_after_success = match policy.get("reset_policy").and_then(Value::as_str) {
            None | Some("NEVER") => false,
            Some("AFTER_SUCCESSFUL_PAGE") => true,
            Some(_) => return Err(ExecutionError::Unsupported),
        };
        Ok(Self {
            factor,
            minimum,
            max_attempts: count("max_attempts", 5, 1)?,
            backoff: std::time::Duration::from_secs_f64(backoff),
            retries_at_minimum: count("retries_at_minimum_page_size", 0, 0)?,
            restore_after_success,
        })
    }
}

/// The `stop_condition` of a count strategy, when it declares one: the cursor's page expression
/// grammar and checks, on the page the count was read from.
fn count_stop(
    s: &Value,
    size: Option<usize>,
    secrets: &super::secret_refs::SecretRefs,
) -> Result<Option<Template>> {
    let Some(stop) = s.get("stop_condition") else {
        return Ok(None);
    };
    let stop = stop
        .as_str()
        .ok_or(ExecutionError::Configuration)
        .and_then(Template::parse_page)?;
    if stop.config_keys().iter().any(|k| secrets.contains_key(k)) {
        return Err(ExecutionError::UnsafeRequest);
    }
    // The pagination context holds no `stream_slice`.
    if stop.reads_stream_slice() {
        return Err(ExecutionError::Template);
    }
    // `page_size` is bound only when the strategy declares it.
    if size.is_none() && stop.reads_page_size() {
        return Err(ExecutionError::Configuration);
    }
    Ok(Some(stop))
}

fn cursor_strategy(
    paginator: &Value,
    s: &Value,
    size: Option<usize>,
    secrets: &super::secret_refs::SecretRefs,
) -> Result<Strategy> {
    let value = Template::parse_page_value(&string(s, "cursor_value")?)?;
    let stop = s
        .get("stop_condition")
        .map(|v| {
            v.as_str()
                .ok_or(ExecutionError::Configuration)
                .and_then(Template::parse_page)
        })
        .transpose()?;
    for template in std::iter::once(&value).chain(&stop) {
        if template
            .config_keys()
            .iter()
            .any(|k| secrets.contains_key(k))
        {
            return Err(ExecutionError::UnsafeRequest);
        }
        // The pagination context holds no `stream_slice`.
        if template.reads_stream_slice() {
            return Err(ExecutionError::Template);
        }
        // `page_size` is bound only when the strategy declares it.
        if size.is_none() && template.reads_page_size() {
            return Err(ExecutionError::Configuration);
        }
    }
    let parameters = match s.get("$parameters") {
        Some(Value::Object(bag)) => Value::Object(bag.clone()),
        Some(_) => return Err(ExecutionError::Configuration),
        None => Value::Object(Map::new()),
    };
    let Some(o) = paginator.get("page_token_option") else {
        return Ok(Strategy::Cursor {
            value,
            stop,
            parameters,
            token: TokenOption::Unsent,
        });
    };
    let token = match (o["type"].as_str(), o["inject_into"].as_str()) {
        (Some("RequestPath"), _) => {
            fields_of(o, "RequestPath")?;
            TokenOption::Path
        }
        (_, Some("body_json")) => {
            fields_of(o, "RequestOption")?;
            // One name, or a path of up to eight static names (some providers send the cursor
            // inside GraphQL `variables`).
            let path: Vec<String> = match (o.get("field_name"), o.get("field_path")) {
                (Some(_), None) => vec![string(o, "field_name")?],
                (None, Some(Value::Array(parts))) if (1..=8).contains(&parts.len()) => parts
                    .iter()
                    .map(|part| part.as_str().map(str::to_owned))
                    .collect::<Option<_>>()
                    .ok_or(ExecutionError::Configuration)?,
                _ => return Err(ExecutionError::Configuration),
            };
            if path
                .iter()
                .any(|name| name.is_empty() || name.contains(['{', '}']))
            {
                return Err(ExecutionError::UnsafeRequest);
            }
            // A `field_path` assigns the token where the body already holds a value (a provider's
            // `variables`); a `field_name` is refused where the body holds that field.
            TokenOption::Body(path, o.get("field_path").is_some())
        }
        _ => TokenOption::Field(option(o)?),
    };
    Ok(Strategy::Cursor {
        value,
        stop,
        parameters,
        token,
    })
}

/// Resolve a `RequestPath` token against the stream's base URL. The next URL
/// must keep the base scheme, host, and port, and carry no userinfo or fragment.
pub(super) fn next_page_url(base: &url::Url, token: &str) -> Result<url::Url> {
    let rejected = || ExecutionError::NextPageUrlRejected;
    if token.contains(['\r', '\n', '\\']) {
        return Err(rejected());
    }
    let url = base.join(token).map_err(|_| rejected())?;
    if url.scheme() != base.scheme()
        || url.host_str() != base.host_str()
        || url.port_or_known_default() != base.port_or_known_default()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.fragment().is_some()
    {
        return Err(rejected());
    }
    Ok(url)
}

impl Pagination {
    /// The page size the manifest configures, when it names one.
    pub(super) fn configured_size(&self) -> Option<usize> {
        self.size
    }

    /// Every request option the paginator may occupy, for collision checks.
    pub(super) fn options(&self) -> impl Iterator<Item = &OptionField> {
        let token = match &self.strategy {
            Strategy::Increment { token, .. } => token.as_ref(),
            Strategy::Cursor {
                token: TokenOption::Field(token),
                ..
            } => Some(token),
            Strategy::Cursor { .. } => None,
        };
        token.into_iter().chain(self.size_option.as_ref())
    }

    /// The cursor and stop templates, for the offline context checks.
    pub(super) fn templates(&self) -> impl Iterator<Item = &Template> {
        let (value, stop) = match &self.strategy {
            Strategy::Cursor { value, stop, .. } => (Some(value), stop.as_ref()),
            Strategy::Increment { stop, .. } => (None, stop.as_ref()),
        };
        value.into_iter().chain(stop)
    }

    /// The `response` paths the cursor templates read, when every read is an object-key path
    /// (`None` otherwise). An increment paginator reads only those of its `stop_condition`.
    pub(super) fn response_probe_paths(&self) -> Option<ProbeSet> {
        let mut paths = Vec::new();
        for template in self.templates() {
            paths.extend(template.fixed_response_paths()?);
        }
        Some(ProbeSet::new(paths))
    }

    /// Whether the cursor or stop templates read the page's last record.
    pub(super) fn reads_last_record(&self) -> bool {
        self.templates().any(Template::may_read_last_record)
    }

    /// Whether a saved position can resume this paginator: a cursor token sent as a request
    /// option or a JSON body field. A `RequestPath` token is a whole URL and a count is not a
    /// token, so neither is saved.
    pub(super) fn resumable(&self) -> bool {
        matches!(
            &self.strategy,
            Strategy::Cursor {
                token: TokenOption::Field(_) | TokenOption::Body(..),
                ..
            }
        )
    }

    /// Whether the stream declares a `page_size_reduction`.
    pub(super) fn reduces_page_size(&self) -> bool {
        self.reduction.is_some()
    }

    /// The page size the next request asks for.
    fn effective_size(&self, state: &PageState) -> Option<usize> {
        state.size.or(self.size)
    }

    /// A page the API refused as too big: ask for the same position again, smaller (the
    /// position is kept: a cursor token is untouched and an offset counts records), or report
    /// that no reduction or retry is left. Nothing of the refused page was read.
    pub(super) fn reduce_page_size(&self, state: &mut PageState) -> Reduction {
        let (Some(policy), Some(current)) = (&self.reduction, self.effective_size(state)) else {
            return Reduction::Exhausted;
        };
        let reduced = (current as f64 / policy.factor).floor() as usize;
        let reduced = reduced.max(policy.minimum);
        if reduced < current {
            if state.reductions >= policy.max_attempts {
                return Reduction::Exhausted;
            }
            state.reductions += 1;
            state.size = Some(reduced);
            return Reduction::Reissue {
                wait: policy.backoff.saturating_mul(state.reductions),
            };
        }
        // At the floor, waiting is all that is left.
        if state.floor_retries >= policy.retries_at_minimum {
            return Reduction::Exhausted;
        }
        state.floor_retries += 1;
        Reduction::Reissue {
            wait: policy.backoff.saturating_mul(state.floor_retries),
        }
    }

    /// The options and values this page's request carries, in injection order.
    pub(super) fn request_options(&self, state: &PageState) -> Result<Vec<(&OptionField, String)>> {
        let mut options = Vec::new();
        match &self.strategy {
            Strategy::Increment {
                start,
                offset,
                first,
                token,
            } => {
                if let Some(token) = token
                    && (state.page > 0 || *first)
                {
                    options.push((
                        token,
                        if *offset {
                            state.offset
                        } else {
                            start
                                .checked_add(state.page)
                                .ok_or(ExecutionError::Budget)?
                        }
                        .to_string(),
                    ));
                }
            }
            Strategy::Cursor {
                token: TokenOption::Field(field),
                ..
            } => {
                if let Some(token) = &state.token {
                    options.push((field, scalar(token)?));
                }
            }
            Strategy::Cursor { .. } => {}
        }
        if let (Some(size), Some(o)) = (self.effective_size(state), &self.size_option) {
            options.push((o, size.to_string()));
        }
        Ok(options)
    }

    /// The token the request being built carries, which a request template reads as
    /// `next_page_token.next_page_token`: null on the first page.
    pub(super) fn current_token(&self, state: &PageState) -> Value {
        match &self.strategy {
            Strategy::Increment { start, offset, .. } if state.page > 0 => {
                let number = if *offset {
                    Some(state.offset)
                } else {
                    start.checked_add(state.page)
                };
                number.map_or(Value::Null, Value::from)
            }
            Strategy::Cursor { .. } => state.token.clone().unwrap_or(Value::Null),
            Strategy::Increment { .. } => Value::Null,
        }
    }

    /// The top-level JSON body field and token this page's request carries;
    /// the token keeps its evaluated scalar type.
    pub(super) fn body_token<'a>(
        &'a self,
        state: &'a PageState,
    ) -> Option<(&'a [String], &'a Value)> {
        match (&self.strategy, &state.token) {
            (
                Strategy::Cursor {
                    token: TokenOption::Body(field, _),
                    ..
                },
                Some(token),
            ) => Some((field, token)),
            _ => None,
        }
    }

    /// The JSON body field (path) a cursor token goes into, if any. A `field_path` option
    /// assigns it, so it is not a collision with a field the body already declares.
    pub(super) fn body_field(&self) -> Option<&[String]> {
        match &self.strategy {
            Strategy::Cursor {
                token: TokenOption::Body(field, false),
                ..
            } => Some(field),
            _ => None,
        }
    }

    /// Any JSON body path occupied by a pagination token, including an
    /// assigning `field_path`, for collision checks with other options.
    pub(super) fn body_path(&self) -> Option<&[String]> {
        match &self.strategy {
            Strategy::Cursor {
                token: TokenOption::Body(field, _),
                ..
            } => Some(field),
            _ => None,
        }
    }

    /// Whether the token is assigned over what the body declares (a `field_path` option).
    pub(super) fn body_path_overwrites(&self) -> bool {
        matches!(
            &self.strategy,
            Strategy::Cursor {
                token: TokenOption::Body(_, true),
                ..
            }
        )
    }

    /// The `RequestPath` token that replaces this page's URL.
    pub(super) fn next_url<'a>(&self, state: &'a PageState) -> Option<&'a str> {
        match (&self.strategy, &state.token) {
            (
                Strategy::Cursor {
                    token: TokenOption::Path,
                    ..
                },
                Some(token),
            ) => token.as_str(),
            _ => None,
        }
    }

    /// Advance past the page just read. Returns `false` when it was the last
    /// page. Increments stop on an empty page or one shorter than
    /// `page_size`, counted in the response's items, not in the records an expander made of
    /// them; a true `stop_condition` ends them too. A cursor stops on a true stop condition or a
    /// missing, null, or empty token, whatever the page held: a cursor
    /// strategy follows a token past a page whose
    /// records were all filtered out. Its `page_size` only sizes requests.
    /// A token already seen in this partition (for
    /// `RequestPath`, the same resolved URL) fails before its request. When `follow_next`
    /// is false, only determine whether another page exists.
    pub(super) fn next_page(
        &self,
        state: &mut PageState,
        context: &Context<'_>,
        page: PageResponse<'_>,
        follow_next: bool,
    ) -> Result<bool> {
        state.page += 1;
        state.offset += page.items;
        // A page got through: the reductions that were needed to get it through are spent.
        state.reductions = 0;
        state.floor_retries = 0;
        let size = self.effective_size(state);
        if self
            .reduction
            .as_ref()
            .is_some_and(|policy| policy.restore_after_success)
        {
            state.size = None;
        }
        let Strategy::Cursor {
            value,
            stop,
            parameters,
            token: option,
        } = &self.strategy
        else {
            if page.items == 0 {
                return Ok(false);
            }
            let mut more = size.is_none_or(|s| page.items >= s);
            // A stop condition ends the pagination after this page, as a cursor's does.
            if more
                && let Strategy::Increment {
                    stop: Some(stop), ..
                } = &self.strategy
            {
                let headers = template_headers(page.headers);
                let parameters = Value::Object(Map::new());
                let view = Page {
                    response: page.body,
                    headers: &headers,
                    last_record: page.last_record,
                    record: page.last_record,
                    last_page_size: page.records,
                    last_page_token_value: state.token.as_ref(),
                    page_size: size,
                    parameters: &parameters,
                };
                if stop_holds(&stop.page_value(context, &view)?) {
                    more = false;
                }
            }
            // Another page without a place to send its count would be the same request again.
            if follow_next
                && more
                && matches!(self.strategy, Strategy::Increment { token: None, .. })
            {
                return Err(ExecutionError::PageTokenRepeated);
            }
            return Ok(more);
        };
        let headers = template_headers(page.headers);
        let page_base = page.base;
        let page = Page {
            response: page.body,
            headers: &headers,
            last_record: page.last_record,
            record: page.last_record,
            last_page_size: page.records,
            // The token that requested this page, before it is replaced below.
            last_page_token_value: state.token.as_ref(),
            page_size: size,
            parameters,
        };
        if let Some(stop) = stop
            && stop_holds(&stop.page_value(context, &page)?)
        {
            return Ok(false);
        }
        let token = value.page_value(context, &page)?;
        if !truthy(&token) {
            return Ok(false);
        }
        if !follow_next {
            return Ok(true);
        }
        if !matches!(token, Value::String(_) | Value::Number(_)) {
            return Err(ExecutionError::Response);
        }
        // Another page without a place to send its token would be the same request again.
        if matches!(option, TokenOption::Unsent) {
            return Err(ExecutionError::PageTokenRepeated);
        }
        let text = scalar(&token)?;
        if text.len() > MAX_TOKEN_BYTES {
            return Err(ExecutionError::Budget);
        }
        let (token, key) = if let TokenOption::Path = option {
            let url = next_page_url(page_base, &text)?.to_string();
            (Value::String(url.clone()), url)
        } else {
            (token, text)
        };
        let digest: [u8; 32] = sha2::Sha256::digest(key.as_bytes()).into();
        if !state.seen.insert(digest) {
            return Err(ExecutionError::PageTokenRepeated);
        }
        if state.trail.len() == TRAIL_DIGESTS {
            state.trail.remove(0);
        }
        state.trail.push(digest);
        state.token = Some(token);
        Ok(true)
    }
}

/// The response headers as page templates read them: names in lower case, repeated ones joined
/// with `", "`, and `link` parsed by relation.
fn template_headers(received: &BTreeMap<String, String>) -> Value {
    // Header names are case-insensitive whatever case the port reports.
    let mut lower: BTreeMap<String, String> = BTreeMap::new();
    for (name, value) in received {
        lower
            .entry(name.to_ascii_lowercase())
            .and_modify(|joined| {
                joined.push_str(", ");
                joined.push_str(value);
            })
            .or_insert_with(|| value.clone());
    }
    let links = links(lower.get("link").map(String::as_str));
    let mut headers: Map<String, Value> = lower
        .into_iter()
        .map(|(name, value)| (name, value.into()))
        .collect();
    headers.insert("link".into(), links);
    Value::Object(headers)
}

/// Parse a `Link` header as Python `requests` does for
/// `headers.link`: one entry per link, keyed by its `rel` (or its URL),
/// holding `url` and each link parameter.
fn links(header: Option<&str>) -> Value {
    const QUOTES: [char; 3] = [' ', '\'', '"'];
    let mut out = Map::new();
    let header = header.unwrap_or("").trim_matches(QUOTES);
    if header.is_empty() {
        return Value::Object(out);
    }
    // Split on `, *<`, as `requests.utils.parse_header_links` does.
    let bytes = header.as_bytes();
    let (mut parts, mut start, mut i) = (Vec::new(), 0, 0);
    while i < bytes.len() {
        if bytes[i] == b',' {
            let next = i + 1 + bytes[i + 1..].iter().take_while(|b| **b == b' ').count();
            if bytes.get(next) == Some(&b'<') {
                parts.push(&header[start..i]);
                start = next + 1;
                i = next;
            }
        }
        i += 1;
    }
    parts.push(&header[start..]);
    for part in parts {
        let (url, params) = part.split_once(';').unwrap_or((part, ""));
        let mut link = Map::from_iter([(
            "url".to_owned(),
            Value::from(url.trim_matches(['<', '>', ' ', '\'', '"'])),
        )]);
        for param in params.split(';') {
            let mut pieces = param.split('=');
            let (Some(key), Some(value), None) = (pieces.next(), pieces.next(), pieces.next())
            else {
                break;
            };
            link.insert(
                key.trim_matches(QUOTES).to_owned(),
                value.trim_matches(QUOTES).into(),
            );
        }
        let key = link
            .get("rel")
            .and_then(Value::as_str)
            .filter(|rel| !rel.is_empty())
            .or_else(|| link.get("url").and_then(Value::as_str))
            .unwrap_or_default()
            .to_owned();
        out.insert(key, Value::Object(link));
    }
    Value::Object(out)
}

#[cfg(test)]
#[path = "../../tests/unit/execution/pagination/response_probe_tests.rs"]
mod response_probe_tests;

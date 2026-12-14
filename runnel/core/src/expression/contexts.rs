//! Which expressions each grammar admits: the contexts a record filter, a response predicate,
//! a record value, a type condition and a config template may read.
use super::engine_part::EnginePart;
use super::engine_part::refused;
use super::filters::TypeTest;
use super::{
    Context, Expr, Page, PageRoot, Part, REQUEST_URL, Result, Segment, Template, invalid, truthy,
};
use crate::template_engine::Profile;
use serde_json::Value;

impl Expr {
    /// `stream_slice['k']`: a partition key, or the interval bound when it names `start_time` or
    /// `end_time`, as `stream_slice.k` reads (the slice of a stream with a cursor carries its
    /// interval).
    pub(super) fn slice_key(k: String) -> Self {
        if matches!(k.as_str(), "start_time" | "end_time") {
            Self::Interval(k)
        } else {
            Self::Partition(k)
        }
    }
}

/// The nodes every native reading of a backoff, limit, completion or token field may hold.
fn plain_node(e: &Expr) -> bool {
    // `regex_search` is read by a page field or a record value only, never by a bounded backoff,
    // limit or completion field, as the engine's bounded reading refuses it there.
    if matches!(e, Expr::Filter(_, super::filters::Filter::RegexSearch(_))) {
        return false;
    }
    matches!(
        e,
        Expr::Config(_)
            | Expr::OptionalConfig(_)
            | Expr::ConfigOr(..)
            | Expr::ConfigPath(_)
            | Expr::Literal(_)
            | Expr::Binary(..)
            | Expr::Not(_)
            | Expr::Filter(..)
            | Expr::Conditional(..)
            | Expr::Concat(..)
            | Expr::IsType(..)
            | Expr::List(_)
    )
}
fn clock_node(e: &Expr) -> bool {
    matches!(
        e,
        Expr::Today
            | Expr::Now
            | Expr::DayDelta(..)
            | Expr::Format(..)
            | Expr::Shift(..)
            | Expr::StrToDatetime(_)
    )
}
fn backoff_node(e: &Expr) -> bool {
    plain_node(e)
        || clock_node(e)
        || matches!(
            e,
            Expr::Page(
                PageRoot::Response | PageRoot::Headers | PageRoot::Parameters | PageRoot::Config,
                _
            )
        )
}
fn limit_node(e: &Expr) -> bool {
    plain_node(e) || matches!(e, Expr::Page(PageRoot::Parameters | PageRoot::Config, _))
}
fn completion_node(e: &Expr) -> bool {
    plain_node(e)
        || matches!(
            e,
            Expr::Partition(_)
                | Expr::Page(
                    PageRoot::Response
                        | PageRoot::Headers
                        | PageRoot::Parameters
                        | PageRoot::Config
                        | PageRoot::Partition
                        | PageRoot::Slice,
                    _
                )
        )
}
fn config_scalar_node(e: &Expr) -> bool {
    limit_node(e)
}
/// A header name the template spells with an upper-case letter: the engine reads headers
/// case-insensitively and the native grammar reads lower-case names, so such a template stays
/// with the engine.
fn header_key_is_lower_case(e: &Expr) -> bool {
    match e {
        Expr::Page(PageRoot::Headers, segments) => segments.iter().all(|segment| match segment {
            Segment::Key(key) | Segment::KeyOr(key, _) => *key == key.to_lowercase(),
            _ => true,
        }),
        _ => true,
    }
}
/// A read of a nested config path (`config.credentials.auth_type`): the engine names the exact
/// path, so a non-secret leaf of an object that also holds a secret is not a read of the secret,
/// while the native reading would name only the first key. Such a template stays with the
/// interpreter.
fn config_read_is_flat(e: &Expr) -> bool {
    match e {
        Expr::ConfigPath(_) => false,
        Expr::Page(PageRoot::Config, segments) => segments.len() <= 1,
        _ => true,
    }
}
/// The engine refuses a read input holding an integer outside the signed 64-bit range
/// instead of rounding it; the native reading keeps that refusal for the inputs it reads.
fn holds_wide_integer(value: &Value) -> bool {
    match value {
        Value::Number(n) => n.as_i64().is_none() && !n.to_string().contains(['.', 'e', 'E']),
        Value::Array(items) => items.iter().any(holds_wide_integer),
        Value::Object(map) => map.values().any(holds_wide_integer),
        _ => false,
    }
}

impl Template {
    /// The native grammar's reading of a field the engine once owned alone: only when the
    /// template is text and expressions, holds at least one expression, and every node it builds
    /// satisfies `allow`. `None` leaves the template to the engine path, unchanged.
    fn parse_native(s: &str, allow: fn(&Expr) -> bool) -> Option<Self> {
        if s.len() > 4096 {
            return None;
        }
        let template = Self::parse_text(s, true, false).ok()?;
        let plain = template
            .0
            .iter()
            .all(|part| matches!(part, Part::Text(_) | Part::Expression(_)));
        let has_expression = template
            .0
            .iter()
            .any(|part| matches!(part, Part::Expression(_)));
        (plain
            && has_expression
            && template.nodes().into_iter().all(|node| {
                allow(node) && header_key_is_lower_case(node) && config_read_is_flat(node)
            }))
        .then_some(template)
    }

    /// Runs a native evaluation over the inputs the engine would have read: the response and
    /// headers only when the template reads them, an integer outside the signed 64-bit range
    /// refused, and header names compared in lower case.
    fn with_native_inputs<R>(
        &self,
        page: &Page<'_>,
        run: impl FnOnce(&Page<'_>) -> Result<R>,
    ) -> Result<R> {
        let reads = |root: PageRoot| {
            self.nodes()
                .into_iter()
                .any(|node| matches!(node, Expr::Page(found, _) if *found == root))
        };
        if (reads(PageRoot::Response) && holds_wide_integer(page.response))
            || (reads(PageRoot::Parameters) && holds_wide_integer(page.parameters))
            || (self
                .nodes()
                .into_iter()
                .any(|node| matches!(node, Expr::LastPageTokenValue))
                && page.last_page_token_value.is_some_and(holds_wide_integer))
        {
            return Err(invalid());
        }
        if !reads(PageRoot::Headers) {
            return run(page);
        }
        if holds_wide_integer(page.headers) {
            return Err(invalid());
        }
        let lowered = match page.headers {
            Value::Object(map) => {
                let mut out = serde_json::Map::with_capacity(map.len());
                for (name, value) in map {
                    if out.insert(name.to_lowercase(), value.clone()).is_some() {
                        return Err(invalid());
                    }
                }
                Value::Object(out)
            }
            other => other.clone(),
        };
        run(&Page {
            response: page.response,
            headers: &lowered,
            last_record: page.last_record,
            record: page.record,
            last_page_size: page.last_page_size,
            last_page_token_value: page.last_page_token_value,
            page_size: page.page_size,
            parameters: page.parameters,
        })
    }

    /// Sync-token completion has a narrower page context than pagination: neither records,
    /// pagination counters, state nor the request URL are supplied by the CDK.
    pub(crate) fn parse_sync_token_completion(s: &str) -> Result<Self> {
        if s.len() > 4096 {
            return Err(invalid());
        }
        if let Some(native) = Self::parse_native(s, completion_node) {
            return Ok(native);
        }
        let part = EnginePart::parse(s, true).map_err(|refusal| refused(invalid(), refusal))?;
        if !part.reads_only(&[
            "config",
            "response",
            "headers",
            "stream_partition",
            "stream_slice",
            "parameters",
        ]) || part.nondeterministic()
            || !part.bounded_compatible()
        {
            return Err(invalid());
        }
        Ok(Self(vec![Part::Engine(part)]))
    }

    /// Compile a sync-token scalar whose interpolation can only use config and parameters.
    pub(crate) fn parse_sync_token_config(s: &str) -> Result<Self> {
        // Literal bootstrap tokens share the state limit. The engine's smaller source
        // limit applies only to strings that actually contain template syntax.
        if !s.contains("{{") && !s.contains("{%") && !s.contains("{#") {
            if s.len() > crate::commit::MAX_SYNC_TOKEN_BYTES {
                return Err(invalid());
            }
            return Ok(Self(vec![Part::Text(s.to_owned())]));
        }
        if s.len() > 4096 {
            return Err(invalid());
        }
        if let Some(native) = Self::parse_native(s, config_scalar_node) {
            return Ok(native);
        }
        let part = EnginePart::parse(s, true).map_err(|refusal| refused(invalid(), refusal))?;
        if !part.reads_only(&["config", "parameters"])
            || part.nondeterministic()
            || !part.bounded_compatible()
        {
            return Err(invalid());
        }
        Ok(Self(vec![Part::Engine(part)]))
    }

    /// Render a scalar with the component's parameter bag as text, including numeric-looking text.
    pub(crate) fn sync_token_render(&self, ctx: &Context<'_>, page: &Page<'_>) -> Result<String> {
        match self.engine() {
            Some(engine) => engine.render(ctx, Some(page)),
            None => self.with_native_inputs(page, |page| self.render_page(ctx, page)),
        }
    }

    /// Use the same secret-path analysis in offline audit and execution compilation.
    pub(crate) fn sync_token_reads_secret(&self, is_secret: &dyn Fn(&str) -> bool) -> bool {
        match self.whole_config_reads() {
            Some(paths) => paths.iter().any(|path| is_secret(path)),
            None => self.config_keys().iter().any(|key| is_secret(key)),
        }
    }

    /// A response backoff expression: only the contexts provided by CDK 7.45.
    /// Always use the shared Jinja evaluator, including literal and mixed text.
    pub(crate) fn parse_response_backoff(s: &str) -> Result<Self> {
        if s.len() > 4096 {
            return Err(invalid());
        }
        if let Some(native) = Self::parse_native(s, backoff_node) {
            return Ok(native);
        }
        let part = EnginePart::parse(s, true).map_err(|refusal| refused(invalid(), refusal))?;
        if !part.reads_only(&["config", "response", "headers", "parameters"])
            || !part.bounded_compatible()
        {
            return Err(invalid());
        }
        Ok(Self(vec![Part::Engine(part)]))
    }

    /// Evaluate a page template with a separate, caller-reserved allocation allowance.
    pub(crate) fn page_value_bounded(
        &self,
        ctx: &Context<'_>,
        page: &Page<'_>,
        allowance: usize,
    ) -> Result<Value> {
        match self.engine() {
            Some(engine) => engine.evaluate_bounded(ctx, page, allowance),
            None => {
                let value = self.with_native_inputs(page, |page| self.page_value(ctx, page))?;
                if crate::execution::retained_value_bytes(&value) > allowance {
                    return Err(crate::execution::ExecutionError::Budget);
                }
                Ok(value)
            }
        }
    }

    /// Maximum waits are fixed when constructed and cannot read a response or the clock.
    pub(crate) fn parse_backoff_limit(s: &str) -> Result<Self> {
        if s.len() <= 4096
            && let Some(native) = Self::parse_native(s, limit_node)
        {
            return Ok(native);
        }
        let template = Self::parse_response_backoff(s)?;
        if template.reads_clock()
            || !template
                .engine()
                .is_some_and(|part| part.reads_only(&["config", "parameters"]))
        {
            return Err(invalid());
        }
        Ok(template)
    }

    /// Whether the template is text and expressions of the page grammar mixed (`{{ n + 1 }}/info`):
    /// the CDK renders such a field as one string, the expressions' text in place.
    pub(super) fn is_text_and_expressions(&self) -> bool {
        use super::Part;
        self.0
            .iter()
            .any(|part| matches!(part, Part::Expression(_)))
            && self
                .0
                .iter()
                .all(|part| matches!(part, Part::Text(_) | Part::Expression(_)))
    }

    /// The mixed template of [`Template::is_text_and_expressions`] rendered against one page.
    pub(super) fn render_page(&self, ctx: &Context<'_>, page: &Page<'_>) -> Result<String> {
        let mut out = String::new();
        super::render_parts(&self.0, ctx, Some(page), &mut out, false)?;
        Ok(out)
    }

    /// Whether the template reads only the raw schema definition and the configuration, with
    /// literals and the comparison, membership and boolean operators: a `TypesMap.condition`.
    pub(crate) fn type_condition_ok(&self) -> bool {
        if let Some(engine) = self.engine() {
            return engine.reads_only(&["raw_schema", "config"]);
        }
        self.nodes().into_iter().all(|expression| {
            matches!(
                expression,
                Expr::Page(PageRoot::RawSchema | PageRoot::Config, _)
                    | Expr::Config(_)
                    | Expr::OptionalConfig(_)
                    | Expr::ConfigOr(_, _)
                    | Expr::ConfigPath(_)
                    | Expr::Literal(_)
                    | Expr::Binary(_, _, _)
                    | Expr::Not(_)
                    | Expr::Filter(..)
            )
        })
    }
    /// Parse a `TypesMap.condition`: one expression over the raw schema definition and the
    /// configuration.
    pub(crate) fn parse_type_condition(s: &str) -> Result<Self> {
        let template = Self::parse_page(s)?;
        if !template.type_condition_ok() {
            return Err(invalid());
        }
        Ok(template)
    }
    /// Whether a [`Template::parse_type_condition`] holds for one raw schema definition.
    pub(crate) fn type_condition_holds(
        &self,
        ctx: &Context<'_>,
        raw_schema: &Value,
    ) -> Result<bool> {
        let empty = Value::Null;
        let page = Page {
            response: &empty,
            headers: &empty,
            last_record: &empty,
            record: raw_schema,
            last_page_size: 0,
            last_page_token_value: None,
            page_size: None,
            parameters: &empty,
        };
        Ok(truthy(&self.page_value(ctx, &page)?))
    }
    /// Parse a cursor pagination field: exactly one expression, in the page
    /// grammar (response, headers, last record, page sizes, parameters, and
    /// the comparison, membership, and boolean operators).
    pub(crate) fn parse_page(s: &str) -> Result<Self> {
        Self::parse_page_with(s, false)
    }
    /// A response predicate: the page grammar first, which also reads `request_url`, then the
    /// interpreter, which takes what the page grammar does not.
    pub(crate) fn parse_response_predicate(s: &str) -> Result<Self> {
        if let Ok(template) = Self::parse_predicate_page(s) {
            return Ok(template);
        }
        if s.len() > 4096 {
            return Err(invalid());
        }
        let part = EnginePart::parse_response_predicate(s.trim())
            .map_err(|refusal| refused(invalid(), refusal))?;
        if !part.is_expression() {
            return Err(invalid());
        }
        Ok(Self(vec![Part::Engine(part)]))
    }

    /// Evaluate a predicate with the sanitized URL of the request that received the response.
    pub(crate) fn response_predicate_value(
        &self,
        ctx: &Context<'_>,
        page: &Page<'_>,
        request_url: &str,
    ) -> Result<Value> {
        match self.engine() {
            Some(engine) => engine.evaluate_response_predicate(ctx, page, request_url),
            None if self.reads_request_url() => {
                let mut partition = ctx.partition.clone();
                partition.insert(
                    REQUEST_URL.to_owned(),
                    Value::String(request_url.to_owned()),
                );
                let with_url = Context {
                    config: ctx.config,
                    partition: &partition,
                    interval: ctx.interval,
                    state: ctx.state,
                    now: ctx.now,
                };
                self.page_value(&with_url, page)
            }
            None => self.page_value(ctx, page),
        }
    }
    /// Whether the template reads `request_url`.
    pub(crate) fn reads_request_url(&self) -> bool {
        self.nodes()
            .into_iter()
            .any(|expression| matches!(expression, Expr::RequestUrl))
    }
    /// A `cursor_value`: as [`Template::parse_page`], and text may surround the expressions, which
    /// the CDK renders as one string (`{{ response['batch'] + 1 or 0 }}/seedlings`).
    pub(crate) fn parse_page_value(s: &str) -> Result<Self> {
        Self::parse_page_with(s, true)
    }
    fn parse_page_with(s: &str, mixed: bool) -> Result<Self> {
        Self::page_expression(Self::parse_with(s.trim(), true)?, mixed)
    }
    /// The page grammar of a response predicate, which may read `request_url`. It takes one
    /// expression, as `parse_page` does, and no interpreter fallback.
    fn parse_predicate_page(s: &str) -> Result<Self> {
        Self::page_expression(Self::parse_text(s.trim(), true, false)?, false)
    }
    /// Admits a parsed page template only when it is one expression of the page grammar (or, with
    /// `mixed`, text and expressions) that reads no stream state.
    fn page_expression(template: Self, mixed: bool) -> Result<Self> {
        // Stream state is not part of the CDK's pagination context.
        let single = match template.0.as_slice() {
            [Part::Expression(_)] => true,
            // The CDK's pagination context has no stream state.
            [Part::Engine(engine)] => {
                (mixed || engine.is_expression())
                    && engine.reads_only(&[
                        "config",
                        "response",
                        "headers",
                        "last_record",
                        "last_page_size",
                        "last_page_token_value",
                        "page_size",
                        "parameters",
                    ])
            }
            _ => mixed && template.is_text_and_expressions(),
        };
        if !single
            || template
                .nodes()
                .into_iter()
                .any(|e| matches!(e, Expr::State(_) | Expr::StateEmpty))
        {
            return Err(invalid());
        }
        Ok(template)
    }
    /// A config-normalization condition: a template over `config` only, or one that also reads the
    /// `value` the field is about to take (the CDK's `ConfigAddFields` filter).
    pub(crate) fn parse_config_condition(s: &str) -> Result<Self> {
        if let Ok(template) = Self::parse_page(s)
            && template.config_template_only()
        {
            return Ok(template);
        }
        let part =
            EnginePart::parse_condition(s.trim()).map_err(|refusal| refused(invalid(), refusal))?;
        if !part.is_expression() || part.nondeterministic() {
            return Err(invalid());
        }
        let template = Self(vec![Part::Engine(part)]);
        let reads_only =
            matches!(template.engine(), Some(engine) if engine.reads_only(&["config", "value"]));
        if reads_only {
            Ok(template)
        } else {
            Err(invalid())
        }
    }
    /// A `RecordFilter.condition`: the page grammar, or a template of Jinja statements
    /// (`{% set ... %}` blocks ending in one `{{ }}`), over what the CDK gives a record filter.
    pub(crate) fn parse_record_filter(s: &str) -> Result<Self> {
        Self::record_filter(s, Profile::Request)
    }
    /// As [`Template::parse_record_filter`], for an event's condition: no clock, no random macro.
    #[cfg(feature = "events")]
    pub(crate) fn parse_event_filter(s: &str) -> Result<Self> {
        Self::record_filter(s, Profile::Record)
    }
    fn record_filter(s: &str, profile: Profile) -> Result<Self> {
        // The native grammar reads some forms a record filter does not take natively
        // (`record['date'] is string and record['date'][:10] <= ...`): the engine reads
        // those, over the same names.
        if let Ok(template) = Self::parse_page(s)
            && template.record_filter_condition_ok()
        {
            return Ok(template);
        }
        let part = EnginePart::parse_with(s.trim(), true, profile)
            .map_err(|refusal| refused(invalid(), refusal))?;
        if part.nondeterministic() {
            return Err(invalid());
        }
        Ok(Self(vec![Part::Engine(part)]))
    }
    pub(crate) fn record_filter_context_ok(&self) -> bool {
        self.context_ok(false)
    }

    /// Conservative admission for partition composition: the result depends only on the
    /// current source record and literal values, never configuration or a run context.
    pub(crate) fn partition_record_only(&self) -> bool {
        self.partition_record_expression(false)
    }

    /// A record filter may compare against string literals without reading run context.
    pub(crate) fn partition_record_filter(&self) -> bool {
        self.partition_record_expression(true)
    }

    fn partition_record_expression(&self, string_literals: bool) -> bool {
        matches!(self.0.as_slice(), [Part::Expression(_)])
            && self.nodes().into_iter().all(|expression| match expression {
                Expr::Page(PageRoot::Record, segments) => segments.iter().all(|segment| {
                    matches!(
                        segment,
                        Segment::Key(_)
                            | Segment::Index(_)
                            | Segment::FromEnd(_)
                            | Segment::KeyOr(_, Value::Null)
                    )
                }),
                Expr::Literal(Value::String(_)) => string_literals,
                Expr::Literal(Value::Bool(_) | Value::Null)
                | Expr::Binary(_, _, _)
                | Expr::Not(_) => true,
                _ => false,
            })
    }

    /// Narrow scope-bound composition: direct record, partition, and slice reads,
    /// or a constant. Arbitrary Jinja and run-dependent expressions are excluded.
    pub(crate) fn partition_scope_value(&self) -> bool {
        match self.0.as_slice() {
            [Part::Expression(Expr::Literal(_))] => true,
            [Part::Expression(Expr::Page(PageRoot::Record, segments))] => {
                segments.iter().all(|segment| {
                    matches!(
                        segment,
                        Segment::Key(_) | Segment::Index(_) | Segment::FromEnd(_)
                    )
                })
            }
            [Part::Expression(Expr::Page(PageRoot::Partition, segments))] => matches!(
                segments.as_slice(),
                [Segment::Key(key)] if !matches!(key.as_str(), "extra_fields" | "parent_slice" | "start_time" | "end_time")
                    && !key.starts_with("__runnel_")
            ),
            [Part::Expression(Expr::Page(PageRoot::Slice, segments))] => {
                segments.len() == 2
                    && matches!(&segments[0], Segment::Key(key) if key == "extra_fields")
                    && matches!(&segments[1], Segment::Key(_))
            }
            [Part::Expression(Expr::SliceExtra(_))] => true,
            [Part::Expression(Expr::Interval(key))] => {
                matches!(key.as_str(), "start_time" | "end_time")
            }
            [Part::Expression(Expr::Page(PageRoot::Interval, segments))] => {
                matches!(segments.as_slice(), [Segment::Key(key)] if matches!(key.as_str(), "start_time" | "end_time"))
            }
            [Part::Expression(Expr::Partition(key))] => {
                !key.contains('.')
                    && !matches!(
                        key.as_str(),
                        "extra_fields" | "parent_slice" | "start_time" | "end_time"
                    )
                    && !key.starts_with("__runnel_")
            }
            _ => false,
        }
    }

    /// Additional deterministic expressions permitted only in a bound parent graph.
    pub(crate) fn partition_parent_value(&self) -> bool {
        fn operand(expr: &Expr) -> bool {
            match expr {
                Expr::Literal(Value::String(_)) => true,
                Expr::Page(PageRoot::Record, segments) => segments.iter().all(|segment| {
                    matches!(
                        segment,
                        Segment::Key(_) | Segment::Index(_) | Segment::FromEnd(_)
                    )
                }),
                Expr::Concat(left, right) => operand(left) && operand(right),
                _ => false,
            }
        }
        self.partition_scope_value()
            || matches!(self.0.as_slice(), [Part::Expression(expr @ Expr::Concat(..))] if operand(expr))
    }
    /// As `record_filter_context_ok`, and the condition may read the
    /// `$parameters` its filter carries.
    pub(crate) fn record_filter_condition_ok(&self) -> bool {
        self.context_ok(true)
    }
    fn context_ok(&self, parameters: bool) -> bool {
        if let Some(engine) = self.engine() {
            // What the CDK gives a record filter: no response, no page; the stream's state is
            // there (`stream_state`, the committed cursor of the window), so a filter can keep
            // only what is newer than the last run.
            let mut allowed = vec![
                "record",
                "config",
                "stream_partition",
                "stream_slice",
                "stream_interval",
                "stream_state",
            ];
            if parameters {
                allowed.push("parameters");
            }
            return engine.reads_only(&allowed);
        }
        self.nodes().into_iter().all(|expression| {
            matches!(
                expression,
                Expr::Page(
                    PageRoot::Record
                        | PageRoot::Config
                        | PageRoot::Partition
                        | PageRoot::Slice
                        | PageRoot::Interval,
                    _,
                ) | Expr::Partition(_)
                    | Expr::Interval(_)
                    | Expr::Config(_)
                    | Expr::OptionalConfig(_)
                    | Expr::ConfigOr(_, _)
                    | Expr::ConfigPath(_)
                    | Expr::Literal(_)
                    | Expr::Binary(_, _, _)
                    | Expr::Not(_)
                    | Expr::Filter(..)
                    // Forms the engine alone read before the template engine changed: a record
                    // filter keeps accepting them (`record.id is defined`).
                    | Expr::IsDefined(_)
                    | Expr::TextTest(..)
                    | Expr::DayDelta(..)
                    | Expr::Join(..)
                    | Expr::IsType(_, TypeTest::Mapping | TypeTest::Sequence)
            ) || (parameters && matches!(expression, Expr::Page(PageRoot::Parameters, _)))
        })
    }
    /// Whether a `HttpResponseFilter.predicate` reads only the response, headers and request URL,
    /// with literals and operators. The CDK gives it no config, state or record.
    pub(crate) fn response_predicate_ok(&self) -> bool {
        if let Some(engine) = self.engine() {
            return engine.reads_only(&["response", "headers", "request_url"]);
        }
        self.nodes().into_iter().all(|expression| {
            matches!(
                expression,
                Expr::Page(PageRoot::Response | PageRoot::Headers, _)
                    | Expr::Literal(_)
                    | Expr::Binary(_, _, _)
                    | Expr::Not(_)
                    | Expr::Filter(..)
                    | Expr::Get(..)
                    | Expr::IsType(..)
                    | Expr::IsDefined(_)
                    | Expr::Concat(..)
                    | Expr::TextTest(..)
                    | Expr::RequestUrl
            )
        })
    }
    /// Whether a template reads at least one field of the row (`record`). A key must, or every row
    /// would share it.
    #[cfg(feature = "events")]
    pub(crate) fn reads_record(&self) -> bool {
        if let Some(engine) = self.engine() {
            return !engine.reads_only(&[]);
        }
        self.nodes()
            .into_iter()
            .any(|expression| matches!(expression, Expr::Page(PageRoot::Record, _)))
    }
    /// Whether a template reads only the row (`record`) and literals, and no clock, config, state or
    /// partition. A row's events must not depend on anything outside the row and the template.
    #[cfg(feature = "events")]
    pub(crate) fn reads_only_record(&self) -> bool {
        if let Some(engine) = self.engine() {
            return engine.reads_only(&["record"]);
        }
        self.nodes().into_iter().all(|expression| {
            matches!(
                expression,
                Expr::Page(PageRoot::Record, _)
                    | Expr::Literal(_)
                    | Expr::Binary(_, _, _)
                    | Expr::Not(_)
                    | Expr::Filter(..)
                    | Expr::Concat(..)
                    | Expr::TextTest(..)
                    | Expr::IsDefined(_)
                    | Expr::IsType(..)
                    | Expr::Join(..)
                    | Expr::Get(..)
                    | Expr::Split(..)
                    | Expr::SplitAt(..)
                    | Expr::Conditional(..)
            )
        })
    }
    pub(crate) fn record_value_context_ok(&self) -> bool {
        if let Some(engine) = self.engine() {
            return engine.reads_only(&[
                "record",
                "raw_schema",
                "config",
                "stream_partition",
                "stream_slice",
                "stream_interval",
                "components_values",
            ]);
        }
        self.nodes().into_iter().all(|expression| {
            matches!(
                expression,
                Expr::Page(
                    PageRoot::Record
                        | PageRoot::Config
                        | PageRoot::Partition
                        | PageRoot::Slice
                        | PageRoot::Interval,
                    _,
                ) | Expr::Interval(_)
                    | Expr::Config(_)
                    | Expr::OptionalConfig(_)
                    | Expr::ConfigOr(_, _)
                    | Expr::ConfigPath(_)
                    | Expr::Literal(_)
                    | Expr::Binary(_, _, _)
                    | Expr::Not(_)
                    | Expr::SplitAt(_, _, _)
                    | Expr::Join(..)
                    | Expr::Filter(..)
                    | Expr::Concat(..)
                    | Expr::Split(..)
                    | Expr::List(..)
                    | Expr::IsType(..)
                    | Expr::JsonField(..)
                    | Expr::Get(..)
                    | Expr::Conditional(_, _, _)
                    // The run clock is fixed for the run, so a clock value is the
                    // same on every record of it.
                    | Expr::Today
                    | Expr::Now
                    | Expr::DayDelta(..)
                    | Expr::Format(_, _)
                    | Expr::Shift(..)
                    | Expr::ConfigHas(_)
                    | Expr::StrToDatetime(_)
                    | Expr::Head(..)
            )
        })
    }
    /// Whether a manifest-time config template can read only configuration
    /// values and literals, without record, stream, state, or clock context.
    pub(crate) fn config_template_only(&self) -> bool {
        if let Some(engine) = self.engine() {
            return engine.reads_only(&["config"]) && !engine.nondeterministic();
        }
        self.nodes().into_iter().all(|expression| {
            matches!(
                expression,
                Expr::Page(PageRoot::Config, _)
                    | Expr::Config(_)
                    | Expr::OptionalConfig(_)
                    | Expr::ConfigOr(_, _)
                    | Expr::ConfigPath(_)
                    | Expr::Literal(_)
                    | Expr::Binary(_, _, _)
                    | Expr::Not(_)
                    | Expr::Conditional(_, _, _)
                    | Expr::Join(..)
                    | Expr::Filter(..)
                    | Expr::Concat(..)
                    | Expr::Split(..)
                    | Expr::List(..)
                    | Expr::IsType(..)
                    | Expr::JsonField(..)
                    | Expr::Get(..)
            )
        })
    }
}

#[cfg(test)]
#[path = "../../tests/unit/expression/contexts/partition_composition_tests.rs"]
mod partition_composition_tests;

#[cfg(test)]
#[path = "../../tests/unit/expression/contexts/response_predicate_tests.rs"]
mod response_predicate_tests;

#[cfg(test)]
#[path = "../../tests/unit/expression/contexts/tests.rs"]
mod tests;

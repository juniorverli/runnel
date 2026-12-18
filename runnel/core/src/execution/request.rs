//! Requester building blocks: request options, templated request bodies,
//! URL safety, option-collision checks, and building one HTTP request.
use super::auth::{BasicPassword, BasicUser, RequestAuth};
use super::cursor::Partition;
use super::pagination::{PageState, next_page_url};
use super::{ExecutionError, HttpRequest, Result, Stream};
use crate::expression::{Context, Template, scalar};
use base64::{Engine as _, engine::general_purpose::STANDARD as BASE64_STANDARD};
use serde_json::{Map, Value};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone, Default)]
pub(super) struct OptionField {
    pub(super) header: bool,
    pub(super) name: String,
    /// A field of the JSON body (`inject_into: body_json`), by its path; empty for a header or a
    /// query parameter. `name` is then the path joined with dots, for collision checks.
    pub(super) body: Vec<String>,
    /// Whether the value is written as a JSON number (a page size) and not as text.
    pub(super) number: bool,
    /// The field is a form field (`inject_into: body_data`), not a JSON field: the body is
    /// form-encoded and every value is text.
    pub(super) form: bool,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum BodyFormat {
    Json,
    PlainText,
    /// A string `request_body_data`: its rendered text, sent as written with no content type of
    /// its own (the manifest names one, or none).
    RawText,
    UrlEncodedForm,
}

#[derive(Clone)]
pub(super) enum QueryParameter {
    Template(Template),
    StaticValues(Vec<String>),
    PropertyChunks {
        chunks: Vec<Vec<String>>,
        merge_keys: Vec<String>,
    },
    DynamicProperties {
        fetcher: Box<super::plan::Stream>,
        property_field_path: Vec<String>,
        always: Vec<String>,
        chunking: Option<PropertyChunking>,
        selected: Option<BTreeSet<String>>,
    },
}

#[derive(Clone)]
pub(super) struct PropertyChunking {
    pub(super) limit: Option<usize>,
    pub(super) limit_type: String,
    pub(super) merge_keys: Vec<String>,
}

#[derive(Clone)]
pub(super) enum BodyValue {
    JsonText(Template),
    Template(Template),
    Array(Vec<BodyValue>),
    Object(BTreeMap<String, BodyValue>),
    Literal(Value),
    PlainText(Template),
}

impl BodyValue {
    fn interpolates_interval_bound(&self, bound: &str) -> bool {
        match self {
            Self::JsonText(template) | Self::Template(template) | Self::PlainText(template) => {
                template.interpolates_interval_bound(bound)
            }
            Self::Array(items) => items
                .iter()
                .any(|item| item.interpolates_interval_bound(bound)),
            Self::Object(items) => items
                .values()
                .any(|item| item.interpolates_interval_bound(bound)),
            Self::Literal(_) => false,
        }
    }

    fn collect_config_keys(&self, keys: &mut std::collections::BTreeSet<String>) {
        match self {
            Self::JsonText(template) | Self::Template(template) | Self::PlainText(template) => {
                keys.extend(template.config_keys());
            }
            Self::Array(items) => items.iter().for_each(|item| item.collect_config_keys(keys)),
            Self::Object(items) => items
                .values()
                .for_each(|item| item.collect_config_keys(keys)),
            Self::Literal(_) => {}
        }
    }

    /// A GraphQL body: the `query` text allows a literal `}}`; other fields
    /// compile as in any JSON body.
    pub(super) fn compile_graphql(value: &Value) -> Result<Self> {
        let object = value.as_object().ok_or(ExecutionError::Configuration)?;
        Ok(Self::Object(
            object
                .iter()
                .map(|(key, value)| {
                    let compiled = match (key.as_str(), value) {
                        ("query", Value::String(query)) => {
                            Self::PlainText(Template::parse_graphql_query(query)?)
                        }
                        _ => Self::compile(value, 1)?,
                    };
                    Ok((key.clone(), compiled))
                })
                .collect::<Result<BTreeMap<_, _>>>()?,
        ))
    }

    pub(super) fn compile(value: &Value, depth: usize) -> Result<Self> {
        if depth > 32 {
            return Err(ExecutionError::Budget);
        }
        Ok(match value {
            Value::String(value) if depth == 0 => Self::JsonText(Template::parse(value)?),
            Value::String(value) => Self::Template(Template::parse(value)?),
            Value::Array(values) => Self::Array(
                values
                    .iter()
                    .map(|value| Self::compile(value, depth + 1))
                    .collect::<Result<Vec<_>>>()?,
            ),
            Value::Object(values) => Self::Object(
                values
                    .iter()
                    .map(|(key, value)| Ok((key.clone(), Self::compile(value, depth + 1)?)))
                    .collect::<Result<BTreeMap<_, _>>>()?,
            ),
            value => Self::Literal(value.clone()),
        })
    }

    pub(super) fn render(&self, context: &Context<'_>, depth: usize) -> Result<Value> {
        if depth > 32 {
            return Err(ExecutionError::Budget);
        }
        Ok(match self {
            Self::JsonText(template) => {
                crate::parse_strict_json(template.render(context)?.as_bytes())
                    .map_err(|_| ExecutionError::Configuration)?
            }
            Self::Template(template) => match template.value(context)? {
                // A rendered body value is read as a Python literal: a text that is a whole
                // dict or list is that object (apple-search-ads writes `selector` as one).
                Value::String(text) => {
                    crate::expression::python_literal(&text).unwrap_or(Value::String(text))
                }
                value => value,
            },
            Self::PlainText(template) => Value::String(template.render(context)?),
            Self::Array(values) => Value::Array(
                values
                    .iter()
                    .map(|value| value.render(context, depth + 1))
                    .collect::<Result<_>>()?,
            ),
            Self::Object(values) => Value::Object(Map::from_iter(
                values
                    .iter()
                    .map(|(key, value)| Ok((key.clone(), value.render(context, depth + 1)?)))
                    .collect::<Result<Vec<_>>>()?,
            )),
            Self::Literal(value) => value.clone(),
        })
    }

    /// Every template the body holds.
    pub(super) fn templates<'a>(&'a self, output: &mut Vec<&'a Template>) {
        match self {
            Self::JsonText(template) | Self::Template(template) | Self::PlainText(template) => {
                output.push(template);
            }
            Self::Array(values) => values.iter().for_each(|value| value.templates(output)),
            Self::Object(values) => values.values().for_each(|value| value.templates(output)),
            Self::Literal(_) => {}
        }
    }
}

/// A header name Runnel may send: an RFC 9110 token, lower-cased, and not
/// one the transport owns.
pub(super) fn header_name_ok(name: &str) -> bool {
    !name.is_empty()
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&b))
        && !matches!(name, "host" | "content-length" | "transfer-encoding")
}

/// A header an authenticator may set its credential in: a sendable name
/// ([`header_name_ok`]) that is not one the request body or connection
/// framing owns. Every auth injection path (static API keys, JWT, session
/// tokens, login requests, legacy sessions) uses this one check.
pub(crate) fn credential_header_ok(name: &str) -> bool {
    let name = name.to_ascii_lowercase();
    header_name_ok(&name) && !matches!(name.as_str(), "content-type" | "connection")
}

/// An auth `RequestOption` (header or request parameter): [`option`]'s
/// rules plus [`credential_header_ok`] for a header.
///
/// [`option`]: super::compile::option
pub(super) fn credential_option(v: &Value) -> Result<OptionField> {
    let o = super::compile::option(v)?;
    // A credential goes in a header or a query parameter, never in the body.
    if !o.body.is_empty() {
        return Err(ExecutionError::Unsupported);
    }
    if o.header && !credential_header_ok(&o.name) {
        return Err(ExecutionError::UnsafeRequest);
    }
    Ok(o)
}

/// A header value without control characters other than tab.
pub(super) fn header_value_ok(value: &str) -> bool {
    !value.bytes().any(|b| (b < 32 && b != b'\t') || b == 127)
}

/// Sets `path` in a JSON object, creating the objects on the way. A field that is already there,
/// or a place on the way that is not an object, is a collision: the body the manifest wrote is
/// never overwritten.
fn insert_body_field(object: &mut Map<String, Value>, path: &[String], value: Value) -> Result<()> {
    let Some((last, parents)) = path.split_last() else {
        return Err(ExecutionError::Configuration);
    };
    let mut current = object;
    for name in parents {
        current = current
            .entry(name.clone())
            .or_insert_with(|| Value::Object(Map::new()))
            .as_object_mut()
            .ok_or(ExecutionError::Collision)?;
    }
    if current.contains_key(last) {
        return Err(ExecutionError::Collision);
    }
    current.insert(last.clone(), value);
    Ok(())
}

pub(crate) use super::safe_url::safe_url;

/// Joins a request `path` onto `url_base` the way the requester does: the base keeps
/// the path it has (a trailing `/` is added) and a leading `/` of the path is dropped, so
/// `https://h/api/v1` with `items`, `https://h/api/v1` with `/items` and `https://h/api/v1/` with
/// `items` all reach `/api/v1/items`. A plain URL join would replace the base's last segment.
pub(crate) fn join_request_path(
    base: &url::Url,
    path: &str,
) -> std::result::Result<url::Url, url::ParseError> {
    let mut base = base.clone();
    if !base.path().ends_with('/') {
        let with_slash = format!("{}/", base.path());
        base.set_path(&with_slash);
    }
    base.join(path.trim_start_matches('/'))
}

impl Stream {
    /// The source request carries the parent window's upper bound.
    pub(super) fn requests_interval_end(&self) -> bool {
        self.requests_interval_bound("end_time", |cursor| cursor.end_option.is_some())
    }

    /// The source request carries the window's lower bound.
    pub(super) fn requests_interval_start(&self) -> bool {
        self.requests_interval_bound("start_time", |cursor| cursor.start_option.is_some())
    }

    /// The cursor injects the bound as a request option, or a request template reads it.
    fn requests_interval_bound(
        &self,
        bound: &str,
        injected: impl Fn(&super::cursor::Cursor) -> bool,
    ) -> bool {
        self.cursor.as_ref().is_some_and(injected)
            || self.url.interpolates_interval_bound(bound)
            || self.path.interpolates_interval_bound(bound)
            || self.body.as_ref().is_some_and(|body| body.interpolates_interval_bound(bound))
            || self.headers.iter().any(|(_, template)| template.interpolates_interval_bound(bound))
            || self.query.iter().any(|(_, query)| matches!(
                query, QueryParameter::Template(template) if template.interpolates_interval_bound(bound)
            ))
    }

    /// A repair's view of [`Self::requests_interval_end`]: an asynchronous job stream sends its
    /// window with the request that creates the job only (the window options of its cursor belong
    /// to no request of the job).
    pub(super) fn repair_requests_interval_end(&self) -> bool {
        match &self.async_retriever {
            Some(job) => job.creation.requests_interval_end(),
            None => self.requests_interval_end(),
        }
    }

    /// A repair's view of [`Self::requests_interval_start`], as above.
    pub(super) fn repair_requests_interval_start(&self) -> bool {
        match &self.async_retriever {
            Some(job) => job.creation.requests_interval_start(),
            None => self.requests_interval_start(),
        }
    }

    /// The configuration keys a repair's requests read: the stream's own and, for an asynchronous
    /// job stream, those of the request that creates the job.
    pub(super) fn repair_request_config_keys(&self) -> std::collections::BTreeSet<String> {
        let mut keys = self.request_config_keys();
        if let Some(job) = &self.async_retriever {
            keys.extend(job.creation.request_config_keys());
        }
        keys
    }

    /// The configuration keys the request's URL, path, body, headers and query read.
    pub(super) fn request_config_keys(&self) -> std::collections::BTreeSet<String> {
        let mut keys = std::collections::BTreeSet::new();
        keys.extend(self.url.config_keys());
        keys.extend(self.path.config_keys());
        if let Some(body) = &self.body {
            body.collect_config_keys(&mut keys);
        }
        for (_, template) in &self.headers {
            keys.extend(template.config_keys());
        }
        for (_, query) in &self.query {
            if let QueryParameter::Template(template) = query {
                keys.extend(template.config_keys());
            }
        }
        keys
    }

    /// Whether the cursor state of this stream is kept per partition: a substream whose cursor is
    /// not `global_substream_cursor` (that one keeps a single value for all of them).
    pub(super) fn partitioned_state(&self) -> bool {
        self.partition.is_some() && !self.cursor.as_ref().is_some_and(|cursor| cursor.global)
    }
    pub(super) fn property_chunks(&self) -> Option<(&[Vec<String>], &[String])> {
        self.query
            .iter()
            .find_map(|(_, parameter)| match parameter {
                QueryParameter::PropertyChunks { chunks, merge_keys } => {
                    Some((chunks.as_slice(), merge_keys.as_slice()))
                }
                QueryParameter::DynamicProperties { .. } => None,
                _ => None,
            })
    }

    pub(super) fn collisions(&self) -> Result<()> {
        // Query, header, JSON body, and form fields have separate namespaces.
        // Body paths cannot overlap, and JSON and form options cannot be mixed.
        let mut occupied: BTreeSet<(u8, Vec<String>)> = BTreeSet::new();
        let mut insert = |o: OptionField| {
            let (location, path) = if !o.body.is_empty() {
                (if o.form { 3 } else { 2 }, o.body)
            } else if o.header {
                (1, vec![o.name.to_ascii_lowercase()])
            } else {
                (0, vec![o.name])
            };
            if location >= 2 {
                for (other_location, other) in &occupied {
                    if *other_location >= 2 && *other_location != location {
                        return Err(ExecutionError::Unsupported);
                    }
                    if *other_location == location
                        && (path.starts_with(other) || other.starts_with(&path))
                    {
                        return Err(ExecutionError::Collision);
                    }
                }
            }
            if !occupied.insert((location, path)) {
                return Err(ExecutionError::Collision);
            }
            Ok(())
        };
        for (name, _) in &self.query {
            insert(OptionField {
                header: false,
                name: name.clone(),
                ..Default::default()
            })?;
        }
        for (name, _) in &self.headers {
            insert(OptionField {
                header: true,
                name: name.clone(),
                ..Default::default()
            })?;
        }
        if let Some(o) = self.auth.as_ref().and_then(RequestAuth::option) {
            insert(o)?;
        }
        if let Some(p) = &self.pagination {
            for o in p.options() {
                insert(o.clone())?;
            }
            if let Some(path) = p.body_path() {
                insert(OptionField {
                    body: path.to_vec(),
                    ..Default::default()
                })?;
            }
        }
        if let Some(RequestAuth::ApiKeyBody { field, .. }) = &self.auth {
            insert(OptionField {
                body: vec![field.clone()],
                ..Default::default()
            })?;
        }
        for router in self.partition.iter().flat_map(Partition::routers) {
            if let Partition::List {
                option: Some(o), ..
            }
            | Partition::Parent {
                option: Some(o), ..
            }
            | Partition::ParentGrouped {
                option: Some(o), ..
            } = router
            {
                insert(o.clone())?;
            }
        }
        if let Some(c) = &self.cursor {
            for o in [&c.start_option, &c.end_option].into_iter().flatten() {
                insert(o.clone())?;
            }
            if let Some(token) = &c.sync_token {
                insert(token.token_option.clone())?;
            }
        }
        if let Some(option) = self
            .cursor
            .as_ref()
            .and_then(|c| c.sync_token.as_ref())
            .map(|c| &c.token_option)
            && !option.body.is_empty()
        {
            if matches!(
                self.body_format,
                BodyFormat::PlainText | BodyFormat::RawText
            ) || (option.form
                && self.body.is_some()
                && self.body_format != BodyFormat::UrlEncodedForm)
                || (!option.form && self.body.is_some() && self.body_format != BodyFormat::Json)
            {
                return Err(ExecutionError::Unsupported);
            }
            match self.body.as_ref() {
                Some(BodyValue::Object(body)) if declared_in(body, &option.body) => {
                    return Err(ExecutionError::Collision);
                }
                Some(BodyValue::JsonText(template)) => {
                    let text = template.static_text().ok_or(ExecutionError::Unsupported)?;
                    let value = crate::parse_strict_json(text.as_bytes())
                        .map_err(|_| ExecutionError::Configuration)?;
                    let mut at = value.as_object().ok_or(ExecutionError::Configuration)?;
                    for (index, name) in option.body.iter().enumerate() {
                        match at.get(name) {
                            None => break,
                            Some(_) if index + 1 == option.body.len() => {
                                return Err(ExecutionError::Collision);
                            }
                            Some(Value::Object(next)) => at = next,
                            Some(_) => return Err(ExecutionError::Collision),
                        }
                    }
                }
                Some(BodyValue::Object(_)) | None => {}
                Some(_) => return Err(ExecutionError::Unsupported),
            }
        }
        // An API key in the body needs an object body without that field,
        // and a cursor token in another field.
        if let Some(RequestAuth::ApiKeyBody { field, .. }) = &self.auth {
            match &self.body {
                None => {}
                Some(BodyValue::Object(body)) if !body.contains_key(field) => {}
                Some(BodyValue::Object(_)) => return Err(ExecutionError::Collision),
                Some(_) => return Err(ExecutionError::Unsupported),
            }
            if self
                .pagination
                .as_ref()
                .and_then(|p| p.body_field())
                .is_some_and(|path| path == [field.clone()])
            {
                return Err(ExecutionError::Collision);
            }
        }
        if self
            .pagination
            .as_ref()
            .and_then(|p| p.body_field())
            .is_some()
            && self.body_format == BodyFormat::PlainText
        {
            return Err(ExecutionError::Unsupported);
        }
        if let Some(field) = self.pagination.as_ref().and_then(|p| p.body_field()) {
            match self.body.as_ref() {
                Some(BodyValue::Object(body)) if declared_in(body, field) => {
                    // Catch this while compiling the plan, before credentials
                    // or source effects, instead of waiting for request building.
                    return Err(ExecutionError::Collision);
                }
                Some(BodyValue::JsonText(template)) => {
                    let text = template.static_text().ok_or(ExecutionError::Unsupported)?;
                    let value = crate::parse_strict_json(text.as_bytes())
                        .map_err(|_| ExecutionError::Configuration)?;
                    let mut at = value.as_object().ok_or(ExecutionError::Configuration)?;
                    for (index, name) in field.iter().enumerate() {
                        match at.get(name) {
                            None => break,
                            Some(_) if index + 1 == field.len() => {
                                return Err(ExecutionError::Collision);
                            }
                            Some(Value::Object(next)) => at = next,
                            Some(_) => return Err(ExecutionError::Collision),
                        }
                    }
                }
                _ => {}
            }
        }
        Ok(())
    }
}

impl Stream {
    /// Renders the request path. A config key that nobody set renders as empty text, as an
    /// undefined name does (a provider's path reads a key its spec misspells, so its
    /// request goes out with `category=`). A key the URL reads as a secret is never filled in.
    fn render_path(&self, ctx: &Context<'_>) -> Result<String> {
        let rendered = self.path.render(ctx);
        if !matches!(rendered, Err(ExecutionError::Template)) {
            return rendered;
        }
        let unset: Vec<String> = self
            .path
            .config_keys()
            .into_iter()
            .filter(|key| {
                !self.url_secrets.contains(key)
                    && crate::secret_paths::lookup(ctx.config, key).is_none()
            })
            .collect();
        if unset.is_empty() {
            return rendered;
        }
        let mut config = ctx.config.clone();
        for key in &unset {
            crate::secret_paths::insert(&mut config, key, Value::String(String::new()));
        }
        self.path.render(&Context {
            config: &config,
            partition: ctx.partition,
            interval: ctx.interval,
            state: ctx.state,
            now: ctx.now,
        })
    }

    pub(super) fn request(
        &self,
        ctx: &Context<'_>,
        pages: &PageState,
        chunk_index: Option<usize>,
    ) -> Result<HttpRequest> {
        let token = self
            .pagination
            .as_ref()
            .map(|p| p.current_token(pages))
            .filter(|token| !token.is_null());
        let mut partition_with_token;
        let scoped;
        let ctx = if let Some(token) = token {
            partition_with_token = ctx.partition.clone();
            partition_with_token.insert(crate::expression::NEXT_PAGE_TOKEN.into(), token);
            scoped = Context {
                config: ctx.config,
                partition: &partition_with_token,
                interval: ctx.interval,
                state: ctx.state,
                now: ctx.now,
            };
            &scoped
        } else {
            ctx
        };
        // A secret in the URL must not reshape it: no delimiter, escape or space (the error names
        // no value).
        for key in &self.url_secrets {
            if !scalar(secret_at(ctx.config, key)?)
                .is_ok_and(|value| super::auth::url_component_safe(&value))
            {
                return Err(ExecutionError::UnsafeRequest);
            }
        }
        let base = safe_url(&self.url.render(ctx)?)?;
        let next_url = self.pagination.as_ref().and_then(|p| p.next_url(pages));
        let mut url = if let Some(next) = next_url {
            let mut url = next_page_url(&base, next)?;
            // The credential is always Runnel's: drop a provider-chosen copy,
            // keeping every other query segment byte for byte.
            if let Some(auth) = self.auth.as_ref().and_then(RequestAuth::option)
                && !auth.header
                && let Some(query) = url.query()
            {
                let kept: Vec<&str> = query
                    .split('&')
                    .filter(|segment| {
                        url::form_urlencoded::parse(segment.as_bytes())
                            .next()
                            .is_none_or(|(k, _)| k != auth.name.as_str())
                    })
                    .collect();
                let kept = kept.join("&");
                url.set_query((!kept.is_empty()).then_some(kept.as_str()));
            }
            url
        } else {
            let path = self.render_path(ctx)?;
            if path.is_empty() {
                base.clone()
            } else {
                join_request_path(&base, &path).map_err(|_| ExecutionError::UnsafeRequest)?
            }
        };
        if url.origin() != base.origin() {
            return Err(ExecutionError::UnsafeRequest);
        }
        safe_url(url.as_str())?;
        let mut headers = BTreeMap::new();
        let mut occupied: BTreeSet<(bool, String)> = url
            .query_pairs()
            .map(|(k, _)| (false, k.into_owned()))
            .collect();
        // The runner sets a token authenticator's credential on each send;
        // reserve its header or query parameter.
        if let Some(auth) = &self.auth
            && auth.dynamic()
            && let Some(o) = auth.option()
        {
            let name = if o.header {
                o.name.to_ascii_lowercase()
            } else {
                o.name
            };
            if !occupied.insert((o.header, name)) {
                return Err(ExecutionError::Collision);
            }
        }
        // A next-page URL keeps the query parameters it already encodes:
        // Runnel drops its equal copy, and a conflicting value (another
        // partition, interval, or filter) fails before the request.
        let mut provided: BTreeMap<String, Vec<String>> = BTreeMap::new();
        if next_url.is_some() {
            for (k, v) in url.query_pairs() {
                provided
                    .entry(k.into_owned())
                    .or_default()
                    .push(v.into_owned());
            }
        }
        // Options that name a field of the JSON body, merged into the body once it is built.
        let mut body_fields: Vec<(Vec<String>, Value)> = Vec::new();
        // Whether those options are form fields (`body_data`) or JSON fields (`body_json`).
        let mut form_fields = false;
        let mut json_fields = false;
        let mut inject = |o: &OptionField, injected_values: Vec<String>| -> Result<()> {
            if !o.body.is_empty() {
                let [text] = injected_values.as_slice() else {
                    return Err(ExecutionError::Configuration);
                };
                if o.form {
                    form_fields = true;
                } else {
                    json_fields = true;
                }
                let value = if o.number {
                    text.parse::<i64>()
                        .map(Value::from)
                        .map_err(|_| ExecutionError::Configuration)?
                } else {
                    Value::String(text.clone())
                };
                if body_fields.iter().any(|(path, _)| path == &o.body) {
                    return Err(ExecutionError::Collision);
                }
                body_fields.push((o.body.clone(), value));
                return Ok(());
            }
            let name = if o.header {
                o.name.to_ascii_lowercase()
            } else {
                o.name.clone()
            };
            if !o.header
                && let Some(existing_values) = provided.get(&name)
            {
                return if existing_values == &injected_values {
                    Ok(())
                } else {
                    Err(ExecutionError::NextPageUrlRejected)
                };
            }
            if !occupied.insert((o.header, name.clone())) {
                return Err(ExecutionError::Collision);
            }
            if o.header {
                if injected_values.len() != 1
                    || !header_name_ok(&name)
                    || !header_value_ok(&injected_values[0])
                {
                    return Err(ExecutionError::UnsafeRequest);
                }
                headers.insert(name, injected_values[0].clone());
            } else {
                for value in injected_values {
                    url.query_pairs_mut().append_pair(&name, &value);
                }
            }
            Ok(())
        };
        for (k, v) in &self.query {
            let values = match v {
                // An empty value is no value: the option is dropped, as an undefined one is.
                QueryParameter::Template(value) => match value.option_values(ctx)? {
                    values if values.is_empty() => continue,
                    values => values,
                },
                QueryParameter::StaticValues(values) => values.clone(),
                QueryParameter::PropertyChunks { chunks, .. } => chunks
                    .get(chunk_index.unwrap_or_default())
                    .cloned()
                    .ok_or(ExecutionError::Budget)?,
                QueryParameter::DynamicProperties { .. } => {
                    return Err(ExecutionError::Unsupported);
                }
            };
            inject(
                &OptionField {
                    header: false,
                    name: k.clone(),
                    ..Default::default()
                },
                values,
            )?;
        }
        for (k, v) in &self.headers {
            let text = v.render_option(ctx)?;
            if text.is_empty() {
                continue;
            }
            inject(
                &OptionField {
                    header: true,
                    name: k.clone(),
                    ..Default::default()
                },
                vec![text],
            )?;
        }
        if let Some(auth) = &self.auth {
            match auth {
                RequestAuth::ApiKey { option, parts } => {
                    let mut token = String::new();
                    for part in parts {
                        match part {
                            super::auth::TokenPart::Text(text) => token.push_str(text),
                            super::auth::TokenPart::Secret(key) => {
                                token.push_str(&scalar(secret_at(ctx.config, key)?)?);
                            }
                        }
                    }
                    inject(option, vec![token])?
                }
                RequestAuth::Basic { username, password } => {
                    let username = match username {
                        BasicUser::Config(key) => scalar(secret_at(ctx.config, key)?)?,
                        BasicUser::Literal(text) => text.clone(),
                    };
                    let password = match password {
                        Some(BasicPassword::Config(key)) => scalar(secret_at(ctx.config, key)?)?,
                        Some(BasicPassword::Placeholder(text)) => text.clone(),
                        None => String::new(),
                    };
                    inject(
                        &auth.option().ok_or(ExecutionError::Configuration)?,
                        vec![format!(
                            "Basic {}",
                            BASE64_STANDARD.encode(format!("{username}:{password}"))
                        )],
                    )?;
                }
                RequestAuth::Bearer { token } => inject(
                    &auth.option().ok_or(ExecutionError::Configuration)?,
                    vec![format!("Bearer {}", scalar(secret_at(ctx.config, token)?)?)],
                )?,
                RequestAuth::ApiKeyBody { .. }
                | RequestAuth::OAuth(_)
                | RequestAuth::Jwt(_)
                | RequestAuth::Session(_)
                | RequestAuth::Legacy(_)
                // Signed just before the send, by `Runner::authorize`; a pool's credential is
                // set just before the send, by `Runner::acquire_pooled_call`.
                | RequestAuth::Sigv4(_)
                | RequestAuth::Hmac(_)
                | RequestAuth::TokenPool(_) => {}
            }
        }
        if let Some(p) = &self.pagination {
            for (o, value) in p.request_options(pages)? {
                inject(o, vec![value])?;
            }
        }
        for router in self.partition.iter().flat_map(Partition::routers) {
            let (Partition::List {
                field,
                option: Some(o),
                ..
            }
            | Partition::Parent {
                field,
                option: Some(o),
                ..
            }
            | Partition::ParentGrouped {
                field,
                option: Some(o),
                ..
            }) = router
            else {
                continue;
            };
            inject(o, {
                let value = ctx
                    .partition
                    .get(field)
                    .ok_or(ExecutionError::Configuration)?;
                match value {
                    Value::Array(values) => values
                        .iter()
                        .map(|value| {
                            if !matches!(
                                value,
                                Value::String(_) | Value::Bool(_) | Value::Number(_)
                            ) {
                                return Err(ExecutionError::Configuration);
                            }
                            scalar(value)
                        })
                        .collect::<Result<Vec<_>>>()?,
                    value => vec![scalar(value)?],
                }
            })?;
        }
        if let Some(c) = &self.cursor {
            if let Some(o) = &c.start_option {
                // The value a `start_offset` moved past the committed one; the configured start
                // is sent as written.
                let offset_value;
                let start_value = match c.kind {
                    super::cursor::CursorKind::Datetime => &ctx.interval["start_time"],
                    super::cursor::CursorKind::Incrementing => match ctx.state.get(&c.field) {
                        Some(committed) if c.start_offset != 0 => {
                            offset_value = Value::String(
                                super::cursor::integer_cursor_value(committed)?
                                    .checked_add(c.start_offset)
                                    .ok_or(ExecutionError::Response)?
                                    .to_string(),
                            );
                            &offset_value
                        }
                        Some(committed) => committed,
                        None => c
                            .start_value
                            .as_ref()
                            .ok_or(ExecutionError::Configuration)?,
                    },
                    super::cursor::CursorKind::SyncToken => {
                        return Err(ExecutionError::Configuration);
                    }
                };
                inject(o, vec![scalar(start_value)?])?;
            }
            if c.kind == super::cursor::CursorKind::Datetime
                && let Some(o) = &c.end_option
            {
                inject(o, vec![scalar(&ctx.interval["end_time"])?])?;
            }
            if let Some(token) = &c.sync_token {
                let value = ctx
                    .state
                    .get("token")
                    .and_then(Value::as_str)
                    .or(token.initial_token.as_deref());
                if let Some(value) = value {
                    inject(&token.token_option, vec![value.to_owned()])?;
                }
            }
        }
        let mut value = self.body.as_ref().map(|b| b.render(ctx, 0)).transpose()?;
        // A form field joins a form body, or makes one when the requester sends none;
        // it never mixes with a JSON field.
        let body_format = match (form_fields, json_fields) {
            (false, _) => self.body_format,
            (true, true) => return Err(ExecutionError::Configuration),
            (true, false) if self.body.is_none() => BodyFormat::UrlEncodedForm,
            (true, false) => self.body_format,
        };
        if !body_fields.is_empty() {
            let expected = if form_fields {
                BodyFormat::UrlEncodedForm
            } else {
                BodyFormat::Json
            };
            if body_format != expected {
                return Err(ExecutionError::Configuration);
            }
            let object = value
                .get_or_insert_with(|| Value::Object(Map::new()))
                .as_object_mut()
                .ok_or(ExecutionError::Configuration)?;
            for (path, field) in body_fields {
                insert_body_field(object, &path, field)?;
            }
        }
        if let Some((field, token)) = self.pagination.as_ref().and_then(|p| p.body_token(pages)) {
            let overwrites = self
                .pagination
                .as_ref()
                .is_some_and(|p| p.body_path_overwrites());
            let object = value
                .get_or_insert_with(|| Value::Object(Map::new()))
                .as_object_mut()
                .ok_or(ExecutionError::Configuration)?;
            // A rendered token is read as a Python literal, so a token that is wholly a dict
            // or list is that object (a provider's `variables`).
            let token = match token {
                Value::String(text) => {
                    crate::expression::python_literal(text).unwrap_or_else(|| token.clone())
                }
                other => other.clone(),
            };
            if overwrites {
                set_body_path(object, field, token)?;
            } else {
                insert_body_field(object, field, token)?;
            }
        }
        if self.graphql_query
            && !value
                .as_ref()
                .and_then(|body| body.get("query"))
                .and_then(Value::as_str)
                .is_some_and(|query| !query.trim().is_empty())
        {
            return Err(ExecutionError::Configuration);
        }
        if let Some(RequestAuth::ApiKeyBody { key, field, .. }) = &self.auth {
            let object = value
                .get_or_insert_with(|| Value::Object(Map::new()))
                .as_object_mut()
                .ok_or(ExecutionError::Configuration)?;
            if object.contains_key(field) {
                return Err(ExecutionError::Collision);
            }
            let key = scalar(secret_at(ctx.config, key)?)?;
            object.insert(field.clone(), key.into());
        }
        let (body, json_rpc_id) = if let Some(value) = value {
            let (bytes, content_type) = match body_format {
                BodyFormat::Json => (
                    serde_json::to_vec(&value).map_err(|_| ExecutionError::Configuration)?,
                    "application/json",
                ),
                BodyFormat::PlainText => (
                    value
                        .as_str()
                        .ok_or(ExecutionError::Configuration)?
                        .as_bytes()
                        .to_vec(),
                    "text/plain; charset=utf-8",
                ),
                BodyFormat::RawText => (
                    value
                        .as_str()
                        .ok_or(ExecutionError::Configuration)?
                        .as_bytes()
                        .to_vec(),
                    "",
                ),
                BodyFormat::UrlEncodedForm => {
                    let object = value.as_object().ok_or(ExecutionError::Configuration)?;
                    let mut serializer = url::form_urlencoded::Serializer::new(String::new());
                    for (key, value) in object {
                        serializer.append_pair(key, &scalar(value)?);
                    }
                    (
                        serializer.finish().into_bytes(),
                        "application/x-www-form-urlencoded",
                    )
                }
            };
            if bytes.len() > 1024 * 1024 {
                return Err(ExecutionError::Budget);
            }
            let configured_content_type = headers
                .keys()
                .find(|name| name.eq_ignore_ascii_case("content-type"))
                .cloned();
            if content_type.is_empty() {
                // A raw body names no content type of its own.
            } else if let Some(name) = configured_content_type {
                // A vendor type with a `+json` suffix is JSON as much as `application/json` is.
                let json_suffix = content_type == "application/json"
                    && headers[&name]
                        .split(';')
                        .next()
                        .is_some_and(|media| media.trim().to_ascii_lowercase().ends_with("+json"));
                if !json_suffix && !headers[&name].eq_ignore_ascii_case(content_type) {
                    return Err(ExecutionError::Configuration);
                }
            } else {
                headers.insert("content-type".into(), content_type.into());
            }
            let id = if self.json_rpc {
                let object = value.as_object().ok_or(ExecutionError::Configuration)?;
                if object.get("jsonrpc") != Some(&Value::String("2.0".into()))
                    || object.get("method").and_then(Value::as_str).is_none()
                {
                    return Err(ExecutionError::Configuration);
                }
                let id = object
                    .get("id")
                    .filter(|id| id.is_string() || id.as_number().is_some())
                    .ok_or(ExecutionError::Configuration)?;
                Some(id.clone())
            } else {
                None
            };
            (Some(bytes), id)
        } else {
            (None, None)
        };
        Ok(HttpRequest {
            transport: self.transport,
            url: url.into(),
            method: self.method,
            headers,
            body,
            json_rpc_id,
        })
    }
}

/// The credential a reference path names in the resolved config.
fn secret_at<'a>(config: &'a Map<String, Value>, path: &str) -> Result<&'a Value> {
    crate::secret_paths::lookup(config, path).ok_or(ExecutionError::Secret)
}

/// Whether a declared body already holds the field a cursor token goes into: the whole path, or
/// a place on the way that is not an object (the token would overwrite it).
fn declared_in(body: &BTreeMap<String, BodyValue>, path: &[String]) -> bool {
    let Some((first, rest)) = path.split_first() else {
        return false;
    };
    match (body.get(first), rest.is_empty()) {
        (None, _) => false,
        (Some(_), true) => true,
        (Some(BodyValue::Object(next)), false) => declared_in(next, rest),
        (Some(_), false) => true,
    }
}

/// Sets `path` in a JSON object, replacing what was there (a `field_path` option assigns, as the
/// nested injection does); a place on the way that is not an object is a collision.
fn set_body_path(object: &mut Map<String, Value>, path: &[String], value: Value) -> Result<()> {
    let Some((last, parents)) = path.split_last() else {
        return Err(ExecutionError::Configuration);
    };
    let mut current = object;
    for name in parents {
        current = current
            .entry(name.clone())
            .or_insert_with(|| Value::Object(Map::new()))
            .as_object_mut()
            .ok_or(ExecutionError::Collision)?;
    }
    current.insert(last.clone(), value);
    Ok(())
}

#[cfg(test)]
#[path = "../../tests/unit/execution/request/join_tests.rs"]
mod join_tests;

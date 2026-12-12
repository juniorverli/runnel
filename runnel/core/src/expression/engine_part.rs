//! A template the native grammar does not recognise, evaluated by the engine behind the
//! `template_engine` seam. The template stays usable only when the engine's reading of it can name
//! every `config` key it reads, so the callers' secret checks, which compare those keys with the
//! connection's secret references, hold for it exactly as for the native grammar.
use super::{Context, Page, Result, invalid};
use crate::execution::ExecutionError;
use crate::template_engine::{
    Facts, Failure, Headers, Inputs, Profile, Program, Refusal, map_to_value, to_value,
};
use minijinja::Value as Engine;
use serde_json::{Map, Value};

#[cfg(test)]
use std::{cell::RefCell, collections::BTreeSet};

#[cfg(test)]
thread_local! {
    /// The distinct template sources this thread parsed with the engine, each once however many
    /// times it was parsed (`repo_manifest_tests` names the sources a manifest may keep).
    pub(super) static ENGINE_SOURCES: RefCell<BTreeSet<String>> =
        const { RefCell::new(BTreeSet::new()) };
}

/// The names every template may read.
const REQUEST_NAMES: &[&str] = &[
    // A component's `$parameters`: empty where none were declared, so a read of one reads nothing,
    // as in the CDK (one provider's `parameters.path`, another's `parameters['name']`).
    "parameters",
    "next_page_token",
    "stream_partition",
    "stream_slice",
    "stream_interval",
    "stream_state",
    "components_values",
];

/// Where a page is read, a template also reads the record, the response and what came with it.
const PAGE_NAMES: &[&str] = &[
    "stream_partition",
    "stream_slice",
    "stream_interval",
    "stream_state",
    "components_values",
    "record",
    "raw_schema",
    "last_record",
    "response",
    "headers",
    "parameters",
    "last_page_size",
    "last_page_token_value",
    "page_size",
];

/// The error for a template the native grammar failed on with `native` and the engine refused:
/// outside the supported set it has its own error, and otherwise the native failure stands.
pub(super) fn refused(native: ExecutionError, refusal: Refusal) -> ExecutionError {
    match refusal {
        Refusal::Unsupported => ExecutionError::TemplateUnsupported,
        Refusal::Invalid => native,
    }
}

#[derive(Clone, Debug)]
pub(super) struct EnginePart {
    source: String,
    program: Program,
}

impl PartialEq for EnginePart {
    fn eq(&self, other: &Self) -> bool {
        self.source == other.source
    }
}
impl Eq for EnginePart {}

fn to_val(map: &Map<String, Value>) -> Result<Engine> {
    map_to_value(map).map_err(|_| invalid())
}

impl EnginePart {
    fn compile(
        source: &str,
        variables: &[&str],
        profile: Profile,
    ) -> std::result::Result<Self, Refusal> {
        let program = Program::compile(source, variables, profile)?;
        #[cfg(test)]
        ENGINE_SOURCES.with(|sources| sources.borrow_mut().insert(source.to_owned()));
        Ok(Self {
            source: source.to_owned(),
            program,
        })
    }

    /// `page` says whether the template sits where a page is read (a record, a response), which
    /// decides the names it may use.
    pub(super) fn parse(source: &str, page: bool) -> std::result::Result<Self, Refusal> {
        Self::parse_with(source, page, Profile::Request)
    }

    /// As [`EnginePart::parse`], for a record environment: no clock and no random macro.
    pub(super) fn parse_with(
        source: &str,
        page: bool,
        profile: Profile,
    ) -> std::result::Result<Self, Refusal> {
        let variables = if page { PAGE_NAMES } else { REQUEST_NAMES };
        Self::compile(source, variables, profile)
    }

    /// A response filter receives the request URL in addition to the page context.
    /// Keep that name out of the other template contexts.
    pub(super) fn parse_response_predicate(source: &str) -> std::result::Result<Self, Refusal> {
        let mut variables = PAGE_NAMES.to_vec();
        variables.push("request_url");
        Self::compile(source, &variables, Profile::Request)
    }

    /// A config-normalization condition: the CDK also hands it the `value` a field is about to
    /// take, which `evaluate` reads from the page's last record.
    pub(super) fn parse_condition(source: &str) -> std::result::Result<Self, Refusal> {
        Self::compile(source, &["value"], Profile::Request)
    }

    fn facts(&self) -> &Facts {
        self.program.facts()
    }

    pub(super) fn config_keys(&self) -> &[String] {
        &self.facts().config_keys
    }

    /// The dotted path of a template that is one chain of config reads whose defaults are empty
    /// (`{{ config.get('credentials', {}).get('client_secret', '') }}`): the read the native
    /// grammar spells `{{ config['credentials']['client_secret'] }}`, and nothing else.
    pub(super) fn sole_chain_path(&self) -> Option<String> {
        use std::sync::LazyLock;
        static WHOLE: LazyLock<regex::Regex> = LazyLock::new(|| {
            regex::Regex::new(
                r#"^\{\{\s*config((?:\.get\(\s*['"][\w-]+['"]\s*(?:,\s*(?:''|""|\{\}))?\s*\)|\[\s*['"][\w-]+['"]\s*\]|\.[A-Za-z_]\w*)+)(?:\s*\|\s*tojson)?\s*\}\}$"#,
            )
            .expect("a fixed pattern")
        });
        static KEY: LazyLock<regex::Regex> = LazyLock::new(|| {
            regex::Regex::new(
                r#"(?:\.get\(\s*['"]([\w-]+)['"]|\[\s*['"]([\w-]+)['"]\s*\]|\.([A-Za-z_]\w*))"#,
            )
            .expect("a fixed pattern")
        });
        let captures = WHOLE.captures(self.source.trim())?;
        let keys: Vec<String> = KEY
            .captures_iter(captures.get(1)?.as_str())
            .filter_map(|key| {
                (1..=3)
                    .find_map(|group| key.get(group))
                    .map(|m| m.as_str().to_owned())
            })
            .collect();
        (!keys.is_empty() && !keys.iter().any(|key| key == "get")).then(|| keys.join("."))
    }

    pub(super) fn whole_config_reads(&self) -> Vec<String> {
        self.facts().whole_config_reads()
    }

    pub(super) fn parameter_keys(&self) -> &[String] {
        &self.facts().parameter_keys
    }

    pub(super) fn component_keys(&self) -> &[String] {
        &self.facts().component_keys
    }

    pub(super) fn nondeterministic(&self) -> bool {
        self.facts().nondeterministic
    }

    pub(super) fn is_expression(&self) -> bool {
        self.facts().is_expression
    }

    pub(super) fn bounded_compatible(&self) -> bool {
        self.facts().bounded_compatible
    }

    /// Evaluates the audited scalar-oriented subset under a cumulative allocation allowance: the
    /// values the template reads and the value it returns are charged against `allowance`.
    pub(super) fn evaluate_bounded(
        &self,
        ctx: &Context<'_>,
        page: &Page<'_>,
        allowance: usize,
    ) -> Result<Value> {
        if !self.bounded_compatible() {
            return Err(invalid());
        }
        let mut charged = 0usize;
        for (name, bytes) in [
            (
                "response",
                crate::execution::retained_value_bytes(page.response),
            ),
            (
                "headers",
                crate::execution::retained_value_bytes(page.headers),
            ),
            (
                "parameters",
                crate::execution::retained_value_bytes(page.parameters),
            ),
            (
                "record",
                crate::execution::retained_value_bytes(page.record),
            ),
            (
                "last_record",
                crate::execution::retained_value_bytes(page.last_record),
            ),
        ] {
            if self.facts().names.iter().any(|read| read == name) {
                charged = charged.saturating_add(bytes);
            }
        }
        if charged > allowance {
            return Err(ExecutionError::Budget);
        }
        let inputs = Self::inputs(ctx, Some(page))?;
        let value = match self.program.evaluate(&inputs) {
            Ok(value) => value,
            Err(Failure::Budget) => return Err(ExecutionError::Budget),
            Err(Failure::Undefined) => Value::Null,
            Err(Failure::Other) => return Err(invalid()),
        };
        if matches!(value, Value::Array(_) | Value::Object(_)) {
            return Err(invalid());
        }
        if charged.saturating_add(crate::execution::retained_value_bytes(&value)) > allowance {
            return Err(ExecutionError::Budget);
        }
        Ok(value)
    }

    /// The names a CDK template reads, from the context and, where there is one, the page.
    fn inputs(ctx: &Context<'_>, page: Option<&Page<'_>>) -> Result<Inputs> {
        let mut inputs = Inputs::new(ctx.now);
        // The page token is the request's, not part of the partition a template reads.
        let mut visible = ctx.partition.clone();
        let token = visible.remove(super::NEXT_PAGE_TOKEN);
        let partition = to_val(&visible)?;
        // The CDK's `next_page_token` is a mapping once a page was read and `None` before.
        let wrapped = token.map_or(Value::Null, |token| {
            Value::Object(Map::from_iter([("next_page_token".to_owned(), token)]))
        });
        let from = |value: &Value| to_value(value).map_err(|_| invalid());
        inputs.insert("next_page_token", from(&wrapped)?);
        inputs.insert("config", to_val(ctx.config)?);
        inputs.insert("parameters", from(&Value::Object(Map::new()))?);
        inputs.insert("stream_partition", partition);
        // The CDK's slice carries the interval beside the partition: `stream_slice.start_time`.
        let mut slice = visible.clone();
        for (key, value) in ctx.interval {
            slice.entry(key.clone()).or_insert_with(|| value.clone());
        }
        inputs.insert("stream_slice", to_val(&slice)?);
        inputs.insert("stream_interval", to_val(ctx.interval)?);
        inputs.insert("stream_state", to_val(ctx.state)?);
        if let Some(values) = ctx.partition.get(super::COMPONENTS_VALUES) {
            inputs.insert("components_values", from(values)?);
        }
        if let Some(page) = page {
            inputs.insert("record", from(page.record)?);
            inputs.insert("raw_schema", from(page.record)?);
            inputs.insert("last_record", from(page.last_record)?);
            inputs.insert("value", from(page.last_record)?);
            inputs.insert("response", from(page.response)?);
            inputs.insert(
                "headers",
                Headers::value(page.headers).map_err(|_| invalid())?,
            );
            inputs.insert("parameters", from(page.parameters)?);
            inputs.insert(
                "last_page_size",
                Engine::from(i64::try_from(page.last_page_size).map_err(|_| invalid())?),
            );
            // The CDK's token of the page being read, `None` on the first page.
            inputs.insert(
                "last_page_token_value",
                page.last_page_token_value
                    .map_or(Ok(Engine::from(())), from)?,
            );
            if let Some(size) = page.page_size {
                inputs.insert(
                    "page_size",
                    Engine::from(i64::try_from(size).map_err(|_| invalid())?),
                );
            }
        }
        Ok(inputs)
    }

    /// A lone `{{ expression }}` keeps its type, anything else is text. A name or key that is not
    /// there, used as a value, is "no value" to the CDK, and so it is here.
    pub(super) fn evaluate(&self, ctx: &Context<'_>, page: Option<&Page<'_>>) -> Result<Value> {
        self.evaluate_with(&Self::inputs(ctx, page)?)
    }

    /// The caller supplies the sanitized URL only for response predicates.
    pub(super) fn evaluate_response_predicate(
        &self,
        ctx: &Context<'_>,
        page: &Page<'_>,
        request_url: &str,
    ) -> Result<Value> {
        let mut inputs = Self::inputs(ctx, Some(page))?;
        inputs.insert("request_url", Engine::from(request_url));
        self.evaluate_with(&inputs)
    }

    fn evaluate_with(&self, inputs: &Inputs) -> Result<Value> {
        match self.program.evaluate(inputs) {
            Ok(value) => Ok(value),
            Err(Failure::Undefined) => Ok(Value::Null),
            Err(Failure::Budget) => Err(ExecutionError::Budget),
            Err(Failure::Other) => Err(invalid()),
        }
    }

    pub(super) fn render(&self, ctx: &Context<'_>, page: Option<&Page<'_>>) -> Result<String> {
        match self.program.render(&Self::inputs(ctx, page)?) {
            Ok(text) => Ok(text),
            Err(Failure::Undefined) => Ok(String::new()),
            Err(Failure::Budget) => Err(ExecutionError::Budget),
            Err(Failure::Other) => Err(invalid()),
        }
    }

    /// Whether every variable the template reads is one of `allowed`, or one it defines itself.
    /// Each place a template can sit gives it different names (a record filter has no
    /// `response`, a response predicate has no `config`), and the engine keeps to that.
    pub(super) fn reads_only(&self, allowed: &[&str]) -> bool {
        self.facts()
            .external_names
            .iter()
            .all(|name| allowed.contains(&name.as_str()))
    }

    /// Whether the template reads any of `names`.
    pub(super) fn reads_any(&self, names: &[&str]) -> bool {
        self.facts()
            .external_names
            .iter()
            .any(|name| names.contains(&name.as_str()))
    }
}

#[cfg(test)]
#[path = "../../tests/unit/expression/engine_part_tests.rs"]
mod tests;

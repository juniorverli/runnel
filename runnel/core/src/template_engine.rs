//! The one engine for the template forms the native grammar does not read: MiniJinja behind a
//! single seam. A template is read before it runs (`compile`), and only a template inside the
//! supported set becomes a [`Program`]; any other is refused before a request is made.
//!
//! The engine is bounded and secret-aware:
//! - a source of at most 16 KiB, at most 32 statements, 4096 nodes, nesting of 16 statements;
//! - a fuel limit per render, a recursion limit, and a limit of 64 KiB on every text a render or
//!   an operator builds;
//! - no `include`, `import`, `extends`, `macro`, `call`, `with`, `filter` or `do` (the engine is
//!   built without them), no loader, no filesystem and no network;
//! - no clock or random macro in a record environment (an event's templates);
//! - an error never carries a value: every failure here is a rule's name, and the callers map it
//!   to a unit error.
//!
//! `docs/architecture/minijinja-replacement-note.md` records the design.
mod compile;
mod convert;
mod datetime;
mod functions;

use chrono::{DateTime, Utc};
use minijinja::machinery::ast::Stmt;
use minijinja::syntax::SyntaxConfig;
use minijinja::{Environment, ErrorKind, Value};
use serde_json::Value as Json;
use std::sync::{Arc, LazyLock};

pub(crate) use convert::{Headers, map_to_value, to_value};

/// The longest source a template may have.
pub(crate) const MAX_SOURCE_BYTES: usize = 16 * 1024;
/// The longest text a render or an operator may build.
pub(crate) const MAX_TEXT_BYTES: usize = 64 * 1024;

/// What a template may call.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Profile {
    /// A request, a response or a record transformation: the CDK's macros, clock included.
    Request,
    /// A template over a record alone (an event's key, condition and attributes): no clock and no
    /// random macro is registered.
    Record,
}

/// Why a template is not a [`Program`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Refusal {
    /// The text is not a template the engine reads (syntax, size or a literal it cannot hold).
    Invalid,
    /// The text is a template, outside the supported set: a name, function, filter, test, method
    /// or statement the set leaves out, or a `config` read that names no key.
    Unsupported,
}

/// Why a render failed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Failure {
    /// A name or key that is not there, used as if it were: the CDK reads it as "no value".
    Undefined,
    /// The render spent its fuel, or built more than the limits allow.
    Budget,
    Other,
}

/// What a template reads, found without running it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Facts {
    /// The first key of every `config` read.
    pub config_keys: Vec<String>,
    /// The key of every `parameters` read.
    pub parameter_keys: Vec<String>,
    /// The first key of every `components_values` read (a dynamic stream's mapping reads them).
    pub component_keys: Vec<String>,
    /// Whether the template reads the clock or a random value, so two renders can differ.
    pub nondeterministic: bool,
    /// Every variable the template reads, `config` and `parameters` included.
    pub names: Vec<String>,
    /// Reads not definitely supplied by a preceding local assignment in the current scope.
    pub external_names: Vec<String>,
    /// The names the template defines itself with `set` and `for`.
    pub locals: Vec<String>,
    /// The literal path of every `config` read, each step of a chain counted
    /// (`config.get('a', {}).get('b')` records `a` and `a.b`).
    pub config_reads: Vec<Vec<String>>,
    /// Whether the template is a lone `{{ expression }}`.
    pub is_expression: bool,
    /// Whether the template stays inside the scalar-oriented subset a caller can bound by
    /// accounting for the values it reads and the value it returns.
    pub bounded_compatible: bool,
}

impl Facts {
    /// The config paths read as a value, not only subscripted further: for
    /// `config.get('credentials', {}).get('auth_type')` that is `credentials.auth_type`, not
    /// `credentials`. A secret is read only where such a path names it, or an object holding it.
    pub(crate) fn whole_config_reads(&self) -> Vec<String> {
        let count = |path: &[String]| {
            self.config_reads
                .iter()
                .filter(|read| read.as_slice() == path)
                .count()
        };
        let mut whole = Vec::new();
        for path in &self.config_reads {
            let longer = self
                .config_reads
                .iter()
                .filter(|read| read.len() == path.len() + 1 && read.starts_with(path))
                .count();
            if count(path) > longer {
                let joined = path.join(".");
                if !whole.contains(&joined) {
                    whole.push(joined);
                }
            }
        }
        whole
    }
}

/// The variables of one evaluation, and the run's clock.
pub(crate) struct Inputs {
    pairs: Vec<(String, Value)>,
    now: DateTime<Utc>,
}

impl Inputs {
    pub(crate) fn new(now: DateTime<Utc>) -> Self {
        Self {
            pairs: Vec::new(),
            now,
        }
    }

    pub(crate) fn insert(&mut self, name: &str, value: Value) {
        self.pairs.retain(|(known, _)| known != name);
        self.pairs.push((name.to_owned(), value));
    }

    fn context(&self) -> Value {
        let mut pairs: Vec<(String, Value)> = self.pairs.clone();
        pairs.push((
            functions::NOW.to_owned(),
            Value::from(self.now.timestamp_micros()),
        ));
        Value::from_pairs(pairs)
    }
}

static REQUEST: LazyLock<Environment<'static>> =
    LazyLock::new(|| functions::environment(Profile::Request));
static RECORD: LazyLock<Environment<'static>> =
    LazyLock::new(|| functions::environment(Profile::Record));

const TEMPLATE: &str = "t";

#[cfg(test)]
thread_local! {
    /// Where the last refusal of this thread came from, for a failing test to print.
    static DETAIL: std::cell::RefCell<String> = const { std::cell::RefCell::new(String::new()) };
}

/// Where the last refusal of this thread came from (tests only).
#[cfg(test)]
pub(crate) fn last_refusal_detail() -> String {
    DETAIL.with(|detail| detail.borrow().clone())
}

#[cfg(test)]
pub(crate) fn note_refusal(detail: String) {
    DETAIL.with(|text| *text.borrow_mut() = detail);
}

/// A syntax or build failure. The engine's own message is kept for tests only: it may quote the
/// template, and a template may have read a credential.
fn invalid(step: &str, error: &dyn std::fmt::Display) -> Refusal {
    #[cfg(test)]
    note_refusal(format!("{step}: {error}"));
    #[cfg(not(test))]
    let _ = (step, error);
    Refusal::Invalid
}

/// A template read and checked, ready to run.
#[derive(Clone)]
pub(crate) struct Program {
    env: Arc<Environment<'static>>,
    /// The program text of a lone expression, which keeps its type when evaluated.
    expression: Option<Arc<str>>,
    facts: Facts,
}

impl std::fmt::Debug for Program {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Neither the source nor a value: the facts name only keys the template reads.
        f.debug_struct("Program")
            .field("facts", &self.facts)
            .finish()
    }
}

impl Program {
    /// Reads `source` and checks it against the supported set, with `variables` as the names the
    /// place it sits in offers.
    pub(crate) fn compile(
        source: &str,
        variables: &[&str],
        profile: Profile,
    ) -> Result<Self, Refusal> {
        if source.len() > MAX_SOURCE_BYTES {
            return Err(Refusal::Invalid);
        }
        static LEFT_OUT: LazyLock<regex::Regex> = LazyLock::new(|| {
            regex::Regex::new(
                r"\{%[-+]?\s*(include|import|extends|from|macro|call|block|with|filter|do|autoescape|raw|continue|break)\b",
            )
            .expect("a fixed pattern")
        });
        // Statements the engine is built without: refused by name, not as a syntax error.
        if LEFT_OUT.is_match(source) {
            return Err(Refusal::Unsupported);
        }
        let syntax = SyntaxConfig::builder()
            .keep_trailing_newline(true)
            .build()
            .map_err(|error| invalid("syntax", &error))?;
        let parsed = minijinja::machinery::parse(source, TEMPLATE, syntax)
            .map_err(|error| invalid("parse", &error))?;
        let Stmt::Template(root) = &parsed else {
            return Err(Refusal::Invalid);
        };
        let body = &root.children;
        let mut reader = compile::Reader::new(variables, profile);
        reader.statements(body)?;
        let mut facts = reader.facts;
        facts.is_expression = matches!(body.as_slice(), [Stmt::EmitExpr(_)]);
        facts.bounded_compatible = compile::bounded_compatible(body);

        let mut text = String::new();
        compile::write_statements(body, &mut text)?;
        let expression = match body.as_slice() {
            [Stmt::EmitExpr(emit)] => {
                let mut expression = String::new();
                compile::write_expr(&emit.expr, &mut expression)?;
                Some(Arc::<str>::from(expression))
            }
            _ => None,
        };
        let mut env = match profile {
            Profile::Request => REQUEST.clone(),
            Profile::Record => RECORD.clone(),
        };
        env.add_template_owned(TEMPLATE, text.clone())
            .map_err(|error| invalid(&format!("template {text}"), &error))?;
        if let Some(expression) = &expression {
            env.compile_expression_owned(expression.to_string())
                .map_err(|error| invalid(&format!("expression {expression}"), &error))?;
        }
        Ok(Self {
            env: Arc::new(env),
            expression,
            facts,
        })
    }

    pub(crate) fn facts(&self) -> &Facts {
        &self.facts
    }

    fn failure(error: &minijinja::Error) -> Failure {
        match error.kind() {
            ErrorKind::UndefinedError => Failure::Undefined,
            ErrorKind::OutOfFuel => Failure::Budget,
            _ => Failure::Other,
        }
    }

    /// The text the template renders to.
    pub(crate) fn render(&self, inputs: &Inputs) -> Result<String, Failure> {
        let template = self
            .env
            .get_template(TEMPLATE)
            .map_err(|_| Failure::Other)?;
        let text = template
            .render(inputs.context())
            .map_err(|error| Self::failure(&error))?;
        if text.len() > MAX_TEXT_BYTES {
            return Err(Failure::Budget);
        }
        Ok(text)
    }

    /// The value of the template: a lone `{{ expression }}` keeps the type it computes, and
    /// anything else is the rendered text.
    pub(crate) fn evaluate(&self, inputs: &Inputs) -> Result<Json, Failure> {
        let Some(expression) = &self.expression else {
            return self.render(inputs).map(Json::String);
        };
        let value = self
            .env
            .compile_expression_owned(expression.to_string())
            .map_err(|_| Failure::Other)?
            .eval(inputs.context())
            .map_err(|error| Self::failure(&error))?;
        convert::to_json(&value).map_err(|_| Failure::Other)
    }
}

#[cfg(test)]
#[path = "../tests/unit/template_engine/tests.rs"]
mod tests;

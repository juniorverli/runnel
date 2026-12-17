//! Reading a template before it runs. One walk over the parsed tree decides whether the template
//! is in the supported set and what it reads, and a second writes the program the engine runs.
//!
//! This is where the secret rule is kept: a credential reaches a template only through `config`,
//! so a template is usable only when every mention of `config` names its key as a literal
//! (`config['k']`, `config.k`, `config.get('k')`). Any other mention (`config` passed on whole,
//! `config[name]`, a loop over it) could reach a key the caller never checked, and the template is
//! refused. The caller compares the keys found here with its secret references exactly as it does
//! for the keys of the native grammar.
//!
//! The program the engine runs is written from the checked tree, not taken from the author's text:
//! text between tags becomes a string literal, every operator that can grow a value goes through a
//! bounded function, and no name outside the supported set can appear in it.
use minijinja::machinery::ast::{BinOpKind, CallArg, CompareOpKind, Expr, Stmt, UnaryOpKind};
use minijinja::value::ValueKind;

use super::{Facts, Profile, Refusal};

/// The most statements, and the deepest nesting, a template may have; the most nodes it may hold.
const MAX_STATEMENTS: usize = 32;
const MAX_NESTING: usize = 16;
const MAX_EXPRESSION_DEPTH: usize = 64;
const MAX_NODES: usize = 4096;

/// The template functions, which are the only functions a template may call.
const MACROS: &[&str] = &[
    "now_utc",
    "today_utc",
    "today_with_timezone",
    "timestamp",
    "str_to_datetime",
    "max",
    "min",
    "day_delta",
    "duration",
    "format_datetime",
    "sanitize_url",
    "camel_case_to_snake_case",
    "generate_uuid",
];

/// The macros that read the clock or a random value, so two renders can differ. A record template
/// (an event's key, condition or attribute) is given none of them.
pub(super) const NONDETERMINISTIC: &[&str] = &[
    "now_utc",
    "today_utc",
    "today_with_timezone",
    "day_delta",
    "generate_uuid",
];

/// The filters a template may name.
const FILTERS: &[&str] = &[
    "hash",
    "base64encode",
    "base64decode",
    "base64binascii_decode",
    "string",
    "regex_search",
    "regex_replace",
    "hmac",
    "default",
    "d",
    "abs",
    "int",
    "float",
    "length",
    "count",
    "lower",
    "upper",
    "capitalize",
    "title",
    "trim",
    "replace",
    "first",
    "last",
    "list",
    "reverse",
    "join",
    "sum",
    "min",
    "max",
    "round",
    "sort",
    "unique",
    "items",
    "attr",
    "tojson",
    "urlencode",
    "map",
    "select",
    "reject",
    "selectattr",
    "rejectattr",
];

/// The tests a template may name.
const TESTS: &[&str] = &[
    "defined",
    "undefined",
    "none",
    "string",
    "number",
    "integer",
    "float",
    "boolean",
    "true",
    "false",
    "mapping",
    "sequence",
    "iterable",
    "lower",
    "upper",
    "even",
    "odd",
    "divisibleby",
    "eq",
    "equalto",
    "==",
    "sameas",
    "ne",
    "!=",
    "lt",
    "<",
    "le",
    "<=",
    "gt",
    ">",
    "ge",
    ">=",
    "in",
];

/// The methods a template may call on a value.
const METHODS: &[&str] = &[
    "lower",
    "upper",
    "strip",
    "lstrip",
    "rstrip",
    "format",
    "startswith",
    "endswith",
    "replace",
    "split",
    "join",
    "find",
    "count",
    "capitalize",
    "title",
    "isdigit",
    "isalpha",
    "zfill",
    "removeprefix",
    "removesuffix",
    "get",
    "keys",
    "values",
    "items",
    "copy",
    "index",
    "strftime",
    "isoformat",
    "date",
    "timestamp",
    "weekday",
    "isoweekday",
    "total_seconds",
];

/// Attribute names that are dict methods. Jinja reads `d.items` as the method, so a template that
/// writes one as a key is not reading what its author meant.
const DICT_METHODS: &[&str] = &[
    "get",
    "items",
    "keys",
    "values",
    "update",
    "pop",
    "copy",
    "setdefault",
    "clear",
    "popitem",
    "fromkeys",
];

/// How many arguments (positional and keyword together) the template functions and filters and the Python
/// methods take: the fewest and the most. A name not listed takes any number.
const ARITY: &[(char, &str, usize, usize)] = &[
    // Macros.
    ('f', "now_utc", 0, 0),
    ('f', "today_utc", 0, 0),
    ('f', "today_with_timezone", 1, 1),
    ('f', "timestamp", 1, 1),
    ('f', "str_to_datetime", 1, 1),
    ('f', "day_delta", 1, 2),
    ('f', "duration", 1, 1),
    ('f', "format_datetime", 2, 3),
    ('f', "sanitize_url", 1, 1),
    ('f', "camel_case_to_snake_case", 1, 1),
    ('f', "generate_uuid", 0, 0),
    // The template filters.
    ('F', "hash", 0, 2),
    ('F', "base64encode", 0, 0),
    ('F', "base64decode", 0, 0),
    ('F', "base64binascii_decode", 0, 0),
    ('F', "string", 0, 0),
    ('F', "regex_search", 1, 1),
    ('F', "regex_replace", 2, 2),
    ('F', "hmac", 1, 2),
    // Methods.
    ('m', "get", 1, 2),
    ('m', "keys", 0, 0),
    ('m', "values", 0, 0),
    ('m', "items", 0, 0),
    ('m', "copy", 0, 0),
    ('m', "lower", 0, 0),
    ('m', "upper", 0, 0),
    ('m', "capitalize", 0, 0),
    ('m', "title", 0, 0),
    ('m', "isdigit", 0, 0),
    ('m', "isalpha", 0, 0),
    ('m', "strip", 0, 1),
    ('m', "lstrip", 0, 1),
    ('m', "rstrip", 0, 1),
    ('m', "startswith", 1, 1),
    ('m', "endswith", 1, 1),
    ('m', "replace", 0, 7),
    ('m', "split", 0, 2),
    ('m', "join", 1, 1),
    ('m', "find", 1, 1),
    ('m', "count", 1, 1),
    ('m', "zfill", 1, 1),
    ('m', "removeprefix", 1, 1),
    ('m', "removesuffix", 1, 1),
    ('m', "index", 1, 1),
    ('m', "strftime", 1, 1),
    ('m', "isoformat", 0, 2),
    ('m', "date", 0, 0),
    ('m', "weekday", 0, 0),
    ('m', "isoweekday", 0, 0),
    ('m', "total_seconds", 0, 0),
];

/// Whether `args` fit the arity of the function (`f`), template filter (`F`) or method (`m`) called `name`.
/// The Jinja filters take what the engine takes, and a name not listed takes any number.
fn arity_ok(name: &str, args: &[CallArg<'_>], kind: char) -> bool {
    let (low, high) = ARITY
        .iter()
        .find(|(known_kind, known, _, _)| *known_kind == kind && *known == name)
        .map_or((0, usize::MAX), |(_, _, low, high)| (*low, *high));
    args.len() >= low && args.len() <= high
}

type Check = Result<(), Refusal>;

#[track_caller]
fn unsupported() -> Refusal {
    #[cfg(test)]
    super::note_refusal(format!(
        "outside the supported set at {}",
        std::panic::Location::caller()
    ));
    Refusal::Unsupported
}

fn note(names: &mut Vec<String>, name: &str) {
    if !names.iter().any(|known| known == name) {
        names.push(name.to_owned());
    }
}

fn is_var(expr: &Expr<'_>, name: &str) -> bool {
    matches!(expr, Expr::Var(var) if var.id == name)
}

/// A string literal's text, or the text of a constant expression over literals
/// (`config['query_' + 'activities']`).
fn literal_key(expr: &Expr<'_>) -> Option<String> {
    expr.as_const()
        .and_then(|value| value.as_str().map(str::to_owned))
}

/// The receiver a read goes through: `(x or {})` reads `x`, because the empty dict holds no key to
/// read. Any other fallback, and `and`, stay as they are.
fn read_receiver<'e, 'a>(expr: &'e Expr<'a>) -> &'e Expr<'a> {
    if let Expr::BinOp(op) = expr
        && matches!(op.op, BinOpKind::ScOr)
        && matches!(&op.right, Expr::Map(map) if map.keys.is_empty())
    {
        return read_receiver(&op.left);
    }
    expr
}

/// The literal path a chain of `config` reads names: `config['a']`, `config.a`, `config.get('a')`,
/// and each further `['b']`, `.b` or `.get('b')` after it.
fn config_chain(expr: &Expr<'_>) -> Option<Vec<String>> {
    let step = |inner: &Expr<'_>, key: String| -> Option<Vec<String>> {
        if is_var(inner, "config") {
            return Some(vec![key]);
        }
        let mut path = config_chain(read_receiver(inner))?;
        path.push(key);
        Some(path)
    };
    match expr {
        Expr::GetAttr(attr) if !DICT_METHODS.contains(&attr.name) => {
            step(&attr.expr, attr.name.to_owned())
        }
        Expr::GetItem(item) => step(&item.expr, literal_key(&item.subscript_expr)?),
        Expr::Call(call) => match &call.expr {
            Expr::GetAttr(attr) if attr.name == "get" => {
                let Some(CallArg::Pos(first)) = call.args.first() else {
                    return None;
                };
                step(&attr.expr, literal_key(first)?)
            }
            _ => None,
        },
        _ => None,
    }
}

/// The checks and the facts of one template.
pub(super) struct Reader<'a> {
    variables: &'a [&'a str],
    profile: Profile,
    pub(super) facts: Facts,
    /// Names the template assigns itself with `set` and `for`; each may be read.
    locals: Vec<String>,
    /// Names definitely assigned where the walk is.
    scoped: Vec<String>,
    nodes: usize,
}

impl<'a> Reader<'a> {
    pub(super) fn new(variables: &'a [&'a str], profile: Profile) -> Self {
        Self {
            variables,
            profile,
            facts: Facts::default(),
            locals: Vec::new(),
            scoped: Vec::new(),
            nodes: 0,
        }
    }

    fn known(&self, name: &str) -> bool {
        self.variables.contains(&name) || self.locals.iter().any(|local| local == name)
    }

    fn note_read(&mut self, name: &str) {
        note(&mut self.facts.names, name);
        if !self.scoped.iter().any(|local| local == name) {
            note(&mut self.facts.external_names, name);
        }
    }

    /// A read of a variable by name.
    fn read(&mut self, name: &str) -> Check {
        if !self.known(name) || name.starts_with("__") {
            return Err(unsupported());
        }
        self.note_read(name);
        Ok(())
    }

    fn count(&mut self) -> Check {
        self.nodes += 1;
        if self.nodes > MAX_NODES {
            Err(Refusal::Invalid)
        } else {
            Ok(())
        }
    }

    /// The statements of the template.
    pub(super) fn statements(&mut self, body: &[Stmt<'_>]) -> Check {
        self.collect_locals(body, 0)?;
        self.locals.sort();
        self.locals.dedup();
        self.facts.locals.clone_from(&self.locals);
        let mut statements = 0;
        self.walk_statements(body, 0, &mut statements)
    }

    fn collect_locals(&mut self, body: &[Stmt<'_>], depth: usize) -> Check {
        if depth > MAX_NESTING {
            return Err(Refusal::Invalid);
        }
        for statement in body {
            match statement {
                Stmt::Set(set) => {
                    let Expr::Var(target) = &set.target else {
                        return Err(unsupported());
                    };
                    self.locals.push(target.id.to_owned());
                }
                Stmt::ForLoop(each) => {
                    for name in loop_targets(&each.target)? {
                        self.locals.push(name.to_owned());
                    }
                    self.collect_locals(&each.body, depth + 1)?;
                }
                Stmt::IfCond(branch) => {
                    self.collect_locals(&branch.true_body, depth + 1)?;
                    self.collect_locals(&branch.false_body, depth + 1)?;
                }
                _ => {}
            }
        }
        Ok(())
    }

    fn walk_statements(
        &mut self,
        body: &[Stmt<'_>],
        depth: usize,
        statements: &mut usize,
    ) -> Check {
        if depth > MAX_NESTING {
            return Err(Refusal::Invalid);
        }
        for statement in body {
            self.count()?;
            match statement {
                // A closing delimiter with no opening one is a template that is not what its author
                // meant, so it is refused and not printed.
                Stmt::EmitRaw(raw) => {
                    if raw.raw.contains("}}") || raw.raw.contains("%}") {
                        return Err(Refusal::Invalid);
                    }
                }
                Stmt::EmitExpr(emit) => self.expr(&emit.expr, 0)?,
                Stmt::Set(set) => {
                    *statements += 1;
                    let Expr::Var(target) = &set.target else {
                        return Err(unsupported());
                    };
                    if target.id.starts_with("__") || target.id == "config" {
                        return Err(unsupported());
                    }
                    self.expr(&set.expr, 0)?;
                    self.scoped.push(target.id.to_owned());
                }
                Stmt::IfCond(branch) => {
                    // An `if` and its `endif` are two tags.
                    *statements += 2;
                    self.expr(&branch.expr, 0)?;
                    let scope = self.scoped.clone();
                    self.walk_statements(&branch.true_body, depth + 1, statements)?;
                    self.scoped.clone_from(&scope);
                    self.walk_statements(&branch.false_body, depth + 1, statements)?;
                    // A branch may not execute, so its assignments are not definitely available.
                    self.scoped = scope;
                }
                Stmt::ForLoop(each) => {
                    *statements += 2;
                    if each.filter_expr.is_some() || each.recursive || !each.else_body.is_empty() {
                        return Err(unsupported());
                    }
                    self.expr(&each.iter, 0)?;
                    let scope = self.scoped.clone();
                    for name in loop_targets(&each.target)? {
                        if name.starts_with("__") || name == "config" {
                            return Err(unsupported());
                        }
                        self.scoped.push(name.to_owned());
                    }
                    self.walk_statements(&each.body, depth + 1, statements)?;
                    self.scoped = scope;
                }
                _ => return Err(unsupported()),
            }
            if *statements > MAX_STATEMENTS {
                return Err(Refusal::Invalid);
            }
        }
        Ok(())
    }

    fn args(&mut self, args: &[CallArg<'_>], depth: usize) -> Check {
        for arg in args {
            match arg {
                CallArg::Pos(expr) | CallArg::Kwarg(_, expr) => self.expr(expr, depth + 1)?,
                CallArg::PosSplat(_) | CallArg::KwargSplat(_) => return Err(unsupported()),
            }
        }
        Ok(())
    }

    /// Scans one expression. A refusal means `config` is reached in a way that cannot be tied to a
    /// key, or a name, function, filter, test or method is outside the supported set.
    fn expr(&mut self, expr: &Expr<'_>, depth: usize) -> Check {
        if depth > MAX_EXPRESSION_DEPTH {
            return Err(Refusal::Invalid);
        }
        self.count()?;
        if let Some(path) = config_chain(expr) {
            self.facts.config_reads.push(path);
        }
        match expr {
            Expr::Var(var) => {
                if var.id == "config" {
                    return Err(unsupported());
                }
                self.read(var.id)
            }
            Expr::Const(constant) => match constant.value.kind() {
                ValueKind::String | ValueKind::Number | ValueKind::Bool | ValueKind::None => Ok(()),
                _ => Err(unsupported()),
            },
            Expr::GetAttr(attr) if is_var(&attr.expr, "config") => {
                if attr.name.starts_with("__") || DICT_METHODS.contains(&attr.name) {
                    return Err(unsupported());
                }
                note(&mut self.facts.config_keys, attr.name);
                self.note_read("config");
                Ok(())
            }
            Expr::GetAttr(attr) if is_var(&attr.expr, "parameters") => {
                self.read("parameters")?;
                note(&mut self.facts.parameter_keys, attr.name);
                Ok(())
            }
            Expr::GetAttr(attr) if is_var(&attr.expr, "components_values") => {
                self.read("components_values")?;
                note(&mut self.facts.component_keys, attr.name);
                Ok(())
            }
            Expr::GetItem(item) if is_var(&item.expr, "config") => {
                let key = literal_key(&item.subscript_expr).ok_or_else(unsupported)?;
                note(&mut self.facts.config_keys, &key);
                self.note_read("config");
                Ok(())
            }
            Expr::GetItem(item) if is_var(&item.expr, "components_values") => {
                self.read("components_values")?;
                match literal_key(&item.subscript_expr) {
                    Some(key) => note(&mut self.facts.component_keys, &key),
                    None => self.expr(&item.subscript_expr, depth + 1)?,
                }
                Ok(())
            }
            Expr::GetItem(item) if is_var(&item.expr, "parameters") => {
                self.read("parameters")?;
                match literal_key(&item.subscript_expr) {
                    Some(key) => note(&mut self.facts.parameter_keys, &key),
                    None => self.expr(&item.subscript_expr, depth + 1)?,
                }
                Ok(())
            }
            Expr::Call(call) => self.call(call, depth),
            Expr::List(list) => list
                .items
                .iter()
                .try_for_each(|item| self.expr(item, depth + 1)),
            Expr::Tuple(tuple) => tuple
                .items
                .iter()
                .try_for_each(|item| self.expr(item, depth + 1)),
            Expr::Map(map) => {
                for (key, value) in map.keys.iter().zip(&map.values) {
                    self.expr(key, depth + 1)?;
                    self.expr(value, depth + 1)?;
                }
                Ok(())
            }
            Expr::GetAttr(attr) => {
                if attr.name.starts_with("__") || DICT_METHODS.contains(&attr.name) {
                    return Err(unsupported());
                }
                self.expr(&attr.expr, depth + 1)
            }
            Expr::UnaryOp(op) => self.expr(&op.expr, depth + 1),
            Expr::GetItem(item) => {
                self.expr(&item.expr, depth + 1)?;
                self.expr(&item.subscript_expr, depth + 1)
            }
            Expr::Slice(slice) => {
                self.expr(&slice.expr, depth + 1)?;
                for bound in [&slice.start, &slice.stop, &slice.step]
                    .into_iter()
                    .flatten()
                {
                    self.expr(bound, depth + 1)?;
                }
                Ok(())
            }
            Expr::Filter(filter) => {
                if !FILTERS.contains(&filter.name) {
                    return Err(unsupported());
                }
                let inner = filter.expr.as_ref().ok_or_else(unsupported)?;
                if !arity_ok(filter.name, &filter.args, 'F') || !forwarded_names_ok(filter) {
                    return Err(unsupported());
                }
                self.expr(inner, depth + 1)?;
                self.args(&filter.args, depth)
            }
            Expr::Test(test) => {
                if !TESTS.contains(&test.name) {
                    return Err(unsupported());
                }
                self.expr(&test.expr, depth + 1)?;
                self.args(&test.args, depth)
            }
            Expr::BinOp(op) => {
                // `'k' in config` asks about one named key, as `config['k']` reads one.
                if matches!(op.op, BinOpKind::In)
                    && is_var(&op.right, "config")
                    && let Some(key) = literal_key(&op.left)
                {
                    note(&mut self.facts.config_keys, &key);
                    self.note_read("config");
                    return Ok(());
                }
                self.expr(&op.left, depth + 1)?;
                self.expr(&op.right, depth + 1)
            }
            Expr::Compare(compare) => {
                self.expr(&compare.expr, depth + 1)?;
                let mut previous = &compare.expr;
                for op in &compare.ops {
                    // `'k' in config` asks about one named key, as `config['k']` reads one.
                    match (op.op, literal_key(previous)) {
                        (CompareOpKind::In | CompareOpKind::NotIn, Some(key))
                            if is_var(&op.expr, "config") =>
                        {
                            note(&mut self.facts.config_keys, &key);
                            self.note_read("config");
                        }
                        _ => self.expr(&op.expr, depth + 1)?,
                    }
                    previous = &op.expr;
                }
                Ok(())
            }
            Expr::IfExpr(cond) => {
                self.expr(&cond.true_expr, depth + 1)?;
                self.expr(&cond.test_expr, depth + 1)?;
                if let Some(otherwise) = &cond.false_expr {
                    self.expr(otherwise, depth + 1)?;
                }
                Ok(())
            }
        }
    }

    fn call(&mut self, call: &minijinja::machinery::ast::Call<'_>, depth: usize) -> Check {
        match &call.expr {
            Expr::GetAttr(attr) if is_var(&attr.expr, "config") => {
                // `config.get('k', default)` and nothing else: any other method (`items`, `keys`,
                // `values`) walks the whole mapping.
                let key = match call.args.first() {
                    Some(CallArg::Pos(first)) if attr.name == "get" => literal_key(first),
                    _ => None,
                };
                let key = key.ok_or_else(unsupported)?;
                note(&mut self.facts.config_keys, &key);
                self.note_read("config");
                self.args(call.args.get(1..).unwrap_or_default(), depth)
            }
            Expr::GetAttr(attr) if is_var(&attr.expr, "parameters") => {
                self.read("parameters")?;
                if attr.name == "get"
                    && let Some(CallArg::Pos(first)) = call.args.first()
                    && let Some(key) = literal_key(first)
                {
                    note(&mut self.facts.parameter_keys, &key);
                }
                self.args(&call.args, depth)
            }
            Expr::GetAttr(attr) => {
                if !METHODS.contains(&attr.name) || !arity_ok(attr.name, &call.args, 'm') {
                    return Err(unsupported());
                }
                self.expr(&attr.expr, depth + 1)?;
                self.args(&call.args, depth)
            }
            Expr::Var(name) => {
                // A call names a macro; a variable is not callable.
                if !MACROS.contains(&name.id) || !arity_ok(name.id, &call.args, 'f') {
                    return Err(unsupported());
                }
                if NONDETERMINISTIC.contains(&name.id) {
                    if self.profile == Profile::Record {
                        return Err(unsupported());
                    }
                    self.facts.nondeterministic = true;
                }
                self.args(&call.args, depth)
            }
            _ => Err(unsupported()),
        }
    }
}

/// Whether the filter and test names that `map`, `select`, `reject`, `selectattr` and `rejectattr`
/// forward to are literals in the supported set: `map('trim')`, `select('odd')`,
/// `selectattr('kind', 'equalto', 'x')`. A computed name, or one outside the set, is refused here
/// and not when the template first runs.
fn forwarded_names_ok(filter: &minijinja::machinery::ast::Filter<'_>) -> bool {
    let positional: Vec<&Expr<'_>> = filter
        .args
        .iter()
        .filter_map(|arg| match arg {
            CallArg::Pos(expr) => Some(expr),
            _ => None,
        })
        .collect();
    let named = |expr: Option<&&Expr<'_>>, allowed: &[&str]| match expr {
        None => true,
        Some(expr) => literal_key(expr).is_some_and(|name| allowed.contains(&name.as_str())),
    };
    match filter.name {
        "map" => named(positional.first(), FILTERS),
        "select" | "reject" => named(positional.first(), TESTS),
        "selectattr" | "rejectattr" => {
            positional
                .first()
                .is_some_and(|attribute| literal_key(attribute).is_some())
                && named(positional.get(1), TESTS)
        }
        _ => true,
    }
}

/// The names a `for` binds: one name, or two as `key, value`.
fn loop_targets<'a>(target: &'a Expr<'a>) -> Result<Vec<&'a str>, Refusal> {
    match target {
        Expr::Var(var) => Ok(vec![var.id]),
        Expr::List(list) if list.items.len() == 2 => list
            .items
            .iter()
            .map(|item| match item {
                Expr::Var(var) => Ok(var.id),
                _ => Err(unsupported()),
            })
            .collect(),
        _ => Err(unsupported()),
    }
}

/// Whether a template stays inside the scalar-oriented subset whose allocations a caller can bound
/// by accounting for the values it reads and the value it returns.
pub(super) fn bounded_compatible(body: &[Stmt<'_>]) -> bool {
    fn literal(expr: &Expr<'_>) -> bool {
        match expr {
            Expr::Const(_) => true,
            Expr::UnaryOp(op) => matches!(op.expr, Expr::Const(_)),
            Expr::List(list) => list.items.iter().all(literal),
            Expr::Tuple(tuple) => tuple.items.iter().all(literal),
            Expr::Map(map) => map.keys.iter().chain(&map.values).all(literal),
            _ => false,
        }
    }
    fn collection(expr: &Expr<'_>) -> bool {
        matches!(expr, Expr::List(_) | Expr::Tuple(_) | Expr::Map(_))
    }
    fn args_ok(args: &[CallArg<'_>]) -> bool {
        args.iter().all(|arg| match arg {
            CallArg::Pos(expr) | CallArg::Kwarg(_, expr) => ok(expr),
            _ => false,
        })
    }
    fn ok(expr: &Expr<'_>) -> bool {
        match expr {
            Expr::Const(_) | Expr::Var(_) => true,
            Expr::List(_) | Expr::Tuple(_) | Expr::Map(_) => literal(expr),
            Expr::GetAttr(attr) => ok(&attr.expr),
            Expr::UnaryOp(op) => ok(&op.expr),
            Expr::GetItem(item) => ok(&item.expr) && ok(&item.subscript_expr),
            Expr::BinOp(op) => {
                let arithmetic = matches!(
                    op.op,
                    BinOpKind::Add
                        | BinOpKind::Sub
                        | BinOpKind::Mul
                        | BinOpKind::Div
                        | BinOpKind::FloorDiv
                        | BinOpKind::Rem
                        | BinOpKind::Pow
                        | BinOpKind::Concat
                );
                (!arithmetic || (!collection(&op.left) && !collection(&op.right)))
                    && ok(&op.left)
                    && ok(&op.right)
            }
            Expr::Slice(_) => false,
            Expr::Call(call) => {
                let allowed = match &call.expr {
                    Expr::Var(name) => matches!(
                        name.id,
                        "max"
                            | "min"
                            | "timestamp"
                            | "now_utc"
                            | "today_utc"
                            | "duration"
                            | "str_to_datetime"
                    ),
                    Expr::GetAttr(attr) => {
                        matches!(attr.name, "get" | "timestamp") && ok(&attr.expr)
                    }
                    _ => false,
                };
                allowed && args_ok(&call.args)
            }
            Expr::Filter(filter) => {
                matches!(
                    filter.name,
                    "string" | "default" | "d" | "int" | "float" | "length" | "count"
                ) && filter.expr.as_ref().is_some_and(ok)
                    && args_ok(&filter.args)
            }
            Expr::Test(test) => {
                !matches!(test.name, "lower" | "upper") && ok(&test.expr) && args_ok(&test.args)
            }
            Expr::Compare(compare) => {
                ok(&compare.expr) && compare.ops.iter().all(|op| ok(&op.expr))
            }
            Expr::IfExpr(cond) => {
                ok(&cond.true_expr)
                    && ok(&cond.test_expr)
                    && cond.false_expr.as_ref().is_none_or(ok)
            }
        }
    }
    body.iter().all(|statement| match statement {
        Stmt::EmitRaw(_) => true,
        Stmt::EmitExpr(emit) => ok(&emit.expr),
        Stmt::Set(set) => ok(&set.expr),
        Stmt::IfCond(branch) => {
            ok(&branch.expr)
                && bounded_compatible(&branch.true_body)
                && bounded_compatible(&branch.false_body)
        }
        _ => false,
    })
}

// ---------------------------------------------------------------- the program

fn quote(text: &str, out: &mut String) {
    out.push('"');
    for c in text.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            ' '..='~' => out.push(c),
            c => {
                let mut units = [0u16; 2];
                for unit in c.encode_utf16(&mut units) {
                    out.push_str(&format!("\\u{unit:04x}"));
                }
            }
        }
    }
    out.push('"');
}

fn call_args(args: &[CallArg<'_>], out: &mut String) -> Check {
    for (index, arg) in args.iter().enumerate() {
        if index > 0 {
            out.push_str(", ");
        }
        match arg {
            CallArg::Pos(expr) => write_expr(expr, out)?,
            CallArg::Kwarg(name, expr) => {
                out.push_str(name);
                out.push('=');
                write_expr(expr, out)?;
            }
            _ => return Err(unsupported()),
        }
    }
    Ok(())
}

/// The operator functions the program calls where the template wrote an operator that can grow a
/// value or that the engine does not apply to dates.
fn operator_function(op: BinOpKind) -> Option<&'static str> {
    match op {
        BinOpKind::Add => Some("__add"),
        BinOpKind::Sub => Some("__sub"),
        BinOpKind::Mul => Some("__mul"),
        BinOpKind::Concat => Some("__cat"),
        BinOpKind::Lt => Some("__lt"),
        BinOpKind::Lte => Some("__le"),
        BinOpKind::Gt => Some("__gt"),
        BinOpKind::Gte => Some("__ge"),
        _ => None,
    }
}

fn infix(op: BinOpKind) -> &'static str {
    match op {
        BinOpKind::Eq => "==",
        BinOpKind::Ne => "!=",
        BinOpKind::Lt => "<",
        BinOpKind::Lte => "<=",
        BinOpKind::Gt => ">",
        BinOpKind::Gte => ">=",
        BinOpKind::ScAnd => "and",
        BinOpKind::ScOr => "or",
        BinOpKind::Div => "/",
        BinOpKind::FloorDiv => "//",
        BinOpKind::Rem => "%",
        BinOpKind::Pow => "**",
        BinOpKind::In => "in",
        BinOpKind::Add => "+",
        BinOpKind::Sub => "-",
        BinOpKind::Mul => "*",
        BinOpKind::Concat => "~",
    }
}

fn compare_op(op: CompareOpKind) -> &'static str {
    match op {
        CompareOpKind::Eq => "==",
        CompareOpKind::Ne => "!=",
        CompareOpKind::Lt => "<",
        CompareOpKind::Lte => "<=",
        CompareOpKind::Gt => ">",
        CompareOpKind::Gte => ">=",
        CompareOpKind::In => "in",
        CompareOpKind::NotIn => "not in",
    }
}

/// One expression as program text. Every compound expression is parenthesised, so the text means
/// what the tree means whatever the operators' precedence.
pub(super) fn write_expr(expr: &Expr<'_>, out: &mut String) -> Check {
    match expr {
        Expr::Var(var) => out.push_str(var.id),
        Expr::Const(constant) => match constant.value.kind() {
            ValueKind::String => quote(constant.value.as_str().unwrap_or_default(), out),
            ValueKind::Bool => out.push_str(if constant.value.is_true() {
                "true"
            } else {
                "false"
            }),
            ValueKind::None => out.push_str("none"),
            ValueKind::Number => {
                if let Some(int) = constant.value.as_i64() {
                    out.push_str(&format!("({int})"));
                } else if constant.value.is_integer() {
                    // Beyond the signed 64-bit range: never an approximate float.
                    return Err(unsupported());
                } else if let Ok(float) = f64::try_from(constant.value.clone()) {
                    out.push_str(&format!("({float:?})"));
                } else {
                    return Err(unsupported());
                }
            }
            _ => return Err(unsupported()),
        },
        Expr::Slice(slice) => {
            out.push('(');
            write_expr(&slice.expr, out)?;
            out.push('[');
            if let Some(start) = &slice.start {
                write_expr(start, out)?;
            }
            out.push(':');
            if let Some(stop) = &slice.stop {
                write_expr(stop, out)?;
            }
            if let Some(step) = &slice.step {
                out.push(':');
                write_expr(step, out)?;
            }
            out.push_str("])");
        }
        Expr::UnaryOp(op) => {
            out.push_str(match op.op {
                UnaryOpKind::Not => "(not ",
                UnaryOpKind::Neg => "(-",
            });
            write_expr(&op.expr, out)?;
            out.push(')');
        }
        Expr::BinOp(op) => match operator_function(op.op) {
            Some(function) => {
                out.push_str(function);
                out.push('(');
                write_expr(&op.left, out)?;
                out.push_str(", ");
                write_expr(&op.right, out)?;
                out.push(')');
            }
            None => {
                out.push('(');
                write_expr(&op.left, out)?;
                out.push(' ');
                out.push_str(infix(op.op));
                out.push(' ');
                write_expr(&op.right, out)?;
                out.push(')');
            }
        },
        Expr::Compare(compare) => {
            out.push('(');
            write_expr(&compare.expr, out)?;
            for op in &compare.ops {
                out.push(' ');
                out.push_str(compare_op(op.op));
                out.push(' ');
                write_expr(&op.expr, out)?;
            }
            out.push(')');
        }
        Expr::IfExpr(cond) => {
            out.push('(');
            write_expr(&cond.true_expr, out)?;
            out.push_str(" if ");
            write_expr(&cond.test_expr, out)?;
            if let Some(otherwise) = &cond.false_expr {
                out.push_str(" else ");
                write_expr(otherwise, out)?;
            }
            out.push(')');
        }
        Expr::Filter(filter) => {
            out.push('(');
            write_expr(filter.expr.as_ref().ok_or_else(unsupported)?, out)?;
            out.push_str(" | ");
            out.push_str(filter.name);
            out.push('(');
            call_args(&filter.args, out)?;
            out.push_str("))");
        }
        Expr::Test(test) => {
            out.push('(');
            write_expr(&test.expr, out)?;
            out.push_str(" is ");
            out.push_str(test.name);
            out.push('(');
            call_args(&test.args, out)?;
            out.push_str("))");
        }
        Expr::GetAttr(attr) => {
            out.push('(');
            write_expr(&attr.expr, out)?;
            out.push_str(").");
            out.push_str(attr.name);
        }
        Expr::GetItem(item) => {
            out.push('(');
            write_expr(&item.expr, out)?;
            out.push_str(")[");
            write_expr(&item.subscript_expr, out)?;
            out.push(']');
        }
        Expr::Call(call) => {
            write_expr(&call.expr, out)?;
            out.push('(');
            call_args(&call.args, out)?;
            out.push(')');
        }
        Expr::List(list) => {
            out.push('[');
            for (index, item) in list.items.iter().enumerate() {
                if index > 0 {
                    out.push_str(", ");
                }
                write_expr(item, out)?;
            }
            out.push(']');
        }
        Expr::Tuple(tuple) => {
            out.push('(');
            for item in &tuple.items {
                write_expr(item, out)?;
                out.push_str(", ");
            }
            out.push(')');
        }
        Expr::Map(map) => {
            out.push('{');
            for (index, (key, value)) in map.keys.iter().zip(&map.values).enumerate() {
                if index > 0 {
                    out.push_str(", ");
                }
                write_expr(key, out)?;
                out.push_str(": ");
                write_expr(value, out)?;
            }
            out.push('}');
        }
    }
    Ok(())
}

/// The statements of a template as program text.
pub(super) fn write_statements(body: &[Stmt<'_>], out: &mut String) -> Check {
    for statement in body {
        match statement {
            Stmt::EmitRaw(raw) => {
                out.push_str("{{ ");
                quote(raw.raw, out);
                out.push_str(" }}");
            }
            Stmt::EmitExpr(emit) => {
                out.push_str("{{ ");
                write_expr(&emit.expr, out)?;
                out.push_str(" }}");
            }
            Stmt::Set(set) => {
                out.push_str("{% set ");
                write_expr(&set.target, out)?;
                out.push_str(" = ");
                write_expr(&set.expr, out)?;
                out.push_str(" %}");
            }
            Stmt::IfCond(branch) => {
                out.push_str("{% if ");
                write_expr(&branch.expr, out)?;
                out.push_str(" %}");
                write_statements(&branch.true_body, out)?;
                if !branch.false_body.is_empty() {
                    out.push_str("{% else %}");
                    write_statements(&branch.false_body, out)?;
                }
                out.push_str("{% endif %}");
            }
            Stmt::ForLoop(each) => {
                out.push_str("{% for ");
                for (index, name) in loop_targets(&each.target)?.into_iter().enumerate() {
                    if index > 0 {
                        out.push_str(", ");
                    }
                    out.push_str(name);
                }
                out.push_str(" in ");
                write_expr(&each.iter, out)?;
                out.push_str(" %}");
                write_statements(&each.body, out)?;
                out.push_str("{% endfor %}");
            }
            _ => return Err(unsupported()),
        }
    }
    Ok(())
}

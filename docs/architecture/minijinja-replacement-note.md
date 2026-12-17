# Template engine architecture (MiniJinja seam)

Runnel evaluates manifest and event templates through two layers:

1. **Native expression grammar** (`runnel/core/src/expression.rs` and `runnel/core/src/expression/`): handles common `{{ expression }}` interpolations and single-level `{% if %}` blocks directly over request, page, and record contexts using the operators and filters in `expression/syntax.rs`, `expression/filters.rs`, and `expression/contexts.rs`.
2. **Bounded MiniJinja seam** (`runnel/core/src/template_engine/`): handles template constructs within the supported set that the native grammar does not parse directly.

Both layers share Python-compatible formatting, regex, and ISO 8601 duration helpers (`runnel/core/src/pycompat.rs`, `runnel/core/src/time.rs`). The exact inventory of supported statements, functions, filters, tests, and methods is documented in [Template engine supported set](../compatibility/template-engine-supported-set.md).

## Dependency and feature pin

`Cargo.toml` pins `minijinja = "=3.0.5"` with `default-features = false` and only the features needed by the seam:

- Enabled: `builtins`, `fuel`, `json`, `preserve_order`, `unstable_machinery`, `urlencode`.
- Disabled by design: `debug` (prevents error messages from exposing variables in scope), `macros` and `multi_template` (removes `macro`, `call`, `include`, `import`, `extends`, and `block` from the grammar), `loop_controls`, `adjacent_loop_items`, `speedups`, `stacker`, `serde`, and `unicode`.

Only `runnel/core/src/template_engine/` imports `minijinja`, and `runnel/core/src/expression/engine_part.rs` is its sole caller.

## Compilation, AST validation, and rewriting

MiniJinja has no native hook to restrict language constructs, so Runnel parses and validates every template before execution (`Program::compile(source, names, profile)`):

1. **Parse.** `minijinja::machinery::parse` builds the AST. Syntax errors, oversized sources, or unrepresentable literals fail with `Refusal::Invalid` (`RNL-MANIFEST-COMPONENT-UNSUPPORTED`).
2. **Allow-list walk.** `template_engine/compile.rs` walks every statement and expression and rejects anything outside the supported set with `Refusal::Unsupported` (`RNL-TEMPLATE-UNSUPPORTED`):
   - Only text, `{{ }}`, `set`, `if`, and `for` (without `else`, filter, or `recursive`) are accepted.
   - Variables not offered by the template's context, or starting with `__`, are rejected at validation time rather than silently rendering empty.
   - Only registered macros, filters, tests, and methods in `compile.rs` are permitted; splats and arbitrary call targets are refused.
3. **Secret-aware `config` access.** `config` may appear only as `config['k']`, `config.k`, `config.get('k', ...)` (with a static key), or `'k' in config`. Bare `config`, dynamic indexing (`config[var]`), `config.items()`, and iterating over `config` are refused. The walk extracts the exact referenced keys so callers can enforce secret-reference rules statically.
4. **Rewritten execution program.** The compiled program is generated from the validated AST rather than running raw template text. Operators that can allocate or that MiniJinja does not dispatch for date/duration objects (`+`, `-`, `*`, `~`) are rewritten to bounded helper functions (such as `__sub`, which handles datetime and duration arithmetic).

## Execution profiles and bounds

Two profiles govern which macros are registered (`runnel/core/src/template_engine.rs`):

- `Profile::Request`: request, response, and record transformations; includes clock and UUID macros (`now_utc`, `today_utc`, `today_with_timezone`, `day_delta`, `generate_uuid`).
- `Profile::Record`: record-only templates (event keys, conditions, and attributes); excludes clock and random macros so event derivation stays deterministic.

Hard resource bounds enforced across compilation and rendering:

| Limit | Value | Location |
| --- | --- | --- |
| Template source length | `16 KiB` (`MAX_SOURCE_BYTES`) | `template_engine.rs` |
| Rendered or operator-constructed text | `64 KiB` (`MAX_TEXT_BYTES`) | `template_engine.rs` |
| Statements per template | `32` (`MAX_STATEMENTS`) | `template_engine/compile.rs` |
| AST nodes per template | `4,096` (`MAX_NODES`) | `template_engine/compile.rs` |
| Statement nesting depth | `16` (`MAX_NESTING`) | `template_engine/compile.rs` |
| Expression nesting / JSON conversion depth | `64` (`MAX_EXPRESSION_DEPTH`, `MAX_DEPTH`) | `compile.rs`, `convert.rs` |
| Instruction fuel per render | `200,000` (`FUEL`) | `template_engine/functions.rs` |
| Recursion limit | `32` (`RECURSION`) | `template_engine/functions.rs` |
| Items built by an operator or method | `100,000` (`MAX_ITEMS`) | `template_engine/functions.rs` |

There is no template loader, filesystem access, or network access. Errors from MiniJinja are never forwarded with runtime values; every failure maps to a unit error (`Refusal` or `Failure`) so secrets cannot leak into diagnostics or logs, and `Program`'s `Debug` output prints only the config keys it reads.

## Compatibility and limits

- **Undefined values:** the engine runs with `UndefinedBehavior::Lenient`, mapping an error on an undefined key to `null` (for a lone expression) or empty text (for string rendering), matching declarative manifest expectations.
- **Python-style functions and filters:** the macros and filters (`hash`, `base64encode`, `base64decode`, `string`, `regex_search`, `regex_replace`, `hmac`), Python-compatible overrides (`int`, `float`, `tojson`, `urlencode`), Python string/dict/list methods (via MiniJinja's unknown-method callback), and date/datetime/duration objects live in `template_engine/functions.rs` and `template_engine/datetime.rs`.
- **Unverified edge parity:** builtin filters such as `sort` and `unique` on mixed types, `round`, `title` on non-ASCII text, `replace` with a count, `sum`, and cross-type ordering in `min`/`max` or chained comparisons (`a < b < c`) follow MiniJinja's semantics and are not tested for full Jinja 3.1.6 parity.
- **Arity checks:** static arity checks cover the macros, the filters, and Python methods, not every MiniJinja builtin filter.
- **Standalone expression evaluation:** evaluating a lone `{{ expression }}` parses its compiled expression on evaluation.

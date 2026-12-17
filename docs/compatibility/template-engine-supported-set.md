# The template engine's supported set

Templates the native grammar does not read go to one engine, MiniJinja 3.0.5, behind
`runnel/core/src/template_engine/`. Before a template runs, a reader walks its syntax tree and
accepts it only if every name in it is in the set below; any other template is refused at validation with
`RNL-TEMPLATE-UNSUPPORTED`, before a request is made. The design is in
[minijinja-replacement-note.md](../architecture/minijinja-replacement-note.md).

A template outside the set is refused because Runnel evaluates only constructs it has measured and
bounded: a construct outside that set could reach `config` without a key, run without a bound, or read
the clock where it must not.

## Statements and expressions

- Text, `{{ expression }}`, `{% set name = expression %}`, `{% if %}` with `elif` and `else`, and
  `{% for name in expression %}` or `{% for key, value in expression %}` (no `else`, no filter, not
  recursive). Whitespace control (`{%-`, `-%}`, `{{-`, `-}}`) works.
- Not available: `include`, `import`, `from`, `extends`, `block`, `macro`, `call`, `with`, `filter`,
  `do`, `autoescape`, `raw`, `continue`, `break`, and splats (`*args`, `**kwargs`).
- Operators: `+ - * / // % **`, `~`, comparisons (also chained), `in` and `not in`, `and`, `or`, `not`,
  `x if c else y`, `is` tests, slices, attribute and item reads, list, tuple and dict literals. The
  operators `+`, `-`, `*` and `~` run through bounded functions, which is how `date - duration(...)`
  works and how a text, list or repeat is held to 64 KiB.

## Names a template may read

The names the place offers (for example `record`, `response`, `headers`, `parameters`,
`last_page_token_value`, `page_size`, `stream_slice`) and the names the template sets itself. A name
beginning with `__` is refused. `config` is read only as `config['k']`, `config.k`, `config.get('k', ...)`
or `'k' in config`, the same keys the native grammar names for the secret check; `config` passed on whole,
`config[name]`, `config.items()`, `config.keys()`, `config.values()` and a loop over `config` are refused.

## Functions

`now_utc`, `today_utc`, `today_with_timezone`, `day_delta` and `generate_uuid` read the clock or a random
value and are absent from a record environment (an event's key, condition and attributes), which has only
`timestamp`, `str_to_datetime`, `max`, `min`, `duration`, `format_datetime`, `sanitize_url` and
`camel_case_to_snake_case`.

## Filters

Runnel filters: `hash`, `base64encode`, `base64decode`, `base64binascii_decode`, `string`, `regex_search`,
`regex_replace`, `hmac`. Jinja: `default`, `d`, `abs`, `int`, `float`, `length`, `count`, `lower`,
`upper`, `capitalize`, `title`, `trim`, `replace`, `first`, `last`, `list`, `reverse`, `join`, `sum`,
`min`, `max`, `round`, `sort`, `unique`, `items`, `attr`, `tojson`, `urlencode`, `map`, `select`,
`reject`, `selectattr`, `rejectattr`. `int`, `float`, `tojson`, `string` and `urlencode` follow Python's
and Jinja's values, not the engine's own.

## Tests

`defined`, `undefined`, `none`, `string`, `number`, `integer`, `float`, `boolean`, `true`, `false`,
`mapping`, `sequence`, `iterable`, `lower`, `upper`, `even`, `odd`, `divisibleby`, `eq`, `equalto`, `==`,
`sameas`, `ne`, `!=`, `lt`, `<`, `le`, `<=`, `gt`, `>`, `ge`, `>=`, `in`.

## Methods

Text: `lower`, `upper`, `strip`, `lstrip`, `rstrip`, `format`, `startswith`, `endswith`, `replace`,
`split`, `join`, `find`, `count`, `capitalize`, `title`, `isdigit`, `isalpha`, `zfill`, `removeprefix`,
`removesuffix`. Mapping: `get`, `keys`, `values`, `items`, `copy`. List: `count`, `index`, `copy`. Dates:
`strftime`, `isoformat`, `date`, `timestamp`, `weekday`, `isoweekday`, `total_seconds`, and the attributes
`year`, `month`, `day`, `hour`, `minute`, `second`, `microsecond`, `days`, `seconds`, `microseconds`.

## Bounds

Source at most 16 KiB; at most 32 statements, 4096 nodes and 16 levels of statement nesting; 64 levels
of expression depth; a fuel limit of 200,000 engine instructions per render; no text, list or repeat built
by an operator or method above 64 KiB (100,000 items); render output at most 64 KiB. An integer beyond the
signed 64-bit range in a value a template reads makes the evaluation refuse; it is never turned into a float.

## What is checked offline, and what is not

The reader checks every name, and the number of arguments of the template functions and filters Runnel supports and of the
Python methods (`'a'.zfill()` and `response.get('a', {}, 1)` are refused at validation). The arguments of the
Jinja filters and tests, and the kinds of the values, are checked when the template is evaluated, and a
failure there is the template error. The interpreter this engine replaced checked every call signature
during offline analysis; the engine does not, and a keyword given to a filter or a test that does not take it
is found at evaluation.

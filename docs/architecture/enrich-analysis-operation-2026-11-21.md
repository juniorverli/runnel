# Runnel Enrich `analysis` operation (2026-11-21)

Runnel Enrich's model calls ask for a JSON answer in four places: `summary`, `sentiment`, the call part of
`classification`, and `structured`. This note measures how much of that is shared, then fixes one
base for all of them: a call whose answer is a JSON schema, with built-in fields as presets.

## 1. Measurement

Counted on `main` at `2dedef68`, in `enrich/engine` and `enrich/cli` (`src`).

Functions that branch on an operation kind: 17 functions in 9 files, 1,085 lines of function bodies,
47 kind arms. Parallel implementations of the same concept:

| Concept | Where it lives today | Lines |
|---|---|---|
| Classification answer schema | `classify.rs::response_schema` (23) and `prompt.rs::response_schema`, classification arm (23) | 46 for one schema |
| Classification columns | `columns.rs::operation_columns` arm (16), `prompt.rs::classification_columns` (58), `classify.rs::columns` (25), `classify.rs::null_columns` (16), `classify.rs::null_classification_columns` (6) | 121 for one column set |
| Classification answer validation | `classify.rs::interpret` (32) and `read_labels` (17), beside `prompt.rs` value checks | 49 for a second validator |
| Summary and sentiment schema, columns, instruction | `columns.rs` (1 and 10), `prompt.rs` schema (3 and 4), columns (1 and 11), instruction (2) | about 32 |
| Structured value checks | `prompt.rs::string_of` (7), `number_of` (17), `structured_value` (28) | 52, reused by structured only |
| Instruction and schema for structured | `prompt.rs::instruction` and `response_schema` arms | about 10 |
| Parse of structured | `operations.rs::read_structured` (39), `read_instructions` (28), `read_response_schema` (45) | 112 |
| Digest settings per kind | `digest.rs::operation_digest` settings match (35 of 75) | 35 |

Shared already, and kept: `ItemError`, `to_provider_schema`, `canonical_json`, `result_id`,
`call_key`, the executor's queue, the cache and the rate limits. About 250 lines describe one of four
concepts twice or three times. A unified base can remove about 150 to 200 of them. The remaining
per-kind code is parsing, which stays per kind.

## 2. Design (final)

One call per row. A row asks the model once, in one call, for the fields whose cache entry is missing. Every
field is cached on its own, so the call carries only what the row lacks.

### Fields

- A **built-in field** is a preset: `summary` (one string) and `sentiment` (`sentiment` and `score`). It has a
  built-in schema and a default instruction. The connection may override the instruction with `instructions:`.
- A **manual field** is a JSON-schema property written under `fields:`. Its `instructions:` is inline text, or
  `{file: <relative path>}`, read into the block before any digest is taken.
- A **group** lists fields that depend on each other (`groups: {name: [field, ...]}`). A group is requested and
  cached as one unit: if any member is missing or stale, every member is asked in the same call.

```yaml
cx:
  kind: analysis
  from: audio                  # or an operation name, or input.<column>; default: the single transcription
  metadata: "..."              # optional MiniJinja context, as for every kind
  automatic:
    - summary                  # the default instruction
    - name: sentiment
      instructions: "Score the curator's tone only."   # override; inline text or {file: path}
  fields:
    visitor_satisfaction:
      type: string
      enum: [satisfied, neutral, dissatisfied]
      description: "..."
      instructions: {file: ../prompts/satisfaction.md}
    had_conversation:
      type: boolean
  groups:
    conversation: [had_conversation, visitor_satisfaction]
```

### Cache

Each field's answer is one entry, create-only, under the result cache's `analysis-field` scope. Its key is the
SHA-256 of the field's digest and the input: the audio's SHA-256, or the input text's. The field digest covers the
field's name, its properties, which of them are required, its instruction text, the model, the thinking budget,
the generation settings, the built-in version and the digest of its group. So:

- a rerun, a relanded audio file and a new connection over the same input find the entries and pay nothing;
- adding a field asks only that field, for the rows the run visits;
- changing one field's instructions or schema asks only that field; a group re-asks as a unit;
- removing a field leaves its entries in the cache: they are the archive of paid answers.

An entry holds its field's values, its digest, the time the run stored it (`enriched_at`) and the usage and cost
of the call that answered it. The usage of a call is on each entry it answered, so the sum over entries is not the
bill: the run's totals are.

A call's answer is checked against the schema of every field it asked. An answer that does not fit (a value out of
its enum or range, a required value missing) is `invalid_output`: nothing of it is kept.

### Forward and backfill

A new field is asked for the rows the connection processes from then on, through the normal incremental window.
Old rows keep their values and make no call; a row's missing field stays null.

`runnel-enrich run --backfill <field>[,<field>]` reads the input from its start over a fresh control, so the connection's
cursor is neither read nor moved. A row that lacks a named field asks one call, with only the named fields that are
missing (and their groups). A row that has them all makes no call and produces no row. Its output row is a new
version (the output is `append_deduped` by key, and the greatest `enriched_at` wins), with every other column taken
from the cache.

`runnel-enrich plan --backfill <field>` estimates the same visit before any spend: the rows it affects, one call for each
row that lacks a field, the input tokens and an upper bound in USD, with the budget caps and `enrich.skip` honoured.
A backfill that would pass `max_usd_per_day` or `max_tokens_per_day` stops with the existing budget diagnostic. The
finished rows are in the cache, so the next run resumes and pays for the rest only.

### Prune

`runnel-enrich cache prune --connection <path>...` lists the field entries of the destination, finds the entries whose
digest none of the connections names, and reports them. `--delete` removes the unreferenced entries stored more
than `--retention-days` ago (30 by default). Without `--delete` nothing is removed.

### Output and plan

Columns are `<op>_<property>`; array and object properties are JSON text in `<op>_<property>_json`. `runnel-enrich plan`
prints, for each analysis operation, each field's rows cached and rows missing; the calls are the rows with at
least one missing field. The stale count (an entry under an older digest) is not reported in this version.

### Batch

A batch job carries one request per row that lacks a field. Each request keeps the keys of its units; the answer
is checked once and split into one entry per unit. The rule is the same as online.

### Validation

Registry codes in `engine/registry/diagnostics.tsv`: `ENR-ANALYSIS-AUTOMATIC-UNKNOWN`,
`ENR-ANALYSIS-AUTOMATIC-DUPLICATE`, `ENR-ANALYSIS-FIELD-DUPLICATE`, `ENR-ANALYSIS-FIELD-INVALID`,
`ENR-ANALYSIS-FIELDS-EMPTY`, `ENR-ANALYSIS-GROUP-INVALID`. A file instruction that cannot be read is
`ENR-PROMPT-FILE-UNREADABLE`; a column that collides with another operation is `ENR-OPERATION-COLUMN-COLLISION`.

## 3. Migration of the old kinds

| Kind | Change | Cache keys | Columns | Digest |
|---|---|---|---|---|
| `transcription` | none | unchanged | unchanged | unchanged |
| `summary` | none | unchanged | unchanged | unchanged |
| `sentiment` | none | unchanged | unchanged | unchanged |
| `classification` | none | unchanged | unchanged | unchanged |
| `structured` | none | unchanged | unchanged | unchanged |

The old kinds keep their per-operation cache. They are not rewritten onto the field cache, so an upgrade re-asks
nothing: no first-run re-ask, and no change in `runnel-enrich plan` for a connection that does not use `analysis`. The
tests `digest.rs`, `columns.rs` and `executor.rs` in `enrich/engine/tests` pin their digests, columns, provider
requests (instruction, response schema and call key) and rows, and must stay green.

## 4. Risks

- A manual field change re-asks that field for every row; a group re-asks as a unit. Put fields that change often
  in their own analysis operation.
- A backfill reads the input from its start over a fresh control, so the outputs it writes do not extend the
  committed history of the output tables; the rows are new objects that `append_deduped` resolves. This is the
  limit of this version. See the operations doc.
- The provider's answer is checked against the schema, not against the provider's own enforcement: an invalid answer
  is retried once and then kept out of the cache.
- The labels `<op>-<call>` of the earlier design are gone: one call per row carries the fields under the operation's
  own name.
- The example schema carries 31 fields. A row's output tokens grow with the fields it lacks, not with the number of
  calls.

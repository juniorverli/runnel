# Partial manifests: run the streams that do not depend on a Custom component

Written on 2026-11-18 for branch `feature/partial-manifests` (from `feature/conformance-north-star`).

The goal of 2026-11-18: Runnel runs an Airbyte CDK declarative manifest and ignores only what is
custom (custom Python components, and custom interpolation constructs outside the supported set). This
note records what Runnel does today with a `Custom*` component, which streams depend on one, and the
design that refuses only those streams.

## Current behavior

A manifest that holds one Custom component is refused as a whole. Nothing is partial.

- Loading reads the manifest, applies an externally supplied overlay when maintainer tooling enables
  adaptations, infers the root type and resolves `$ref` and `$parameters` (`manifest::resolve`, called
  from `prepare_source_documents` in `load/source_documents.rs`).
  The resolved document keeps `definitions`, `spec`, `check` and every stream, with each `$ref` replaced by
  the component it names.
- The loaders then validate the whole resolved document, not the selected streams
  (`load_resolved_documents` for `validate` and `run`, `compile_source_execution_documents` for the
  source-only commands and the conformance smoke). The passes are: schema validation
  (`RNL-MANIFEST-SCHEMA-INVALID`), `inspect_components` (a `type` that the pinned schema knows and
  `SUPPORTED_COMPONENTS` does not list gives `RNL-MANIFEST-COMPONENT-UNSUPPORTED`), the inline-secret scan,
  the component semantics, and `manifest::audit`, which audits every reusable component, including
  definitions that no stream selects.
- A `Custom*` type fails `inspect_components` and `audit` whatever stream reaches it. A node that carries a
  `class_name` and no `type` (seen in two connectors) fails the schema pass first.
- Exception: a `CustomRecordExtractor` or `CustomAuthenticator` whose `class_name` is a registered
  `runnel.ext.*` class is a Runnel extension. An externally supplied overlay in maintainer tooling
  can add it (`extensions.rs`).
- A connection must select at least one stream (`RNL-STREAM-SELECTION-REQUIRED`). Only the source-only
  loader fills an empty selection with every declared stream in full refresh.

## What decides that a stream depends on a Custom component

A Custom component is a node of the resolved document that either has a `type` starting with `Custom`, or
carries a string `class_name`, and is not a registered `runnel.ext.*` extension. Nodes that are data are not
scanned: an inline schema (`InlineSchemaLoader.schema`), `definitions.schemas`, a request body or request
map, and the other places `inspect_components` already skips (`manifest::metadata_field`,
`components::request_map`). A property named `class_name` inside a JSON schema is therefore not Custom.

Because `$ref` is expanded before the scan, a stream owns its whole resolved subtree. The rules follow.

| Part of the manifest | Rule |
|---|---|
| The stream's own retriever, requester, authenticator, paginator, decoder, extractor, record selector and filter, schema loader, transformations, error handler, backoff strategies, incremental sync, state migrations | Custom anywhere in the stream's resolved subtree makes that stream unsupported. |
| Partition router | Same. This includes `CustomPartitionRouter`. |
| Parent streams of a `SubstreamPartitionRouter` | The parent is a stream nested in the child's subtree (`parent_stream_configs/*/stream`). A Custom component in the parent makes the parent and the child unsupported, whether or not the parent is selected on its own. |
| A shared `$ref` definition | The expansion copies the definition into every stream that references it, so every such stream is unsupported. A definition that only unsupported streams reach is dropped from the validated document, so it cannot fail the audit. |
| `StateDelegatingStream`, `ConditionalStreams` | A `StateDelegatingStream` is one stream. For `ConditionalStreams` each child stream is one unit. |
| `dynamic_streams` | A dynamic declaration with a Custom component in its template or resolver is dropped whole and reported as one ignored dynamic stream. Its streams do not exist offline. |
| `stream_groups` | A group member that is an ignored stream is removed from the group. |
| `check` | `CheckStream` and `CheckDynamicStream` have no Custom variant. Names of ignored streams are removed from `stream_names`, so the check names only supported streams. |
| `spec.config_normalization_rules.validations` | A `CustomValidationStrategy` can only reject a configuration and never changes data. The validation is dropped and reported as ignored. Streams stay supported. |
| `spec.config_normalization_rules.transformations` and `config_migrations` | `CustomConfigTransformation` rewrites the configuration every stream reads. All streams are unsupported. |
| Anything else outside `streams`, `dynamic_streams` and `definitions` (`api_budget`, `concurrency_level`, and the rest) | A Custom component there is shared by every stream, so all streams are unsupported. |
| `definitions` that no supported stream reaches | Dropped from the validated document when they hold a Custom component. They run nothing. |

A Custom authenticator that every stream shares (for example one inside the shared base requester, or at
the root) follows from the `$ref` rule: each stream owns a copy, so all streams are unsupported.

## Design

1. Partition. After `manifest::resolve`, `partial::partition` walks the resolved document and returns the
   pruned document plus a `StreamSupport` record: the supported stream names, and for each ignored stream
   its name, the class of its first Custom component and the path of it. The pruned document is what every
   later pass reads: the audit, the semantic hash and the compiler never see an unsupported stream.
2. Validation passes when at least one stream is supported. A manifest in which every stream is
   unsupported, or in which a shared part is Custom (all streams unsupported), is refused as a whole with
   `RNL-MANIFEST-COMPONENT-UNSUPPORTED` at the Custom component, as today.
3. Selecting an unsupported stream in a connection is refused with the new code
   `RNL-MANIFEST-STREAM-CUSTOM-UNSUPPORTED`. The diagnostic path names the stream and the Custom class. The
   check runs before the generic stream-selection rules, so the operator does not see
   `RNL-STREAM-UNDECLARED` for a stream the manifest does declare.
4. The default selection (an empty `streams:` in the source-only loader) is every supported stream, since
   the pruned document declares only those. The ignored streams are reported: `ValidationReport` and the
   source-only configuration carry `ignored_streams` (count and names), and `runnel validate` prints them.
5. Only Custom is ignored. A stream that fails for another reason (an unsupported template, a secret in a
   host) still fails the whole manifest. Superseded the same day: stream-level refusal now covers every cause
   (see `runnel/core/src/stream_refusal.rs`).
6. The identity of a run (`source_semantic_sha256`, the cursor identity) is the hash of the pruned
   document. State written for a partial manifest binds to the streams that ran.
7. AD-14 holds: the partition reads manifest component types only and names no provider.

## Resolution and `$parameters`

Resolution used to refuse the whole manifest when a Custom component carried a `$parameters` bag, or when a bag held a Custom
component (hubspot's `schema_loader`). It now leaves a Custom component, and what lies beneath it, alone, and accepts a bag value
that is a Custom component. The partition then leaves out the streams that receive it. A bag key that only a Custom component
reads is no longer reported as unused.

## Limits of this design

- A supported stream that reads a parent stream through something other than the resolved subtree (a
  by-name reference) is not found by the scan. The corpus has none.
- Dropping a `CustomValidationStrategy` removes a guard the CDK would have run. The operator sees it in the
  ignored list. The data of a supported stream is unchanged.
- No public contract is broken. The additions are one diagnostic code, one `pub fn` on `runnel-core`
  (`stream_support`, read by the maintainer tool), and one new field on `ValidationReport` and
  `SourceExecutionConfiguration`. `validate --json` gains the field `ignored_streams`.

# OAuth refresh failure classification

Runnel uses the Airbyte CDK 7.45.0 classifier fields to promote recognized token
endpoint failures to `config_error`. The existing `RNL-EXECUTION-OAUTH-TOKEN-ENDPOINT`
code, `FAIL` action, HTTP status and actual exchange-attempt count remain the
diagnostic contract. No provider payload or configured message is retained.

## Selecting the classifier

The three fields are `refresh_token_error_status_codes`,
`refresh_token_error_key`, and `refresh_token_error_values`.

- If all three are omitted or empty in both locations, use status `400`, key
  `error`, and values `invalid_grant` and `invalid_permissions`.
- If any field is nonempty on the authenticator, use that entire triple.
- The deprecated fields inside `refresh_token_updater` select their entire
  triple when any is nonempty there. Nonempty fields in both locations are a
  configuration error, even when the values agree.
- Missing parts of a selected triple are empty; they do not inherit defaults.
- `refresh_token_error_messages` does not participate in this selection. A
  messages-only declaration still uses the default classifier.

A match needs the exact HTTP status and an exact string value at the exact
top-level JSON key. No nested lookup, JSON pointer, substring, case folding or
template evaluation applies. Malformed/non-object JSON and non-string values
do not match. Runnel's existing strict JSON parser also rejects duplicate keys.
Nonmatching replies keep their existing status-based diagnostic; in particular,
401/403 already have a generic configuration-error classification.

## Retry and rotation ordering

The existing auth exchange handles 429 and 5xx before the classifier. Those
statuses retain bounded retries and exhaustion diagnostics even if they appear
in the configured triple. Non-rotating requests use the existing shared
attempt, byte, wait and deadline budgets. Rotating credentials still make one
attempt and keep their durable claim after an ambiguous failure.

The classifier only observes a returned failing response. It does not change
2xx token parsing, response caps, cancellation or deadline precedence, refresh
token persistence, pinning or recovery. A successful rotation still persists
its replacement before honoring a pending stop. A recognized failed refresh
does not authorize releasing a rotation claim or retrying a spent credential.

## Safe output boundary

`refresh_token_error_messages` is accepted as a string-to-string map. Keys and
values are opaque literals, including text that resembles a template or a
component definition. Invalid value shapes are refused offline. The map is
not stored in the compiled classifier, rendered, sent, logged or included in
execution diagnostics. It does not trigger secret resolution.

Runnel always emits its fixed canonical OAuth failure message. The pinned CDK
instead selects a configured message using provider-code/description/error
keys and appends provider detail. That message selection and display behavior
remain outside Runnel's supported subset, consistent with its existing
`HttpResponseFilter.error_message` policy. Accepting the map does not claim
custom-message output parity.

## Evidence and reference

Original Rust fixtures cover defaults, exact matching, alias conflicts, partial
triples, retries, safe output and rotation recovery. The local Postman scenario
exercises the production HTTPS adapter and core with a test secret port inside
the CLI integration-test process; it does not exercise Google Secret Manager
or a real OAuth provider. The bounded implementation and executed checks are
recorded in the spec.

Upstream sources are pinned to `fd9e6c221f30e7b513428f22db87331275459799`:
the [component factory](https://github.com/airbytehq/airbyte-python-cdk/blob/fd9e6c221f30e7b513428f22db87331275459799/airbyte_cdk/sources/declarative/parsers/model_to_component_factory.py#L3474-L3525)
defines selection/defaults; the [OAuth implementation](https://github.com/airbytehq/airbyte-python-cdk/blob/fd9e6c221f30e7b513428f22db87331275459799/airbyte_cdk/sources/streams/http/requests_native_auth/abstract_oauth.py#L328-L518)
defines matching, retry precedence and message behavior. No Python/CDK execution
or whole-connector equivalence is asserted by this source comparison.

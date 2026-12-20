# Runnel diagnostic codes

This page is generated from the Runnel and Runnel Enrich registry TSV files. Do not edit it by hand. Regenerate it with `cargo test -p runnel-core --test diagnostic_registry regenerate_reference -- --ignored`.

899 codes in 107 families.

## adapter

| Code | Meaning | Action |
| --- | --- | --- |
| `adapter_not_compiled` | The selected destination type is not compiled into this build. | Use a runnel-ops build with the feature of that type enabled. |

## allow

| Code | Meaning | Action |
| --- | --- | --- |
| `ENR-ALLOW-PATH-UNKNOWN` | An allow_input entry starts with a name that is not an input column, so nothing it names would reach the model. | Start each entry with an input column; a path continues with keys of nested objects joined by dots. |

## analysis

| Code | Meaning | Action |
| --- | --- | --- |
| `ENR-ANALYSIS-AUTOMATIC-DUPLICATE` | An automatic field is listed twice in the analysis. | List each built-in field once. |
| `ENR-ANALYSIS-AUTOMATIC-UNKNOWN` | An automatic field is not one Runnel Enrich has: the built-in fields are summary and sentiment. | Use summary or sentiment, or write the field as a manual field under fields. |
| `ENR-ANALYSIS-FIELD-DUPLICATE` | Two fields of one analysis produce a column of the same name. | Rename one of the fields, or remove the automatic field it repeats. |
| `ENR-ANALYSIS-FIELD-INVALID` | A manual field is not a JSON-schema property Runnel Enrich can use: its name, type, enum or instruction is malformed. | Give each field a lower-case name and one JSON type, or a pair with null; give enum as a non-empty list of strings. |
| `ENR-ANALYSIS-FIELDS-EMPTY` | The analysis asks for no automatic and no manual field, so there is nothing to answer. | List at least one automatic field or one manual field. |
| `ENR-ANALYSIS-GROUP-INVALID` | A group is malformed: it names a field the analysis does not have, or a field that is already in another group. | Name only fields of the analysis, and put each field in at most one group. |

## api

| Code | Meaning | Action |
| --- | --- | --- |
| `RNL-API-BUDGET-MATCHER-UNSUPPORTED` | An API budget request matcher declares a field or value outside its supported subset. | Declare only a method token, an https url_base origin, a url_path_pattern, literal params and headers, and a weight from 1 to 1000000000. |
| `RNL-API-BUDGET-POLICY-INVALID` | An API budget policy has an unsupported type, or an invalid period, call limit, rate, or matcher weight. | Use a supported policy type with a valid period and call limit, and keep every matcher weight at or below its limit. |
| `RNL-API-BUDGET-REGEX-INVALID` | An API budget url_path_pattern does not compile within Runnel's limits, or uses look-around or backreferences. | Use a url_path_pattern of at most 512 bytes that the Rust regex engine compiles, without look-around or backreferences. |
| `RNL-API-BUDGET-TEMPLATE-UNSUPPORTED` | An API budget rate limit or matcher weight template reads a clock, stream, or secret value, or does not render to a positive integer. | Build the template from non-secret pipeline config only, so that it renders to a positive integer. |
| `RNL-API-BUDGET-UNSUPPORTED` | The api_budget block is not an RequestBudget within its policy, header name, and status code limits. | Set api_budget to an RequestBudget with at most 64 policies, and no field other than the supported ones. |

## append

| Code | Meaning | Action |
| --- | --- | --- |
| `RNL-APPEND-IDENTITY-MISMATCH` | Append requires byte-identical canonical output-schema and format identities. | Write with the output schema and format the stream already has, set schema_drift for additive changes, or write to a new location. |

## async

| Code | Meaning | Action |
| --- | --- | --- |
| `RNL-ASYNC-DOWNLOAD-ORIGINS-INVALID` | async_download_origins must be a list of at most 16 origins, each written https://host or https://host:port with no path, query, fragment or credentials. | List at most 16 origins in async_download_origins, each as https://host or https://host:port, with no path, query, fragment or credentials. |

## attachments

| Code | Meaning | Action |
| --- | --- | --- |
| `attachments_decode_failed` | A committed object could not be decoded. | Check the object format and integrity before retrying. |
| `attachments_descriptor_invalid` | The attachment descriptor is invalid. | Correct the descriptor fields and validate the pipeline. |
| `attachments_failure_receipt_failed` | Could not persist an attachment failure receipt. | Check receipt storage access and retry the attachment scan. |
| `attachments_gap_receipt_failed` | Could not persist an attachment gap receipt. | Check receipt storage access and retry the attachment scan. |
| `attachments_inventory_invalid` | The attachment inventory is invalid. | Check inventory integrity and rebuild it from the committed source if necessary. |
| `attachments_limit_exceeded` | The attachment scan exceeded a configured limit. | Narrow the scan or raise the applicable limit before retrying. |
| `attachments_output_failed` | Could not serialize the attachment report. | Check the report inputs and retry. |
| `attachments_payload_invalid` | The attachment payload is invalid. | Check that the source payload matches the configured attachment descriptor. |
| `attachments_payload_missing` | The attachment payload is missing. | Check that the committed source retains the payload the descriptor selects. |
| `attachments_pointer_changed` | The source pointer changed during the attachment scan. | Retry against the current committed source. |
| `attachments_pointer_invalid` | The source pointer is invalid. | Check control state integrity before retrying. |
| `attachments_pointer_unavailable` | The source pointer could not be read. | Check the source location and storage access. |
| `attachments_run_receipt_failed` | Could not persist the attachment run receipt. | Check receipt storage access and retry the attachment scan. |
| `attachments_schema_unavailable` | The attachment source schema could not be read. | Check that the committed schema exists and is readable. |
| `attachments_schema_unsupported` | The source schema cannot be used for an attachment scan. | Use a source with a supported payload schema. |
| `attachments_scope_invalid` | The attachment source or storage scope is invalid. | Verify the pipeline, stream and storage scope. |
| `attachments_snapshot_changed` | The committed source snapshot changed during the scan. | Retry against the current committed snapshot. |
| `attachments_source_invalid` | The committed attachment source contains invalid data. | Check that committed records match the descriptor and source schema. |
| `attachments_source_unavailable` | The committed attachment source could not be read. | Check source storage access and object availability. |
| `attachments_stream_missing` | The selected attachment stream is missing from the committed view. | Select a stream present in the committed source. |
| `attachments_timeout` | The attachment scan ran out of time. | Narrow the scan or increase its timeout before retrying. |
| `attachments_transport_unavailable` | The HTTP transport for attachment retrieval could not start. | Check the runtime and TLS configuration. |
| `attachments_view_invalid` | The committed view cannot be scanned. | Check the committed view and its source schema. |

## auth

| Code | Meaning | Action |
| --- | --- | --- |
| `RNL-AUTH-API-KEY-BODY-UNSUPPORTED` | API-key body injection is not body_json injection with a static field_name on a POST requester. | Use inject_into body_json with a static field_name, on a POST requester whose body, if any, is a JSON object. |
| `RNL-AUTH-HEADER-UNSAFE` | An authenticator's credential header is not an RFC 9110 token, or is a header Runnel never sets. | Use an RFC 9110 header name other than Host, Content-Length, Transfer-Encoding, Content-Type, or Connection. |
| `RNL-AUTH-HMAC-UNSUPPORTED` | An HMAC signer uses a field, value or text to sign outside the supported subset, or runs where it cannot sign. | Give a secret, a signature_header and a string_to_sign that reads a request placeholder; set only the documented fields; keep it off jobs. |
| `RNL-AUTH-JWT-SECRET-TEMPLATE` | A JWT header, claim, or header_prefix template reads a secret, which would be sent in cleartext. | Build JWT templates from non-secret config only, and keep the signing key out of them. |
| `RNL-AUTH-JWT-UNSUPPORTED` | A JWT authenticator uses an algorithm, token_duration, template, or request option outside the supported subset. | Use a supported JWT algorithm and a token_duration of 1 to 86400 seconds, with config-only templates. |
| `RNL-AUTH-OAUTH-ENDPOINT-CONFIG-UNSAFE` | A config value in the OAuth token_refresh_endpoint has a character that is not safe in a URL component. | Use config values with no slash, question mark, hash, at sign, backslash, colon, percent, whitespace, or control character. |
| `RNL-AUTH-OAUTH-ENDPOINT-UNSAFE` | The OAuth token_refresh_endpoint is not an https URL built from non-secret config, without query, userinfo, or fragment. | Set token_refresh_endpoint to an https URL without query, userinfo, or fragment, built from non-secret config only. |
| `RNL-AUTH-OAUTH-PROFILE-ASSERTION` | An OAuth `profile_assertion` needs `use_profile_assertion: true` and a `JwtAuth`. | Set use_profile_assertion: true together with a JwtAuth block, or remove the profile_assertion. |
| `RNL-AUTH-OAUTH-REFRESH-TOKEN-UPDATER` | An OAuth token_rotation is malformed, or its refresh_token_config_path is not the grant's refresh_token secret. | Set refresh_token_name and the config paths to strings on a refresh_token grant, naming the grant's refresh_token secret. |
| `RNL-AUTH-OAUTH-UNSUPPORTED` | An OAuth authenticator uses a field, header, or template outside the supported refresh-token, client-credentials, and access-token forms. | Use a supported OAuth form, refresh-token, client-credentials, or access-token, with only its supported fields. |
| `RNL-AUTH-OPTION-COLLISION` | Token authentication conflicts with a request option; remove one of the duplicate fields. | Keep either the token authentication or the request option or body field that sets the same place, and remove the other. |
| `RNL-AUTH-SELECTIVE-CHILD-UNSUPPORTED` | The authenticator a selective authenticator selects is one Runnel does not run, such as a custom or rate-limited one. | Select an authenticator Runnel runs; custom and rate-limited multiple-token authenticators are rejected. |
| `RNL-AUTH-SELECTIVE-SELECTION-MISSING` | The auth_selection_path names no value in the pipeline's non-secret config. | Add a non-secret config value at auth_selection_path, or correct the path. |
| `RNL-AUTH-SELECTIVE-SELECTION-UNKNOWN` | The value at auth_selection_path names no entry of the selective authenticator's authenticators map. | Set the config value at auth_selection_path to a key of authenticators. |
| `RNL-AUTH-SELECTIVE-UNSUPPORTED` | A selective authenticator lacks a non-empty auth_selection_path or an authenticators map, or sets another field. | Give the selective authenticator a non-empty auth_selection_path of strings and an authenticators map, and no other field. |
| `RNL-AUTH-SESSION-ENDPOINT-CONFIG-UNSAFE` | A config value in a session login or validation URL has a character that is not safe in a URL component. | Use config values with no slash, question mark, hash, at sign, backslash, colon, percent, whitespace, or control character. |
| `RNL-AUTH-SESSION-ENDPOINT-UNSAFE` | A session login or validation URL is not an https URL built from non-secret config, without query, userinfo, or fragment. | Set the login and validation URLs to https URLs without query, userinfo, or fragment, built from non-secret config only. |
| `RNL-AUTH-SESSION-UNSUPPORTED` | A session token authenticator uses a field or login form outside the supported subset. | Use a session login form inside the supported subset that the message lists. |
| `RNL-AUTH-SIGV4-UNSUPPORTED` | A SigV4 signer is refused where Runnel cannot sign every request it sends. | Set access_key_id, secret_access_key, region and service, optionally session_token and content_type, and no other field; service is never s3. |
| `RNL-AUTH-TOKEN-POOL-UNSUPPORTED` | A token pool uses a field, a credential or a place outside the supported subset. | Give two to sixteen different secret config keys as credentials, set only header, prefix and default_rest_seconds, and keep the pool off jobs and files. |

## batch

| Code | Meaning | Action |
| --- | --- | --- |
| `ENR-BATCH-JOB-FAILED` | A batch job failed or expired, was submitted once more and failed again, so the window failed and committed nothing. | Read the provider's job state, fix the cause (quota, model, input), then run again: the collected answers are cached. |
| `ENR-BATCH-REQUIRES-BATCH-MODE` | enrich.<stage>.batch is set but the mode is not batch. | Set enrich.<stage>.mode to batch, or remove enrich.<stage>.batch. |
| `ENR-BATCH-SUBMIT-FAILED` | The provider refused a batch job call (create, search or status), so the run stopped and committed nothing. | Check the model settings, the quota and the access of the Vertex service agent to the destination bucket. |

## bigquery

| Code | Meaning | Action |
| --- | --- | --- |
| `RNL-BIGQUERY-CONFIG-INVALID` | The BigQuery source pipeline has a missing or invalid config object or endpoint URL. | Provide project and dataset in source.config, and use https:// (or loopback) for api_root if set. |
| `RNL-BIGQUERY-CURSOR-INVALID` | A BigQuery source stream cursor_field is not a safe SQL column identifier. | Set cursor_field to a valid column name. |
| `RNL-BIGQUERY-CURSOR-KIND-INVALID` | A BigQuery source stream cursor_kind is neither incrementing nor datetime, or is set without cursor_field. | Use cursor_kind: incrementing or datetime together with cursor_field. |
| `RNL-BIGQUERY-DESTINATION-INVALID` | The Destination document or the schema of a BigQuery destination is invalid or unsupported. | Fix the Destination document or the schema the message names; runnel destination describe bigquery lists the values this destination takes. |
| `RNL-BIGQUERY-IDENTIFIER-INVALID` | A BigQuery project, dataset, table, or stream name is not a valid identifier. | Use valid BigQuery project, dataset, table, and stream identifiers. |
| `RNL-BIGQUERY-PRIMARY-KEY-INVALID` | BigQuery table schema must contain the selected primary-key columns as non-JSON fields. | Add the selected primary-key columns to the table schema as fields that are not JSON. |
| `RNL-BIGQUERY-PRIMARY-KEY-UNSUPPORTED` | BigQuery primary keys must name top-level output columns. | Name only top-level output columns in the primary key. |
| `RNL-BIGQUERY-SCHEMA-INVALID` | A BigQuery source stream json_schema is not a JSON Schema object. | Set json_schema to a valid JSON Schema object. |
| `RNL-BIGQUERY-SELECTION-INVALID` | The BigQuery pipeline stream selection is invalid: missing, undeclared, duplicate, or bad sync_mode. | Select each declared stream once with sync_mode full_refresh or incremental. |
| `RNL-BIGQUERY-SOURCE-INVALID` | The BigQuery source document has an unknown top-level field or a kind other than bigquery. | Set kind to bigquery and include streams. |
| `RNL-BIGQUERY-STREAM-DUPLICATE` | Two BigQuery source streams share one name. | Give each source stream a unique name. |
| `RNL-BIGQUERY-STREAM-INVALID` | A BigQuery source stream has a missing, mistyped, or unknown field. | Give each stream a valid name and only allowed fields. |
| `RNL-BIGQUERY-STREAMS-INVALID` | The BigQuery source must declare between 1 and 256 streams. | Declare between 1 and 256 streams in the source document. |
| `RNL-BIGQUERY-TABLE-ADOPTION-REQUIRED` | A committed stream points at a table other than its pipeline-scoped target table. | Reset the stream, or re-point it to the pipeline-scoped target table. |
| `RNL-BIGQUERY-TABLE-METADATA-PERMISSION-DENIED` | BigQuery denied the read-only preflight that checks the ownership metadata of the destination table. | Grant the runtime identity read access to the destination table metadata. |
| `RNL-BIGQUERY-TABLE-NOT-OWNED` | An existing BigQuery table lacks this pipeline's runnel-pipeline label, so Runnel refuses it. | Use a table name that is free, or label the existing table for this pipeline once you have checked that nothing else owns it. |

## budget

| Code | Meaning | Action |
| --- | --- | --- |
| `ENR-BUDGET-EXHAUSTED` | The next model call would pass enrich.<stage>.limits.max_calls_per_run, so the run stopped and committed nothing. | Run again: the result cache keeps the paid work, and the next run makes only the calls that are missing. |

## circuit

| Code | Meaning | Action |
| --- | --- | --- |
| `ENR-CIRCUIT-OPEN` | The model failed too many calls in a row, or every row of the window failed on a retryable error, so nothing was committed. | Wait for the provider, then run again: the paid results are cached and only the missing calls are made. |

## classification

| Code | Meaning | Action |
| --- | --- | --- |
| `ENR-CLASSIFICATION-MODE-INVALID` | A classification is not exactly one of manual (labels and a taxonomy name and version) or smart (a taxonomy file). | Use taxonomy name and version with labels, or taxonomy file alone; propose and drift only with a file. |

## cli

| Code | Meaning | Action |
| --- | --- | --- |
| `RNL-CLI-PIPELINE-REQUIRED` | Provide --pipeline. | Add --pipeline <file> with the path of the Pipeline document. |

## clickhouse

| Code | Meaning | Action |
| --- | --- | --- |
| `RNL-CLICKHOUSE-DESTINATION-CONTROL-STATE-INVALID` | The control table, the claim of the run or a publication marker of ClickHouse does not match this run, or another run holds the claim. The step names which. | Run again once no other run of this pipeline is active. If it repeats, the step names the record that does not match. |
| `RNL-CLICKHOUSE-DESTINATION-DATABASE-FAILED` | ClickHouse refused, or the connection lost, a statement of the run; the step names which. | Check the server, the account privileges and the network, then run again. |
| `RNL-CLICKHOUSE-DESTINATION-INVALID` | The Destination document or the schema of a ClickHouse destination is invalid. | Fix the Destination document or the schema the message names; runnel destination describe clickhouse lists the values this destination takes. |
| `RNL-CLICKHOUSE-DESTINATION-MISMATCH` | ClickHouse destination output identity does not match the selected pipeline. | Use the destination the earlier runs of this pipeline wrote, or a new table prefix for this pipeline. |

## client

| Code | Meaning | Action |
| --- | --- | --- |
| `RNL-CLIENT-CERTIFICATE-DYNAMIC-UNSUPPORTED` | A client certificate is not supported together with dynamic streams that resolve over HTTP. | Remove network.client_certificate, or declare the streams in the manifest instead of resolving them over HTTP. |

## columns

| Code | Meaning | Action |
| --- | --- | --- |
| `RNL-COLUMNS-INVALID` | A stream's columns list is empty, over 1000 entries, repeats a name or holds one that is not an identifier, or the source cannot narrow its reads. | List each column once as a plain identifier, 1 to 1000 names, or remove columns to read every column. |
| `RNL-COLUMNS-KEY-OMITTED` | A stream's columns list leaves out a primary-key column or the cursor column (and, for change capture, the change keys), so the run is refused. | Add the primary-key and cursor columns to the list, or remove columns to read every column. |
| `RNL-COLUMNS-UNKNOWN` | A stream's columns list names a column the stream's discovered schema does not hold, so the run is refused. | Correct the column name against the schema runnel source discover prints, or remove it from columns. |

## command

| Code | Meaning | Action |
| --- | --- | --- |
| `RNL-COMMAND-MOVED` | A command that moved to another path or to the runnel-ops binary was invoked on runnel, which refuses it with exit code 2 and names where it moved. | Run the command the message names: the same command with runnel-ops, or the new path under source, destination or pipeline. |
| `RNL-COMMAND-NOT-COMPILED` | A command exists in this release but was compiled out of this build, so it refuses with exit code 2 and names the Cargo feature. | Rebuild with the named Cargo feature enabled, or install a release binary that includes it. |

## commit

| Code | Meaning | Action |
| --- | --- | --- |
| `RNL-COMMIT-APPEND-IDENTITY-MISMATCH` | An append would write under an output-schema or format identity other than the committed one; the stream's schema_drift policy decides which changes continue. | Set schema_drift to apply additive changes, or run runnel state reset --pipeline <file> --stream-key <key> --confirm <key>, or use a new location. |
| `RNL-COMMIT-ARCHIVE-ENTRY-TOO-LARGE` | One history, outcome or audit entry is too large for any archive segment, so the commit pointer cannot shed it. | Reduce what one run records, for example by selecting fewer streams, so one entry fits an archive segment; see docs/operations/commit-pointer-archive.md. |
| `RNL-COMMIT-CANCELLED` | The commit was cancelled before its conditional write, so nothing was published. | Nothing was published. Run again; the next run starts from the committed state. |
| `RNL-COMMIT-CONCURRENT-MODIFICATION` | The commit pointer changed between this run's read and its conditional write, so the write was refused. | Run again; the next run starts from the committed state. |
| `RNL-COMMIT-CURSOR-STATE-TOO-LARGE` | The state to commit is larger than the commit pointer may hold. | Select fewer incremental streams, or split the pipeline into several pipelines, so its state fits the commit pointer. |
| `RNL-COMMIT-DESTINATION-NOT-COMPILED` | Control state names a destination type this build leaves out; the message names the Cargo feature that provides it. | Use a build that includes the destination type. |
| `RNL-COMMIT-DURABILITY-UNCONFIRMED` | A local store holds a write whose directory entry could not be confirmed on disk, and this read-only handle cannot recover it, so it returns no object. | Run a writable command on the local store, such as runnel run, so a writer syncs it and clears the marker. If the sync keeps failing, check the disk. |
| `RNL-COMMIT-FENCED-OWNER` | The run no longer owns the pipeline's lease, so its write is refused. | Run again once no other run holds the pipeline. |
| `RNL-COMMIT-FULL-REFRESH-ONLY` | The requested commit applies only to a full_refresh stream. | Select a stream whose sync_mode is full_refresh, or use a command that applies to incremental streams. |
| `RNL-COMMIT-GRANULARITY-INVALID` | commit_granularity window needs a stream that is not a child or partitioned by routers, with a stepped datetime cursor (cursor_sync with a step). | Use commit_granularity window only on a stream that is not a child and has no routers, with a stepped datetime cursor (cursor_sync with a step). |
| `RNL-COMMIT-HISTORY-READ-CANCELLED` | Reading the commit history was cancelled before it finished. | Run the command again; reading the history writes nothing. |
| `RNL-COMMIT-HISTORY-READ-DEADLINE-EXCEEDED` | Reading the commit history did not finish within its deadline. | Retry, or narrow the range of history the command reads. |
| `RNL-COMMIT-HISTORY-READ-INVALID-SEGMENT` | A segment of the commit history fails verification or cannot be decoded. | Run runnel-ops history audit --pipeline <file> to name the segment that fails, and restore the control store from a copy if it is damaged. |
| `RNL-COMMIT-HISTORY-READ-STORAGE-FAILED` | The control store failed while a segment of the commit history was read. | Check storage availability and permissions, then retry. |
| `RNL-COMMIT-HISTORY-READ-UNREGISTERED-DESTINATION` | The commit history names a destination type this process has not registered. | Use a build that includes the destination type the history names, or run the command from the release that wrote it. |
| `RNL-COMMIT-INCREMENTAL-REQUIRES-APPEND` | An incremental stream must be committed with an append write mode. | Use append or append_deduped for the incremental stream. |
| `RNL-COMMIT-INVALID-LEASE-POLICY` | The lease duration and renewal settings are outside their allowed ranges. | Check the lease duration and renewal settings. |
| `RNL-COMMIT-INVALID-PIPELINE-ID` | The pipeline id cannot name a control path. | Give the pipeline an id of lowercase letters, digits, hyphens and underscores, with no path separator or dot-segment. |
| `RNL-COMMIT-INVALID-POINTER` | The commit pointer cannot be decoded or fails its own consistency checks. | Check that the control location is the one this pipeline wrote and run runnel-ops history audit --pipeline <file> to see what fails; do not edit the pointer. |
| `RNL-COMMIT-INVALID-PREPARED-OUTPUT` | What the run staged does not match what it declared to commit, so nothing is committed and the state does not move. | Nothing was committed and the state did not move. Run again; if it repeats, check the destination's schema and format against the stream. |
| `RNL-COMMIT-LEASE-ALREADY-HELD` | Another run holds the pipeline's lease. | Wait for that run to end, or for its lease to expire. |
| `RNL-COMMIT-LEASE-EXPIRED` | The run's lease expired before its commit, so the commit is refused. | Run again; the next run starts from the committed state. |
| `RNL-COMMIT-OUTCOME-UNKNOWN` | A conditional commit pointer write may have landed, but its result could not be verified. | Verify the run with `runnel status` before retrying. |
| `RNL-COMMIT-POINTER-TOO-LARGE` | The commit pointer would exceed its size limit. | At preflight, standard error names the pointer's bytes and the streams with the largest cursor states: select fewer incremental streams, or split the pipeline. |
| `RNL-COMMIT-PROVIDER-RECONCILIATION-REQUIRED` | The destination holds the effect of an earlier run that control state does not record yet; it must be reconciled first. | Run runnel status --pipeline <file> to see what the earlier run did, and reconcile the destination with it before you run again. |
| `RNL-COMMIT-RENEWAL-TOO-EARLY` | A lease renewal was requested before its renewal interval had passed. | Run again; a lease renews only after its renewal interval has passed. |
| `RNL-COMMIT-RUN-ALREADY-TERMINAL` | The run already has a terminal outcome, which a later write cannot change. | Start a new run with a new idempotency key; this run already ended and its outcome cannot change. |
| `RNL-COMMIT-RUN-INDEX-UNAVAILABLE` | The commit pointer predates the run index, so there is no index to collect. | Run the pipeline once with this release so the commit pointer gains its run index, then repeat the command. |
| `RNL-COMMIT-RUN-RECORD-INTEGRITY` | A run record does not match the digest or size that control state records for it. | Run runnel-ops history audit --pipeline <file> to find the damaged record, and restore the control store from a copy; do not edit records. |
| `RNL-COMMIT-RUN-RECORD-INVALID` | A run record cannot be decoded or lacks a required field. | Run runnel-ops history audit --pipeline <file> to find the record, and restore the control store from a copy if it is damaged. |
| `RNL-COMMIT-SINGLE-STREAM-REQUIRED` | The requested commit needs a pipeline that selects exactly one stream. | Select exactly one stream in the pipeline, or use a pipeline file that selects one. |
| `RNL-COMMIT-STAGING-LIMIT-EXCEEDED` | A staging listing holds more objects than the operation may retain, so garbage collection deletes nothing. | Nothing was deleted. Run runnel-ops gc --max-objects with a larger limit, or narrow the scope, then run it again. |
| `RNL-COMMIT-STORE-FAILURE` | The control store failed or refused a read or a write. The provider's text is never printed. | Check storage availability and permissions, then retry. |
| `RNL-COMMIT-UNREGISTERED-DESTINATION` | Control state names a destination type or prefix that is neither built in nor registered in this process. | Use a build that includes the destination type or prefix the control state names, or run the command from the release that wrote it. |
| `RNL-COMMIT-VIEW-MATERIALIZATION-LIMIT-EXCEEDED` | Reading the committed view would exceed its materialization bound. | Read less of the view: select one stream, or use runnel-ops export --max-records instead of materializing the whole view. |
| `commit_concurrent_modification` | Another writer changed the control pointer while this run was committing. | Run the pipeline again; if it repeats, check for a second process that writes the same pipeline. |
| `commit_cursor_state_too_large` | The stored state of the pipeline would exceed its size limit. | Narrow incremental.step or split the stream so fewer partitions are tracked, then run again. |
| `commit_failed` | The commit operation failed. | Check the operation logs and control store before retrying. |
| `commit_outcome_unknown` | The commit may have landed, but its result could not be verified. | Verify the run with `runnel status` before retrying. |
| `commit_pointer_too_large` | The control pointer would exceed its size limit. | Reduce the streams or retained history of the pipeline; see the commit pointer archive guide. |

## companion

| Code | Meaning | Action |
| --- | --- | --- |
| `RNL-COMPANION-INCOMPATIBLE` | The selected executable failed its identity check or reported a different product or version. | Install the expected companion from the same release as runnel and point the binary override at its absolute path. |

## configuration

| Code | Meaning | Action |
| --- | --- | --- |
| `RNL-CONFIGURATION-INVALID` | The Pipeline or its configuration failed validation. | Run runnel validate against the same pipeline and fix the diagnostics. |
| `configuration_invalid` | The selected configuration failed validation. | Run runnel validate against the same pipeline and fix the diagnostics. |

## contract

| Code | Meaning | Action |
| --- | --- | --- |
| `RNL-CONTRACT-MIGRATION-IDENTITY-UNAVAILABLE` | A stream of the destination holds data but its output identity or schema document is missing, so its parts cannot be migrated. | Restore the identity records of the stream or reset the stream, then run runnel-ops migrate --pipeline <file> again. |
| `RNL-CONTRACT-MIGRATION-REQUIRED` | The destination holds data written under an older output contract version, so this run, repair or companion refuses before it writes. | Run runnel-ops migrate --pipeline <file>, which moves the destination and the stages the file declares to the current output contract version in place. |
| `RNL-CONTRACT-MIGRATION-UNSUPPORTED` | This destination type or publication cannot be moved to the current output contract version in place. | An Iceberg-published destination is not migrated in place: publish the stream to a new table, as the output says, or keep running the earlier release. |
| `RNL-CONTRACT-VERSION-NEWER` | The destination holds data written under a newer output contract version than this build writes, so this run, repair or companion refuses before it writes. | This destination was written by a newer version: upgrade this binary and its companions to that release, then run again. Nothing was changed. |

## control

| Code | Meaning | Action |
| --- | --- | --- |
| `control_state_invalid` | The control state could not be validated. | Check the selected control location and investigate pointer or manifest integrity. |
| `lease_lost` | The operation lost its control-store lease. | Check for a concurrent operation and retry once the pipeline is idle. |
| `lease_policy_invalid` | The configured lease policy is invalid. | Check the lease duration and renewal settings. |
| `view_materialization_limit_exceeded` | The committed view exceeded its materialization limit. | Narrow the requested view or increase its applicable limit. |

## databricks

| Code | Meaning | Action |
| --- | --- | --- |
| `RNL-DATABRICKS-APPEND-OUTCOME-UNKNOWN` | An append to a Databricks table has an unknown outcome; the run stays active and is not submitted again without a check. | Run again; a later run retries only when the table's history shows no change. |
| `RNL-DATABRICKS-AUTH` | Databricks refused the credential of the destination. | Check the token or the OAuth client in the destination document and its secret. |
| `RNL-DATABRICKS-AUTH-CONFIG` | The Databricks destination names no valid authentication: a token secret, or an OAuth client id and secret. | Set exactly one authentication method in the destination document. |
| `RNL-DATABRICKS-CATALOG-MANAGED-REQUIRED` | The atomic publication needs catalog-managed Delta tables, and a table does not report the catalogManaged feature. | Use catalog-managed tables, or choose publication: separate. |
| `RNL-DATABRICKS-COLUMN-NAME` | A schema property would collide with a Runnel control column or with another column that differs only in case. | Rename the property or exclude it from the schema. |
| `RNL-DATABRICKS-COLUMN-TYPE` | A schema property has a type that no Databricks column type represents. | Declare the property with a supported type, or as an object stored as a string or variant. |
| `RNL-DATABRICKS-CONFIG` | A required setting of the Databricks destination document is missing or not text. | Set the setting named in the diagnostic path. |
| `RNL-DATABRICKS-CONTROL-CONFLICT` | The control row of the Databricks destination is held by another run, or does not match this run. | Wait for the other run, or recover it with its original configuration. |
| `RNL-DATABRICKS-CURSOR-COLUMN` | A deduplicating stream ranks rows by a cursor field that is not a typed, comparable column of the schema. | Declare the cursor field in the schema with a type, or choose another cursor_field. |
| `RNL-DATABRICKS-DECIMAL` | A decimal property declares a precision or scale that Databricks cannot hold. | Declare a scale of at most 38 within the precision. |
| `RNL-DATABRICKS-HOST` | The Databricks host must be an https URL of a workspace host, with no path, query or credentials. | Write the host as https://<workspace host>. |
| `RNL-DATABRICKS-IDENTIFIER` | A catalog, schema, table or column name is empty, over 255 characters, or holds a control character. | Use another name. |
| `RNL-DATABRICKS-NESTED-TYPE` | nested_type of the Databricks destination is neither string nor variant. | Set nested_type to string or variant. |
| `RNL-DATABRICKS-OUTCOME-UNKNOWN` | The outcome of a Databricks statement is unknown: the response was lost or the poll timed out. | Run again; the recovery table decides from the control row whether it landed. |
| `RNL-DATABRICKS-PLAN` | The statements Runnel planned for this run are not valid, so nothing was sent. | Report the run with its configuration. |
| `RNL-DATABRICKS-PRIMARY-KEY` | A deduplicating stream has no primary key, or a key field is not a column of the schema that can serve as a key. | Declare the key fields as typed columns of the schema. |
| `RNL-DATABRICKS-PUBLICATION` | publication of the Databricks destination is neither atomic nor separate. | Set publication to atomic or separate. |
| `RNL-DATABRICKS-RECORD-SCHEMA` | The Databricks destination has no record schema with properties for a selected stream. | Declare the record schema in the destination document. |
| `RNL-DATABRICKS-RECOVER-WITH-ORIGINAL-CONFIG` | An active run of this pipeline was started with another configuration and must be recovered with that one. | Run with the original pipeline and destination documents. |
| `RNL-DATABRICKS-REJECTED` | Databricks rejected a request: permission, a missing warehouse, catalog or volume, or a malformed request. | Check the warehouse, catalog and volume names and the account's privileges. |
| `RNL-DATABRICKS-RESPONSE` | A Databricks response is not valid, is over 8 MiB, or was split into chunks, which Runnel does not read. | Report it with the statement's purpose; do not retry blindly. |
| `RNL-DATABRICKS-SCHEMA-MISMATCH` | A table of the destination has columns or types that differ from the record schema in a way Runnel does not change. | Restore the earlier schema, or migrate the table yourself. |
| `RNL-DATABRICKS-SEPARATE-OUTCOME-UNKNOWN` | In separate publication, a stream's statement has an unknown outcome, and the journal shows it may have landed. | Run again with the original configuration; the journal decides. |
| `RNL-DATABRICKS-STAGING` | The staging bucket, prefix or volume of the Databricks destination is not valid. | Correct staging_bucket, staging_prefix or staging_volume. |
| `RNL-DATABRICKS-STAGING-FILES` | A staged file of the run is not a plain Parquet file name inside the staging folder. | Report it; Runnel never stages such a name. |
| `RNL-DATABRICKS-STAGING-PATH` | A staged file's path has no folder, so it cannot be loaded. | Report it; Runnel never stages such a path. |
| `RNL-DATABRICKS-STATEMENT-FAILED` | Databricks ran a statement and it failed; nothing of the run was published. | Read the statement's error in the run output, fix the cause and run again. |
| `RNL-DATABRICKS-STOPPED` | The run was stopped or cancelled while a Databricks statement was running. | Run again. |
| `RNL-DATABRICKS-WRITE-MODE` | write_mode of the Databricks destination is not a known write mode. | Use append, append_deduped, overwrite or overwrite_deduped. |

## dedup

| Code | Meaning | Action |
| --- | --- | --- |
| `RNL-DEDUP-CURSOR-FORMAT-INCOMPATIBLE` | The cursor's source datetime formats cannot fill its typed destination column in a deduplicated mode. | Use source formats that match the column: %Y-%m-%d for date, zoned RFC 3339 for date-time, %s for integer. |
| `RNL-DEDUP-CURSOR-INVALID` | A record's required cursor value is absent, null, or incompatible with its typed destination column. | Give each record a non-null cursor value that matches its typed destination column. |
| `RNL-DEDUP-CURSOR-SCHEMA-MISMATCH` | A deduplicated stream's cursor_field names no field declared in the stream's local schema. | Set cursor_field to a field declared in the stream's local schema. |
| `RNL-DEDUP-CURSOR-TEMPLATED` | A deduplicated stream's cursor_field is a template, but ranking rows needs a static field name. | Set cursor_field to a static field name, not a template. |
| `RNL-DEDUP-CURSOR-UNTYPED` | A deduplicated stream with a cursor has a cursor field that is not a typed destination column. | Make the cursor field a typed destination column: integer, or string with format date or date-time. |
| `RNL-DEDUP-PRIMARY-KEY-MISSING` | A record has a missing or null primary-key value, so a deduplicated mode rejects it. | Give every record a non-null value for each primary_key path. |

## destination

| Code | Meaning | Action |
| --- | --- | --- |
| `RNL-DESTINATION-BUCKET-INVALID` | Object destination data storage namespace is invalid. | Set the bucket, container or path of the Destination document to a valid name for its storage type. |
| `RNL-DESTINATION-BUCKET-REQUIRED` | Object destination requires a data storage namespace. | Add the bucket, container or path to the Destination document. |
| `RNL-DESTINATION-CHECK-DEADLINE` | The destination check was given a zero timeout, so it does not run. | Pass a --timeout-seconds value above zero. |
| `RNL-DESTINATION-CHECK-FAILED` | The live access check of the destination failed. The destination type does not print its error detail. | Check the destination location and the credentials in secrets with the access a run would have, then run runnel destination check --pipeline <file> again. |
| `RNL-DESTINATION-COMPACTION-INVALID` | compact_every_runs must be a whole number from 1 to 1000, with write_mode append_deduped and an incremental stream selected. | Set compact_every_runs to a whole number from 1 to 1000, with write_mode append_deduped and an incremental stream selected. |
| `RNL-DESTINATION-COMPRESSION-INVALID` | The compression or compression_level setting is not supported by the object destination's format. | Avro snappy, deflate, zstd, none; Parquet snappy, zstd, gzip, lz4, none; ORC snappy, zstd, lz4, none; CSV, JSON Lines none; levels need deflate, gzip or zstd. |
| `RNL-DESTINATION-CONFIG-INVALID` | The merged destination of a Pipeline fails a document check of its destination type. | Correct the destination block of the Pipeline to match `runnel destination describe <id>`. |
| `RNL-DESTINATION-CONTRACT-INVALID` | The Destination document of an object destination and the selected write modes are inconsistent. | Align the Destination document with the write modes of the selected streams; the message names the setting that conflicts. |
| `RNL-DESTINATION-DATE-PARTITIONING-INVALID` | The date_partitioning setting or its effective output schema is invalid for this destination or stream. | Use a nonempty source_path, a date or date-time source_type, direct layout, run-level publication, immediate compaction, and no full-refresh continuation. |
| `RNL-DESTINATION-DECIMAL-INVALID` | decimal needs precision from 1 to 38 and scale from 0 to precision, no other keys, and no stream with a schema, write_mode or date_partitioning of its own. | Set decimal precision from 1 to 38 and scale from 0 to the precision, no other keys, and no stream with its own schema, write_mode or date_partitioning. |
| `RNL-DESTINATION-EMPTY-OVERWRITE-POLICY-INVALID` | reject_empty_overwrite must be a boolean. | Set reject_empty_overwrite to true or false. |
| `RNL-DESTINATION-EMPTY-PART-INVALID` | empty_part must be a boolean and requires layout flat_parts and format parquet. | Set empty_part to true only with layout flat_parts and format parquet, or remove it. |
| `RNL-DESTINATION-EVENTS-ATTRIBUTES-INVALID` | The events attributes are not a map of names to row templates, name a ce- or content-type attribute, or number more than 95. | Fix the events attributes. |
| `RNL-DESTINATION-EVENTS-CONDITION-INVALID` | The events condition is empty, is not a record filter condition, or reads something other than the row. | Fix the events condition. |
| `RNL-DESTINATION-EVENTS-FIELD-UNKNOWN` | The events block has a field that it does not accept. | Remove the field. |
| `RNL-DESTINATION-EVENTS-INVALID` | The events block is not an object. | Write events as an object with topic and key. |
| `RNL-DESTINATION-EVENTS-KEY-INVALID` | The events key is not a record template that reads only the row. | Fix the events key. |
| `RNL-DESTINATION-EVENTS-KEY-REQUIRED` | The events block has no key. | Add a key template such as record['id']. |
| `RNL-DESTINATION-EVENTS-NOT-COMPILED` | The destination has an events block, and this build leaves out the events feature, so the block is refused. | Rebuild with the events feature, or remove the events block. |
| `RNL-DESTINATION-EVENTS-ORDERING-INVALID` | The events ordering flag is not true or false, so the block is refused. | Set ordering to true or false, or remove it. |
| `RNL-DESTINATION-EVENTS-ORDERING-UNSUPPORTED` | The events ordering flag is true, but this release does not order events, so the block is refused. | Remove ordering or set it to false. Order needs a regional endpoint, which this release does not use. |
| `RNL-DESTINATION-EVENTS-SOURCE-INVALID` | The events source is not a URI-reference of at most 1024 bytes, carries credentials, or is a reference to a secret. | Set source to a URI-reference that names this pipeline, with no credentials. |
| `RNL-DESTINATION-EVENTS-SOURCE-REQUIRED` | The events block has no source, the CloudEvents source every event carries. | Add a source such as urn:runnel:example-org:pipelines:example-pipeline. |
| `RNL-DESTINATION-EVENTS-TOPIC-INVALID` | The events topic is missing, empty, malformed for its provider, or has spaces or control characters. | Set the topic to a valid topic name. |
| `RNL-DESTINATION-FORMAT-FEATURE-UNSUPPORTED` | A csv, orc or jsonl destination cannot be compacted: flat-parts --compact merges Parquet files only. | Remove --compact for a csv, orc or jsonl destination, or write the stream as Parquet to compact it. |
| `RNL-DESTINATION-FORMAT-INVALID` | Destination format must be avro, parquet, csv, orc, or jsonl. | Set format to avro, parquet, csv, orc or jsonl. |
| `RNL-DESTINATION-ICEBERG-CATALOG-INVALID` | The catalog must be biglake with an https uri and a non-empty warehouse. | Set iceberg.catalog to a catalog of type biglake with an https uri and a non-empty warehouse. |
| `RNL-DESTINATION-ICEBERG-COMPACTION-INVALID` | append_deduped on an Iceberg table needs compact_every_runs 1, so each snapshot is duplicate-free. | Set compact_every_runs to 1 for write_mode append_deduped on an Iceberg table. |
| `RNL-DESTINATION-ICEBERG-FORMAT-INVALID` | An Iceberg table writes Parquet data files. | Set format to parquet for an Iceberg table. |
| `RNL-DESTINATION-ICEBERG-GLUE-INVALID` | The AWS Glue catalog settings break a Glue rule: account ID, s3 destination, table location or lowercase names. | Set warehouse to the 12-digit account ID, use an s3 destination and iceberg.table_location, and use lowercase names. Unverified. |
| `RNL-DESTINATION-ICEBERG-IDENTIFIER-INVALID` | Iceberg names are 1-128 letters, digits, underscores or hyphens; a namespace has up to 8 dot-separated levels; a table may hold one {stream}. | Use a name or template that meets the rule, and select streams whose table names differ. |
| `RNL-DESTINATION-ICEBERG-INVALID` | An Iceberg table requires iceberg.catalog, iceberg.namespace and iceberg.table. | Set iceberg.catalog, iceberg.namespace and iceberg.table in the Destination document. |
| `RNL-DESTINATION-ICEBERG-NOT-COMPILED` | The destination writes an Apache Iceberg table, and this build leaves out the iceberg feature, so the table is refused. | Rebuild with the iceberg feature, or remove the Iceberg table settings. |
| `RNL-DESTINATION-ICEBERG-PARTITIONING-INVALID` | An Iceberg table takes date_partitioning in the output block only; a stream cannot set its own. | Move date_partitioning to the Pipeline's output block and remove it from the stream. |
| `RNL-DESTINATION-ICEBERG-STREAM-COUNT` | A plain iceberg.table publishes exactly one selected stream; a {stream} template publishes each selected stream to its own table. | Select one stream, or write iceberg.table as a template with one {stream}. |
| `RNL-DESTINATION-ICEBERG-WAREHOUSE-INVALID` | The Iceberg warehouse is not a BigLake warehouse URI. | Set the warehouse to bl://projects/PROJECT/catalogs/CATALOG. |
| `RNL-DESTINATION-ICEBERG-WRITE-MODE-INVALID` | An Iceberg table supports append, append_deduped, overwrite and overwrite_deduped. | Set write_mode to append, append_deduped, overwrite or overwrite_deduped for an Iceberg table. |
| `RNL-DESTINATION-INCREMENTAL-MERGE-INVALID` | incremental_merge must be a boolean and requires an unpartitioned incremental stream with write_mode append_deduped and compact_every_runs 1. | Set incremental_merge to true only when an unpartitioned incremental stream writes append_deduped with compact_every_runs 1. |
| `RNL-DESTINATION-LAYOUT-INVALID` | The destination layout is not staging or flat_parts. | Set layout to staging, set it to flat_parts, or remove it. |
| `RNL-DESTINATION-LAYOUT-WITH-ICEBERG` | The destination asks for layout flat_parts and an Iceberg table, which are not combined. | Remove layout flat_parts, or remove table iceberg. |
| `RNL-DESTINATION-MAPPING-INVALID` | The destination output schema has a type, properties, or required list that is not a valid object schema. | Declare the output schema as an object with explicit properties and a required list of unique declared property names. |
| `RNL-DESTINATION-MAPPING-UNSUPPORTED` | A destination property has a type, decimal precision, or Avro field name that the output format cannot write. | Use a supported scalar type, a decimal precision of 1 to 38 with scale not above it, and valid Avro field names for avro. |
| `RNL-DESTINATION-METADATA-COLLISION` | A source schema property has the name of a metadata column that Runnel reserves in the destination. | Rename the source property that matches a reserved destination metadata column. |
| `RNL-DESTINATION-OPERATION-UNSUPPORTED` | The destination type does not implement the requested operation in this build. | Select a pipeline whose destination type supports the command; the output names the refused type. |
| `RNL-DESTINATION-OPTION-UNSUPPORTED` | The requested operation does not support this option of the Destination document. | Remove the option the message names from the Destination document, or use a destination type that supports it. |
| `RNL-DESTINATION-PATH-INVALID` | A local destination path has a parent, empty or dot segment, a trailing slash, a backslash or a control character; a leading ./ is allowed. | Use a clean absolute path or a path relative to the destination YAML, such as data/raw. |
| `RNL-DESTINATION-PATH-RELATIVE` | A local destination received a relative path without its document directory. | Load the destination through its YAML document so relative paths resolve from that file. |
| `RNL-DESTINATION-PATH-REQUIRED` | A local destination has no path, so it names no directory to keep its data and control state in. | Set path to the store directory, absolute or relative to the destination YAML. |
| `RNL-DESTINATION-PAYLOAD-RESERVED` | The destination schema declares _runnel_record_json, a property Runnel reserves for unmapped source fields. | Rename or remove the _runnel_record_json property from the destination schema. |
| `RNL-DESTINATION-PREFIX-INVALID` | Object prefix must be relative and cannot contain dot-segments or backslashes. | Set the prefix to a relative path with no dot-segments and no backslashes. |
| `RNL-DESTINATION-PREFIX-RESERVED` | The destination prefix starts with _runnel or a control directory, where Runnel keeps its own records. | Choose a prefix whose first segment is not _runnel, pipelines, runs, commits, outcomes or maintenance. |
| `RNL-DESTINATION-RAW-PATH-INVALID` | The output raw_path is not one path segment of letters, digits, dots, underscores or hyphens starting with a letter or a digit. | Set output.raw_path to a name such as orders, or remove it to use the pipeline ID. |
| `RNL-DESTINATION-REGISTRATION-FAILED` | Destination type registration failed at startup. | Check the compiled features and retry. |
| `RNL-DESTINATION-RESUME-INVALID` | A resume_full_refresh or resume_max_age_seconds setting does not fit the write mode or the selected streams. | Correct the resume setting the message names, and use resume_full_refresh only with full-refresh streams. |
| `RNL-DESTINATION-SCHEMA-INCOMPATIBLE` | The output schema gives a column a type that no value of the manifest's schema for the stream can have. | Give the column a type the manifest's schema allows, or remove the schema to write the stream with the manifest's. |
| `RNL-DESTINATION-SCHEMA-INVALID` | Destination schema must be a valid self-contained JSON Schema; remote references are not loaded. | Make the destination schema a valid JSON Schema that holds every definition it uses, with no remote references. |
| `RNL-DESTINATION-SCHEMA-REQUIRED` | A selected stream has no schema: neither the source nor the pipeline declares one. | Declare output.schema, or the stream's schema, in the Pipeline document. |
| `RNL-DESTINATION-TABLE-INVALID` | The destination table names no table format this build writes, so it must be files or a registered table format. | Set table to files or to a table format the message names. |
| `RNL-DESTINATION-TYPE-UNAVAILABLE` | This build has no runtime or specification for the destination type, so Runnel cannot check it. | Install a build that includes the destination type, or choose one this build has; runnel destination list shows what it includes. |
| `RNL-DESTINATION-UNSUPPORTED` | The destination type is not registered in this build. | Set destination type to one of the supported types the message names. |
| `RNL-DESTINATION-WRITE-MODE-INVALID` | Destination write_mode is invalid. | Set write_mode to a mode the destination supports; runnel destination describe <id> lists them. |
| `RNL-DESTINATION-WRITE-MODE-UNSUPPORTED` | The requested operation does not support this destination write mode. | Run the operation on a pipeline whose write_mode supports it; runnel destination describe <id> lists the modes. |
| `destination_not_gcs` | The operation requires a GCS destination. | Select a pipeline with a GCS destination. |

## devnull

| Code | Meaning | Action |
| --- | --- | --- |
| `RNL-DEVNULL-DESTINATION-INVALID` | The Destination document of a devnull destination is invalid. | Check logging, test_destination_type, and write_mode in destination.config. |

## document

| Code | Meaning | Action |
| --- | --- | --- |
| `RNL-DOCUMENT-CANONICALIZATION` | Document cannot be represented as canonical JSON. | Replace values that have no canonical JSON form, such as a number out of range, then validate again. |
| `RNL-DOCUMENT-FIELD-MISPLACED` | output holds only pipeline-owned destination fields. | Move the field the message names out of output, which holds only pipeline-owned destination fields, into the Destination document. |
| `RNL-DOCUMENT-ID-INVALID` | Document id must be a lowercase identifier using letters, digits, hyphens, and underscores. | Set id to a lowercase identifier of letters, digits, hyphens and underscores. |
| `RNL-DOCUMENT-INVALID-UTF8` | Document must be valid UTF-8. | Save the file as UTF-8 and validate again. |
| `RNL-DOCUMENT-KIND-INVALID` | Document must be a mapping that declares its kind. | Write the document as a mapping that declares api_version and kind at its top level. |
| `RNL-DOCUMENT-KIND-RETIRED` | Source and Destination documents no longer exist: a Pipeline holds both in its source and destination blocks. | Create the Pipeline with runnel pipeline create. |
| `RNL-DOCUMENT-MALFORMED` | Document is not valid JSON. | Fix the syntax error the message names, so that the document parses as JSON. |
| `RNL-DOCUMENT-OUTPUT-PREFIX-INVALID` | Output prefix, table_prefix and raw_path must each be a string. | Set the output field to a string. |
| `RNL-DOCUMENT-TOO-LARGE` | Document exceeds the 16 MiB validation limit. | Split the document or remove parts it does not use; a document may hold at most 16 MiB. |
| `RNL-DOCUMENT-UNKNOWN-FIELD` | Document contains an unknown field; remove it or use a supported field. | Remove the field at the reported path, or replace it with a supported field. |
| `RNL-DOCUMENT-VERSION-INVALID` | Document api_version must be runnel/v1. | Set api_version to runnel/v1. |

## duckdb

| Code | Meaning | Action |
| --- | --- | --- |
| `RNL-DUCKDB-CONFIG-INVALID` | The DuckDB source pipeline has a missing or invalid config object or database path. | Provide a valid local database file path in source.config.path. |
| `RNL-DUCKDB-CURSOR-INVALID` | A DuckDB source stream cursor_field is not a safe SQL column identifier. | Set cursor_field to a valid column name. |
| `RNL-DUCKDB-CURSOR-KIND-INVALID` | A DuckDB source stream cursor_kind is neither incrementing nor datetime, or is set without cursor_field. | Use cursor_kind: incrementing or datetime together with cursor_field. |
| `RNL-DUCKDB-DESTINATION-CONTROL-STATE-INVALID` | The control tables, the commit pointer or the run record of the DuckDB database do not match this run. Nothing of the run was published. | Run again. If it repeats, the step names the record that does not match. |
| `RNL-DUCKDB-DESTINATION-DATABASE-FAILED` | DuckDB refused a statement of the run, or its database file could not be used; the step names which. Nothing of the run was published. | Check the database file, its free disk space and the access of the account to it, then run again. |
| `RNL-DUCKDB-DESTINATION-INVALID` | The Destination document or the schema of a DuckDB destination is invalid. | Fix the Destination document or the schema the message names; runnel destination describe duckdb lists the values this destination takes. |
| `RNL-DUCKDB-DESTINATION-MISMATCH` | DuckDB destination output identity does not match the selected pipeline. | Use the destination the earlier runs of this pipeline wrote, or a new table prefix for this pipeline. |
| `RNL-DUCKDB-IDENTIFIER-INVALID` | A DuckDB schema, table, or stream name is not a safe SQL identifier. | Start each name with a letter or underscore and use only letters, digits, and underscores. |
| `RNL-DUCKDB-PRIMARY-KEY-INVALID` | A DuckDB source stream primary_key is not a non-empty list of safe column names. | Set primary_key to a non-empty array of simple column names. |
| `RNL-DUCKDB-SCHEMA-INVALID` | A DuckDB source stream json_schema is not a JSON Schema object. | Set json_schema to a valid JSON Schema object. |
| `RNL-DUCKDB-SELECTION-INVALID` | The DuckDB pipeline stream selection is invalid: missing, undeclared, duplicate, or bad sync_mode. | Select each declared stream once with sync_mode full_refresh or incremental. |
| `RNL-DUCKDB-SOURCE-INVALID` | The DuckDB source document has an unknown top-level field or a kind other than duckdb. | Set kind to duckdb and include streams. |
| `RNL-DUCKDB-STREAM-DUPLICATE` | Two DuckDB source streams share one name. | Give each source stream a unique name. |
| `RNL-DUCKDB-STREAM-INVALID` | A DuckDB source stream has a missing, mistyped, or unknown field. | Give each stream a valid name and only allowed fields. |
| `RNL-DUCKDB-STREAMS-INVALID` | The DuckDB source must declare between 1 and 256 streams. | Declare between 1 and 256 streams in the source document. |

## egress

| Code | Meaning | Action |
| --- | --- | --- |
| `RNL-EGRESS-ALLOW-HOSTS-INVALID` | network.allow_hosts must be a list of at most 16 entries, each a bare DNS name or IP address with no scheme, port, path, wildcard or whitespace. | Write each host as a bare DNS name or IP address, at most 16 entries. |
| `RNL-EGRESS-EXTRA-CA-FILE-INVALID` | network.extra_ca_file must be one absolute path of at most 1024 bytes, with no control character, to a PEM file of certificates. | Write an absolute path to a PEM file. It adds trusted roots and never turns certificate verification off. |
| `RNL-EGRESS-INSECURE-HTTP-HOST-NOT-LISTED` | A source URL uses plain http:// for a host that the source's network.insecure_http_hosts does not list. | Use https://, or list the host in network.insecure_http_hosts. Data and credentials then travel unencrypted; use it for POC, tests, private networks. |
| `RNL-EGRESS-INSECURE-HTTP-HOSTS-INVALID` | network.insecure_http_hosts must list at most 16 hosts, each a name or IP address with an optional port, no scheme, path or wildcard, and no metadata host. | Write each host as a name or IP address with an optional port (host:port, or [ipv6]:port). Remove any cloud metadata name or address. |

## enrich

| Code | Meaning | Action |
| --- | --- | --- |
| `RNL-ENRICH-NOT-IN-RUNNEL` | A runnel or runnel-transform command found an enrich stage, which neither runs: runnel-enrich run --stage runs it. | Run the stage with runnel-enrich run --stage, after runnel run has committed the origin pipeline it reads. |
| `RNL-ENRICH-SKIP-INVALID` | The exclusion list or an input key is missing or invalid. | Fix the list and its key columns before running Runnel Enrich. |

## eval

| Code | Meaning | Action |
| --- | --- | --- |
| `ENR-EVAL-SELECTION-INVALID` | An evaluation needs two or more distinct models and an operation of the table that reads text. | Name at least two models, an operation of one table, and an operation chain without audio. |
| `ENR-EVAL-SET-INVALID` | The labelled set cannot be read, is too large, or has a line that is not an object with the keys id, input and label. | Write one JSON object per line with a unique id, an input object and a label that is not null. |
| `ENR-EVAL-STOPPED` | An evaluation stopped before every model answered the whole set. | Read the detail, fix the cause and run the evaluation again; nothing is written. |

## events

| Code | Meaning | Action |
| --- | --- | --- |
| `RNL-EVENTS-ATTRIBUTE-INVALID` | An event attribute is not a scalar of at most 1024 bytes, so the row's event is not built. | Fix the row data or the attribute template. |
| `RNL-EVENTS-CONDITION-INVALID` | The events condition could not be evaluated on a row, so the row was skipped and counted; the cursor moves past it. | Fix the events condition or the row data. |
| `RNL-EVENTS-CURSOR-CONFLICT` | Another writer moved the event cursor during the publication; the next run repeats the events. | Retry the run; consumers ignore repeats by event_id. |
| `RNL-EVENTS-CURSOR-INVALID` | The event cursor is unreadable, or names a run that the commit history does not hold. | Inspect the pipeline's event cursor. |
| `RNL-EVENTS-CURSOR-POSITION-STALE` | The event cursor's position names a run, object or row that the commit history no longer matches, so nothing is published. | Remove the position from the cursor to publish the run again, or move run_id to the named run to skip its events. |
| `RNL-EVENTS-CURSOR-UNAVAILABLE` | The control store failed to read or write the event cursor, so the events are not published now. | Retry the run; the events stay pending until the cursor is readable. |
| `RNL-EVENTS-DECODE-FAILED` | A committed object could not be decoded into rows for its events. | Inspect the committed object and its schema. |
| `RNL-EVENTS-KEY-INVALID` | A row's event key is missing, empty, longer than 1024 bytes, or not a scalar. | Fix the key template or the row data. |
| `RNL-EVENTS-MESSAGE-TOO-LARGE` | One event is larger than a publish request can carry, so that row's event is skipped. | Shorten the attributes or the key of the row. |
| `RNL-EVENTS-OBJECT-TOO-LARGE` | A committed object is too large to read or decode within the publication's limits, so the publication stops at it and its events stay pending. | Reduce the rows per committed object; the cursor does not move, so no event is skipped. |
| `RNL-EVENTS-PUBLISH-CREDENTIALS` | No credential could be obtained to publish the events; they stay pending. | Check the runtime's credentials for publishing. |
| `RNL-EVENTS-PUBLISH-REJECTED` | The publish service refused the events; they stay pending. | Check the topic and the runtime's permission to publish. |
| `RNL-EVENTS-PUBLISH-RESPONSE-INVALID` | The publish service answered without the acknowledgement the request asked for; the events stay pending. | Check the topic, then retry the run. |
| `RNL-EVENTS-PUBLISH-TRANSPORT` | The publish request could not be sent or answered in time; the events stay pending. | Retry the run; the next run publishes the pending events. |
| `RNL-EVENTS-PUBLISH-UNAVAILABLE` | The publish service stayed throttled or unavailable through the retries; the events stay pending. | Retry the run; the next run publishes the pending events. |
| `RNL-EVENTS-READ-FAILED` | A committed object or the commit history could not be read back for its events. | Retry the run; the next run publishes the pending events. |
| `RNL-EVENTS-ROW-INVALID` | A row could not be read by the events templates, or has no version column, so the row was skipped and counted; the cursor moves past it. | Fix the events templates. |
| `RNL-EVENTS-ROW-SKIPPED` | A row's event could not be built, so the row was skipped and counted; the cursor moves past it. | Read skip_reason in the runnel_events_publication event, then fix the templates or the data. |
| `RNL-EVENTS-SCHEMA-MISMATCH` | The columns of a committed object do not match the current schema of its stream, so its rows cannot be decoded. | Restore the schema the named run committed with, or move the event cursor past that run to skip its events. |
| `RNL-EVENTS-STREAM-REMOVED` | A pending run wrote a stream that the commit pointer no longer holds, so its events cannot be built. | Restore the stream to the pipeline, or move the event cursor past the named run to skip its events. |

## execution

| Code | Meaning | Action |
| --- | --- | --- |
| `RNL-EXECUTION-ASYNC-JOB-IGNORED` | A response rule ignores an asynchronous job's request, so the job yields no data; the stop never reaches the caller. | Change the response rule so it does not ignore the request of the asynchronous job, or remove the rule for that request. |
| `RNL-EXECUTION-ASYNC-TOKEN-EXPIRED` | An asynchronous job outlives the token it started with, so the job is refused rather than sent unauthenticated. | Use a token that lives longer than the job, or shorten the job; the job is not sent unauthenticated. |
| `RNL-EXECUTION-BUDGET-GROUP-MISMATCH` | A run's budget_group members in this process declare other api_budget limits, so the run stops before its first request. | Give every source in the group the same api_budget limits, or name another group. |
| `RNL-EXECUTION-BUDGET-GROUP-WAIT-EXCEEDED` | A request would wait for its budget_group window or pause past 300 seconds or the run deadline, so the run stops before waiting. | Spread the group's runs out, raise the group's limit if the provider allows it, or give the runs a longer deadline_seconds. |
| `RNL-EXECUTION-CANCELLED` | The run stops because cancellation was requested, for example by Ctrl-C. | Run again when ready; the next run starts from the committed state. |
| `RNL-EXECUTION-CHECKPOINT-COMMIT` | A checkpoint cannot be published in the commit protocol, so the run ends as a commit failure. | Run runnel destination check --pipeline <file> to test the destination and its control store, then run again. |
| `RNL-EXECUTION-CHECKPOINT-NO-PROGRESS` | A checkpointed stream's partition limit is too small for its lookback, so its cursor cannot move. | Raise the stream's partition limit above its lookback, or lower the lookback, so that the cursor can move. |
| `RNL-EXECUTION-COLLISION` | Two values claim the same request field, secret, pin, or state, so the run refuses to merge them. | Rename or remove one of the values that claim the same request field, secret, pin or state. |
| `RNL-EXECUTION-CONCURRENCY` | A worker task panicked during a bounded concurrent run, so the run stops. | Run again; if it repeats, reduce the concurrency of the pipeline and keep the log lines of the failed run. |
| `RNL-EXECUTION-CONFIGURATION` | A source or pipeline field has a value Runnel does not accept, such as a wrong type, an out-of-range value, or a missing required option. | Fix the field the message names: give it the right type, a value in range, or the missing required option. |
| `RNL-EXECUTION-CURSOR-BEYOND-CEILING` | A record is dated after the cursor ceiling (the earlier of the window end and the run clock); incremental.beyond is fail, so the run stops. | Set incremental.end to the real end of the data, fix the source's date, or choose incremental.beyond: clamp or drop. |
| `RNL-EXECUTION-DEADLINE` | The run's time limit ran out before its work finished, so the run stops. | Run again with a larger --deadline-seconds, or narrow the work; the next run starts from the committed state. |
| `RNL-EXECUTION-DEDUP-BUFFER-EXCEEDED` | The in-memory dedup buffer is full: the rows of a deduplicating stream passed its budget (64 MiB at 512 MiB of instance memory) with no spill directory set. | Set RUNNEL_DEDUP_SPILL_DIR to an absolute writable directory on a mounted volume or disk, so the deduplicating merge spills to disk instead of memory. |
| `RNL-EXECUTION-DEDUP-SPILL-CAP-EXCEEDED` | The opt-in dedup spill files would pass their byte cap, so the run stops before publishing; the spill directory is removed. | Raise RUNNEL_DEDUP_SPILL_MAX_BYTES within the disk the spill directory has, or append and deduplicate in the warehouse. |
| `RNL-EXECUTION-DEDUP-SPILL-UNUSABLE` | The opt-in dedup spill directory is missing, relative, unwritable or full, or its byte cap is not a positive integer, so the run stops. | Set RUNNEL_DEDUP_SPILL_DIR to an absolute writable directory on a mounted volume or disk, and RUNNEL_DEDUP_SPILL_MAX_BYTES to a positive integer. |
| `RNL-EXECUTION-DOWNLOAD-ORIGIN-REFUSED` | An async job's download would send a credential to an origin the manifest or pipeline does not name, so it is refused. | Add the download origin to the pipeline's async_download_origins, if that origin is correct. |
| `RNL-EXECUTION-EMPTY-OVERWRITE-REJECTED` | The reject_empty_overwrite policy refused an overwrite in which a selected stream has no output records. | Give the stream output records, or set reject_empty_overwrite to false to allow the empty overwrite. |
| `RNL-EXECUTION-FULL-REFRESH-REQUIRED` | The durable commit path accepts only full_refresh streams, and the selected stream uses another sync mode. | Set the selected stream's sync_mode to full_refresh. |
| `RNL-EXECUTION-HTTP-CERTIFICATE` | The source's TLS certificate was refused (unknown issuer, expired, or for another host name), so the request is not retried. | Check that url_base names the certificate's host and that the certificate is valid. For a private CA, add its PEM file with network.extra_ca_file. |
| `RNL-EXECUTION-INCOMPLETE-PAGINATION` | An IGNORE rule matched after pagination had started, leaving the read incomplete. | Review the source response and the manifest error handler before retrying. |
| `RNL-EXECUTION-INSECURE-HTTP-REFUSED` | A request used plain http:// for a host that network.insecure_http_hosts does not list, or a scheme other than http and https. It is not sent. | Use https://, or list the host in network.insecure_http_hosts. A URL that changes scheme or host at request time is refused the same way. |
| `RNL-EXECUTION-JWT-SIGNING` | The JWT signing key cannot sign with the declared algorithm, or the signed token cannot be sent. | Use an unencrypted PKCS#1 or PKCS#8 PEM private key for the declared algorithm. |
| `RNL-EXECUTION-LEASE` | The run's destination lease could not be renewed or has expired, so the run stops. | Run again; the next run starts from the committed state. If it repeats, check that the control store is reachable. |
| `RNL-EXECUTION-NEXT-PAGE-URL-REJECTED` | A next-page URL left the stream's base URL origin, or carried userinfo or a fragment. | Check the next-page URL the source returns: it must stay on the origin of the stream's base URL, with no userinfo or fragment. |
| `RNL-EXECUTION-OAUTH-TOKEN-ENDPOINT` | The OAuth token endpoint could not be reached or answered with a non-2xx status. | Check token_refresh_endpoint and the client credentials in secrets, and that the host is reachable, then run again. |
| `RNL-EXECUTION-OAUTH-TOKEN-MALFORMED` | The OAuth token response was not a JSON object, or its access token was not a usable string. | Check that the token endpoint answers with a JSON object whose access token is a string, and that token_refresh_endpoint names the right endpoint. |
| `RNL-EXECUTION-OAUTH-TOKEN-MISSING` | The OAuth token response carried no access token. | Check the grant and its scopes: the token endpoint answered without an access token. |
| `RNL-EXECUTION-PAGE-TOKEN-REPEATED` | A cursor pagination token repeated within one stream partition. | Fix the pagination setting: the source returned the same page token twice, so correct the token path or the stop condition. |
| `RNL-EXECUTION-PAGINATION-RESET-NO-PROGRESS` | A pagination reset could not advance the cursor window safely. | Narrow the cursor window, or fix the response rule that resets pagination, so that each reset moves the cursor. |
| `RNL-EXECUTION-PAGINATION-RESET-REQUESTED` | A response rule chose RESET_PAGINATION, so the runner restarts the window's pagination instead of failing. | No step is needed unless it repeats; then review the response rule that chooses RESET_PAGINATION and the cursor window. |
| `RNL-EXECUTION-PROTOBUF-BODY` | A response body does not decode as the protobuf message that the stream's decoder names. | Check that the endpoint answers with a protobuf body of decoder.message (an error page or JSON does not decode) and that the descriptor matches the API. |
| `RNL-EXECUTION-PROTOBUF-BODY-TOO-LARGE` | A response body is larger than the response limit, so a protobuf decoder does not read it. | Raise limits.max_response_bytes in the pipeline if the body is expected, or ask the endpoint for less. A retry fails the same way. |
| `RNL-EXECUTION-PROTOBUF-DESCRIPTOR` | The descriptor of a protobuf decoder is empty, or is not a valid descriptor set (a file it imports may be missing from the set). | Build the descriptor with protoc --include_imports --descriptor_set_out from the proto files of the API, and name it in decoder.descriptor. |
| `RNL-EXECUTION-PROTOBUF-MESSAGE` | A protobuf decoder names a message that its descriptor does not define. | Set decoder.message to the full name (package.Message) of a message in the descriptor set. |
| `RNL-EXECUTION-REQUEST-WINDOW-SPLIT-AFTER-DELIVERY` | The source refused a request window after a page of it was delivered, and splitting it would deliver that page twice. | Narrow the request window with incremental.step in the manifest, or the pipeline start and end. A retry fails the same way. |
| `RNL-EXECUTION-REQUEST-WINDOW-SPLIT-NO-PROGRESS` | A request window could not be split within its configured bounds, so the request cannot make progress. | Raise the split limit of the window, or fix the response rule that splits it, so that the request can make progress. |
| `RNL-EXECUTION-REQUEST-WINDOW-SPLIT-REQUESTED` | A response rule chose SPLIT_REQUEST_WINDOW, so the runner queues the two halves of the request window. | No step is needed unless it repeats; then review the response rule that chooses SPLIT_REQUEST_WINDOW. |
| `RNL-EXECUTION-RESPONSE` | A source response does not parse in its declared format, or a cursor value in it does not parse. | Check that the source answers in its declared format, and that the cursor field holds a value of the declared type. |
| `RNL-EXECUTION-RESPONSE-IGNORED` | A response filter chose IGNORE, so the response yields no records and the stream moves on. | No step is needed if the rule is meant; otherwise change the response filter that chooses IGNORE. |
| `RNL-EXECUTION-SECRET` | A secret the source reads is missing, or cannot be used where the source reads it. | Set the secret the source reads, in its environment variable or secret entry, and use it only where the source reads it. |
| `RNL-EXECUTION-SESSION-LOGIN-ENDPOINT` | The session login endpoint could not be reached or answered with a non-2xx status. | Check the login URL and the credentials in secrets, and that the host is reachable, then run again. |
| `RNL-EXECUTION-SESSION-TOKEN-MALFORMED` | The session login response was not JSON, or its session token was not a usable string. | Check that the login endpoint answers with JSON whose session token is a string. |
| `RNL-EXECUTION-SESSION-TOKEN-MISSING` | The session login response carried no session token. | Check the login request and the credentials in secrets: the login answered without a session token. |
| `RNL-EXECUTION-SINGLE-STREAM-COMMIT-REQUIRED` | The durable commit path needs exactly one selected stream, and this run selected a different number. | Select exactly one stream in the pipeline, or split the streams across several pipelines, then run again. |
| `RNL-EXECUTION-SINK` | Writing a page to the destination sink, or reading a committed output object, failed, so the run stops. | Run runnel destination check --pipeline <file> to test the storage and permissions of the destination, then run again. |
| `RNL-EXECUTION-SOURCE-CURSOR-INVALID` | A committed source cursor cannot be read: it is corrupt or of another schema version, so the run refuses to start from it. | Reset the stream with runnel state reset (--stream-key, --confirm). The next run reads the whole origin view: the destination must deduplicate. |
| `RNL-EXECUTION-SOURCE-JOB-CONTROL` | Durable async-source job state could not be read or fenced safely. | Run again once no other run holds the pipeline; docs/operations/async-source-jobs.md says how an interrupted job resumes. |
| `RNL-EXECUTION-SOURCE-OBJECT-INTEGRITY` | An origin object does not match the reference its committed pointer records, or its bytes do not decode, so nothing from it is emitted. | Check the origin's committed objects against its pointer; if the origin republished the view, run the origin again, then run this stream. |
| `RNL-EXECUTION-SOURCE-ORIGIN-MISMATCH` | The origin a view reads does not carry the _runnel_* control columns in its committed schema, so the run refuses before it emits a row. | Read an origin that a pipeline committed with the control columns. The cursor did not advance. |
| `RNL-EXECUTION-STREAM-EVENT-TOO-LARGE` | A streaming read met one event larger than the stream's max_event_bytes, and the event is never truncated or skipped. | Raise streaming.max_event_bytes in the manifest if the event is expected, or find why the source sends an event this large. A retry fails the same way. |
| `RNL-EXECUTION-STREAM-EVENT-TOO-MANY-RECORDS` | A streaming read met one event that holds more records than the run may read (limits.max_records), and the event is never split or skipped. | Raise limits.max_records in the pipeline so that one whole event fits, or make the source send fewer records per event. A retry fails the same way. |
| `RNL-EXECUTION-STREAM-GRPC-DESCRIPTOR` | A gRPC streaming read could not use its descriptor: it is invalid, the request does not fit the request message, or a response does not decode. | Build the descriptor with protoc --include_imports from the server's proto files, check the request's field names and types, and match the server's version. |
| `RNL-EXECUTION-STREAM-GRPC-METHOD` | A gRPC streaming read named a method that the descriptor does not define or that is not server-streaming, or the server does not offer it. | Check streaming.grpc.method (package.Service/Method) against the descriptor and against the server, and that the method is a server-streaming one. |
| `RNL-EXECUTION-STREAM-RECONNECTS-EXHAUSTED` | A streaming read could not reconnect to its source within streaming.reconnect.max_attempts failures in a row. | Check that the source is reachable and that it accepts the resumption position the stream sends. A later run starts again from the committed position. |
| `RNL-EXECUTION-TEMPLATE` | A template or expression in the source is outside the supported grammar, or reads a value its place does not allow. | Rewrite the template or expression in the supported grammar, and read only values its place allows. |
| `RNL-EXECUTION-TEMPLATE-UNSUPPORTED` | A template uses a name, function, filter, test, method or statement outside the engine's supported set, or reads config without naming a key. | Rewrite the template with the forms in docs/compatibility/template-engine-supported-set.md. |
| `RNL-EXECUTION-TOKEN-POOL-EXHAUSTED` | Every credential of a token pool was refused with an authentication failure, so the run has none left to send with. | Replace the refused credentials and run again. |
| `RNL-EXECUTION-UNKNOWN` | A source operation failed and its error carries no registered code. | Read the log lines of the failed run for the step and the cause, and run runnel check --pipeline <file> to test the source. |
| `RNL-EXECUTION-UNSAFE-REQUEST` | A request would carry a secret or an unsafe value where the source places it, so the request is refused. | Put the secret in a header or body field the manifest allows, not in the URL; add the host to network.allow_hosts if the egress policy refused it. |
| `RNL-EXECUTION-UNSUPPORTED` | A source or pipeline uses a feature that this build does not implement. | Remove the feature the message names from the source or pipeline, or use a build that implements it. |
| `RNL-EXECUTION-WAIT-EXCEEDS-BUDGET` | A backoff or API-budget wait does not fit the retry-delay budget or the time left before the run deadline. | Raise limits.max_retry_delay_seconds or --deadline-seconds, or run again after the rate limit of the source has reset. |
| `RNL-EXECUTION-WAIT-EXCEEDS-MAXIMUM` | A server-directed wait reached the strategy's max_waiting_time_in_seconds, so the run stops instead of waiting. | Raise max_waiting_time_in_seconds of the strategy, or run again after the wait the source asks for. |
| `RNL-EXECUTION-XML-NAME-COLLISION` | An xml decoder with namespaces: strip met two names that become equal once their prefixes are dropped (a:id and b:id), so it refuses the body. | Set namespaces: keep to read the names as written, or ask the endpoint for a response whose names differ without their prefixes. A retry fails the same way. |

## export

| Code | Meaning | Action |
| --- | --- | --- |
| `export_decode_failed` | A committed object could not be decoded. | Check the committed format, schema and object integrity before retrying. |
| `export_object_corrupt` | A committed object failed integrity verification. | Inspect the storage directory or bucket for damaged or missing objects. |
| `export_output_exists` | An export target file already exists. | Choose an empty output directory or remove the existing file before retrying. |
| `export_output_failed` | The export output could not be written. | Check the output directory permissions, available disk space and standard output. |
| `export_output_path_invalid` | A stream name could not be mapped to a safe output folder. | Check the committed stream keys before exporting to a directory. |
| `export_schema_unavailable` | The committed schema document could not be read. | Check that the pipeline's committed schema exists and matches the destination. |
| `export_stream_unknown` | The requested stream is not present in the commit pointer. | Pass one of the committed stream names listed in the error message. |

## extension

| Code | Meaning | Action |
| --- | --- | --- |
| `RNL-EXTENSION-FORBIDDEN` | A manifest may not name a Runnel extension class; only explicit import rules add one. | Remove the extension class from the manifest; only an explicit import rule may add one. |

## field

| Code | Meaning | Action |
| --- | --- | --- |
| `ENR-FIELD-INVALID` | A value has the wrong type or is out of range. | Fix the value at the reported pointer; the detail names what is expected. |
| `ENR-FIELD-REQUIRED` | A required field is missing. | Add the field at the reported pointer. |

## file

| Code | Meaning | Action |
| --- | --- | --- |
| `RNL-FILE-READ` | A document file could not be opened or read from its path. | Check that the file exists, that the path is right and that this process may read it. |

## files

| Code | Meaning | Action |
| --- | --- | --- |
| `RNL-FILES-COLUMN-DUPLICATE` | A files stream declares the same column name twice in its columns. | Name each declared column once; names are exact, so another letter case is another column. |
| `RNL-FILES-COLUMN-NAME-INVALID` | A files stream declares a column whose name is missing, empty, over 256 bytes or holds a control character. | Give each declared column a name of 1 to 256 bytes without control characters. |
| `RNL-FILES-COLUMN-TYPE-UNKNOWN` | A files stream declares a column whose type is missing or is not string, integer, number, boolean, timestamp, date or binary. | Set the column type to string, integer, number, boolean, timestamp, date or binary. |
| `RNL-FILES-COLUMNS-INVALID` | A files stream's columns is not a list of 1 to 1024 column objects, or a column's nullable is not true or false. | Declare columns as a list of 1 to 1024 objects, each with a name, a type and an optional nullable of true or false. |
| `RNL-FILES-CONFIG-INVALID` | The files block of a stream selection is malformed: unknown or missing field, value out of range, bad origin or content type, or contradictory limits. | Correct the files block to match schemas/runnel-pipeline.schema.json; each diagnostic path names the field. |
| `RNL-FILES-EXISTING-SIZE-MISMATCH` | An object already at a file's key has no recorded digest and is larger than max_file_bytes, so size_match cannot read it. | Raise max_file_bytes to hold the object, or set reuse_existing to any to adopt the object as stored. |
| `RNL-FILES-EXISTING-UNREADABLE` | The destination could not report, read, touch or record an object already at a file's key, so the run stops. | Check the destination's storage access and availability, then run again. The reason names the sink answer. |
| `RNL-FILES-FIELD-UNKNOWN` | The document of a files source has a field that the type does not accept. | Remove the field at the reported path; a document takes api_version, kind, format, optional delimiter/sheet, and streams. |
| `RNL-FILES-FILENAME-INVALID` | The file_uploader filename_extractor is missing, unreadable, reads a name besides record and config, reads no record field, or reads a secret key. | Write filename_extractor as a template over record.* and config.* that gives each record its own name. |
| `RNL-FILES-FORMAT-UNSUPPORTED` | A files source names an unsupported format, or none. | Set format to parquet, csv, json, jsonl, avro, orc, or xlsx. |
| `RNL-FILES-LIMITS-REQUIRED` | A selected stream whose manifest stream has a file_uploader has no files block in the pipeline, so its allowed origins and size caps are not explicit. | Add a files block with allowed_origins and the size caps to the stream selection, or deselect the stream. |
| `RNL-FILES-LIST-LIMIT` | A record's list of files is longer than max_files_per_run, so the run stops before it downloads any file of that page. The list is never shortened. | Raise max_files_per_run to hold the longest list, or point list_path at the field that holds the files. |
| `RNL-FILES-OBJECT-TOO-LARGE` | An object under a files stream's prefix is over the bytes, rows or memory one object may take, so the run stopped before it committed. | Raise limits.max_total_bytes or limits.max_records (at most 64 MiB and 1,000,000 rows per object), or have the writer write smaller objects. |
| `RNL-FILES-OBJECT-UNREADABLE` | An object under a files stream's prefix is not a Parquet file the reader decodes, so the run stopped before it committed. | Remove or fix the named object, or give it a name that is not read: a last segment starting with _ or ., or another extension than .parquet. |
| `RNL-FILES-PATH-CREDENTIALS` | A files stream path carries user information, a query or a fragment, where a credential or signature could be. | Write the path as <scheme>://<bucket>/<prefix>/ only; credentials come from the store's own chain, or from source.secrets of the pipeline for an az:// path. |
| `RNL-FILES-PATH-INVALID` | A files stream path is not a URI <scheme>://<bucket>/<prefix>/ with a valid bucket and a prefix that ends with /. | Write the path as <scheme>://<bucket>/<prefix>/ with a scheme of gs, s3 or az (or file:///dir/), ending with /, without empty, . or .. segments. |
| `RNL-FILES-PATH-OVERLAP` | Two files streams' paths overlap: one prefix starts the other in the same bucket, so an object would be read by both. | Give each stream a prefix of its own that no other stream's prefix starts. |
| `RNL-FILES-POOL-MEMORY` | The memory limit is smaller than what the downloads of every partition worker hold together, so the run is refused before its first request. | Lower partitions.concurrency, files.concurrency or files.upload_chunk_bytes, or raise the run's memory limit. |
| `RNL-FILES-PREFIX-TOO-LARGE` | A files stream's prefix lists more than 100,000 objects, or its consumed set no longer fits the cursor records, so the run read nothing. | Split the prefix into several streams, or move consumed objects out of it. |
| `RNL-FILES-SCHEMA-MISMATCH` | An object of a files stream differs from its stream: other columns, a declared column missing or of an incompatible type, or a null in a required one. | Rewrite the named object so it holds the stream's columns with compatible types, or read it as a stream of its own; the cursor did not advance. |
| `RNL-FILES-SCHEME-UNSUPPORTED` | A files stream path names a store this build does not read: its scheme is not file, gs, s3 or az, or its feature (gcs, s3, azure) is not compiled in. | Use a file:///, gs://, s3:// or az:// path, and for the last three a build with the gcs, s3 or azure feature (docs/operations/build-features.md). |
| `RNL-FILES-SINK-UNAVAILABLE` | The destination could not open a file sink for a download worker, so the run stops before it lands a file. | Check the destination's storage client and credentials, then run again. |
| `RNL-FILES-SOURCE-INVALID` | The source document is not a files document. | Set kind to files at the top level of the source document. |
| `RNL-FILES-STORE-CONFIG-INVALID` | A files stream has an az:// path, but the pipeline's source config names no storage account (an az:// path names the container only). | Add account (the storage account of the container) to the source config; for auth shared_key or sas, also name the key or signature in source.secrets.secret. |
| `RNL-FILES-STREAM-DUPLICATE` | A files source declares the same stream name twice. | Name each stream once. |
| `RNL-FILES-STREAM-INVALID` | A files stream is not an object with a valid name, or its primary_key is not 1 to 16 distinct column names. | Give each stream a name of 1 to 512 characters, a path, and optionally a primary_key list of distinct columns. |
| `RNL-FILES-STREAMS-INVALID` | A files source declares no stream, or more than 256. | Declare between 1 and 256 streams. |
| `RNL-FILES-UNSUPPORTED-DESTINATION` | A stream declares files, but the destination cannot land raw files (files_unsupported_destination). Only gcs and local without an Iceberg table can. | Remove the files block, or use a gcs or local destination without an Iceberg table. |
| `RNL-FILES-UPLOADER-INVALID` | The file_uploader is outside the supported subset: not a GET to the download target or a record template, or has a body, extractor, other auth or unknown field. | Rewrite the file_uploader inside the supported subset described in the diagnostic path. |
| `RNL-FILES-UPLOADER-MISSING` | A stream declares files, but its manifest stream has no file_uploader to say how to fetch the file. | Add a file_uploader to the manifest stream, or remove the files block. |
| `RNL-FILES-WRITE-FAILED` | The destination could not write a new file at its key, or did not finish the write, so the run stops. | Read the reason in the failed run event and follow docs/operations/run-status-and-logs.md, then run again. No partial object is visible. |

## flat-parts

| Code | Meaning | Action |
| --- | --- | --- |
| `closed_before_invalid` | The flat-parts compaction cutoff date is invalid. | Pass a valid calendar date as YYYY-MM-DD. |
| `compaction_busy` | Another operation holds the compaction lease. | Wait for the active compaction to finish before retrying. |
| `day_too_large` | A day exceeded the compaction byte limit. | Review the day's size and increase the compaction byte limit if appropriate. |
| `layout_not_flat_parts` | The destination does not use the flat-parts layout. | Select a GCS pipeline configured for flat-parts publication. |
| `max_day_bytes_invalid` | The compaction byte limit is invalid. | Pass a positive --max-day-bytes value. |
| `merge_failed` | Compaction could not produce the merged Parquet file. | Check the input parts and available temporary storage before retrying. |
| `name_taken` | An existing object occupies the compaction output name. | Inspect the existing object and resolve the name conflict before retrying. |
| `output_not_stored` | The merged Parquet output could not be verified in storage. | Check output storage permissions and availability before retrying. |
| `publication_changed` | The publication changed during compaction. | Retry against the current publication. |
| `publication_pending` | Flat-parts publication is pending. | Complete publication before retrying compaction. |
| `published_name_taken` | An existing object occupies the flat-parts publication name. | Inspect the conflicting object before retrying publication. |
| `rows_mismatch` | The merged Parquet output has an unexpected number of rows. | Check the input files and merged output integrity before retrying. |
| `schema_mismatch` | The Parquet parts have incompatible schemas. | Compact compatible parts after resolving the schema mismatch. |
| `unreadable_parquet` | A Parquet part could not be read. | Check the input object's integrity and access. |

## from

| Code | Meaning | Action |
| --- | --- | --- |
| `ENR-FROM-CYCLE` | Operations read each other's results in a cycle. | Break the cycle: an operation reads the audio, an input column or an operation that does not read it back. |
| `ENR-FROM-INVALID` | The from value is not allowed for this kind of operation. | A transcription reads the audio; a summary reads text; use audio, an operation name or input.<column> as the kind allows. |
| `ENR-FROM-NOT-TEXT` | from names an operation whose result is not text. | Read a transcription or a summary. |
| `ENR-FROM-REQUIRED` | An operation needs a from value because the output has no single transcription to default to. | Set from to an operation name or input.<column>. |
| `ENR-FROM-UNKNOWN-INPUT` | from names an input column that the input stream does not have. | Use a column of the input stream. |
| `ENR-FROM-UNKNOWN-OPERATION` | from names an operation that the output does not have. | Use the name of an operation of the same output. |

## gc

| Code | Meaning | Action |
| --- | --- | --- |
| `files_not_configured` | File collection was requested for a pipeline without file configuration. | Select a pipeline that configures file storage or omit file collection. |
| `gc_object_limit_exceeded` | The garbage collection inventory exceeded its object limit. | Narrow the collection scope or raise the object limit before retrying. |
| `gc_scope_invalid` | The garbage collection scope is invalid. | Specify a valid pipeline and control store scope. |
| `gc_unavailable` | Garbage collection could not access the configured storage. | Check the storage configuration and credentials. |

## google

| Code | Meaning | Action |
| --- | --- | --- |
| `RNL-GOOGLE-SHEETS-INVALID` | A Google Sheets source or pipeline breaks a rule on its sheets, columns, selections or config. | Correct the field at the reported path so it meets the limit its message states. |

## grpc

| Code | Meaning | Action |
| --- | --- | --- |
| `RNL-GRPC-DESCRIPTOR-OUTSIDE-BUNDLE` | The descriptor file of a gRPC stream is outside the directory of the manifest. | Put the compiled descriptor set inside the manifest's folder and name it with a relative path. |
| `RNL-GRPC-DESCRIPTOR-READ` | The descriptor file of a gRPC stream could not be read, or is empty. | Check that streaming.grpc.descriptor_file names an existing, non-empty file next to the manifest. |
| `RNL-GRPC-DESCRIPTOR-TOO-LARGE` | The descriptor file of a gRPC stream is larger than 4 MiB. | Build the descriptor set from the proto files the method needs, not from the whole API. |

## history

| Code | Meaning | Action |
| --- | --- | --- |
| `collection_unsupported` | The control store does not support history collection. | Use a control store with history collection support. |
| `history_deadline_exceeded` | Reading history exceeded the operation deadline. | Narrow the history query or increase its timeout. |
| `history_scope_invalid` | The history query has an invalid scope or mode. | Check the pipeline, control location and history flags. |
| `history_unavailable` | The requested history could not be read. | Check the control store location and access. |
| `run_index_unavailable` | The run index is unavailable. | Check index storage access and retry. |

## iceberg

| Code | Meaning | Action |
| --- | --- | --- |
| `RNL-ICEBERG-PUBLICATION-CATALOG` | The Iceberg catalog refused or failed a publication request, so the snapshot did not move. | Check the catalog address, the credentials and the warehouse, then run again; the snapshot did not move. |
| `RNL-ICEBERG-PUBLICATION-FORMAT-VERSION` | The Iceberg table is not format version 2, so the publication writes nothing. | Create the Iceberg table as format version 2, or write to a new table, then run again. |
| `RNL-ICEBERG-PUBLICATION-INVALID` | The publication does not fit the Iceberg destination contract, so it writes nothing. | Check the Destination document against the Iceberg destination: catalog, namespace, table, format and write mode. |
| `RNL-ICEBERG-PUBLICATION-LOCATION-BUCKET` | The Iceberg table lies in another bucket than the destination, so the publication refuses it before writing anything. | Use a table whose location is in the bucket of the destination, or point the destination at the bucket of the table. |
| `RNL-ICEBERG-PUBLICATION-SCHEMA-CHANGE` | The publication removes, renames, reorders or retypes a column the table holds, or makes a required column optional. | Only add columns to the schema, or publish to a new table. |
| `RNL-ICEBERG-PUBLICATION-STALE` | The catalog holds a different snapshot than the publication expected, so it is refused and not merged. | Run again; the next publication reads the snapshot the catalog holds now. |
| `RNL-ICEBERG-PUBLICATION-STORAGE` | The publication could not write its metadata objects to the table storage. | Check that the storage of the table accepts writes with the credentials of the destination, then run again. |
| `RNL-ICEBERG-PUBLICATION-VIEW-MISMATCH` | The catalog already holds this origin generation with another view, so the publication is refused. | Check that the table is the one this pipeline published before; publish a different view to a new table. |

## inline

| Code | Meaning | Action |
| --- | --- | --- |
| `RNL-INLINE-SECRET` | Credential-like values must be supplied by reference in secrets, not embedded in a document. | Give the credential with --source-secret or --destination-secret, or keep it in secrets, and never write its value in the document. |

## input

| Code | Meaning | Action |
| --- | --- | --- |
| `ENR-INPUT-INVALID` | An input row has no value for a primary key column of the output, so its output row could not be deduplicated. | Fix the origin rows, or name a primary key that every input row has. |
| `ENR-INPUT-NOT-ALLOWED` | An operation reads an input column that enrich.<stage>.allow_input does not list. | Add the whole column to allow_input, or read another column. |
| `ENR-INPUT-SCHEMA-UNDECLARED` | The input columns are not declared offline, so name collisions and unknown properties were not checked against them. | Declare the input columns in the files source, or accept that a run finds the rest. |

## inspect

| Code | Meaning | Action |
| --- | --- | --- |
| `RNL-INSPECT-PARSE-FAILED` | The inspect command could not parse the input document. | Correct the YAML or JSON syntax. The message does not quote the document, because it can hold a credential. |
| `RNL-INSPECT-READ-FAILED` | The inspect command could not read the input file. | Check that the file path exists and that you have permission to read it. |

## interval

| Code | Meaning | Action |
| --- | --- | --- |
| `RNL-INTERVAL-SECONDS-INVALID` | interval_seconds must be an integer >= 1 dividing the schedule's uniform period with at most 60 runs per request. | Set interval_seconds to a divisor of the schedule's period that leaves at most 60 runs per request (for * * * * *: 1, 2, 3, 4, 5, 6, 10, 12, 15, 20, 30, or 60). |

## item

| Code | Meaning | Action |
| --- | --- | --- |
| `ENR-ITEM-LIMIT` | The captured input window has more rows than enrich.<stage>.limits.max_items_per_run permits. | Use a smaller input window or raise the limit for the instance. |

## kafka

| Code | Meaning | Action |
| --- | --- | --- |
| `RNL-KAFKA-DESTINATION-INVALID` | The Destination document of a Kafka destination is invalid. | Provide bootstrap_servers and topic, and valid optional settings, in destination.config; a login needs TLS unless every broker is on this machine. |

## label

| Code | Meaning | Action |
| --- | --- | --- |
| `ENR-LABEL-INVALID` | A label identifier is other, or appears twice. | Give each label a unique identifier; other is reserved for items that fit no label. |

## log

| Code | Meaning | Action |
| --- | --- | --- |
| `RNL-LOG-LEVEL-INVALID` | The --log-level flag or the binary's LOG_LEVEL variable names no level, so the binary stops before any other effect with exit code 2. | Pass error, warn, info or debug, or unset RUNNEL_LOG_LEVEL (RUNNEL_TRANSFORM_LOG_LEVEL for runnel-transform, RUNNEL_ENRICH_LOG_LEVEL for runnel-enrich). |

## maintenance

| Code | Meaning | Action |
| --- | --- | --- |
| `RNL-MAINTENANCE-INVALID` | The maintenance block holds an unknown field, a value out of range, or a min_age_seconds below its floor. | Use interval_seconds 300 to 86400, time_budget_seconds 10 to 3600 below the interval, and min_age_seconds of at least 1800 and 2 x (90 + run deadline). |

## manifest

| Code | Meaning | Action |
| --- | --- | --- |
| `RNL-MANIFEST-BUDGET-EXCEEDED` | Conditional streams exceed the bounded stream expansion limit. | Reduce the conditional streams so that the manifest expands to fewer streams than the bounded limit. |
| `RNL-MANIFEST-COMPONENT-UNSUPPORTED` | The manifest uses a component, field or template outside the subset Runnel runs. | Remove or replace the element at the reported path. |
| `RNL-MANIFEST-CONFIG-SCHEMA-INVALID` | The config schema of the manifest or of the source type is absent from its place, malformed or unsupported. | Declare a valid config_schema in the manifest, or fix the one the message names. |
| `RNL-MANIFEST-CONFIG-SCHEMA-MISSING` | The manifest or the registered source type does not declare a config schema. | Declare config_schema in the manifest. |
| `RNL-MANIFEST-CONFIG-SCHEMA-OPEN` | An object in a manifest's config_schema does not set additionalProperties: false, so a mistyped value name would be ignored. | Set additionalProperties: false on the object the pointer names. |
| `RNL-MANIFEST-CONFIG-UNDECLARED` | A template of a manifest reads a config value that its config_schema does not declare. | Declare the value under properties in config_schema, or remove the read. |
| `RNL-MANIFEST-CREATE-AUTH-INVALID` | manifest create refused the authentication flags: an api_key needs one header or one query parameter, and another type takes neither. | Give --auth api_key with --auth-header or --auth-param, and a valid name. |
| `RNL-MANIFEST-CREATE-BASE-URL-INVALID` | manifest create refused --base-url: it must be https://HOST[:PORT][/PATH] with no user information, query, fragment or template. | Give an https:// URL without credentials, query or fragment. |
| `RNL-MANIFEST-CREATE-DOCUMENTATION-INVALID` | manifest create refused a --documentation reference: not an https:// URL free of user information, query and fragment, nor a relative path. | Give an https:// URL without user information, query or fragment (a signed link can carry a credential there), or a relative path below the working directory. |
| `RNL-MANIFEST-CREATE-FILE-EXISTS` | manifest create did not write: the --out path exists, is not a regular file, or was created by another process while the manifest was being written. | Choose another --out path, or pass --force to replace an existing file. |
| `RNL-MANIFEST-CREATE-ID-INVALID` | manifest create refused --id: it is not a lowercase letter, then lowercase letters, digits, hyphens or underscores, at most 64. | Give an id of that form. |
| `RNL-MANIFEST-CREATE-STREAM-INVALID` | manifest create refused a stream flag: a bad name or path, a path leaving the base path or origin, a repeated name or key field, or an unknown stream. | Fix the flag the message names; --stream is NAME=PATH, the path stays below the base URL path, and each name is unique. |
| `RNL-MANIFEST-DETECT-GET-ONLY` | Pagination detection only inspects GET stream endpoints. | Select a GET stream, or configure pagination manually in the manifest. |
| `RNL-MANIFEST-DETECT-LIMIT` | A sampled HTTP response for pagination detection exceeded the byte limit. | Use a smaller sample or adjust the pagination response size. |
| `RNL-MANIFEST-DETECT-NO-RESPONSE` | Pagination detection received no HTTP response or sample payload to inspect. | Pass a sample response file or ensure the endpoint returns a JSON response. |
| `RNL-MANIFEST-DETECT-NON-JSON` | Pagination detection received a non-JSON response payload. | Provide a JSON response body for pagination detection. |
| `RNL-MANIFEST-DYNAMIC-RESOLUTION-FAILED` | HTTP dynamic stream resolution failed within the configured bounds. | Check that the URL that resolves the streams answers within the configured bounds, then run again. |
| `RNL-MANIFEST-DYNAMIC-RESOLUTION-REQUIRES-PORTS` | HTTP dynamic streams require the port-aware source loader. | Use a command that loads the source with its ports, such as runnel run, or declare the streams in the manifest. |
| `RNL-MANIFEST-DYNAMIC-STREAM-INVALID` | Resolved dynamic streams require a non-empty name. | Make the resolver return a non-empty name for every dynamic stream. |
| `RNL-MANIFEST-ID-AMBIGUOUS` | A manifest under manifests/ has the id of a manifest this binary ships, with other bytes. | Rename one of the two ids, or restore the local manifest to the shipped bytes. |
| `RNL-MANIFEST-INFER-LIMIT` | The sample payload for schema inference exceeded the configured size or record limit. | Reduce the sample payload size or split the sample. |
| `RNL-MANIFEST-INFER-NO-RECORDS` | Schema inference found no JSON object records at the stream record selector. | Check the stream record selector or provide a sample containing at least one object record. |
| `RNL-MANIFEST-INVALID` | The manifest cannot be parsed, does not match its schema, or has inconsistent fields. | Correct the field identified by the diagnostic. |
| `RNL-MANIFEST-LOADING-UNSUPPORTED` | Registered source type does not support its own source-document format. | Use a source type that reads its own source-document format, or select another source type. |
| `RNL-MANIFEST-NOT-FOUND` | No manifest has the id a Pipeline names. | Put the manifest at <bundle>/manifests/<id>/manifest.yaml, or name a destination that is compiled into the binary. |
| `RNL-MANIFEST-PLAN-INVALID` | Source type returned an invalid compiled plan. | Use a build of the source type that returns a valid plan; keep the log of the failure. |
| `RNL-MANIFEST-PLAN-TOO-LARGE` | Source type execution plan exceeds the 1 MiB limit. | Select fewer streams or simplify the manifest so that the execution plan fits the 1 MiB limit. |
| `RNL-MANIFEST-REFERENCE-INVALID` | Local reference is missing, cyclic, or exceeds graph limits. | Fix the local reference at the reported path: it must exist, must not form a cycle and must stay within the graph limits. |
| `RNL-MANIFEST-SELECTION-INVALID` | Pipeline must select at least one supported source stream. | Select at least one stream that the source supports. |
| `RNL-MANIFEST-SERIALIZE-FAILED` | The updated manifest could not be serialized to YAML. | Ensure all inferred schema values are valid YAML/JSON data. |
| `RNL-MANIFEST-STREAM-AMBIGUOUS` | The stream name is declared in several namespaces of the manifest. | Name the stream as NAMESPACE/NAME. |
| `RNL-MANIFEST-STREAM-CUSTOM-UNSUPPORTED` | A selected stream depends on a Custom component of the manifest (a custom Python class), which Runnel does not run. The other streams of the manifest still run. | Select only streams the manifest does not mark Custom. `runnel validate` lists the ignored streams and the Custom class each one reaches. |
| `RNL-MANIFEST-STREAM-DUPLICATE` | Source document contains a duplicate stream identity. | Remove or rename one of the streams that share an identity. |
| `RNL-MANIFEST-STREAM-INVALID` | Source stream identity is invalid. | Give the stream a valid name and namespace. |
| `RNL-MANIFEST-STREAM-METADATA-INVALID` | Source stream mode, cursor, or primary-key metadata is invalid. | Fix the sync mode, cursor field or primary key of the stream that the message names. |
| `RNL-MANIFEST-STREAM-NOT-FOUND` | The requested stream name was not found in the manifest. | Pass a stream name that exists in the manifest streams list. |
| `RNL-MANIFEST-STREAM-SCHEMA-INVALID` | Source stream schema must be a self-contained JSON Schema object. | Make the stream schema a self-contained JSON Schema object. |
| `RNL-MANIFEST-STREAM-SCHEMA-TOO-LARGE` | The stream schemas of the source exceed the 16 MiB limit of a run plan. | Drop unused stream schemas or select fewer streams so that the schemas fit within 16 MiB. |
| `RNL-MANIFEST-STREAM-UNSUPPORTED` | A selected stream fails a validation pass or does not compile, so Runnel does not run it. The other streams of the manifest still run. | Select only streams the manifest does not mark ignored. `runnel validate` lists the ignored streams with the cause and the diagnostic code each one fails with. |
| `RNL-MANIFEST-STREAMS-INVALID` | Source document must define between 1 and 10000 streams. | Declare between 1 and 10000 streams in the source document. |
| `RNL-MANIFEST-UNSUPPORTED` | The manifest requests behavior the compiler cannot preserve. | Use a supported manifest strategy or setting. |
| `RNL-MANIFEST-VALIDATE-IO` | The manifest or sample input file could not be read. | Check that the file path exists and is readable. |
| `RNL-MANIFEST-WRITE-FAILED` | The updated manifest could not be written to the output path. | Check that the output path directory exists and is writable. |

## mapping

| Code | Meaning | Action |
| --- | --- | --- |
| `RNL-MAPPING-INCOMPATIBLE` | A mapped value does not fit its destination column's type or constraints, so the record fails. | Change the destination column to a type that holds the value, or correct the source value; the message names the column. |
| `RNL-MAPPING-METADATA-COLLISION` | A source record already has a field named like one of Runnel's metadata columns. | Rename the source field that has the name of a Runnel metadata column; the message names it. |
| `RNL-MAPPING-METADATA-INVALID` | The record's run context or source metadata is invalid, so its metadata cannot be written. | Run again; if it repeats, check the record metadata and the run context of the pipeline for a value outside its allowed form. |
| `RNL-MAPPING-PAYLOAD-COLLISION` | A source record already has a _runnel_record_json field, which Runnel reserves for unmapped fields. | Rename the source field called _runnel_record_json; Runnel reserves that name for unmapped fields. |
| `RNL-MAPPING-PAYLOAD-INVALID` | Unmapped fields or a JSON-encoded field of a record cannot be serialized as lossless JSON. | Check that unmapped and JSON-encoded fields hold values JSON can carry without loss, such as finite numbers. |
| `RNL-MAPPING-RECORD-INVALID` | A source record is not a JSON object, so it cannot be mapped. | Check that the source returns each record as a JSON object, and fix the record path in the manifest. |
| `RNL-MAPPING-REQUIRED` | A source record lacks a field that the mapping marks as required. | Make the source return the required field, or remove it from the required list of the mapping. |

## mcp

| Code | Meaning | Action |
| --- | --- | --- |
| `RNL-MCP-ALLOW-LIST-INVALID` | An --allow-pipeline of runnel-mcp is not a path inside the working directory, or an --allow-destination-location is empty. | Give --allow-pipeline a path from the working directory, and --allow-destination-location a bucket, a directory or a host and schema. |
| `RNL-MCP-ARGUMENT-INVALID` | A tool of runnel-mcp was called with an argument that is unknown, missing, of the wrong type, out of range, or that names no file. | Send the arguments the tool's input schema declares; the path in the diagnostic names the argument at fault. |
| `RNL-MCP-AUDIO-REFUSED` | An enrich_run of runnel-mcp was given a pipeline with an `audio` block, which lets Runnel Enrich read audio files that its rows name. | Remove the `audio` block; run runnel-enrich yourself for a pipeline that reads audio files. |
| `RNL-MCP-AUDIT-LOG-EXPOSED` | The --audit-log file of runnel-mcp is where a tool could reach it: inside the working directory or an allow-listed path, or named as a tool argument. | Give --audit-log a path outside the working directory and outside every --allow-destination-location, in a directory only the operator can change. |
| `RNL-MCP-AUDIT-LOG-FAILED` | runnel-mcp could not append a line to its audit log, so it refuses every tool with an effect until it is started again. | Free the disk or fix the permissions of the file given to --audit-log, then restart runnel-mcp. |
| `RNL-MCP-AUDIT-LOG-REQUIRED` | runnel-mcp was started with --allow-effects and no --audit-log, so it would run calls that change something without recording them. | Start runnel-mcp with --audit-log FILE, in a directory only the operator can change, or without --allow-effects. |
| `RNL-MCP-AUDIT-LOG-UNWRITABLE` | The file given to --audit-log of runnel-mcp cannot be opened for append. | Give a path in a directory that exists and that the server may write. |
| `RNL-MCP-COMMAND-FAILED` | A mirrored command failed without reporting a registered diagnostic. | Read the command output and messages in the result. |
| `RNL-MCP-COMPANION-UNAVAILABLE` | A tool of runnel-mcp has no usable Runnel Transform, Runnel Enrich or runnel-ops executable. | Install that executable from the same release beside runnel-mcp, or set RUNNEL_TRANSFORM_BIN, RUNNEL_ENRICH_BIN or RUNNEL_OPS_BIN to its absolute path. |
| `RNL-MCP-CONFIRM-REQUIRED` | A tool of runnel-mcp that deletes or resets was called without `confirm`, or with a value other than the Pipeline id, the effect and the stream joined by `:`. | Send `confirm` as <pipeline id>:<effect>[:<stream>], for example orders:state_reset:items. The refusal names the text it expects. A boolean is never accepted. |
| `RNL-MCP-DESTINATION-TYPE-REFUSED` | A tool of runnel-mcp was given a destination type it does not use: status takes gcs or bigquery; transform_run and enrich_run take gcs or local. | Give a pipeline whose destination has a type the tool takes, or run the command yourself for another type. |
| `RNL-MCP-DESTRUCTIVE-LIMIT` | runnel-mcp has run as many calls of tools that delete or reset as --max-destructive-calls allows, so it refuses the rest. | A person restarts runnel-mcp, or raises --max-destructive-calls, once the calls so far are reviewed. |
| `RNL-MCP-DOCUMENT-CHANGED` | A document or a link of a call to runnel-mcp changed between the check of the call and the start of its command, so the call was refused. | Send the call again once nothing changes the files in the working directory. |
| `RNL-MCP-EFFECTS-DISABLED` | A tool of runnel-mcp that has an effect was called on a server that offers only the tools that read and validate. | A person restarts runnel-mcp with --allow-effects to offer the tools that write. |
| `RNL-MCP-ENDPOINT-REFUSED` | An enrich_run of runnel-mcp was given a pipeline whose model endpoint is not Google's Vertex origin, or that allows a custom endpoint. | Remove the custom endpoint setting, or name Google's Vertex origin, such as https://us-central1-aiplatform.googleapis.com, or omit the endpoint. |
| `RNL-MCP-NOT-ALLOWED` | A tool of runnel-mcp was given a Pipeline that is not on --allow-pipeline, or whose destination is not at an --allow-destination-location. | Use a Pipeline or a destination the operator listed; a person adds it when starting runnel-mcp. |
| `RNL-MCP-PATH-OUTSIDE-WORKDIR` | A path given to a tool, or a file a pipeline names (a linked document, a companion's file or a CA file), leaves the working directory of the server. | Keep the documents inside the directory given to --workdir and name them by a path inside it. |
| `RNL-MCP-RUNNEL-UNAVAILABLE` | runnel-mcp found no runnel executable, or the one it found did not start or reported another version. | Install runnel from the same release beside runnel-mcp, or set RUNNEL_BIN to its absolute path. |
| `RNL-MCP-SECRET-UNMASKABLE` | A variable named with --secret-env holds a value shorter than 6 bytes or one that is not UTF-8, which cannot be masked. | Use a longer secret, or name the variable with --pass-env to hand it to runnel unmasked. |
| `RNL-MCP-SOURCE-TYPE-REFUSED` | A runnel-mcp tool was given a source type it does not read: tools that read a source take only api; transform_run and enrich_run take view, files and derived. | Give a pipeline whose source has a type the tool takes; run the runnel, runnel-transform or runnel-enrich command yourself for another type. |
| `RNL-MCP-WORKDIR-INVALID` | The path given to --workdir of runnel-mcp is not an existing directory. | Create the directory, or give --workdir the directory that holds the documents. |

## migrate

| Code | Meaning | Action |
| --- | --- | --- |
| `databricks_column_mapping_required` | A Databricks table has no column mapping, so Delta cannot rename its column and the migration stops before it changes any table. | Enable column mapping on each table as the output says, after checking its readers, then run runnel-ops migrate again. |
| `migrate_column_dependency` | Something the migration cannot make again depends on a column it renames (a view, computed column, index or check), so it stops before any table changes. | Drop what depends on the column, run runnel-ops migrate again, then make it again over the new column name. |
| `migrate_columns_conflict` | A table or sheet holds both the old and the new name of a renamed column, so renaming would lose one of them and the migration stops. | Merge the two columns or drop the one you do not need, then run runnel-ops migrate again. |
| `migrate_failed` | The migration stopped part-way: a part could not be rewritten, a table could not be renamed, or the version could not be recorded. | Read the cause in the output, fix it, and run runnel-ops migrate again; it resumes and repeats nothing. |
| `migrate_scope_invalid` | The pipeline ID or the --timeout-seconds value of the migration is invalid. | Pass a valid pipeline file and a --timeout-seconds value from 1 to 604800. |
| `migrate_unavailable` | The migration could not open the control state or the data of the destination. | Check the destination location, credentials and access, then retry. |

## model

| Code | Meaning | Action |
| --- | --- | --- |
| `ENR-MODEL-AUTH-FAILED` | The model refused the credentials (401 or 403), so the run stopped and committed nothing. | Grant the caller the Vertex AI user role in the project, then run again. |

## mssql

| Code | Meaning | Action |
| --- | --- | --- |
| `RNL-MSSQL-AUTH-INVALID` | The SQL Server source must configure either username with secrets.password or secrets.access_token. | Supply username and source.secrets.password, or supply source.secrets.access_token without username. |
| `RNL-MSSQL-CONFIG-INVALID` | The SQL Server source pipeline has a missing or invalid config object. | Provide host and database in source.config. |
| `RNL-MSSQL-CURSOR-INVALID` | A SQL Server source stream cursor_field is not a safe SQL column identifier. | Set cursor_field to a valid column name. |
| `RNL-MSSQL-CURSOR-KIND-INVALID` | A SQL Server source stream cursor_kind is neither incrementing nor datetime, or is set without cursor_field. | Use cursor_kind: incrementing or datetime together with cursor_field. |
| `RNL-MSSQL-DESTINATION-CONTROL-STATE-INVALID` | The control table, the lease or the run record does not match this run, or a foreign table has the control table's name. Nothing of the run was published. | Run again. If it repeats, see runnel_control_objects in the target schema and the delivery guarantees. |
| `RNL-MSSQL-DESTINATION-DATABASE-FAILED` | SQL Server refused, or the connection lost, a statement of the run; the step names which. Nothing of the run was published. | Check the server, the account privileges and the network, then run again. |
| `RNL-MSSQL-DESTINATION-INVALID` | The Destination document or the schema of a SQL Server destination is invalid. | Fix the Destination document or the schema the message names; runnel destination describe mssql lists the values this destination takes. |
| `RNL-MSSQL-DESTINATION-KEY-CONFLICT` | The table was built for another key policy (keyed or not, other key fields, or another cursor), and a table is never rebuilt in place. | Use another table_prefix, or drop the table yourself, or return to the earlier write mode and keys. |
| `RNL-MSSQL-DESTINATION-MISMATCH` | SQL Server destination output identity does not match the selected pipeline. | Use the destination the earlier runs of this pipeline wrote, or a new table prefix for this pipeline. |
| `RNL-MSSQL-DESTINATION-TABLE-NAME-CONFLICT` | A stream table would have the name of the control table, the owner table or another stream table. | Change table_prefix, or rename one of the streams. |
| `RNL-MSSQL-DESTINATION-TABLE-NAME-INVALID` | A stream table name is not a safe identifier or is over 128 characters. | Shorten table_prefix or the stream name. |
| `RNL-MSSQL-DESTINATION-TABLE-NOT-OWNED` | A table of that name exists that this pipeline and stream did not create, so it is neither written nor dropped. | Use another table_prefix, schema or database, or remove the table yourself. |
| `RNL-MSSQL-DESTINATION-TYPE-CONFLICT` | A column of the table has a different type than the record schema declares, or the schema dropped a column; the destination never converts or drops a column. | Restore the earlier schema, or migrate the column yourself. |
| `RNL-MSSQL-DESTINATION-VALUE-REFUSED` | A record holds a value its column cannot take, such as a date that does not exist, a decimal that would lose digits, or a record that is not an object. | Correct the value at the source, or declare the field with a type that holds it. |
| `RNL-MSSQL-IDENTIFIER-INVALID` | A SQL Server schema, table, or stream name is not a safe SQL identifier. | Start each name with a letter or underscore and use only letters, digits, and underscores. |
| `RNL-MSSQL-PRIMARY-KEY-INVALID` | A SQL Server source stream primary_key is not a non-empty list of safe column names. | Set primary_key to a non-empty array of simple column names. |
| `RNL-MSSQL-SCHEMA-INVALID` | A SQL Server source stream json_schema is not a JSON Schema object. | Set json_schema to a valid JSON Schema object. |
| `RNL-MSSQL-SELECTION-INVALID` | The SQL Server pipeline stream selection is invalid: missing, undeclared, duplicate, or bad sync_mode. | Select each declared stream once with sync_mode full_refresh or incremental. |
| `RNL-MSSQL-SOURCE-INVALID` | The SQL Server source document has an unknown top-level field or a kind other than mssql. | Set kind to mssql and include streams. |
| `RNL-MSSQL-SSL-MODE-INVALID` | The SQL Server source pipeline specifies an unsupported ssl_mode. | Set ssl_mode to verify-full or disable. |
| `RNL-MSSQL-STREAM-DUPLICATE` | Two SQL Server source streams share one name. | Give each source stream a unique name. |
| `RNL-MSSQL-STREAM-INVALID` | A SQL Server source stream has a missing, mistyped, or unknown field. | Give each stream a valid name and only allowed fields. |
| `RNL-MSSQL-STREAMS-INVALID` | The SQL Server source must declare between 1 and 256 streams. | Declare between 1 and 256 streams in the source document. |

## mysql

| Code | Meaning | Action |
| --- | --- | --- |
| `RNL-MYSQL-CONFIG-INVALID` | The MySQL source pipeline has a missing or invalid config object. | Provide host, database, and username in source.config. |
| `RNL-MYSQL-CURSOR-INVALID` | A MySQL source stream cursor_field is not a safe SQL column identifier. | Set cursor_field to a valid column name. |
| `RNL-MYSQL-CURSOR-KIND-INVALID` | A MySQL source stream cursor_kind is neither incrementing nor datetime, or is set without cursor_field. | Use cursor_kind: incrementing or datetime together with cursor_field. |
| `RNL-MYSQL-DESTINATION-CONTROL-STATE-INVALID` | The control table, the lease or the run record does not match this run, or a foreign table has the control table's name. Nothing of the run was published. | Run again. If it repeats, see runnel_control_objects in the database and the run log, or use another database. |
| `RNL-MYSQL-DESTINATION-CURSOR-INVALID` | A deduplicating stream ranks rows by a cursor field that the schema does not declare as a typed column. | Declare the cursor field in the schema with a type, or choose another cursor_field. |
| `RNL-MYSQL-DESTINATION-DATABASE-FAILED` | MySQL refused, or the connection lost, a statement of the run; the step names which. Nothing of the run was published. | Check the server, the account privileges and the network, then run again. |
| `RNL-MYSQL-DESTINATION-INVALID` | The Destination document or the schema of a MySQL destination is invalid. | Fix the Destination document or the schema the message names; runnel destination describe mysql lists the values this destination takes. |
| `RNL-MYSQL-DESTINATION-KEY-CONFLICT` | The table was built for another key policy (keyed or not, or other key fields), and a table is never rebuilt in place. | Use another table_prefix, or drop the table yourself, or return to the earlier write mode. |
| `RNL-MYSQL-DESTINATION-TABLE-NAME-CONFLICT` | A stream table would have the name of the control table or of another stream table. | Change table_prefix, or rename one of the streams. |
| `RNL-MYSQL-DESTINATION-TABLE-NAME-INVALID` | A stream table name is not a safe identifier or is over 64 characters. | Shorten table_prefix or the stream name. |
| `RNL-MYSQL-DESTINATION-TABLE-NOT-OWNED` | A table of that name exists that this pipeline and stream did not create, so it is neither written nor dropped. | Use another table_prefix or database, or remove the table yourself. |
| `RNL-MYSQL-DESTINATION-TYPE-CONFLICT` | A column of the table has a different type than the record schema declares; the destination never converts or drops a column. | Restore the earlier schema, or migrate the column yourself. |
| `RNL-MYSQL-DESTINATION-VALUE-REFUSED` | A record holds a value its column cannot take, such as a date that does not exist, a decimal that would lose digits, or a record that is not an object. | Correct the value at the source, or declare the field with a type that fits. |
| `RNL-MYSQL-IDENTIFIER-INVALID` | A MySQL table or stream name is not a safe SQL identifier. | Start each name with a letter or underscore and use only letters, digits, and underscores. |
| `RNL-MYSQL-PASSWORD-REFERENCE-MISSING` | The MySQL source has no password in secrets. | Supply the password by reference at source.secrets.password. |
| `RNL-MYSQL-PRIMARY-KEY-INVALID` | A MySQL source stream primary_key is not a non-empty list of safe column names. | Set primary_key to a non-empty array of simple column names. |
| `RNL-MYSQL-SCHEMA-INVALID` | A MySQL source stream json_schema is not a JSON Schema object. | Set json_schema to a valid JSON Schema object. |
| `RNL-MYSQL-SELECTION-INVALID` | The MySQL pipeline stream selection is invalid: missing, undeclared, duplicate, or bad sync_mode. | Select each declared stream once with sync_mode full_refresh or incremental. |
| `RNL-MYSQL-SOURCE-INVALID` | The MySQL source document has an unknown top-level field or a kind other than mysql. | Set kind to mysql and include streams. |
| `RNL-MYSQL-SSL-MODE-INVALID` | The MySQL source pipeline specifies an unsupported ssl_mode. | Set ssl_mode to verify-full or disable. |
| `RNL-MYSQL-STREAM-DUPLICATE` | Two MySQL source streams share one name. | Give each source stream a unique name. |
| `RNL-MYSQL-STREAM-INVALID` | A MySQL source stream has a missing, mistyped, or unknown field. | Give each stream a valid name and only allowed fields. |
| `RNL-MYSQL-STREAMS-INVALID` | The MySQL source must declare between 1 and 256 streams. | Declare between 1 and 256 streams in the source document. |

## only

| Code | Meaning | Action |
| --- | --- | --- |
| `ENR-ONLY-LIST-INVALID` | enrich.<stage>.only names no source or both, or its stream is not a full-refresh stream of its own, or its list cannot be read. | Name one of path or stream, make the stream a full_refresh stream of its own, and check the list's key column. |

## operation

| Code | Meaning | Action |
| --- | --- | --- |
| `ENR-OPERATION-COLUMN-COLLISION` | Two operations produce a column of the same name. | Rename one operation. |
| `ENR-OPERATION-KIND-INVALID` | The kind is not transcription, summary, sentiment, classification, structured or analysis. | Use one of the six kinds. |
| `ENR-OPERATION-NAME-COLLIDES` | An operation name, or a column it produces, is the name of an input column. | Rename the operation. |
| `ENR-OPERATION-NAME-INVALID` | An operation name is not a lower-case identifier of at most 32 bytes. | Use letters, digits and underscores, starting with a letter. |
| `cancelled` | The operation was cancelled. | Rerun the operation when it can finish. |

## order

| Code | Meaning | Action |
| --- | --- | --- |
| `ENR-ORDER-BY-NOT-DECLARED` | order_by names a column that the table's schema does not declare. | Declare the column in the table schema under enrich.<stage>.outputs.<table>.schema, or use _runnel_enrich_enriched_at. |

## output

| Code | Meaning | Action |
| --- | --- | --- |
| `ENR-OUTPUT-INVALID` | The enriched rows do not fit the table schema under enrich.<stage>.outputs.<table>.schema, or the table is not an output of the enrich stage. | Declare each column with the type the operation produces, and list required columns every row has. |

## partition

| Code | Meaning | Action |
| --- | --- | --- |
| `RNL-PARTITION-DATE-INVALID` | A record cannot be placed in a daily partition: its partition date is null or invalid, or it already has the partition column. | Fix the source date value, or set fallback_invalid to true to use the extraction day for null or invalid values. |
| `RNL-PARTITION-RETRY-CONFIG-INVALID` | The partition_retry block of a stream is malformed: unknown field, duration or count out of range, or initial_backoff above max_backoff. | Correct the partition_retry block to match schemas/runnel-pipeline.schema.json; each diagnostic path names the field. |
| `RNL-PARTITION-RETRY-UNSUPPORTED` | A stream declares partition_retry but is not an incremental child read once per parent record with a datetime cursor and no step. | Remove partition_retry, or declare it on a child with one ParentPartitions parent, incremental_dependency and no extra_fields. |

## pipeline

| Code | Meaning | Action |
| --- | --- | --- |
| `RNL-PIPELINE-ADD-FLOW-STYLE` | pipeline add found the tool's stages written in flow style, which it does not extend line by line. | Add the stage by hand, or rewrite the tool's stages as a block. |
| `RNL-PIPELINE-ADD-REFUSED` | pipeline add refused its flags or the result: nothing was written. | Read the message, fix the flag, and run the command again. |
| `RNL-PIPELINE-BUNDLE-MISSING` | A Pipeline document lives in a folder named pipelines, beside the manifests folder that holds its manifest. | Move the Pipeline file to <bundle>/pipelines/<id>/pipeline.yaml, with its manifest at <bundle>/manifests/<id>/manifest.yaml. |
| `RNL-PIPELINE-CLIENT-CERTIFICATE-INVALID` | network.client_certificate must be the name of one secrets key, at most 128 bytes. | Set network.client_certificate to the name of one key in secrets, at most 128 bytes. |
| `RNL-PIPELINE-DESTINATION-MISMATCH` | Selected destination type does not match the type of the destination document. | Select a destination whose type is the type of the destination document, or change the document's type to match. |
| `RNL-PIPELINE-DESTINATION-REQUIRED` | The command writes to or reads from a destination, and the Pipeline has no destination block. | Add the block with runnel pipeline create --destination. read, discover, check and dry-run need none. |
| `RNL-PIPELINE-FIELD-INVALID` | Configured schema properties must be an object within the property and byte limits. | Declare the schema properties as an object within the property count and byte limits. |
| `RNL-PIPELINE-ID-INVALID` | Pipeline requires a valid id. | Set the pipeline id to a lowercase identifier of letters, digits, hyphens and underscores. |
| `RNL-PIPELINE-ID-REQUIRED` | Source execution requires a stable pipeline identity. | Set id in the Pipeline document; a run needs a stable pipeline identity. |
| `RNL-PIPELINE-INTERACTIVE-REFUSED` | pipeline create was asked to ask (--interactive) but stdin is not a terminal. | Run it on a terminal, or give every value with --source-value, --source-secret, --destination-value and --destination-secret and pass --yes. |
| `RNL-PIPELINE-LIMITS-INVALID` | A pipeline's limits block has a field Runnel does not know, or a value outside its allowed range. | Set only the limits fields the message names, each as a whole number within its range (soft_stop as a fraction from 0.1 to 1). |
| `RNL-PIPELINE-RAW-NAME-DUPLICATE` | Two selected streams of the pipeline would publish to the same raw folder. | Give one of the streams its own raw_name. |
| `RNL-PIPELINE-RAW-NAME-INVALID` | A stream's raw_name is not one path segment of letters, digits, dots, underscores or hyphens starting with a letter or a digit. | Set raw_name to a name such as conversations, or remove it to use the stream's name. |
| `RNL-PIPELINE-STREAM-INVALID` | A --stream names no stream of the manifest, an unsupported sync mode, a stream of several namespaces without its namespace, or the same stream twice. | Run `runnel source describe <id>` for the streams and their sync modes, and name each stream once. |
| `RNL-PIPELINE-STREAM-POLICY-AMBIGUOUS` | A stream with a write_mode or date_partitioning of its own needs a name unique across source namespaces. | Rename the streams so each stream with its own write_mode or date_partitioning has a name that no other source namespace uses. |
| `RNL-PIPELINE-STREAM-POLICY-INVALID` | A stream's own write_mode and date_partitioning must be valid settings. | Set the stream's own write_mode and date_partitioning to values the destination supports; the message names the setting. |
| `RNL-PIPELINE-STREAM-POLICY-UNKNOWN` | A stream with a write_mode or date_partitioning of its own is not declared by the source. | Remove the stream's own write_mode or date_partitioning, or name a stream the source declares. |
| `RNL-PIPELINE-STREAM-SCHEMA-INVALID` | A stream's schema must be a valid self-contained JSON Schema object. | Make the stream's schema a valid, self-contained JSON Schema object with no remote references. |
| `RNL-PIPELINE-STREAM-SCHEMA-UNKNOWN` | A stream schema names a stream the source does not declare. | Rename the schema entry to a stream the source declares, or remove it. |
| `RNL-PIPELINE-WRITE-REFUSED` | pipeline create did not write: a file exists with other content, a path holds a link, product.lock differs from this binary, or a directory cannot be written. | Use --force to replace the files runnel generated, choose another --pipeline or --dir, or remove the link. |
| `pipeline_active` | The pipeline has an active lease or needs reconciliation. | Wait for the active operation or reconcile its provider state before retrying. |
| `pipeline_not_found` | No committed control state was found for the pipeline. | Check the pipeline ID and control location and confirm the pipeline has run. |

## postgres

| Code | Meaning | Action |
| --- | --- | --- |
| `RNL-POSTGRES-AUTH-INVALID` | The pipeline auth mode is neither password nor gcp_iam. | Use auth: password or auth: gcp_iam. |
| `RNL-POSTGRES-CLIENT-CERTIFICATE-INCOMPLETE` | Client authentication names only one of client_certificate and client_key. | Supply both in secrets, or neither. |
| `RNL-POSTGRES-CLIENT-CERTIFICATE-NEEDS-TLS` | Client authentication is configured with ssl_mode disable. | Use verify-full with a client certificate. |
| `RNL-POSTGRES-CONFIG-INVALID` | The PostgreSQL pipeline has no config object. | Add a config object to the PostgreSQL pipeline. |
| `RNL-POSTGRES-CURSOR-INVALID` | A stream's cursor_field is not a string or not a safe PostgreSQL column identifier. | Set cursor_field to one simple PostgreSQL column name. |
| `RNL-POSTGRES-CURSOR-KIND-INVALID` | A stream's cursor_kind is neither incrementing nor datetime, or is set without a cursor_field. | Use cursor_kind: incrementing (the default) or cursor_kind: datetime with a cursor_field. |
| `RNL-POSTGRES-DESTINATION-COLUMN-UNFILLABLE` | The table has a NOT NULL column the record schema does not declare, so the destination cannot fill it. | Drop the NOT NULL constraint, declare the column in the schema, or use another table_prefix. |
| `RNL-POSTGRES-DESTINATION-CONTROL-STATE-INVALID` | The control table, the lease or the run record does not match this run; the step names which. Nothing of the run was published. | Run again. If it repeats, see the control table of the target schema and the run log. |
| `RNL-POSTGRES-DESTINATION-CURSOR-INVALID` | A deduplicating stream ranks rows by a cursor field that the schema does not declare as a typed column. | Declare the cursor field in the schema with a type, or choose another cursor_field. |
| `RNL-POSTGRES-DESTINATION-DATABASE-FAILED` | PostgreSQL refused, or the connection lost, a statement of the run; the step names which. Nothing of the run was published. | Check the server, the role privileges and the statement timeout, then run again. |
| `RNL-POSTGRES-DESTINATION-INVALID` | The Destination document or the schema of a PostgreSQL destination is invalid. | Fix the Destination document or the schema the message names; runnel destination describe postgres lists the values this destination takes. |
| `RNL-POSTGRES-DESTINATION-KEY-CONFLICT` | The unique index on the primary key cannot be created: the table already holds duplicate keys, or an index of that name differs. | Remove the duplicates or the index yourself, or use another table_prefix. |
| `RNL-POSTGRES-DESTINATION-MISMATCH` | PostgreSQL destination output identity does not match the selected pipeline. | Use the destination the earlier runs of this pipeline wrote, or a new table prefix for this pipeline. |
| `RNL-POSTGRES-DESTINATION-TABLE-NAME-CONFLICT` | A stream table would have the name of the control table or of another stream table. | Change table_prefix, or rename one of the streams. |
| `RNL-POSTGRES-DESTINATION-TABLE-NAME-INVALID` | A stream table name is not a safe identifier or is over 63 bytes, which PostgreSQL would truncate. | Shorten table_prefix or the stream name. |
| `RNL-POSTGRES-DESTINATION-TABLE-NOT-OWNED` | A table of that name exists that this pipeline did not create, so it is neither written nor dropped. | Use another table_prefix or target_schema, or remove the table yourself. |
| `RNL-POSTGRES-DESTINATION-TYPE-CONFLICT` | A column of the table has a different type than the record schema declares; the destination never converts or drops a column. | Restore the earlier schema, or migrate the column yourself. |
| `RNL-POSTGRES-DESTINATION-VALUE-REFUSED` | A record holds a value its column cannot take, such as a NUL character or a wrong type; the step names the reason. | Correct the value at the source, or declare the field with a type that fits. |
| `RNL-POSTGRES-IAM-NEEDS-TLS` | GCP IAM database authentication requires TLS. | Enable TLS (remove tls: off) when using GCP IAM authentication. |
| `RNL-POSTGRES-IAM-NOT-COMPILED` | The pipeline selects GCP IAM authentication but this build does not include the gcp-iam feature. | Rebuild with the postgres-iam feature set, or use password authentication. |
| `RNL-POSTGRES-IDENTIFIER-INVALID` | A schema, table or stream name is not a simple PostgreSQL identifier. | Start each name with a letter or underscore, then use only letters, digits and underscores. |
| `RNL-POSTGRES-PASSWORD-REFERENCE-MISSING` | The PostgreSQL source has no password in secrets. | Supply the password by reference at secrets.password. |
| `RNL-POSTGRES-PRIMARY-KEY-INVALID` | A stream's primary_key is not a non-empty list of safe column names. | Set primary_key to a non-empty array of simple column names. |
| `RNL-POSTGRES-SCHEMA-INVALID` | A stream's json_schema is not a JSON Schema object. | Set json_schema to a JSON Schema object for the stream. |
| `RNL-POSTGRES-SELECTION-INVALID` | The pipeline's stream selection is invalid: it selects no stream, an undeclared or repeated stream, or a bad sync_mode. | Select each declared stream once, with sync_mode full_refresh or incremental, and a cursor_field for incremental. |
| `RNL-POSTGRES-SOURCE-INVALID` | The PostgreSQL source document has an unknown top-level field or a kind other than postgres. | Set kind to postgres and keep only the kind and streams fields at the top level. |
| `RNL-POSTGRES-SSL-MODE-INVALID` | The PostgreSQL pipeline specifies an unsupported SSL mode. | Set ssl_mode to verify-full or disable. |
| `RNL-POSTGRES-STREAM-DUPLICATE` | Two PostgreSQL source streams share one name. | Give each source stream a unique name. |
| `RNL-POSTGRES-STREAM-INVALID` | A PostgreSQL source stream has a missing, mistyped or unknown field. | Give each stream a string name, a string schema if set, and only its allowed fields. |
| `RNL-POSTGRES-STREAMS-INVALID` | The PostgreSQL source must declare between 1 and 256 streams. | Declare between 1 and 256 streams in the source document. |

## pricing

| Code | Meaning | Action |
| --- | --- | --- |
| `ENR-PRICING-MISSING` | Model pricing is missing, so USD estimates and costs are zero. | Set enrich.<stage>.model.pricing to the model prices per million tokens. |

## primary

| Code | Meaning | Action |
| --- | --- | --- |
| `RNL-PRIMARY-KEY-INVALID` | The source primary_key is not a field name, a list of top-level fields, or a list of non-empty nested paths, or it repeats a path. | Declare primary_key as one field, or as a list of distinct, non-empty field paths. |
| `RNL-PRIMARY-KEY-REQUIRED` | Deduplicated destination modes require a non-empty source primary_key. | Declare a non-empty primary_key for the stream in the manifest, or use write_mode append or overwrite. |
| `RNL-PRIMARY-KEY-SCHEMA-MISMATCH` | Every primary-key path must resolve to a declared field in the stream's local schema. | Declare each primary-key path as a field in the local schema of the stream, or correct the path. |

## prompt

| Code | Meaning | Action |
| --- | --- | --- |
| `ENR-PROMPT-FILE-UNREADABLE` | A prompt file cannot be read, or is not a valid MiniJinja template. | Fix the path or the template syntax. |

## protobuf

| Code | Meaning | Action |
| --- | --- | --- |
| `RNL-PROTOBUF-DESCRIPTOR-OUTSIDE-BUNDLE` | The descriptor file of a protobuf decoder is outside the directory of the manifest. | Put the compiled descriptor set inside the manifest's folder and name it with a relative path in decoder.descriptor. |
| `RNL-PROTOBUF-DESCRIPTOR-READ` | The descriptor file of a protobuf decoder could not be read, or is empty. | Check that decoder.descriptor names an existing, non-empty file next to the manifest. |
| `RNL-PROTOBUF-DESCRIPTOR-TOO-LARGE` | The descriptor file of a protobuf decoder is larger than 4 MiB. | Build the descriptor set from the proto files the message needs, not from the whole API. |

## pubsub

| Code | Meaning | Action |
| --- | --- | --- |
| `RNL-PUBSUB-DESTINATION-INVALID` | The Destination document of a Google Cloud Pub/Sub destination is invalid. | Provide project, topic, and valid optional settings in destination.config. |

## quality

| Code | Meaning | Action |
| --- | --- | --- |
| `RNL-QUALITY-CHECK-FAILED` | A data-quality check with on_fail fail did not pass, so the run did not commit and the cursor and the previous result stay. | Read the failed checks in the runnel_quality_checks event or in runnel status, then fix the data or the check, or set on_fail to warn. |
| `RNL-QUALITY-CONFIG-INVALID` | The quality block of a stream is malformed: an unknown check or field, a count, a field path, a duration or an on_fail value out of range. | Correct the quality block to match schemas/runnel-pipeline.schema.json; each diagnostic path names the field. |
| `RNL-QUALITY-FRESHNESS-FAILED` | The newest value of the freshness field is older than max_age, or the commit unit holds no readable timestamp. | Check why the source stopped producing new records, or raise max_age, or set on_fail to warn. |
| `RNL-QUALITY-MIN-RECORDS-FAILED` | The commit unit holds fewer records than min_records. | Check why the source returned fewer records, or lower min_records, or set on_fail to warn. |
| `RNL-QUALITY-NOT-NULL-FAILED` | At least one record of the commit unit leaves a not_null field null or absent. | Fix the source data, or remove the field from not_null, or set on_fail to warn. |
| `RNL-QUALITY-SOURCE-UNSUPPORTED` | A stream of a source with its own document format, such as a files source, declares a quality block, which that source does not run. | Remove the quality block from the stream, or read the data through a manifest source. |
| `RNL-QUALITY-VALID-RECORDS-FAILED` | The share of records of the commit unit that do not match the stream's declared schema or had a value written as null is above valid_records.max_invalid_ratio. | Read the runnel_quality_checks and runnel_schema_validation events, fix the source or the declared schema, raise max_invalid_ratio, or set on_fail to warn. |

## read

| Code | Meaning | Action |
| --- | --- | --- |
| `RNL-READ-SOURCE-IDENTITY-UNSUPPORTED` | runnel read cannot bind the state it is given, or the state it prints, to source_identity. | Use runnel run for a pipeline that sets source_identity, or omit source_identity for a read. |

## recording

| Code | Meaning | Action |
| --- | --- | --- |
| `RNL-RECORDING-INVALID` | The folder given to --replay is not a recording this build reads: a file is missing, was changed after it was made, or has another format. | Record again with --record, or give --replay the folder of a recording. |
| `RNL-RECORDING-IO` | The folder given to --record exists already, or a recording file or the pipeline document copied beside it could not be written or read. | Give --record a folder that does not exist, under a parent you can write to. |
| `RNL-RECORDING-REFUSED` | The recording would hold a credential or pass a bound, so nothing was written: a secret under 8 bytes, a token from an answer, a big body, too many requests. | Record with a longer test credential, a lower --sample-pages or page size, and a source that takes its credential from a secret. |
| `RNL-RECORDING-UNMATCHED` | A request of the replayed run is in no recorded exchange (method, URL and body must match), so the manifest or pipeline differs from the recording. | Restore the manifest or pipeline, or record again after the change. The message names the method, the path and the query parameter names. |
| `RNL-RECORDING-UNUSED` | A recorded exchange was not asked for by the replayed run, so the manifest or pipeline no longer sends a request that the recording holds. | Restore the manifest or pipeline, or record again after the change. |

## redshift

| Code | Meaning | Action |
| --- | --- | --- |
| `RNL-REDSHIFT-CONFIG` | The Destination document of a Redshift destination is invalid. | Correct the value at the reported path. The database schema is target_schema; schema is the record schema of the pipeline. |
| `RNL-REDSHIFT-DESTINATION-BATCH-TOO-LARGE` | The run needs more statements, or a larger one, than one Redshift Data API batch takes, so it cannot be one transaction. Nothing was published. | Select fewer streams: a batch holds 40 statements, which is 17 streams with overwrite and 35 with append. |
| `RNL-REDSHIFT-DESTINATION-LAYOUT-MISMATCH` | A stream table has other columns, column types or order than the run writes, or no mark of this pipeline and stream. Nothing was changed. | Drop or rename the table, or select another target_schema. An earlier release left no mark: drop the table or mark it as the destination page says. |
| `RNL-REDSHIFT-DESTINATION-MISMATCH` | Redshift destination output identity does not match the selected pipeline. | Use the destination the earlier runs of this pipeline wrote, or a new table prefix for this pipeline. |
| `RNL-REDSHIFT-DESTINATION-ROW-TOO-LARGE` | A record needs a staging statement over 100 KB, which the Data API does not take. Text with a backslash takes twice its length. Nothing was published. | Shorten the long fields or the records at the source. Such text of about 49,000 bytes cannot be staged. |
| `RNL-REDSHIFT-DESTINATION-TABLE-NAME-CONFLICT` | Two selected streams would write the same Redshift table. Names are compared without regard to case. | Rename one of the streams, or select them in separate pipelines with different target_schema values. |
| `RNL-REDSHIFT-DESTINATION-TABLE-NAME-INVALID` | A stream table name is empty, longer than 127 bytes, or starts with the reserved prefix _runnel_. | Rename the stream. |
| `RNL-REDSHIFT-DESTINATION-VALUE-REFUSED` | A record holds a value that its declared column cannot hold. Nothing was sent to Redshift. | Correct the type the record schema declares for the field, or the source value. |

## repair

| Code | Meaning | Action |
| --- | --- | --- |
| `RNL-REPAIR-BEFORE-START-DATE` | A repair's --from is before the stream's start date. | Move the start date earlier, or add --allow-before-start-date. |
| `RNL-REPAIR-BOUND-FROM-CONFIG` | A request template reads a configuration key that the cursor's start or end also reads, so the request would carry the configured date instead of the window's. | Send the window through the start and end options or stream_interval. |
| `RNL-REPAIR-BOUND-UNREPRESENTABLE` | A window bound is not held by the table's cursor column (a DATE column and a bound that is not midnight, or a narrower timestamp). It stops before any request. | Use bounds and a --step the column's type can hold (whole days for a DATE column), or declare the cursor column as a timestamp of the precision the bounds need. |
| `RNL-REPAIR-COUNT-UNSUPPORTED` | The plan asks for --count source with skip_existing or when_changed on a table destination, which cannot compare source rows to the table's before reading them. | Use --count metadata or --count data, or --dedup replace. |
| `RNL-REPAIR-CURSOR-COLUMN-TYPE` | A repair with --dedup replace replaces rows by the cursor column, and the table's cursor column is not a date or a timestamp. The repair stops before it reads. | Use --dedup skip_existing or --dedup when_changed on a stream with a primary key, or declare the cursor column as a date or a timestamp. |
| `RNL-REPAIR-CURSOR-FORMAT-COARSER` | The request cursor format is coarser than a format the stream reads, so the tail of each window is never requested. The repair stops before its first request. | Use a stream whose request format is as fine as the formats it reads, or remove the finer read formats from the manifest. |
| `RNL-REPAIR-CURSOR-MISSING` | A record read for a repair has no cursor value in the cursor's date format, so the repair cannot place it in a window. | Fix the source data, or abandon the repair. |
| `RNL-REPAIR-CURSOR-UNSUPPORTED` | A repair names a stream that is not incremental on a datetime cursor, so it has no range to repair. | Run the pipeline; this stream has no range to repair. |
| `RNL-REPAIR-DEDUP-FORMAT-UNSUPPORTED` | A repair asks for skip_existing or when_changed on non-Parquet output, which the deduplication read cannot open. | Use --dedup replace. |
| `RNL-REPAIR-DEDUP-MEMORY` | The keys of a folder a repair window touches do not fit the run's memory budget, so nothing of the window was committed. | Raise --memory-limit-bytes, or repair that range with --dedup replace, which keeps no keys in memory. |
| `RNL-REPAIR-DEDUP-NOT-APPLICABLE` | A repair gives a --dedup value for an append_deduped stream, which merges each window by its own rule and takes none. | Leave --dedup out. |
| `RNL-REPAIR-DEDUP-READ` | The committed rows of a folder could not be read for a repair's deduplication, so nothing of the window was committed. | Run the repair again once storage is readable. |
| `RNL-REPAIR-DEDUP-REQUIRED` | A repair of an append stream names no --dedup value. | Use --dedup replace, skip_existing or when_changed; repair plan prints the value to use. |
| `RNL-REPAIR-DEDUP-REQUIRES-KEY` | A repair asks for skip_existing or when_changed on a stream that declares no primary key. | Use --dedup replace, or declare the key in the manifest. |
| `RNL-REPAIR-DESTINATION-UNSUPPORTED` | The destination type takes no part in a repair, or not in this mode. Object stores and table destinations that name a repair in their manifest do. | Run the pipeline; this destination type is not repaired in this release. |
| `RNL-REPAIR-IDENTITY-MISMATCH` | The documents give another cursor or output identity than the committed view, so a repair would append under a different identity. | Restore the documents the view was written with, or abandon the repair. |
| `RNL-REPAIR-KEY-COLUMN` | A repair with --dedup skip_existing or when_changed compares the primary key in the table, and a key path is not a declared column. It stops before it reads. | Use --dedup replace, or declare each key path as a top-level column in the destination's schema. |
| `RNL-REPAIR-LIMIT` | A pipeline holds as many repairs as its commit pointer carries, so a new repair is not created. | Abandon repairs you no longer need, complete ones first. |
| `RNL-REPAIR-NO-END-BOUND` | A repair names a stream that sends no window end to the API, so a repair could not bound what it reads or how many requests it takes. | Declare the end option on the incremental block if the API takes one, or add `--client-side-range` to keep only the rows of the range. |
| `RNL-REPAIR-NO-LIVE-CURSOR` | A repair names a stream with no committed cursor, so there is no live position for the repair to fill behind. | Run the pipeline with runnel run, then repair. |
| `RNL-REPAIR-NO-START-BOUND` | A repair names a stream that sends no window start to the API, so each window would read the same data. | Declare the start option on the incremental block, or add `--client-side-range` to read each partition to the present once and keep only the rows of the range. |
| `RNL-REPAIR-NOT-FOUND` | No repair of the pipeline has the given ID, so nothing is abandoned. | Check the ID with runnel repair list. |
| `RNL-REPAIR-OVERLAP` | A repair's range overlaps an open repair of the same stream. | Continue that repair, or abandon it. |
| `RNL-REPAIR-REPLACE-MEMORY` | The objects holding rows of a replacing window do not fit the memory budget to be rewritten, so nothing of the window was committed or deleted. | Raise --memory-limit-bytes and run the repair again. |
| `RNL-REPAIR-REPLACE-READ` | The objects that hold rows of a replacing repair's window could not be read, so nothing of the window was committed or deleted. | Run the repair again once storage is readable. |
| `RNL-REPAIR-RUNNING` | The named repair's run holds the pipeline's lease, so the repair is not abandoned. | Cancel the run, or wait for it. |
| `RNL-REPAIR-STEP-INVALID` | A repair's --step is not positive, is longer than the manifest's step, is not a whole number of granularities, or cuts a window the format cannot write. | Use the manifest's step or a divisor of it, or a shorter range. |
| `RNL-REPAIR-STREAM-NOT-SELECTED` | A repair names a stream the pipeline does not select, so the repair stops before its first request. | Name a stream listed in the pipeline's streams, as runnel repair list shows it. |
| `RNL-REPAIR-STREAM-UNSUPPORTED` | A repair names a stream with a files block, a full or incremental switch, or a non-API source. | Run the pipeline; this release does not repair this stream. |
| `RNL-REPAIR-TO-AHEAD-OF-CURSOR` | A repair's --to is after the stream's live cursor, so the repair would extract what the live run will extract. | Use the live cursor as --to, or abandon the repair. |
| `RNL-REPAIR-WINDOW-INVALID` | A repair's --from or --to is not an RFC 3339 instant or a date, or --from is not before --to, so the repair stops before its first request. | Give two instants, --from first. |
| `RNL-REPAIR-WINDOW-UNALIGNED` | A repair's --from or --to cannot be written exactly in the cursor's format, so the repair stops before its first request. | Use the instants the message names. |
| `RNL-REPAIR-WRITE-MODE-UNSUPPORTED` | A repair names a stream whose write mode is not append or append_deduped, which this release does not repair. | Run the pipeline. |

## repartition

| Code | Meaning | Action |
| --- | --- | --- |
| `repartition_cursor_unsupported` | The state of the source cannot be preserved by repartition. | Use a pipeline with a supported cursor representation. |
| `repartition_deadline_exceeded` | Repartition ran out of time. | Narrow the operation or increase the time limit before retrying. |
| `repartition_input_unsupported` | The committed input cannot be safely repartitioned. | Check that the selected stream has a supported committed object view. |
| `repartition_limit_exceeded` | The committed view exceeds a repartition limit. | Review the input size and adjust the applicable repartition limit. |
| `repartition_limits_invalid` | The requested repartition limits are invalid. | Use valid positive values for the operation's limits. |
| `repartition_plan_invalid` | The repartition plan is invalid. | Generate a fresh plan with runnel-ops repartition plan. |
| `repartition_plan_read_failed` | The repartition plan file could not be read. | Check the plan path and read permissions. |
| `repartition_plan_stale` | The committed input no longer matches the plan. | Generate a fresh plan against the current committed view. |
| `repartition_plan_too_large` | The repartition plan file exceeds its size limit. | Generate a new plan for a smaller operation. |
| `repartition_plan_write_failed` | The repartition plan file could not be written. | Check the output path, available disk space and write permissions. |
| `repartition_schema_unavailable` | The committed schema could not be read. | Check the committed schema object and storage access. |
| `repartition_schema_unsupported` | The committed schema cannot be used for repartition. | Select a stream with a supported committed schema. |
| `repartition_source_provenance_unsupported` | The operation cannot preserve the source provenance. | Choose a stream whose provenance can be preserved by repartition. |
| `repartition_state_unavailable` | The committed control state could not be read. | Check control storage and pipeline state before retrying. |
| `repartition_stream_ambiguous` | The stream name matches more than one stream. | Select the stream and namespace explicitly. |
| `repartition_stream_not_selected` | The requested stream is outside the selected pipeline scope. | Choose a stream selected by the pipeline. |
| `repartition_stream_overrides_unsupported` | The operation does not support the pipeline's stream write overrides. | Select a pipeline with a supported write policy. |
| `repartition_stream_required` | The pipeline selects multiple streams. | Specify the stream to repartition. |
| `repartition_target_policy_required` | The target partition policy is missing. | Configure the target partition policy before generating the plan. |
| `repartition_target_unsupported` | The target partition policy cannot be used. | Choose a supported partition policy and generate a fresh plan. |
| `repartition_unavailable` | Could not initialize repartition for the selected destination. | Check the Destination document and storage access. |

## required

| Code | Meaning | Action |
| --- | --- | --- |
| `ENR-REQUIRED-COLUMN-MISSING` | The table's schema does not require or declare a column every row has: the primary key, _runnel_enrich_status, or a taxonomy version. | Add the column to required and to properties; `runnel-enrich describe` prints them. |

## result

| Code | Meaning | Action |
| --- | --- | --- |
| `ENR-RESULT-CACHE-FAILED` | The store that holds the result cache or the taxonomy locks failed, so the run stopped: it never pays for a result it cannot keep. | Check the destination's access and run again. |

## retry

| Code | Meaning | Action |
| --- | --- | --- |
| `RNL-RETRY-BACKOFF-HEADER-INVALID` | A backoff rule names a response header that is not an RFC 9110 token. | Use a non-empty RFC 9110 token of at most 128 bytes as the header name. |
| `RNL-RETRY-BACKOFF-REGEX-INVALID` | A backoff regex fails to compile within Runnel's limits, such as look-around, backreferences, or a pattern over 512 bytes. | Use a pattern of at most 512 bytes that the Rust regex engine compiles, without look-around or backreferences. |
| `RNL-RETRY-BACKOFF-TEMPLATE-UNSUPPORTED` | A backoff template reads a clock, stream, secret or other disallowed value, or does not render to a usable value. | Limit the template to the inputs its backoff rule allows, and keep secret values out of it. |
| `RNL-RETRY-BACKOFF-UNSUPPORTED` | A backoff rule uses a strategy, field or value that Runnel does not run. | Use one to eight supported strategies, with supported fields and values. |

## run

| Code | Meaning | Action |
| --- | --- | --- |
| `RNL-RUN-BUDGET` | A declared or measured count, size, or memory use exceeds a Runnel limit, so the run or compile stops. | Raise the limit the message names, such as the memory limit, or reduce the page size or the work of the run, then run again. |
| `RNL-RUN-IDEMPOTENCY-KEY-INVALID` | --idempotency-key is not 1 to 128 ASCII letters, digits, `.`, `_`, `:` or `-`, so the run did not start. | Pass a key in that form, or leave it out to have one generated. |
| `RNL-RUN-MAX-RUNS-INVALID` | --max-runs is outside 1 to 1000, so the run did not start. | Pass a --max-runs from 1 to 1000. |
| `RNL-RUN-NO-PROGRESS` | A run succeeded but advanced no cursor and wrote no record, though a stream could have moved: its stepped window or its parent's window did not finish. | Shorten the stream's incremental step or raise the run's deadline; for a child stream, do the same for its parent. A caught-up stream is not reported. |
| `RNL-RUN-PIPELINE-CONFIG-MISMATCH` | The Pipeline document's SHA-256 differs from the pin in RUNNEL_PIPELINE_CONFIG_SHA256, so the run did not start. | Deploy the Pipeline document the pin names, or set the pin to the SHA-256 that validate prints for the document. |
| `RNL-RUN-WEBHOOK-LISTENER-FAILED` | The webhook listener could not start: --webhook-bind is not an IP address, the port is in use, or two streams declare the same path. | Pass an IP address to --webhook-bind, free the port or choose another with --webhook-port, and give each webhook stream its own path. |
| `RNL-RUN-WEBHOOK-NOT-CONFIGURED` | The pipeline declares a webhook stream and --webhook-port was not given, so the run did not start. | Pass --webhook-port, or remove the webhook stream; runnel serve project mode does not host webhook pipelines. |
| `RNL-RUN-WEBHOOK-SECRET-UNAVAILABLE` | A secret named by the webhook auth block is missing from source.secrets, could not be read, or is empty, so the run did not start. | Supply the secret in source.secrets as a reference such as env:NAME, and make sure the variable is set and not empty. |

## schedule

| Code | Meaning | Action |
| --- | --- | --- |
| `RNL-SCHEDULE-INVALID` | An optional schedule must be a five-field numeric Unix-cron expression (minute hour day-of-month month day-of-week). | Write schedule as five numeric Unix-cron fields: minute hour day-of-month month day-of-week. |

## schema

| Code | Meaning | Action |
| --- | --- | --- |
| `RNL-SCHEMA-BUNDLE-READ` | The directory of the manifest's schema files could not be read. | Check that the directory of the manifest's schema files exists and that this process may read it. |
| `RNL-SCHEMA-DRIFT-ADDITIVE` | A stream's schema has a new nullable field (experimental). The run adds the column, or refuses when schema_drift.additive is refuse. | Leave schema_drift.additive at apply, or set refuse and reset the stream with runnel state reset. |
| `RNL-SCHEMA-DRIFT-BREAKING` | A stream's schema changed a type in a lossy way, added a required field, or changed the key or cursor (experimental). The run is refused before any write. | Run runnel state reset for the stream as a refresh, or write it under a new stream name. |
| `RNL-SCHEMA-DRIFT-POLICY-INVALID` | A schema_drift value is not a mapping of additive, removal, widening (apply, keep or refuse as each allows) and undeclared (ignore, warn or refuse). | Use only those keys and values in the output block and in an item of streams. |
| `RNL-SCHEMA-DRIFT-POLICY-UNSUPPORTED` | A schema_drift value asks for a behaviour the destination type does not support. | Remove the value or choose one the destination supports; docs/reference/schema-drift.md lists them. |
| `RNL-SCHEMA-DRIFT-REMOVAL` | A stream's schema no longer declares a field of the committed output (experimental). The column stays and gets null, or the run is refused. | Declare the field again, keep schema_drift.removal at keep, or reset the stream with runnel state reset. |
| `RNL-SCHEMA-DRIFT-UNDECLARED` | A commit unit's records carry a top-level field the schema does not declare and schema_drift.undeclared is refuse (experimental): no commit, cursor not moved. | Declare the field in the stream's schema (runnel manifest infer-schema --write reads it from a sample), or set schema_drift.undeclared to warn or ignore. |
| `RNL-SCHEMA-DRIFT-WIDENING` | A stream's field changed to a type that holds every earlier value (experimental). Refused unless schema_drift.widening is apply and the destination allows it. | Set schema_drift.widening to apply, declare the old type again, or reset the stream with runnel state reset. |
| `RNL-SCHEMA-FILE-INVALID` | Bundled JSON schema loader requires a relative file path. | Give the schema file as a relative path inside the directory of the manifest. |
| `RNL-SCHEMA-FILE-MALFORMED` | Bundled schema file must contain valid JSON. | Fix the JSON syntax of the schema file. |
| `RNL-SCHEMA-FILE-OUTSIDE-BUNDLE` | A schema file path must stay inside the directory of the manifest. | Move the schema file into the directory of the manifest, and name it with a relative path inside that directory. |
| `RNL-SCHEMA-FILE-READ` | Bundled JSON schema file could not be read. | Check that the schema file exists and that this process may read it. |
| `RNL-SCHEMA-FILE-TOO-LARGE` | Bundled JSON schema exceeds the 1 MiB limit. | Reduce the schema file to 1 MiB or less, or split it into several files. |
| `RNL-SCHEMA-FILE-UNSUPPORTED` | Bundled JSON schema loader uses unsupported options. | Remove the unsupported option from the declaration of the schema file, and name only its relative path. |

## secret

| Code | Meaning | Action |
| --- | --- | --- |
| `RNL-SECRET-BACKEND-UNAVAILABLE` | The secret backend cannot be opened, or an env: reference names a variable with no value. | Set the variable named by each env: reference, or fix RUNNEL_LOCAL_SECRETS_FILE. |
| `RNL-SECRET-ENV-RESERVED` | A secret given as env: names a variable that holds a serve token (runnel serve or runnel-transform serve), which a document may not read. | Reference another variable or a secret manager entry; see docs/reference/cli.md for the four reserved names. |
| `RNL-SECRET-REFERENCE-INVALID` | A source names each secret by its config field name, not by a dotted path. | Name each secret by its config field name, such as api_key, not by a dotted path. |
| `RNL-SECRET-REFERENCE-REQUIRED` | API key authentication must take its config field from secrets. | Take the config field of the API key from secrets, not from a plain config value. |
| `RNL-SECRET-WRITER-UNAVAILABLE` | The plan needs coordinated secret rotation, which the local secret backend cannot write. | Use a secret backend that can be written, or rotate the secrets by hand and run again. |

## serve

| Code | Meaning | Action |
| --- | --- | --- |
| `RNL-SERVE-AFTER-CYCLE` | The after links of a serve project loop: a pipeline would run after itself, directly or through others. | Break the loop: give one pipeline of the chain its own cadence and remove its after. |
| `RNL-SERVE-AFTER-DEPTH-EXCEEDED` | A chain of after links in a serve project is more than 3 pipelines long behind the pipeline with its own timer. | Shorten the chain: point a later pipeline's after at an earlier one, or give it its own cadence. |
| `RNL-SERVE-AFTER-UNKNOWN` | A pipeline of a serve project names in after a pipeline id the project does not list. | Name the id of another listed pipeline, or list that pipeline. |
| `RNL-SERVE-AUTH-DIGEST-MALFORMED` | A serve token digest (runnel serve or runnel-transform serve) is not sha256: and 64 lowercase hex digits, so the service refuses to start with exit code 2. | Create it with runnel serve-token-digest, the token on standard input, and give its output unchanged: no space, no newline. |
| `RNL-SERVE-AUTH-TOKEN-AND-DIGEST` | The current or the previous serve token is set as a token and as a digest, so runnel serve or runnel-transform serve refuses to start with exit code 2. | Set one variable per slot: the token, or its digest from runnel serve-token-digest. Unset the other. |
| `RNL-SERVE-AUTH-TOKEN-MALFORMED` | A serve token (runnel serve or runnel-transform serve) holds a space, newline, control byte or non-ASCII character, so no request could match it. | Use at least 32 bytes of printable ASCII with no space or newline: openssl rand -base64 32 with the newline removed by tr -d, stored without a trailing newline. |
| `RNL-SERVE-AUTH-TOKEN-TOO-SHORT` | A serve bearer token (runnel serve or runnel-transform serve, current or previous) is shorter than 32 bytes, so the service refuses to start with exit code 2. | Use at least 32 bytes of printable ASCII with no space or newline: openssl rand -base64 32 with the newline removed by tr -d, stored without a trailing newline. |
| `RNL-SERVE-BUDGET-GROUP-MISMATCH` | Two pipelines of a serve project share a budget_group but declare different api_budget limits. | Give every source of the group the same api_budget limits, or name another budget_group. |
| `RNL-SERVE-CADENCE-UNSUPPORTED` | A pipeline of a serve project has no interval_seconds and a schedule that does not fire at a constant interval. | Set interval_seconds, or a schedule with a constant period such as */15 * * * *. |
| `RNL-SERVE-CLASS-INVALID` | A serve project class has an invalid name or a max_concurrent_runs above the process's. | Name the class with lowercase letters, digits, - or _, and cap it at most at limits.max_concurrent_runs. |
| `RNL-SERVE-CLASS-UNKNOWN` | A pipeline of a serve project names a class the project does not declare. | Declare the class under classes, or leave class out for the default class. |
| `RNL-SERVE-LIMITS-INVALID` | Each run's share of the serve project's memory is below 8 times the batch and record sizes together. | Raise limits.memory_bytes, lower limits.max_concurrent_runs, or lower resources.batch_bytes and resources.record_bytes. |
| `RNL-SERVE-PIPELINE-DUPLICATE` | Two entries of a serve project name the same pipeline id. | List each pipeline once. |
| `RNL-SERVE-PIPELINE-PIN-MISMATCH` | A pipeline document's SHA-256 differs from the sha256 its serve project entry pins. | Update the entry's sha256 after editing the document, or restore the pinned document. |
| `RNL-SERVE-PROJECT-INVALID` | A serve project is not a mapping with api_version runnel/v1, kind serve, limits and pipelines, or holds another key. | Fix the field at the reported path; see schemas/runnel-serve.schema.json. |
| `RNL-SERVE-TRANSFORM-INVALID` | A serve entry with a stage names a Pipeline document that cannot be read or lacks that stage in its transform key, or runnel-transform validate refused it. | Fix the entry's pipeline and stage, or the diagnostics of runnel-transform validate that follow, which carry the entry's place in their path. |
| `RNL-SERVE-TRANSFORM-MISSING` | A serve project lists an entry with a transform stage, and runnel-transform was not found (RUNNEL_TRANSFORM_BIN, or beside runnel; not PATH). | Install Runnel Transform beside runnel, or set RUNNEL_TRANSFORM_BIN to its absolute path; runnel validate only warns, runnel serve refuses to start. |
| `RNL-SERVE-WEBHOOK-ACTIVE-RUNS` | runnel serve was started with a webhook stream and --max-active-runs above 1, so it did not start: another run would bind the listener's port. | Start the service with --max-active-runs 1, which is the default. |
| `RNL-SERVE-WEBHOOK-PORT-REQUIRED` | runnel serve was started with a webhook stream and no --webhook-port, or port 0, so it did not start: the port must stay the same across restarts. | Pass --webhook-port with a fixed port, and --webhook-bind only if the listener must not stay on loopback. |
| `RNL-SERVE-WEBHOOK-STOPPED` | The run holding the webhook listener of runnel serve could not start, or kept failing, so the service stopped instead of restarting it for ever. | Read the diagnostic code in the service log, fix the cause (the secret, the port or the bind address, the configuration), and start the service again. |

## sheets

| Code | Meaning | Action |
| --- | --- | --- |
| `RNL-SHEETS-DESTINATION-INVALID` | The Destination document of a Google Sheets destination is invalid. | Provide spreadsheet_id and valid optional settings in destination.config. |

## snowflake

| Code | Meaning | Action |
| --- | --- | --- |
| `RNL-SNOWFLAKE-CONFIG` | The Destination document of a Snowflake destination is invalid. | Fix the Destination document the message names; runnel destination describe snowflake lists the values this destination takes. |
| `RNL-SNOWFLAKE-DESTINATION-MISMATCH` | Snowflake destination output identity does not match the selected pipeline. | Use the destination the earlier runs of this pipeline wrote, or a new table prefix for this pipeline. |

## source

| Code | Meaning | Action |
| --- | --- | --- |
| `RNL-SOURCE-BUDGET-GROUP-INVALID` | budget_group is not a lowercase name of at most 64 bytes: a letter, then letters, digits, hyphens or underscores. | Write budget_group as a name such as example-api-main. |
| `RNL-SOURCE-BUDGET-GROUP-WITHOUT-BUDGET` | The source names a budget_group but its manifest declares no api_budget, so there is no window to share. | Remove budget_group, or use a manifest that declares an api_budget. |
| `RNL-SOURCE-CONFIG-INVALID` | A source-declared configuration validation failed. | Fix the config value the message names so that it satisfies the config_schema of the manifest. |
| `RNL-SOURCE-DEDUPLICATION-REQUIRED` | A source that can deliver a record again needs each selected stream written with a deduplicating mode keyed only on its record column. | Set write_mode to append_deduped for the stream, with the record column as its only primary key. |
| `RNL-SOURCE-HTTP` | A source HTTP request failed; the message gives its status, failure category, retry action and attempts. | Read the status, category and attempts in the message: fix the credentials on a 401 or 403, or run again later on a 429 or a 5xx. |
| `RNL-SOURCE-IDENTITY-INVALID` | source_identity must be 1 to 128 ASCII letters, digits, dots, hyphens, underscores, or single slashes, and never a reference to a secret. | Set source_identity to a non-secret operator label of 1 to 128 allowed characters, or omit it. |
| `RNL-SOURCE-PULL-ARGUMENT-INVALID` | source pull was given an argument that is not <id> or <id>@<version> with the version as x.y.z, so nothing was fetched. | Write the id from runnel source list, optionally followed by @ and a version such as 0.1.0. |
| `RNL-SOURCE-PULL-HASH-MISMATCH` | A file downloaded by source pull does not match the SHA-256 of the index, so no file of that version was written. | Retry, or use another mirror; a file that does not verify is never installed. |
| `RNL-SOURCE-PULL-HTTP-STATUS` | The server answered source pull with a status other than 200 for the index or a file of the version, so nothing was written. | Check the address in RUNNEL_SOURCES_URL, or that the version is published on the main branch, and retry. |
| `RNL-SOURCE-PULL-ID-UNKNOWN` | The index read by source pull has no manifest with the id asked for. | Run runnel source list to see the ids this release publishes. |
| `RNL-SOURCE-PULL-INDEX-INVALID` | The index downloaded by source pull is not usable: not JSON, a bad version, digest, date or file, or a version listed twice. | Use a mirror that serves the sources folder of the public repository, or leave RUNNEL_SOURCES_URL unset. |
| `RNL-SOURCE-PULL-MANIFEST-INVALID` | The manifest downloaded by source pull matches the index but does not load in this Runnel, so nothing was written and the bundle's manifest is unchanged. | Upgrade Runnel, or pull an older version of the id; the message names the code and location of the first finding. |
| `RNL-SOURCE-PULL-OFFLINE` | source pull could not reach the server, or was pointed at plain HTTP for a host that is not this machine, so nothing was written. | Check the network and retry, or set RUNNEL_SOURCES_URL to a mirror reachable over HTTPS. |
| `RNL-SOURCE-PULL-REPLACE-REQUIRED` | source pull would replace a file of the bundle that differs from the one pulled, and --replace was not given. | Run it again with --replace; stored cursors are kept. The message names both versions. |
| `RNL-SOURCE-PULL-RESPONSE-TOO-LARGE` | The index or a file answered to source pull is larger than the command reads (1 MiB and 4 MiB). | Use a mirror that serves the sources folder of the public repository. |
| `RNL-SOURCE-PULL-VERSION-UNKNOWN` | The index lists no such version of the manifest asked for, or no version at all. | Pick one of the versions the message lists, or run runnel source list. |
| `RNL-SOURCE-PULL-VERSION-UNSUPPORTED` | The version asked for needs a newer Runnel than this binary, or every version of the id does. | Upgrade Runnel, or pull a version whose min_runnel this binary meets. |
| `RNL-SOURCE-PULL-WRITE-FAILED` | source pull could not write the files of the version: a link or a file is in the way, the folder is not writable or the disk is full. | Remove what is in the way, or choose another --dir, and run it again. |
| `RNL-SOURCE-TYPE-UNSUPPORTED` | Selected source type is not registered in this build. | Choose a source type this build includes, or install a build that includes the one the pipeline names. |
| `RNL-SOURCE-VERSION-INVALID` | The version of the manifest must be a string. | Write the version of the manifest as a string, for example 1.0.0. |

## spend

| Code | Meaning | Action |
| --- | --- | --- |
| `ENR-SPEND-STORE-FAILED` | The store that records billed usage failed, so the run stopped. | Restore the destination control store and check its spend records before retrying. |

## stage

| Code | Meaning | Action |
| --- | --- | --- |
| `ENR-STAGE-REQUIRED` | The pipeline holds no enrich stage, so there is nothing for Runnel Enrich to run. | Add a stage under enrich, or run the pipeline with runnel or runnel-transform. |
| `RNL-STAGE-BELONGS-IN-ORIGIN` | A view Pipeline with a stage reads a Pipeline of the same bundle on the same store, so the stage has two places to be written. | Write the stage in the Pipeline it reads, under its transform or enrich key, and remove the view Pipeline. |
| `RNL-STAGE-DESTINATION-UNSUPPORTED` | A stage's Pipeline writes to a destination type a stage cannot be rebuilt for; stages support gcs and local. | Use a gcs or local destination for the Pipeline, or keep the companion as its own Pipeline. |
| `RNL-STAGE-ID-INVALID` | A stage id is not a valid document id or is a key of the tool's own block, or the tool's key is not a map from stage id to stage. | Use lower-case letters, digits and hyphens, starting with a letter, and not a tool's block key. |
| `RNL-STAGE-ID-TAKEN` | A stage id, or an output id <stage>--<table>, is already the id of a Pipeline, a stage or an output in the same bundle. | Rename one stage; a stage id also names its state. |
| `RNL-STAGE-INPUT-ELSEWHERE` | A stage input names a Pipeline outside the bundle, without the stream, or in another store or prefix; or the stage reads a view or files source. | Name a Pipeline of the same bundle that writes to this Pipeline's store and prefix, or an output <stage>--<table> of the bundle. |
| `RNL-STAGE-INPUT-INVALID` | A stage input is not a stream name with an optional pipeline and relation name, or names a stream the Pipeline does not select. | Name a stream listed under the Pipeline's streams, or another Pipeline's stream with pipeline. |
| `RNL-STAGE-INPUT-REQUIRED` | A stage names no input stream, and the Pipeline does not select exactly one for it to default to. | Add inputs (Runnel Transform) or input.stream (Runnel Enrich) to the stage. |
| `RNL-STAGE-INVALID` | A stage is not an object, or holds a key its tool does not define. | Write the stage as a map of the tool's keys; see the stage schema. |
| `RNL-STAGE-NOT-FOUND` | --stage names a stage the pipeline does not hold. | Name a stage the pipeline holds, or leave --stage out when it holds one; describe prints the stage ids. |
| `RNL-STAGE-OUTPUT-INVALID` | A stage's output block holds a key that is not placement or schema_drift, such as write_mode, or a value of the wrong type. | Keep prefix, table_prefix, raw_path, date_partitioning, events and schema_drift in a stage's output. |
| `RNL-STAGE-REQUIRED` | The Pipeline holds several stages for this tool and --stage names none. | Pass --stage with one of the stage ids. |

## state

| Code | Meaning | Action |
| --- | --- | --- |
| `RNL-STATE-IDENTITY-MISMATCH` | A stream's cursor meaning changed. The run went on from the stored value, or started the stream again, and removed nothing. A new source_identity refuses it. | The warning names the change. To cover the gap, run runnel repair plan or set a lookback. To read it again, run runnel state reset, or restore the setting. |
| `RNL-STATE-RESET-CONFIRMATION-REQUIRED` | state reset was not confirmed: --confirm-stream is missing or does not equal --stream-key, so nothing was reset. | Repeat the stream key in --confirm-stream, exactly as --stream-key has it. |
| `RNL-STATE-RESET-SCOPE-INVALID` | state reset was given an empty --pipeline or --stream-key, so it has no stream to reset. | Name the Pipeline document and the one stream to reset. |

## status

| Code | Meaning | Action |
| --- | --- | --- |
| `RNL-STATUS-LIMIT-INVALID` | status was given a --limit outside 1 to 100, or both --limit and --run-id, so it listed nothing. | Pass --limit as an integer from 1 to 100, and leave out --run-id when listing runs. |
| `RNL-STATUS-RUN-ID-INVALID` | status was given a --run-id that is not a UUID, so it looked nothing up. | Pass the run id as a UUID, as run prints it. |
| `RNL-STATUS-RUN-NOT-FOUND` | The destination holds no record of the run for this pipeline, so status exits 1. A run that found nothing new stores no record. | Check the run id and the Pipeline document; a run that reported idle leaves no record to find. |
| `RNL-STATUS-UNAVAILABLE` | status could not read the state of the run: the destination's control state could not be opened or read, or it is not valid. No detail is printed. | Check access to the destination and its credentials, then run status again. |

## storage

| Code | Meaning | Action |
| --- | --- | --- |
| `storage_failed` | The control or object store operation failed. | Check storage availability and permissions before retrying. |

## stream

| Code | Meaning | Action |
| --- | --- | --- |
| `ENR-STREAM-SCHEMA-MISSING` | An output table has no schema under enrich.<stage>.outputs.<table>.schema. | Declare the table's schema; `runnel-enrich describe` prints one to copy. |
| `ENR-STREAM-SCHEMA-PROPERTY-UNKNOWN` | A property of a table's schema is neither an input column nor a column an operation or the row produces. | Remove it, or fix the name; `runnel-enrich describe` lists the columns. |
| `ENR-STREAM-SCHEMA-UNKNOWN-TABLE` | A table schema is declared for a table that is not an output of the enrich stage. | Remove the schema or add the output under enrich.<stage>.outputs. |
| `ENR-STREAM-UNKNOWN` | The enrich stream is not one of the pipeline's streams. | Name a stream of the pipeline. |
| `RNL-STREAM-DESCRIPTOR-INVALID` | Each selected stream requires a non-empty name and optional string namespace. | Give each selected stream a non-empty name and, when it has one, a string namespace. |
| `RNL-STREAM-DUPLICATE` | Stream is selected more than once. | Select each stream once. |
| `RNL-STREAM-DYNAMIC-INSTANCE-MISSING` | A selected stream is not one the manifest generates now, and the manifest generates streams from a list: the instance it came from may have disappeared. | Check the list the manifest reads, then restore the instance or remove the stream from the Pipeline's streams. |
| `RNL-STREAM-LIMIT-EXCEEDED` | A pipeline may select at most 256 streams. | Select at most 256 streams, or split the pipeline into several pipelines. |
| `RNL-STREAM-SELECTION-REQUIRED` | Source execution could not resolve any streams to select. | Select at least one stream, and check that the source declares streams the pipeline can resolve. |
| `RNL-STREAM-UNDECLARED` | Selected stream is not declared in the manifest of the source. | Select a stream the manifest declares; runnel source describe <id> lists them. |

## sync

| Code | Meaning | Action |
| --- | --- | --- |
| `RNL-SYNC-DESTINATION-INCOMPATIBLE` | The selected source sync mode is incompatible with this destination operation. | Use a sync mode the destination supports for this operation, or choose another destination; runnel destination describe <id> lists the write modes. |
| `RNL-SYNC-MODE-INCOMPATIBLE` | Incremental mode requires a supported cursor in the source stream. | Declare a supported cursor in the source stream, or select full_refresh for it. |
| `RNL-SYNC-MODE-INVALID` | sync_mode must be full_refresh or incremental. | Set sync_mode to full_refresh or incremental. |

## table

| Code | Meaning | Action |
| --- | --- | --- |
| `ENR-TABLE-UNKNOWN` | describe names a table that is not an output of the enrich stage. | Use the name of an output table. |

## taxonomy

| Code | Meaning | Action |
| --- | --- | --- |
| `ENR-TAXONOMY-ALREADY-APPROVED` | A taxonomy that is already approved was given to approve: a version is approved once. | Edit a draft of the next version and approve that one. |
| `ENR-TAXONOMY-DRAFT` | A taxonomy file is a draft: Runnel Enrich classifies only with an approved taxonomy. | Approve the draft with runnel-enrich taxonomy approve. |
| `ENR-TAXONOMY-EDITED-WITHOUT-VERSION` | The labels of a taxonomy version differ from the label set it was first locked with. | Raise the taxonomy version instead of editing the labels in place, or restore the locked labels. |
| `ENR-TAXONOMY-FILE-UNREADABLE` | A taxonomy file cannot be read. | Fix the path, or check that the file is in the configuration repository. |
| `ENR-TAXONOMY-NAME-MISMATCH` | The approved taxonomy file in the configuration repository has another name than the draft. | Approve into the file of the same taxonomy, or pass the right --out. |
| `ENR-TAXONOMY-NOT-APPROVED-YET` | A smart classification names a taxonomy file that does not exist yet, so its column stays null until one is approved. | Run runnel-enrich taxonomy propose, review the draft and approve it. |
| `ENR-TAXONOMY-OPERATION-UNKNOWN` | The pipeline has no single smart classification the command could act on. | Pass --operation with the name of a classification whose taxonomy is a file. |
| `ENR-TAXONOMY-PROPOSE-FAILED` | The model could not propose a taxonomy, or its answer held no usable label. | Read the detail, check the model settings and run propose again: nothing was written. |
| `ENR-TAXONOMY-SAMPLE-EMPTY` | There is no text to sample for a proposal. | Run the pipeline so its results are cached, or classify an input column. |
| `ENR-TAXONOMY-VERSION-NOT-NEWER` | The approved taxonomy file already holds this version or a newer one. | Propose and approve the next version instead of overwriting one. |
| `ENR-TAXONOMY-WRITE-FAILED` | A taxonomy or backfill file could not be written. | Check the path and its permissions. |

## template

| Code | Meaning | Action |
| --- | --- | --- |
| `RNL-TEMPLATE-UNSUPPORTED` | A template uses a name, function, filter, test, method or statement outside the engine's supported set, or reads config without naming a key. | Rewrite the template with the forms in docs/compatibility/template-engine-supported-set.md. |

## token

| Code | Meaning | Action |
| --- | --- | --- |
| `ENR-TOKEN-LEDGER-INVALID` | A RUNNEL_TOKEN_* variable holds a value Runnel Enrich cannot read. | Set RUNNEL_TOKEN_LIMIT to a positive integer, RUNNEL_TOKEN_LIMIT_PERIOD to day or month, and RUNNEL_TOKEN_LEDGER to an absolute directory or a gs:// location. |
| `ENR-TOKEN-LEDGER-REQUIRED` | RUNNEL_TOKEN_LIMIT is set but RUNNEL_TOKEN_LEDGER is not, so the installation total has nowhere to live. | Set RUNNEL_TOKEN_LEDGER to an absolute directory or a gs:// location. |
| `ENR-TOKEN-LEDGER-UNREACHABLE` | RUNNEL_TOKEN_LIMIT is set and the token ledger cannot be read or written, so no model call was made. | Restore access to the ledger named by RUNNEL_TOKEN_LEDGER and run again. |
| `ENR-TOKEN-LIMIT-REACHED` | The next model call would pass the stage total (budget.max_tokens) or the installation total (RUNNEL_TOKEN_LIMIT), so no call was made. | Raise the named key or wait for the period to end; the window is published when it completes and paid results are reused from the cache. |
| `ENR-TOKEN-LIMIT-REQUIRED` | The stage sets no budget.max_tokens, so nothing bounds what it may spend. | Set enrich.<stage>.budget.max_tokens, and an optional enrich.<stage>.budget.period (day or month). |

## transform

| Code | Meaning | Action |
| --- | --- | --- |
| `RNL-TRANSFORM-CANCELLED` | A transform query was cancelled before any output committed. | Retry the run once the cancellation reason (such as shutdown) clears. |
| `RNL-TRANSFORM-DEADLINE-EXCEEDED` | The run deadline left too little time for the next output table, so the run stopped without committing it. | Raise the run deadline. Outputs already committed stay committed, and the next run reads the same window and skips them. |
| `RNL-TRANSFORM-ENGINE-FAILED` | The SQL engine failed for a reason that is not the SQL or the input, so no output was written. | Retry the run; if it repeats, report the code with the pipeline document. |
| `RNL-TRANSFORM-FIELD-ID-INVALID` | A destination table field has no Iceberg field ID, a non-positive or duplicate one, or one in the runnel reserved range. | Give every destination field a unique positive field ID below the runnel reserved range. |
| `RNL-TRANSFORM-INPUT-INVALID` | The SQL reads a relation that is not an input stream, or the transform request or its input batches are malformed. | Read only the pipeline's streams, by stream name, and give each stream one schema. |
| `RNL-TRANSFORM-INPUT-NAME-INVALID` | A stream name is not a lower-case identifier, so a transform cannot read it as a relation. | Rename the stream to letters, digits and underscores, starting with a letter or underscore. |
| `RNL-TRANSFORM-INPUT-NAME-TAKEN` | Two inputs of a Runnel Transform stage would be read under one relation name, so the SQL could not tell them apart. | Give the second input `as: <name>` or read only one of the streams. |
| `RNL-TRANSFORM-INPUT-SCHEMA-UNDECLARED` | runnel-transform validate warning: the input columns are not declared offline, so the SQL was checked for syntax and input names only. | Declare columns on the files stream, or the input complete (properties, additionalProperties: false) in the destination; a runnel-view input cannot be planned. |
| `RNL-TRANSFORM-INVALID` | A transform stage has no outputs mapping, names no output or more than 16, or an output holds an unknown field. | Give the stage outputs: a mapping of 1 to 16 output tables, each with a sql, a primary_key, a schema and an optional order_by field. |
| `RNL-TRANSFORM-LIMIT-EXCEEDED` | The transform input or one output query exceeded its row or memory limit, so it stopped without output. | Reduce the input rows or simplify the SQL. |
| `RNL-TRANSFORM-NON-FINITE-NUMBER` | An output column holds NaN or an infinity, which the destination cannot store; the row would silently lose the value, so the run stopped before any commit. | Make the SQL give a finite number or NULL, for example CASE WHEN isnan(x) THEN NULL ELSE x END. |
| `RNL-TRANSFORM-NOT-IN-RUNNEL` | A runnel command found a transform stage on a view or files source, which Runnel does not run: runnel-transform run --stage runs it. | Run the stage with runnel-transform run --stage, after runnel run has committed the origin pipeline it reads. |
| `RNL-TRANSFORM-ORDER-INVALID` | An output's order_by is not one column that its stream schema declares as an integer or a date-time string. | Name one column of the output that its stream schema types as integer, or as string with format date-time, or remove order_by. |
| `RNL-TRANSFORM-ORDER-NOT-IN-OUTPUT` | order_by names a column that the output's SQL result does not have. | Select the order_by column in the output's SQL, or change order_by. |
| `RNL-TRANSFORM-ORDER-TYPE-INVALID` | order_by names an output column whose SQL type is neither an integer nor a timestamp. | Cast the order_by column in the output's SQL to an integer or a timestamp. |
| `RNL-TRANSFORM-OUTPUT-NAME-INVALID` | An output table name is not a lower-case identifier of at most 64 bytes. | Rename the output table to letters, digits and underscores, starting with a letter or underscore. |
| `RNL-TRANSFORM-OUTPUT-PIPELINE-IN-USE` | The pipeline ID of an output run, pipeline--table, is used by another pipeline or marked by another transform, so the run stopped before any commit. | Rename the pipeline or the output table so the joined ID is unique in the control store. |
| `RNL-TRANSFORM-OUTPUT-PIPELINE-INVALID` | The pipeline ID joined with an output table name, as pipeline--table, is not a valid pipeline ID: too long, or a character it does not allow. | Shorten the pipeline ID or the output table name, and use letters, digits, hyphens and underscores. |
| `RNL-TRANSFORM-OUTPUT-RAW-FOLDER-OWNED` | The raw folder of an output belongs to another pipeline, so its run stopped before writing. A new pipeline ID gives the output a new ID. | Set a raw_path of its own in the pipeline's output block, or keep the old pipeline ID. |
| `RNL-TRANSFORM-PRIMARY-KEY-INVALID` | A primary key column is not a distinct name of at most 64 bytes, or is not a property of the output's declared stream schema. | Name distinct columns that the output's stream schema declares. |
| `RNL-TRANSFORM-PRIMARY-KEY-NOT-IN-OUTPUT` | A primary key column is not a column of the output's SQL result. | Select every primary_key column in the output's SQL, under the same name. |
| `RNL-TRANSFORM-PRIMARY-KEY-NULL` | An output has a NULL, or no column, for a primary key column, so a retry could not deduplicate its rows; the run stops before any output commits. | Make the SQL give every row a value for each primary key column of the output, for example with COALESCE or a WHERE filter. |
| `RNL-TRANSFORM-PRIMARY-KEY-REQUIRED` | An output names no primary key, or an empty one, so a retry cannot deduplicate it. | Name the output's primary key in primary_key: a non-empty list of its columns. |
| `RNL-TRANSFORM-RESERVED-COLUMN` | A transform output or destination table uses a reserved _runnel_ control column name, which the writer adds itself. | Rename the column; only the known _runnel_file_* and _runnel_enrich_* columns may pass through. |
| `RNL-TRANSFORM-SCHEMA-MISMATCH` | A transform output does not match its destination table: a column is missing, extra, of another type, or null where the table requires a value. | Make the SQL output match the destination table schema, or change the schema. |
| `RNL-TRANSFORM-SQL-INVALID` | The output SQL does not parse, plan or run as one SELECT over the input streams. | Fix the SQL file of the output named in the path. |
| `RNL-TRANSFORM-SQL-PATH-INVALID` | An output sql path is not a relative path to a .sql file without .. segments, backslashes or control characters. | Point sql at a relative .sql file inside the pipeline's directory. |
| `RNL-TRANSFORM-SQL-PLAN` | The SQL of an output parses but does not plan over the input columns: an unknown column or function, or a type error. | Fix the SQL file of the output named in the path; the detail line has the engine's message. |
| `RNL-TRANSFORM-SQL-SYNTAX` | The SQL of an output does not parse as one SELECT statement. | Fix the SQL file of the output named in the path; the detail line has the parser's message. |
| `RNL-TRANSFORM-SQL-UNREADABLE` | The SQL file of an output is missing, is not a regular text file, or is larger than 1 MiB. | Put the SQL file at the path the output names, relative to the Pipeline document. |
| `RNL-TRANSFORM-STAGE-REQUIRED` | runnel-transform run was given a pipeline without a transform stage, so it has nothing to run. | Run the pipeline with runnel run, or add a transform stage. |
| `RNL-TRANSFORM-STAGE-TIMEOUT` | A transform query ran longer than the time the run's lease leaves it, so the stage stopped before any output committed. | Read fewer origin rows per run, or simplify the SQL, so every query ends well inside the lease. |
| `RNL-TRANSFORM-TARGET-MISSING` | An output table has no destination table schema to check its rows against. | Declare the destination table schema for every output table. |
| `RNL-TRANSFORM-WORKER-UNAVAILABLE` | The run clock or cancellation signal has no worker view, so output runs could not share its deadline or its cancellation. | Report the runtime to its owner. The transform is refused before any commit, so nothing was written. |

## type

| Code | Meaning | Action |
| --- | --- | --- |
| `RNL-TYPE-NOT-COMPILED` | A document selects a source or destination type that this build leaves out, so it is refused. | Rebuild with the Cargo feature the message names, or select another type. A type that is not available in this release has no such feature. |

## unknown

| Code | Meaning | Action |
| --- | --- | --- |
| `ENR-UNKNOWN-KEY` | A document holds a key it does not define. | Remove the key or fix its spelling. |

## value

| Code | Meaning | Action |
| --- | --- | --- |
| `RNL-VALUE-INVALID` | A value of a Pipeline breaks a rule of the manifest's config_schema; the message names the rule and its bound. | Give the value the rule allows, at the pointer the diagnostic names. |
| `RNL-VALUE-NOT-SECRET` | A Pipeline gives a reference under secrets for a value the manifest does not mark secret: true. | Write the value under config. |
| `RNL-VALUE-REQUIRED` | A Pipeline lacks a value the manifest's config_schema requires. | Add the value under config, or under secrets when the manifest marks it secret: true. |
| `RNL-VALUE-UNKNOWN` | A Pipeline holds a value that the manifest's config_schema does not declare. | Remove the value, or correct its name to one the manifest declares. |

## view

| Code | Meaning | Action |
| --- | --- | --- |
| `RNL-VIEW-FIELD-UNKNOWN` | The document of a view source has a field that the type does not accept. | Remove the field at the reported path; a runnel-view document takes only kind, origin and streams. |
| `RNL-VIEW-ORIGIN-INVALID` | The runnel-view origin pipeline, location (bucket or path) or format is missing or invalid. | Set origin to an object with a valid pipeline_id, exactly one of bucket and path, and a format of avro, parquet, csv, orc, or jsonl. |
| `RNL-VIEW-SOURCE-INVALID` | The source document is not a runnel-view document. | Set kind to runnel-view at the top level of the source document. |
| `RNL-VIEW-STREAM-DUPLICATE` | A runnel-view source selects the same origin stream twice. | Name each origin stream once in the streams list. |
| `RNL-VIEW-STREAM-INVALID` | A runnel-view stream entry is not an object with a valid name. | Give each streams entry an object whose only field is a name of 1 to 512 characters, with no control characters. |
| `RNL-VIEW-STREAMS-INVALID` | A runnel-view source selects no streams or more than 256 streams. | List between 1 and 256 origin streams in the streams field. |

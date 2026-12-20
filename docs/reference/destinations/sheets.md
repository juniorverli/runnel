# Google Sheets destination

## At a glance

| Fact | sheets |
|---|---|
| Evidence | Stand-ins only. Not run against the live service. |
| Stability | Experimental |
| Cargo feature | `sheets` |
| Full refresh write modes | `append`, `overwrite` |
| Incremental write modes | `append` (needs a `control` location) |
| Deduplication | No. There is no deduplicating write mode. |
| Formats | none |
| How a commit becomes visible | Request. An overwrite is one `spreadsheets.batchUpdate` for all selected streams. An append is one request per tab, so a run over several tabs is not atomic. Without a `control` location there is no commit pointer or cursor. |
| Schema drift | No. The destination keeps no typed columns to change. |
| `runnel repair` | No. `runnel repair` is refused with `RNL-REPAIR-DESTINATION-UNSUPPORTED`. |
| Quality-check results stored | No. Checks run, and a result is not stored. |
| Operations | `status` and `state reset`: only with a `control` location. `gc`: no. `repartition`: no. |
| Required settings | `spreadsheet_id` |
| Against a live service | Tested against a recording transport. Not run against the live service. |


> [!NOTE]
> **Experimental.** The Google Sheets destination is experimental in this release candidate: implemented and tested against stand-ins, not yet proven against the live service in this project's tests; behaviour and settings may change before 0.1.0.
>
> This destination was written against the published Google Sheets API v4 reference. Its tests use a recording transport, and it has not been run against the live service. In particular, nothing here has measured how large a single `spreadsheets.batchUpdate` or `values:append` request the service accepts, so the request bounds below are this project's own choice and untested against it.

The `sheets` destination (`runnel-sheets`, Cargo feature `sheets`) writes each selected stream to one tab of one spreadsheet. A row holds the declared schema properties, then `_runnel_record_json` and the control columns of the [output contract](../output-contract.md).

## Configuration

| Field | Required | Description |
| --- | --- | --- |
| `spreadsheet_id` | Yes | The ID of the target spreadsheet. |
| `sheet_prefix` | No | Text placed before each tab name. |
| `api_root` | No | Another root for the Sheets API (HTTPS, or loopback for tests). |
| `access_token_secret` | No | A secret reference to an OAuth bearer token. Without it, Application Default Credentials are used. |
| `control` | For an incremental stream | The [control location](#incremental-streams-and-the-control-location): the store that keeps the commit pointer, the cursor and the receipts. A block with `type` (`gcs`, `s3`, `azure_blob` or `local`), the namespace of that type (`bucket`, `container` or `path`), an optional `prefix`, and the settings that type needs to open its store (`region`, `endpoint`, `account`, `auth`, `client_id`, `allow_insecure_loopback`). |
| `control_secret` | No | A secret reference for the control location, for a type whose store needs a credential. |
| `write_mode` | No | `append` (default) or `overwrite`. An incremental stream takes `append` only. |

## Sync modes

`full_refresh` runs as it always did: with no `control` setting, a run keeps no cursor, lease or pointer.

`incremental` is accepted when the document declares a `control` location and `write_mode: append`. A spreadsheet has no conditional write that could fence a cursor, and no write that could tie a cursor to the rows it covers, so the cursor is kept elsewhere (the next section). Without `control`, `runnel validate` refuses an `incremental` selection with `RNL-SYNC-DESTINATION-INCOMPATIBLE`, and the message names the `/control` setting that is missing. With `write_mode: overwrite`, an incremental selection is refused too, because replacing the tab would drop the rows of the earlier runs.

## Incremental streams and the control location

The control location is an object store or a directory of another destination type: `gcs`, `s3`, `azure_blob` or `local`, the types whose store has a conditional write. It holds what a run needs to read from where the last one stopped and to keep two runs of one pipeline apart:

- the commit pointer, which carries the committed cursor of every incremental stream;
- the run lease, which only one run of the pipeline holds at a time and which a competing run finds held (the run ends with `pipeline_active`);
- one receipt for each attempt of a run, named for this destination, which tells a later reader what the run wrote.

```yaml
api_version: runnel/v1
kind: pipeline
id: orders-sheet
source:
  manifest: orders-api
destination:
  manifest: sheets
  config:
    spreadsheet_id: 1AbCdEfGhIjKlMnOpQrStUvWxYz
    control:
      type: gcs
      bucket: acme-runnel-control
      prefix: sheets/orders
streams:
  - name: orders
    sync_mode: incremental
output:
  write_mode: append
```

The write of the rows has the time the lease leaves, and no more: before each request the run checks its cancellation and the time left, sends no further request once the run is cancelled or that time is spent, and cuts the timeout of each request to the time left. A spent budget ends the run with `destination_write_failed`, and a cancel ends it as cancelled. The rows already sent stay in the tabs and the cursor stays where it was, so a retry appends them again.

The rows a run holds until it writes them count against the run's memory budget: the run reserves twice the response bytes it may read (`limits.max_total_bytes`, 64 MiB by default) for them, and at most half the run budget, the same share the file writers take. That is an estimate and not a measurement of process memory. A run whose budget cannot hold the reservation and the share kept free for the reader stops before it reads anything; raise `--memory-limit-bytes` or lower `limits.max_total_bytes`.

The tabs are written first and the pointer second. The pointer carries the cursor and the receipt in one conditional write, so a cursor never moves without the receipt, and never for a run that did not finish its tabs. The cost of that order is the one an append to a spreadsheet already had: the delivery is at-least-once, and the next section says what that means for a retry.

A run that finds a cursor reads the source from it. A run with no new records moves no cursor. A cursor written for another cursor field or kind is refused with `cursor_identity_mismatch`, because reading with it would skip or repeat a range.

## Control column values

The destination keeps no state of a stream, so the control values come from the run. `_runnel_generation_id` is the start instant of the run in Unix milliseconds (high bits) joined to 20 bits of a digest of the pipeline and run identifiers (low bits): every row of a run has one generation, and a later run has a greater one on a clock that does not step back. `_runnel_extracted_at` is the reading of the run's clock when the run starts. `_runnel_loaded_at` is the reading when the load begins, after the destination is configured and before the first record is encoded, and never earlier than `_runnel_extracted_at`. The position of a row in the extraction seeds `_runnel_raw_id`. A retry of a run is a new load: it writes the same record IDs, and a new generation and load timestamp. Timestamps in cells have millisecond precision. The rule is in the [output contract](../output-contract.md#destinations-without-a-commit-pointer).

## Schema drift

Google Sheets has no typed columns, so it declares no `schema_drift` values, and `runnel validate` refuses a policy key. See [Schema drift](../schema-drift.md#destinations-that-cannot).


## Tab names

The tab of a stream is `sheet_prefix`, then the stream's namespace and a dot when the stream has a namespace, then the stream name. The streams `sales.orders` and `audit.orders` are written to the tabs `sales.orders` and `audit.orders`. The service compares tab titles without regard to case, and so does Runnel: when two selected streams resolve to the same tab, the run fails with `destination_target_collision` before any request is sent.

## Overwrite

An overwrite with a stream that has no rows is refused with `empty_overwrite_rejected` before any request is sent, so an empty answer never replaces a populated tab. This cannot be turned off.

Otherwise the run reads the list of tabs and then sends one `spreadsheets.batchUpdate` request for all selected streams. For each tab the request creates the tab when it is absent, grows its grid when the new rows need more cells, and sends one `updateCells` request whose range is the whole tab. The service clears every cell of that range that the new rows do not cover, so no value of the previous result outlives the replacement. The Sheets API reference describes a `spreadsheets.batchUpdate` call with an invalid request as applying none of its requests. This project has not run an overwrite against the live service, so that behaviour is not tested here. Only cell values are replaced; cell formatting is left as it was.

## Append

A tab receives appended rows only after its layout is known:

- When the tab is absent, one `spreadsheets.batchUpdate` request creates it with the header row and the first rows.
- When the tab exists and holds no value, the header row and the first rows are written the same way.
- When the tab exists, its first row must equal the expected header, name by name and in the same order. Then the rows are appended with `values:append`. Any other first row fails the run with `destination_layout_mismatch`, and nothing is written to that tab.

The rows go out in requests of at most 1000 rows and about 2 MiB of row text (a row over that size is sent alone); the rest of a tab's rows follow the first request through `values:append`, in order. A request that fails part-way leaves the earlier requests' rows in the tab. Overwrite is the exception and stays one request.

Appending is at-least-once. Each tab is appended by its own requests, so a run over several tabs is not atomic, and a run that is retried after a failure appends again the rows that an earlier attempt already appended. Each row carries its record ID in `_runnel_raw_id`. The ID is derived from the pipeline, the run, the stream and the position of the row in the stream, so a retry of the same run writes the same IDs for the same rows and a reader of the tab can drop the repeats. A new run has new IDs.

With a `control` location, a run that wrote its tabs and then failed to write the pointer leaves the rows in the tabs and the cursor where it was. A retry of that run (the same run identifier) reads the same range and appends the same rows a second time, under the same record IDs. A run that ends failed (the service refused a write) is final: the cursor stays, and the next run is a new run that appends the same range under new record IDs, because the record ID is scoped to the run. The control location bounds the repeat to the run that did not finish; it does not remove it.

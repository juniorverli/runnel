# Google Sheets source

## At a glance

| Fact | sheets |
|---|---|
| Status | Experimental. |
| Cargo feature | `sheets` |
| Sync modes | `full_refresh` only. A tab has no cursor, so `incremental` is refused. |
| Change capture | No. |
| What a stream is | One tab of one spreadsheet. The source is read-only. |
| Required settings | `spreadsheet` (the ID or the URL). |
| Against a real server | Tested against a recording transport. Not run against the live service. |


Runnel's Google Sheets source family, in `runnel-sheets` (`sources/sheets`) behind the `sheets` feature. It follows
Airbyte's Google Sheets connector where Runnel's contract allows:
[Airbyte Google Sheets source](https://docs.airbyte.com/integrations/sources/google-sheets).

Followed:

- One spreadsheet per connection, given as its ID or its URL. Each tab is one stream.
- Full refresh only. A tab has no cursor, so `incremental` is refused.
- Every value is a string. A short row yields null for its missing cells.
- Access is read-only (`spreadsheets.readonly`), for a machine user: the process's Application
  Default Credentials, which on Google Cloud is the attached service account, with no key in the
  connection. The spreadsheet must be shared with that account, as Viewer.
- Rate limits and transient failures: 429 and 5xx responses retry up to five attempts, honoring
  `Retry-After` and otherwise backing off 1, 2, 4 and 8 seconds.

Deliberate differences:

- Compilation is offline, so the source document declares each tab's columns instead of
  discovering them. The first row of a tab must name exactly those columns, or the run fails before
  any data is read. Airbyte's renaming of duplicate headers does not apply.
- Airbyte's batch size counts rows it processes at once. Here `batch_size` is the rows read per
  request, 1 to 10000, default 1000.
- Named ranges, cell ranges other than whole tabs, and non-grid sheets are not supported.

Authentication is shared, not copied. The BigQuery and Sheets adapters both use
`GoogleAdcTokenProvider`, which takes the OAuth scopes as a parameter. Cloud Storage still builds
its own client credentials and does not use this provider yet.

Live proof is pending. It needs the Sheets API enabled in the project, Application Default
Credentials that carry the `spreadsheets.readonly` scope, and a test spreadsheet shared with that
account.

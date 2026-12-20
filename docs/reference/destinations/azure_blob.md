# Azure Blob Storage destination

## At a glance

| Fact | azure_blob |
|---|---|
| Evidence | Emulator-tested. Never run against the Azure service. |
| Stability | Stable |
| Cargo feature | `azure` |
| Full refresh write modes | `append`, `overwrite`, `overwrite_deduped` |
| Incremental write modes | `append`, `append_deduped` |
| Deduplication | Yes. Same as `gcs`: by the primary key, in the Runnel process. |
| Formats | `avro`, `parquet`, `jsonl` |
| How a commit becomes visible | Pointer. A compare-and-set of the commit pointer sends the blob ETag in `If-Match`; a create uses `If-None-Match: *`. |
| Schema drift | typed columns: yes; additive: `apply`, `refuse`; removal: `keep`, `refuse`; widening: `refuse`, `apply`. See [schema drift](../schema-drift.md). |
| `runnel repair` | Yes, through the commit pointer. `--dedup` values: `replace`, `skip_existing`, `when_changed`. Proven end to end in the `repair-emulators` job of the Gate, against the floci-az emulator; not run against Azure Blob Storage. See [repair](../repair.md#evidence-per-destination). |
| Quality-check results stored | Yes. Results are stored with the commit. |
| Operations | `status`: yes. `state reset`: yes. `gc` (`runnel-ops gc`): no. `repartition` (`runnel-ops repartition`): no. |
| Required settings | `container`, `format`, `account` |
| Against a live service | Tested against the floci-az emulator. Not run against Microsoft Azure. |


`type: azure_blob` stages a run's objects in an Azure Blob Storage container and commits them
through the same staged protocol as the Cloud Storage destination. Its safety rests on the Blob
service's conditional writes (`If-Match`, `If-None-Match`), mapped onto the commit protocol as
described in [delivery guarantees](../delivery-guarantees.md#azure-blob-storage-destination).

**Not verified against Microsoft's service.** The client is written from the Blob service REST
API documentation and was tested only against the floci-az emulator. The emulator ignores a
condition on Put Block List, so a block upload over an existing blob is not refused there. Treat
this destination as unproven until it runs against a real storage account.

## Build

The destination exists only in a build with the `azure` feature:

```sh
cargo build --locked -p runnel --features azure
```

The feature turns on `http` (the client runs on the workspace HTTP stack, with rustls) and the
object run path of the runtime. It adds no Azure SDK and no C library. In a build without the
feature, a destination of this type fails validation with `RNL-TYPE-NOT-COMPILED`.

## Document

```json
{
  "api_version": "runnel/v1",
  "kind": "destination",
  "id": "blob-store",
  "type": "azure_blob",
  "account": "examplestorage",
  "container": "runnel-data",
  "auth": "workload_identity"
}
```

| Field | Required | Meaning |
|---|---|---|
| `account` | yes | Storage account name: 3 to 24 lowercase letters or digits. |
| `container` | yes | Container name: 3 to 63 lowercase letters, digits or hyphens, starting and ending with a letter or digit, with no double hyphen. It is the destination's namespace. |
| `auth` | no | `shared_key` (default), `sas`, `workload_identity` or `managed_identity`. |
| `secret` | for `shared_key` and `sas` | A secret reference that holds the account key (`shared_key`) or the shared access signature (`sas`). Refused for the other two kinds. |
| `client_id` | no | Client ID of a user-assigned managed identity. Accepted only with `managed_identity`. |
| `endpoint` | no | A custom endpoint origin. Without it, requests go to `https://<account>.blob.core.windows.net`. |
| `allow_insecure_loopback` | no | `false` when absent. `true` allows a plain `http` endpoint on a loopback address, for a local emulator. |

Fields that name a Cloud Storage bucket or a raw path (`bucket`, `raw_path`) are not accepted.
`table: iceberg` and the `iceberg` block are (see [Iceberg tables](#iceberg-tables)). Pipeline-level fields (`prefix`,
`write_mode`, `schema` and the others the destination schema lists) keep their usual meaning.

## Iceberg tables

Experimental. `table: iceberg` publishes an Iceberg snapshot of the committed view through a `rest` catalog after
the commit, in a build with `azure` and `iceberg-rest` (or `iceberg`). The table lives in the destination's own
container, at an `abfss://CONTAINER@ACCOUNT.dfs.core.windows.net/PATH` location that Runnel forms from `container` and
`account`; `iceberg.table_location`, when given, starts with that authority. A table in another container, account or
store is refused before the run writes a data file, and a `biglake` catalog is refused. The format is `parquet`. Delivery
stays at-least-once. No storage account and no emulator has run it. A storage account of a sovereign cloud, or a custom
`endpoint`, does not change the `abfss://` authority, which always ends in `dfs.core.windows.net`: unverified. The full
reference is the [Iceberg destination](../../compatibility/iceberg-destination.md) page.

## Authorization

- **`shared_key`**: the secret holds the account key, in base64. Each request carries a Shared Key
  signature (HMAC-SHA256 over the canonicalized headers and resource) and the `2023-11-03` service
  version.
- **`sas`**: the secret holds the shared access signature query. The signature must grant create,
  write, delete, read and list on the container, because the commit protocol uses each of them.
- **`workload_identity`**: Microsoft Entra ID through a federated token file, as the Kubernetes
  workload identity webhook provides it. The client reads `AZURE_FEDERATED_TOKEN_FILE`,
  `AZURE_CLIENT_ID` and `AZURE_TENANT_ID`, and `AZURE_AUTHORITY_HOST` when it is set. It exchanges
  the file's token for a storage token and renews it five minutes before it expires.
- **`managed_identity`**: Microsoft Entra ID through the instance metadata service at
  `169.254.169.254`, which answers over plain HTTP on a link-local address. That address is fixed in
  the client. It is the only plain-HTTP request the destination makes without `allow_insecure_loopback`.

The storage token is requested for `https://storage.azure.com/`. A run or a check resolves its
secret reference once; a missing or unreadable secret fails with the diagnostic code of the secret
resolution, as the other destinations do.

## Endpoints

- The default is `https://<account>.blob.core.windows.net`, with the account in the host name.
- A custom `endpoint` must be an `https` origin. Plain `http` is refused unless the host is a
  loopback address and `allow_insecure_loopback` is `true`. A custom endpoint uses path-style
  addressing: `<endpoint>/<account>/<container>/...`.
- Requests pass the same egress policy as the other HTTP-backed adapters.

## Objects and the run record

A store failure that names no cause can be an ETag Runnel cannot read as a generation: the service
sent none, a weak one (`W/`), or one of another form. Runnel does not guess the blob's identity, so
the run stops with a store failure. The client logs `runnel_store_etag_unreadable` at `ERROR`, with
the operation, the blob name, and the reason (`missing`, `weak`, or `unknown form`). The blob's
contents are not implicated; check the account's responses and any proxy that rewrites headers.

Objects are written under the destination's pipeline prefix. The control records of the commit
protocol lie under the prefix's hidden root, `<prefix>/_runnel/`, in the same container.

A run that succeeds prints its run record and each committed output as URIs of the form
`azure-blob://<container>/<prefix>/...`. The URI carries the container but not the account. The
URI contract of the destination passes only the container, so two destinations in different
accounts that share a container and a prefix print the same object URI. Read the account from the
`destination` block of the Pipeline, not from the URI.

## Empty overwrite

`reject_empty_overwrite` is a boolean setting of the destination. The default is `true`. With the write mode `overwrite` or `overwrite_deduped`, a run in which a full-refresh stream returns no rows is refused: the run fails with `empty_overwrite_rejected`, nothing of it is published, and the data of the previous run stays. The append modes are unchanged. Set it to `false` for full-refresh streams that are sometimes empty, knowing that an empty stream then replaces the previous data with nothing.

## Schema drift

Files carry the type of the schema they were written under. The destination supports `additive: apply | refuse`, `removal: keep | refuse` and `widening: refuse | apply`. After a change the view holds files of two schemas, so a reader matches columns by name. See [Schema drift](../schema-drift.md). Tested against an emulator only.


## Not available for this destination

The Cloud Storage destination's other features do not work for `azure_blob` in this release:

- **Iceberg** (`table: iceberg`): no snapshot is published after a run.
- **Domain events** (`output.events`): not published. The `events` feature requires `gcs`.
- **Raw file landing** (`layout: flat_parts`, `raw_path`): not available. The destination accepts
  no files. `layout` and `empty_part` are Cloud Storage fields and are not accepted here.
- **`runnel status`, `runnel state` and `runnel serve`**: they read run records from a GCS bucket
  only. They do not read Azure Blob Storage records.
- **Collection** (`runnel-ops gc`): it handles the `gcs` destination only. It does not collect
  `azure_blob` objects.
- **The destination check**: it writes one uncommitted block to a probe blob named
  `runnel-write-probe` and passes only on `201 Created`. An uncommitted block creates no blob, and
  the service discards it on its own schedule. That the probe proves write permission is not
  verified against the service.

## Leftover staged parts

A run that stops after it uploaded its parts and before the pointer names them (a killed process, a lost lease) leaves those parts under `[<prefix>/]_runnel/staging/<pipeline>/<run>/<attempt>/`. No reader sees them, because no commit references them, but they take space and nothing collects them: `runnel-ops gc` does not handle `azure_blob`.

Do not put an age-based lifecycle management rule on `_runnel/staging/`. Committed views and history reference the staged blobs in place, so such a rule deletes data that is live. Blocks that were uploaded and never committed into a blob need no rule: the service discards them on its own schedule. Committed staged blobs are removed by hand: list `_runnel/staging/<pipeline>/`, keep every blob that a committed view or the history of the pipeline names, and delete the attempts that nothing names once their run is no longer active (`runnel status`). Until `gc` covers `azure_blob`, that is the whole of the cleanup.

## Tests

- **Unit tests** (`providers/azure/blob-client/tests/unit/`, `providers/azure/blob/tests/unit/`)
  cover Shared Key signing, the ETag-to-generation mapping, error mapping, the XML of the list and
  block-list calls, endpoints, credentials and the destination's configuration. They run with a
  scripted HTTP fake, with no network.
- **Emulator tests** (`providers/azure/blob-client/tests/emulator_blob.rs`) are `#[ignore]`d.
  They run only when the environment names an emulator:
  - `RUNNEL_TEST_FLOCI_AZ`: the emulator's base URL, for example `http://127.0.0.1:4577`.
  - `RUNNEL_TEST_FLOCI_AZ_KEY`: the account key of the emulator's `devacct` account, in base64.
  - `RUNNEL_TEST_FLOCI_AZ_CONTAINER`: an existing container, `runnel-conformance` by default.

  Run them with `cargo test -p runnel-azure-blob-client -- --ignored`. The race test starts sixteen
  conditional writers at once, in each of fifty rounds, and requires exactly one winner per round.
  The block-list condition test is marked as expected to fail on the emulator, for the reason
  above.

The unit and emulator tests were not run against Microsoft's service, and no test shows the
behavior of a real account.

# Recovering asynchronous source jobs

An async export writes its `Creating` intent before sending its creation request.
Creation sends at most one HTTP attempt: a transport failure or retryable HTTP
status such as 503 may mean the provider already created an export. Runnel does
not resend that request, even when the requester's error handler declares a
retry or rate-limit action. It retains `Creating` and fails the run. Resuming
the same logical job identity fails closed without another source request.
The runtime has no provider idempotency contract with which to prove that a
creation retry is safe.

Reconcile an ambiguous creation with the provider before choosing a new logical
run or another recovery action. A missing response is not evidence that no
export exists. Do not remove the durable intent merely to force a retry.
Successful creation persists the provider job identifier; later attempts can
resume polling or download without creating a new export. Polling, target
lookup, download, and cleanup retain their compiled bounded retry policies.

An explicit manifest `IGNORE` for a non-success response means no data. During
creation, polling, target lookup, or download, Runnel persists `Skipped` before
returning success with no records. A skipped creation has no provider job ID;
other skipped phases retain the existing ID and clear any download target.
The same identity subsequently performs no job request, including after the
original expiry time. Failure to persist that terminal state fails the run.
As in the CDK, a 2xx response remains readable when an IGNORE filter matches it.
Durable terminal and ambiguous-creation outcomes are read before priming
auxiliary OAuth or session tokens. Resuming `Skipped` therefore requires no new
token exchange; resuming ambiguous `Creating` refuses before token or creation
HTTP. Control-record access and normal run preparation still apply.

When static creation authentication reads a credential that an auxiliary OAuth
updater rotates, a separate bounded locator keeps the original job identity
stable across subsequent rotations. Its address uses the request shape with
the affected credential fields replaced by fixed markers, plus the referenced
secret names. Its contents contain the original identity, without credentials,
URLs or response bodies. Existing job hashes remain unchanged; an existing job
can be adopted using its recorded secret pins. The locator is persisted with CAS
before any new source creation.

A locator whose job record is missing, or an uncertain locator write, fails
closed with `RNL-EXECUTION-SOURCE-JOB-CONTROL`. This includes interruption after
writing the locator but before creating the job record. Reconcile the run and
provider state before choosing recovery; do not delete the binding merely to
force creation. Resume these jobs with a runtime that understands the locator:
older binaries do not consult it and cannot preserve this rotation-safe identity.

## Where a download may go

The download target comes from the provider's polling or target-lookup answer. A
download request that carries a credential must not follow that answer to an
arbitrary origin. A request counts as credentialed when its `download_requester`
has an authenticator (static, OAuth, JWT or session), reads a secret reference
in its headers, parameters, body or URL, or sets a header or parameter whose
name looks like a credential (it contains `auth`, `token`, `key`, `secret`,
`password`, `cookie`, `session`, `credential` or `signature`).

A credentialed download goes only to an origin Runnel trusts:

- the origin of the manifest's own download URL, when its `url` or `url_base`
  opens with a literal `https://host[:port]/`;
- the origins listed in the connection's `async_download_origins`.

An origin is scheme, host and port. A different port, `http`, or a host that only
starts with a trusted name is a different origin. Runnel checks the target before
it builds the request, and again when a stored target is reused on recovery, so
no credential is attached and no request is sent to an untrusted target. The
run fails with `RNL-EXECUTION-DOWNLOAD-ORIGIN-REFUSED`. That error names no URL.

A credentialed download with no trusted origin at all (a `{{ download_target }}`
URL and no `async_download_origins`) still compiles and validates, so a manifest
that only validates is not rejected. Every target it is given is refused at run
time, after creation and polling and before the download, so the provider job has
already been created: check the origin list before the first run. Add the origins
the provider uses:

```json
{
  "id": "ads",
  "async_download_origins": ["https://reports.example.com", "https://cdn.example.com:8443"]
}
```

`async_download_origins` is at most 16 entries, each a bare `https://host` or
`https://host:port` with no path, query, fragment or credentials. The default
port 443 is the same origin as no port. `runnel validate` reports a bad entry as
`RNL-ASYNC-DOWNLOAD-ORIGINS-INVALID`.

A download with no credential (a pre-signed URL on another host, with
`NoAuth` and no secret) is unchanged: it may go to any safe `https` target.

The new field is absent from existing connections, so their document hashes and
job identities do not change. Runnel computes a job's identity from the request
shape and configuration, not from this list. The origin list is read each time a
plan is compiled, and a stored download target is checked against the current list
before its request: a `Completed` job whose stored target is no longer trusted
fails with `DownloadOriginRefused` and sends nothing, and the same job downloads
once the origin is trusted again. Adding the field to a connection file still
changes that file's own hash, as any edit does. This behavior is covered by offline
tests against fake HTTP; it has not been exercised against a live provider.

## Numeric partition and job identifiers

Persisted partition cursors and asynchronous job identities retain their legacy
RFC 8785 hashes. Before using those hashes, Runnel checks that canonicalization
preserves each numeric value exactly. Equivalent spellings such as `1`, `1.0`,
and `1e0` keep the same historical hash. A value that would round or underflow,
such as `9007199254740995` becoming `9007199254740996` or `1e-400` becoming zero,
fails with a configuration error before child extraction or job lookup,
control-record creation, and provider job creation. Parent discovery may be
needed to obtain a partition identifier before this check can run.
Ordinary full-refresh partition traversal without persistent cursor state keeps
its existing behavior; asynchronous jobs still require safe persistent identities.

Supply such identifiers as JSON strings before they become partition keys or
JSON-RPC job request IDs. Strings preserve their exact contents without numeric
conversion. This guard does not rewrite hashes, reset cursors, or repair state
that already combined distinct identifiers. Reconcile any affected persisted
state and source jobs, then explicitly plan historical replay from a verified
safe boundary; changing the identifier representation alone cannot recover
records skipped by an earlier collided cursor.

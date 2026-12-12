# Egress: private hosts a source may reach

A run does not send a request to a private, loopback or local destination unless the
`source` block of the Connection names that host. A source request uses HTTPS unless the block also lists the host
for [plain HTTP](#plain-http-for-named-hosts). The network rules of a source live in one place,
the `network` block inside the `source` block of the Connection. This page covers the default refusal, the
`network.allow_hosts` field that lifts it for named hosts, and what the block means for the
connection's pin.

Status: the block is validated offline and read before a connection loads. The `run`,
`dry-run`, `check` and `discover` commands apply the default refusal and honor the field.
The `state import` and `read` commands read the allow list
from the source the same way. The `attachments`
command refuses every private host in every build.

## What is refused by default

The policy in [common/http/src/egress.rs](../../common/http/src/egress.rs)
refuses a destination whose address or name falls in one of these classes:

- unspecified: `0.0.0.0` and `::`;
- loopback: `127.0.0.0/8` and `::1`;
- private: `10.0.0.0/8`, `172.16.0.0/12`, `192.168.0.0/16` and IPv6 unique local `fc00::/7`;
- shared address space: `100.64.0.0/10`;
- link-local: `169.254.0.0/16` and `fe80::/10`;
- cloud metadata: `169.254.169.254`, `169.254.170.2`, the AWS IPv6 endpoint `fd00:ec2::254`,
  and the names `metadata`, `metadata.google.internal`, `instance-data` and
  `instance-data.ec2.internal`;
- multicast: `224.0.0.0/4` and `ff00::/8`;
- reserved and documentation ranges, and `240.0.0.0/4`, which includes `255.255.255.255`;
- local names: `localhost`, `*.localhost`, and any single-label name such as `intranet`.

An IPv4-mapped or NAT64 IPv6 address is classified by the IPv4 address it embeds.

## Where it applies

- The source: `url_base` and `path` in the manifest, and a source value such as
  `{{ config['host'] }}`.
- Provider-supplied URLs: asynchronous download targets and OAuth endpoints.

A source with no `network.allow_hosts` gets the default refusal for every host in those
places.

## Allow a host

Name the host in the `network` block of the Connection's `source` block:

```yaml
api_version: runnel/v1
kind: connection
id: orders-private
source:
  manifest: orders-api
  network:
    allow_hosts: [intranet.example.com, 10.1.2.3]
destination:
  manifest: local
  config:
    path: data
    format: parquet
output:
  write_mode: append
streams:
  - name: orders
    sync_mode: full_refresh
```

The `network` block belongs inside `source`. A `network` key beside `source`, at the top of the
Connection, is not a field of the Connection and fails validation.

- The list holds at most 16 entries. Each entry is a DNS name or an IP address, with no
  scheme, port, path, brackets, wildcard or whitespace.
- Matching is exact. `intranet.example.com` does not allow `db.intranet.example.com`, and
  `*.example.com` is refused.
- Names are stored in lower case. Write an IPv6 address without brackets, for example
  `2001:db8::1`. Write an internationalized name in punycode.
- An allowed host skips the private, loopback, link-local, shared-address, local-name and
  other class checks above, by name and by the addresses its name resolves to.
- A cloud metadata name or address is refused even for an allowed host, and so is a listed name
  that resolves to a metadata address. No source is served from a metadata endpoint, so no
  field can allow one.
- An invalid entry fails validation with `RNL-EGRESS-ALLOW-HOSTS-INVALID` and the entry's
  path, for example:

  ```text
  RNL-EGRESS-ALLOW-HOSTS-INVALID [source] network.allow_hosts must be a list of at most 16 entries, each a bare DNS name or IP address with no scheme, port, path, wildcard or whitespace. at /network/allow_hosts/0
  ```

  The message never repeats the host.

## Plain HTTP for named hosts

**This is for proofs of concept, tests and private networks. Production should use HTTPS.**

HTTPS stays the default. A source request over `http://` is refused unless the `source` block lists
the host in `network.insecure_http_hosts`. The opt-in is per host, never a global switch, and it
sits beside `allow_hosts` in the same `network` block, because both describe how this one source
reaches its network and both are read before the connection loads.

```yaml
api_version: runnel/v1
kind: connection
id: assets-private
source:
  manifest: assets-api
  network:
    insecure_http_hosts: [assets.example.internal:8080]
    allow_hosts: [assets.example.internal]
destination:
  manifest: local
  config:
    path: data
    format: parquet
output:
  write_mode: append
streams:
  - name: assets
    sync_mode: full_refresh
```

- The list holds at most 16 entries. Each is a DNS name or an IP address, with an optional port:
  `host`, `host:port`, `[ipv6]:port` or a bare IPv6 address. No scheme, path, wildcard or whitespace.
- Matching is exact. `assets.example.internal` does not allow `api.assets.example.internal`. An entry with a port
  allows that port only; an entry without one allows any port of that host.
- An invalid entry fails validation with `RNL-EGRESS-INSECURE-HTTP-HOSTS-INVALID` and the
  entry's path. The message never repeats the host.
- The list applies to every request of the source: data requests, authenticator and OAuth token
  requests, and asynchronous job requests.
- It changes the scheme a listed host may use and nothing else. A private or loopback host still
  needs `network.allow_hosts`, which is checked as before. Destinations and control stores (GCS,
  BigQuery, Pub/Sub, the Iceberg REST catalog, Secret Manager) are not affected and
  stay HTTPS-only.

### The limits, printed every time

For a listed host:

- Credentials and data travel unencrypted, including the credentials of the authenticator. A
  secret in the URL path or query is visible on the network too.
- The identity of the server is not verified: whatever answers at the address is trusted.
- Anyone on the network path can read or change the requests and the responses.

`runnel validate` prints this block when the `source` block lists any host, and `--json` carries it as
`insecure_transport` (`insecure_http_hosts` and `warning`). `read`, `check`, `discover` and
`dry-run` print the same block to stderr, never to stdout, so their output stays what it was:

```text
Warning: plain HTTP is enabled (insecure_http_hosts). It is for a proof of concept, a test or a private network. Production should use HTTPS.
  Insecure host: assets.example.internal:8080
  Credentials and data sent to these hosts, including the credentials of the authenticator, travel unencrypted.
  The identity of the server is not verified: whatever answers at the address is trusted.
  Anyone on the network path can read or change the requests and the responses.
  Every other host still requires HTTPS, and redirects are never followed.
```

Every `run` emits one structured event, `runnel_insecure_transport`, at `WARNING` severity before
its first lifecycle event. It carries `run_id`, `connection_id`, `insecure_http_hosts` (the entries as
written, no URL, path, query or secret) and `insecure_transport_warning`. `serve` forwards it. The
`--json` result of the run carries `insecure_transport: true`, and the text result prints one line.

### What is refused

- An entry that is a cloud metadata name or address is refused at validation with
  `RNL-EGRESS-INSECURE-HTTP-HOSTS-INVALID`.
- `http://` for a host the list does not name is refused at validation:
  `RNL-EGRESS-INSECURE-HTTP-HOST-NOT-LISTED`, with the path of the URL in the manifest. A URL
  rendered from the source's config is checked the same way.
- The rendered URL is checked again when each request is sent, because some URLs exist only then:
  an asynchronous download target, an OAuth endpoint. A URL that changes scheme or host to reach an
  unlisted one fails the run with `RNL-EXECUTION-INSECURE-HTTP-REFUSED`. Nothing is sent. A scheme
  other than `http` and `https` is refused the same way.
- A redirect is never followed, so a listed host cannot send a request anywhere else. An
  `https://` URL is never retried over HTTP.
- The refusal and the warning carry no secret. Redaction is unchanged.

The attachment backup (`runnel-ops attachments`) never takes plain HTTP.

## A private certificate authority

`network.extra_ca_file` is an absolute path to a PEM file of certificate authority certificates.
The certificates are added to the platform's trusted roots for `https://` requests of the source:

```yaml
api_version: runnel/v1
kind: connection
id: orders-private-ca
source:
  manifest: orders-api
  network:
    extra_ca_file: /etc/runnel/private-ca.pem
destination:
  manifest: local
  config:
    path: data
    format: parquet
output:
  write_mode: append
streams:
  - name: orders
    sync_mode: full_refresh
```

- It adds roots and never turns verification off: the server's host name and the certificate's
  validity are still checked, and a certificate from an authority that is not in the file is still
  refused (`RNL-EXECUTION-HTTP-CERTIFICATE`). **No setting disables certificate verification.**
- It works in release builds. The debug-only `RUNNEL_TEST_CA_CERT` hook stays as it was.
- It is a field of the `source` block, not an environment variable, because the source client is built after
  the Connection is read. The `RUNNEL_CONNECTION_CONFIG_SHA256` pin covers the path, which is in the
  Connection, and not the content of the PEM file. Protect the file the way you protect the
  Connection document. The path is read when the run starts. A file
  that is missing, is not a regular file, is over 1 MiB or holds no certificate stops the run
  before any request, with `RNL-EXECUTION-CONFIGURATION`; the message names no path.
- A relative path is refused at validation (`RNL-EGRESS-EXTRA-CA-FILE-INVALID`).

## The connection pin

The `network` block is part of the Connection document, inside its `source` block. The
`RUNNEL_CONNECTION_CONFIG_SHA256` pin is the SHA-256 of the Connection document's bytes, so it
covers the block: adding or changing a network field changes the pin. It does not cover the
manifest file the block's source names, which `RUNNEL_MANIFEST_SHA256` pins, or the content of
the file `extra_ca_file` names. `run` checks the pin against the Connection bytes before it builds
the client, and again before any load request. Control who may write the Connection document and
the PEM file.

## Debug and release builds

A release build of the CLI always applies the refusal. A debug build (`cargo build` without
`--release`) checks no destination, so local fixtures can run against loopback hosts.

The test hook `RUNNEL_TEST_EGRESS_STRICT` makes a debug build refuse as a release build does.
It has no effect in a release build, and a production deployment must not set it. The
source's `network.allow_hosts` applies in both builds whenever the policy is strict.

The `run`, `dry-run`, `check` and `discover` commands read the allow list from the `source`
block of the Connection, before the connection loads. The `state import` and `read`
commands read it from the loaded source. The `attachments` command builds a strict client in every build, so it
refuses every private host even in a debug build.

## When a run refuses a host

A refused request fails the run with `RNL-EXECUTION-UNSAFE-REQUEST`. The request is not sent,
and it is not retried. To reach the host, add it to `network.allow_hosts` in the `source` block of the Connection.
Do not point the source at a different host to avoid the refusal.

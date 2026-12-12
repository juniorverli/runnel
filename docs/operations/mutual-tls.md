# Client certificate (mutual TLS)

The `source` block of a Connection can say that a run presents a client certificate to the source API. The
certificate and its private key are one secret. The block names that secret; it never
holds the certificate itself.

## The field

`client_certificate` is an optional field of the `network` block inside the `source` block. Its
value is the name of one key of the same block's `secrets`:

```yaml
# connections/partner/connection.yaml
api_version: runnel/v1
kind: connection
id: partner
source:
  manifest: partner-api
  config:
    base_url: https://api.partner.example.com
  secrets:
    client_pem: projects/example-project/secrets/partner-client/versions/1
  network:
    client_certificate: client_pem
destination:
  manifest: local
  config:
    path: data
    format: parquet
output:
  write_mode: append
streams:
  - name: partners
    sync_mode: full_refresh
```

The name uses the same syntax as `secrets`: a flat key such as `client_pem`, or a
dotted path of up to four segments. It is at most 128 bytes.

The validator refuses these values, each with a diagnostic that never echoes the value:

- an empty string or a value that is not a string (`RNL-CONNECTION-CLIENT-CERTIFICATE-INVALID`);
- a name that is not a key of `secrets`, including inline PEM text
  (`RNL-SECRET-REFERENCE-REQUIRED`). A certificate can therefore never sit in a document.

## The PEM bundle

The secret holds one PEM text with the certificate chain first and exactly one private key
after it:

```text
-----BEGIN CERTIFICATE-----
<leaf certificate>
-----END CERTIFICATE-----
-----BEGIN CERTIFICATE-----
<intermediate certificate, if the API needs one>
-----END CERTIFICATE-----
-----BEGIN PRIVATE KEY-----
<unencrypted private key>
-----END PRIVATE KEY-----
```

A bundle with two private keys is refused. An encrypted key (one that needs a passphrase) is
not supported. The leaf certificate must match the private key.

## Secret rules

- The bundle is an ordinary `secrets` entry. A run resolves it, pins its version
  and reuses that pinned version on a retry, as it does for every other secret.
- If the manifest's `config_schema` sets `additionalProperties: false`, it must declare
  the secret's property, marked `secret: true`, so that the resolved value passes the
  config check:

  ```json
  "client_pem": {"type": "string", "secret": true}
  ```

- The bundle is never logged, never written to run state, and never included in a URL, a
  header, a diagnostic or an error.
- One `source` block names at most one client certificate. A reference that names a version keeps
  reading that version. A `latest` reference reads the newest version when a run starts, so
  adding a new version rotates the certificate for later runs.

## Fail-closed behavior

The HTTPS transport presents the certificate. A run installs the resolved bundle on its
transport once, before the first request. If the transport cannot present a client
certificate, the run fails with the `Unsupported` execution error before any request leaves.
It never falls back to a connection that presents no certificate.

Destination and secret-backend transports do not present client certificates. This feature
covers the source API only.

# Client certificate (mutual TLS)

A Source document can say that a run presents a client certificate to the source API. The
certificate and its private key are one secret. The Source names that secret; it never
holds the certificate itself.

## The field

`client_certificate` is an optional field of the `network` block of the Source document. Its
value is the name of one key of the same document's `secrets`:

```yaml
# source.yaml (Source document)
api_version: runnel/v1
kind: source
id: partner-api
config:
  base_url: https://api.partner.example.com
secrets:
  client_pem: projects/<project>/secrets/<secret>/versions/<version>
network:
  client_certificate: client_pem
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
- One Source names at most one client certificate. A reference that names a version keeps
  reading that version. A `latest` reference reads the newest version when a run starts, so
  adding a new version rotates the certificate for later runs.

## Fail-closed behavior

The HTTPS transport presents the certificate. A run installs the resolved bundle on its
transport once, before the first request. If the transport cannot present a client
certificate, the run fails with the `Unsupported` execution error before any request leaves.
It never falls back to a connection that presents no certificate.

Destination and secret-backend transports do not present client certificates. This feature
covers the source API only.

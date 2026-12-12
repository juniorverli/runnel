# Security policy

## Reporting a vulnerability

Do not report a suspected vulnerability in a public issue, pull request or discussion.

Report it privately through GitHub private vulnerability reporting: open the repository's **Security** tab and choose **Report a vulnerability**.

This project publishes no email address for security reports. GitHub private vulnerability reporting is the only private route, and it works once the repository setting is on. If the **Report a vulnerability** button is missing, the setting is not on yet: do not open a public issue with details, and ask in an issue without describing the problem.

Include:

- The commit or version, and the crate, manifest or script affected.
- Steps that reproduce the problem.
- The impact you expect.

Remove real credentials, tokens and customer data from your report. Use placeholders instead.

## Scope

Report these areas:

- Secret handling: a secret reaches a log, an error message, a run record or an output, or is read from a place it should not be.
- SSRF and egress: a request reaches a host, address or redirect target that the configuration does not allow.
- Template evaluation: a manifest template or expression runs code, reads files or reaches beyond its inputs.
- Supply chain: a dependency, build script, container base image or published container image is compromised, or the locked build differs from what was reviewed.

## Supported versions

Only the latest 0.x release is supported. Older 0.x releases do not get fixes.

## Operating the serve token, TLS and post-quantum posture

`runnel serve` and `sluice serve` check a shared token on every route except `GET /healthz` and `GET /readyz` of `runnel serve`. The token is at least 32 bytes of printable ASCII with no space or newline. Generate it with `openssl rand -base64 32 | tr -d '\n'` and store it without a trailing newline: the service refuses at start-up a token that is shorter than 32 bytes or holds a space, newline, control byte or non-ASCII character. That minimum bounds the length of a token, not its randomness, so a long guessable value passes. Keep the token in a secret manager. A Connection, Source or Destination document cannot read it through a secret given as `env:`. How each caller sends it is in [Cloud Run scheduling](docs/operations/cloud-run-scheduling.md#who-sends-what).

`runnel serve` and `sluice serve` speak plain HTTP and rely on the platform in front of them for TLS.

**Post-quantum posture.** Outbound TLS from `runnel`, `runnel-ops`, `sluice` and `ouzel` uses rustls with the aws-lc-rs provider, and offers the hybrid X25519MLKEM768 key exchange first. Whether a recorded session is protected depends on the peer negotiating that group. Certificate signatures and token signatures are classical, and the peer chooses them: Google for its credentials, and Sigstore for release signatures. Digests and symmetric secrets need no migration.

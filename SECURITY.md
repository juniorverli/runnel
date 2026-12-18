# Security policy

## Reporting a vulnerability

Do not report a suspected vulnerability in a public issue, pull request or discussion.

Report it privately through GitHub private vulnerability reporting: open the repository's **Security** tab and choose **Report a vulnerability**.

GitHub private vulnerability reporting is enabled for this repository, and it is the only private route: the project publishes no email address for security reports.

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

`runnel serve` and `runnel-transform serve` check a shared token on every route except `GET /healthz` and `GET /readyz` of `runnel serve`. The token is at least 32 bytes of printable ASCII with no space or newline. Generate it with `openssl rand -base64 32 | tr -d '\n'` and store it without a trailing newline: the service refuses at start-up a token that is shorter than 32 bytes or holds a space, newline, control byte or non-ASCII character. That minimum bounds the length of a token, not its randomness, so a long guessable value passes. Keep the token in a secret manager. A Pipeline cannot read it through a secret given as `env:`, in its `source` or its `destination` block. How each caller sends it is in [Cloud Run scheduling](docs/operations/cloud-run-scheduling.md#who-sends-what).

`runnel serve` and `runnel-transform serve` speak plain HTTP and rely on the platform in front of them for TLS.

**Request signing.** A source manifest may sign its requests (`auth.type: sigv4` or `hmac`). A signature covers only what the manifest declares: SigV4 signs the host, the content type, the `x-amz-` headers and the body; an HMAC signs the `string_to_sign` text, so a request part that the text does not read (a header, the query, the body) is not protected by the signature. Declare every part the API verifies. The signing secret is read from its secret reference at each send and is never logged.

**Post-quantum posture.** Outbound TLS from `runnel`, `runnel-ops`, `runnel-transform` and `runnel-enrich` uses rustls with the aws-lc-rs provider, and offers the hybrid X25519MLKEM768 key exchange first. Whether a recorded session is protected depends on the peer negotiating that group. Certificate signatures and token signatures are classical, and the peer chooses them: Google for its credentials, and Sigstore for release signatures. Digests and symmetric secrets need no migration.

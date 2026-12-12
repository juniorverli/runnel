# Supply-chain checks

NFR-10 asks CI to check dependency vulnerabilities and licenses, to update dependencies automatically, and to keep workflows safe. This page covers the first and third parts. No CI job checks the minimum supported Rust version yet; `rust-version` in `Cargo.toml` declares it (see [CONTRIBUTING.md](../../CONTRIBUTING.md#toolchain)).

## What runs

| Check | Where | What it enforces |
|---|---|---|
| `cargo deny check licenses bans sources advisories` | job `deny` in `.github/workflows/supply-chain.yml`, through `dev/scripts/gate.sh deny` | License allow-list, banned crates, wildcard version requirements, crate sources, RustSec advisories and yanked crates in `Cargo.lock` |
| `cargo audit` | job `deny`, later step | RustSec advisories. Unmaintained, unsound and notice advisories are warnings, and warnings fail the job |
| Workflow policy | `runnel/cli/tests/workflow_policy.rs`, run by `cargo test` | Every workflow in `.github/workflows/` |
| Audit record | this page, section of 2026-11-26 | The advisories found, fixed and accepted, with the follow-up that removes each acceptance |

The supply-chain workflow has one job, `deny`, which runs both tools: they read the same advisory database and the same `Cargo.lock`. The `cargo audit` steps run even when `cargo deny` fails, so one run reports both. The workflow runs on pull requests that change `Cargo.lock`, a `Cargo.toml`, `deny.toml`, `.cargo/audit.toml`, `dev/scripts/gate.sh` or the workflow itself. It also runs on push to `main`, every Monday at 04:23 UTC and on demand. The weekly run finds advisories that appear without a code change.

The configuration files are `deny.toml` and `.cargo/audit.toml`. The workflow installs `cargo-deny` 0.20.2 and `cargo-audit` 0.23.0 with `cargo install --locked`. Change a tool version in the workflow and in this page together.

## Workflow policy

The test holds every workflow to these rules:

- Top-level `permissions` is a mapping. A `write` grant is refused unless `WRITE_ALLOWED` names the file, job and permission. Only `id-token`, `packages` and `contents` may ever be `write`. `write-all` is refused.
- No workflow triggers on `pull_request_target`.
- Every `uses:` is a local reusable workflow (`./.github/workflows/...`) or an action pinned to a 40-character commit SHA. Keep the version in a trailing comment, such as `# v4`.
- Every job that runs steps has `timeout-minutes`. A job that calls a reusable workflow has neither a runner nor a timeout; the called file is checked on its own.
- `runs-on` is `ubuntu-24.04`, `ubuntu-24.04-arm` or `macos-15`. `-latest` aliases are refused.
- No `run:` script interpolates `github.event` or `github.head_ref`, and none pipes `curl` or `wget` into `sh`, `bash` or `sudo`.

Existing violations are listed in `KNOWN_GAPS` in the test, with a reason. The test fails on any violation not in that list and on any listed gap that no longer occurs, so a fixed gap must be removed from the list. Do not add a gap to hide a new violation. Fix the workflow, or get an owner decision recorded in the change.

## License allow-list

`deny.toml` lists the SPDX identifiers that the current dependency graph uses. A dual-licensed expression such as `MIT OR Apache-2.0` passes when one alternative is allowed. `LGPL-2.1-or-later` is not listed because it appears only as an alternative of such an expression. `Apache-2.0 WITH LLVM-exception` is listed as a whole, because cargo-deny matches license exceptions that way.

A license outside the list fails the check. Add one only in a reviewed change that states the reason and the crates that need it.

## Adding an exception

Every exception needs four things: the advisory ID or license, the crate, a reason, and a review date 30 days later. Name an owner by GitHub login in the reason. Remove the entry when the cause is gone.

- Advisory, in `deny.toml`, under `[advisories]`:

  ```toml
  ignore = [
      { id = "RUSTSEC-YYYY-NNNN", reason = "crate foo, found on 2026-11-12, review by 2026-12-12, owner: github-login" },
  ]
  ```

- Advisory, in `.cargo/audit.toml`, under `[advisories]`. `cargo-audit` takes plain IDs, so put the reason in a comment above the entry:

  ```toml
  # RUSTSEC-YYYY-NNNN: crate foo, found on 2026-11-12, review by 2026-12-12, owner: github-login
  ignore = ["RUSTSEC-YYYY-NNNN"]
  ```

  Keep both files in step. An advisory ignored in one file and not the other fails one of the two checks. Remove an entry from both files when the crate leaves `Cargo.lock`: `cargo deny` warns `advisory-not-detected` for an entry that matches nothing.

- License, in `deny.toml`: add the SPDX identifier to `allow` with a comment that names the crate and the reason.
- Ban or source: change `[bans]` or `[sources]` in `deny.toml`. Name the reason in the entry.

Raise a new advisory with the maintainers before changing a dependency to satisfy it. The maintainers decide between an upgrade and a reviewed exception.

## Dependency updates

Dependabot opens pull requests against `main` ([configuration](../../.github/dependabot.yml)):

- Security updates, when an advisory names a fixed version.
- Each week, one grouped update of `Cargo.lock` inside the version requirements the manifests already state (`versioning-strategy: lockfile-only`), one of the pinned GitHub Actions, and the digests and patch tags of the base images of `deploy/Dockerfile`.

A change of a version requirement in a `Cargo.toml` (a new minor of a `0.x` crate, a new major), a new Rust toolchain and a new Debian release are done by hand, in batches. Every change reaches `main` through a pull request that passes the required checks. A change to `Cargo.lock` is committed with the dependency change that causes it.


## Audit record of 2026-11-26

Run locally with `cargo-audit 0.23.0` and `cargo-deny 0.20.2`, the versions the
workflow installs, against `Cargo.lock` at this date.

The first run exposed two configuration defects that would have failed the
workflow before it checked anything:

- `.cargo/audit.toml` was missing the `quiet` key that cargo-audit 0.23
  requires in `[output]`.
- `cargo deny check bans` treated every path dependency as a wildcard because
  the workspace crates were publishable. The 22 member crates without
  `publish = false` now carry it; `deny.toml` keeps `allow-wildcard-paths`.

The run then found 32 advisories. These were fixed by compatible lock-file
updates and one API migration:

| Crate | Change | Advisories removed |
|---|---|---|
| `ctutils` | 0.4.2 to 0.4.8 | RUSTSEC-2026-0385 |
| `url` | 2.5.8 to 2.5.9 | RUSTSEC-2026-0592 |
| `rustls`, `rustls-webpki` | 0.23.45 to 0.23.46, 0.103.15 to 0.103.17 | RUSTSEC-2026-0346, -0347, -0348, -0349, -0382 |
| `webpki-roots`, `webpki-root-certs` | 1.0.9 to 1.0.12 | RUSTSEC-2026-0381, -0383 |
| `quinn-proto`, `quinn-udp` | 0.11.18 to 0.11.19, 0.5.15 to 0.5.16 | RUSTSEC-2026-0523, -0524, -0538 |
| `zstd`, `zstd-safe`, `zstd-sys` | 0.13.3 to 0.13.6, 7.3.0 to 7.4.2, 2.1.0 to 2.2.0 | RUSTSEC-2026-0391, -0398, -0403, -0410 |
| `rustix` | 1.1.5 to 1.1.6 | RUSTSEC-2026-0486 |
| `arrow-data` (DuckDB's Arrow 58) | 58.4.0 to 58.4.1 | RUSTSEC-2026-0442 |
| `yoke`, `yoke-derive` | 0.8.3 to 0.8.4 | yanked crate warning |
| `quick-xml` | 0.38.4 to 0.41.0, with `XmlVersion::Implicit1_0` passed to `xml_content` and the attribute read moved to `decoded_and_normalized_value` | RUSTSEC-2026-0194, -0195 |
| `zip` (runtime decoder) | 4.6.1 to 9.8.2 | RUSTSEC-2026-0367, -0368, -0369, -0429, -0545, -0547, -0548 |

What remains is recorded with a reason and a review date in `deny.toml` and
`.cargo/audit.toml`:

- **`zip` 6.0.0 (seven advisories, including the critical RUSTSEC-2026-0369)**.
  It is the build-dependency of `libduckdb-sys` that unpacks the static
  library; the runtime decoder is 9.8.2, and the affected extract/AES/stream
  APIs are unused. The build-dependency upgrade is tracked separately.
- **`chrono`, `chrono-tz`, `humantime`, `paste`**: unmaintained, no fixed
  release upstream (RUSTSEC-2026-0542, -0543, -0555, -2024-0436).

Result: `cargo audit` exits 0 and `cargo deny check` reports advisories, bans,
licenses and sources all ok. Review the ignores again by 2026-12-26.

Update of 2026-11-29: `zip` 6.0.0 is no longer in `Cargo.lock` (only 9.8.2 is), so its seven
entries matched nothing and `cargo deny` warned `advisory-not-detected` for each. They were
removed from `deny.toml` and `.cargo/audit.toml`. Five entries remain in each file.

# Manifest load results

All timings use the unchanged fat-LTO release profile and default CLI features on macOS ARM64. Each row is the median of ten fresh processes; RSS is the median/max of their individual peaks. File pages are normally warm; schema caches start cold. See [the method](README.md) for the BSD time sandbox fallback and the in-process `Instant` substitute for unavailable instruction counts.

| Stage | Manifest | CLI wall ms | Peak RSS median MiB | Peak RSS max MiB | In-process load ms |
|---|---|---:|---:|---:|---:|
| Before | pokeapi | 26.863 | 21.805 | 21.891 | 20.944 |
| Before | herbarium-cloud | 31.089 | 23.523 | 23.625 | 24.999 |
| Before | fleetio | 221.906 | 86.156 | 92.859 | 217.427 |
| Step 2 | pokeapi | 20.103 | 20.852 | 20.969 | 12.550 |
| Step 2 | herbarium-cloud | 26.088 | 22.469 | 22.781 | 18.570 |
| Step 2 | fleetio | 254.598 | 91.102 | 92.078 | 249.737 |
| Step 3 (reverted) | pokeapi | 24.671 | 20.750 | 20.969 | 13.985 |
| Step 3 (reverted) | herbarium-cloud | 26.407 | 22.375 | 22.531 | 18.296 |
| Step 3 (reverted) | fleetio | 319.670 | 91.156 | 91.312 | 292.379 |
| Step 4 | pokeapi | 12.958 | 20.750 | 20.812 | 7.955 |
| Step 4 | herbarium-cloud | 16.757 | 22.367 | 22.469 | 11.968 |
| Step 4 | fleetio | 177.476 | 91.648 | 91.984 | 171.370 |
| Final after gate | pokeapi | 14.907 | 20.750 | 20.891 | 8.996 |
| Final after gate | herbarium-cloud | 20.844 | 22.398 | 22.531 | 14.528 |
| Final after gate | fleetio | 218.390 | 91.641 | 92.234 | 205.607 |

The step-2 repeat is retained in `step2-repeat.csv`. Step 3 removed discarded payload cloning from auxiliary requesters, passed its regression and async tests, but was reverted after the alternating comparison showed a poor tradeoff. Its original per-requester document cloning therefore remains. At measurement time Fleetio was the largest manifest in the tree, at 230,732 bytes.

## Alternating comparisons

The script alternated the saved step-2 CLI with the candidate, ten samples each, reversing order every iteration. The separate in-process example was measured only for the candidate. This limits host drift but does not establish statistical significance for small differences.

| Candidate | Manifest | Step-2 CLI wall ms | Candidate CLI wall ms | Step-2 peak RSS median MiB | Candidate peak RSS median MiB |
|---|---|---:|---:|---:|---:|
| Step 3 (reverted) | pokeapi | 21.225 | 21.737 | 20.883 | 20.742 |
| Step 3 (reverted) | herbarium-cloud | 30.616 | 30.035 | 22.625 | 22.484 |
| Step 3 (reverted) | fleetio | 278.633 | 366.409 | 90.828 | 90.906 |
| Step 4 | pokeapi | 13.271 | 13.272 | 20.828 | 20.727 |
| Step 4 | herbarium-cloud | 17.819 | 17.509 | 22.492 | 22.453 |
| Step 4 | fleetio | 204.532 | 201.188 | 90.656 | 91.688 |
| Final after gate | pokeapi | 13.957 | 14.301 | 20.828 | 20.766 |
| Final after gate | herbarium-cloud | 19.067 | 18.691 | 22.477 | 22.359 |
| Final after gate | fleetio | 204.597 | 199.992 | 90.773 | 91.656 |

## Preserved behavior and closure

The documented partial-manifest contract requires reporting invalid unselected streams, including compile-only failures. Both validate and run retain the whole-manifest audit. The final compile reuses the audit results outside the selected streams and their transitive parent closure; those unrelated streams compile once for diagnostics instead of twice. Stream indices, token declaration IDs, hidden-parent aliases, complete source hashes, checks, stream groups and final preflight stay intact. This does not eliminate the mandatory first compile of unselected streams.

The closure follows all parent configs in array/product routers, grouped underlying routers, and both state-delegation branches, after hidden-parent normalization. Branch-local parents remain owned by their nested compiler. Nested property/schema fetchers remain with their owner; HTTP dynamic resolution retains its existing full preflight and expansion. The counter regression runs a selected child through two unselected ancestors, retains output index 3, and asserts that an unrelated stream compiles only in the audit.

Fleetio median peak memory increased; its maximum across the standalone ten samples decreased slightly. These are host measurements, not a Cloud Run qualification. The deterministic cache-sharing and compilation-counter tests establish removed work; the wall figures establish its observed size on this host.

## Validation

The full gate passed: formatting, locked offline workspace check with all targets/features, warnings-denied Clippy on the four requested packages/all targets, and the six-package test gate (2,738 passed, zero failed, 11 ignored). The explicit architecture and hygiene command also passed (35 + 3 tests). CDK baseline (16) and partial manifests (19) passed. Detailed commands and ignored tests are recorded in `NOTES.md`. External Airbyte corpus tests require separately provisioned manifests and were not enabled. No provider service was contacted.

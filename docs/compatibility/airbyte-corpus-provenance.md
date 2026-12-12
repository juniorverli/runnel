# Airbyte-format manifest corpus provenance

Runnel tests its conversion and execution of Airbyte's declarative manifest format with
five manifests that were written in this repository for that purpose. They describe
fictional APIs on `example.invalid` hosts. No Airbyte connector file is copied, adapted
or fetched to build them, and no real provider is called.

The corpus lives in [`dev/corpus/airbyte-format`](../../dev/corpus/airbyte-format):
`manifests/` holds the five sources, `examples/<source>/` holds a connection and a
destination document for each, and `provenance.json` states the origin. The coverage of
each source is in [Airbyte-format corpus behavior coverage](airbyte-corpus-coverage.md).

## Licensing policy

This repository is `Apache-2.0`. Only Airbyte connectors that Airbyte publishes
under the MIT licence may be converted, redistributed or fetched here. Airbyte's
[connector licensing policy](https://github.com/airbytehq/airbyte/blob/master/docs/community/licenses/README.md)
publishes other connectors under the Elastic License 2.0 or as Enterprise connectors. Nothing
derived from those stays in the tree, and no tool in the tree fetches them: the maintainer
fetch tool reads the licence of each connector from the registry entry first and refuses
every connector that is not MIT, naming the connector and its licence.

On 2026-12-05 Runnel removed all 310 previously checked-in Airbyte conversions because the
import revision was unpinned and its licensing could not be established. The same day it
removed the five pinned upstream inputs that its development corpus used, and every report
derived from them. The two source manifests that remain, PokeAPI and PostgreSQL, were
written for Runnel. To convert a manifest you obtained separately, see
[Bring your own Airbyte manifest](bring-your-own-airbyte-manifest.md).

## Digest-bound overlay patches

Runnel removed the 19 bundled patches on 2026-12-05. They quoted fragments of upstream
manifests. The [overlay provenance record](../../deploy/provenance/07-overlays.json) records
the removal. Conformance runs against the manifest files as given by default. A maintainer can
pass an overlay directory with `--overlay-dir` and enable patching with
`--manifest-policy allow-adaptations`; each patch is bound to the SHA-256 of the manifest
bytes it patches. See the [tool guide](../../dev/tools/manifest-conformance/README.md).

All Runnel runtime and automated tests are Rust. Product fixtures are independently authored
and use synthetic credentials. Live provider calls are optional and never a required CI oracle.

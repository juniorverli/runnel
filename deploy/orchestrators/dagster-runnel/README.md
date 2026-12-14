# dagster-runnel

**An example, not a product, and unverified.** This package was written without a run: nothing in it has run against Dagster or against the real `runnel` binary, and every statement about Dagster in its files comes from memory. It is not published to any package index (its metadata carries the trove classifier `Private :: Do Not Upload`, which makes PyPI refuse an upload; unverified), has no release, and no version number beyond `0.0.0`. Use it as a starting point and read each file before you rely on it.

It wraps two things of this folder as Dagster objects, with nothing else added:

| Object | What it is | Source of the rule |
|---|---|---|
| `RunnelResource` | Runs `runnel run --pipeline <file> --idempotency-key <key> --json` with `Popen`, forwards SIGTERM and waits before it kills, waits and keeps the key on `pipeline_active` | the key and retry rules of [Orchestrators](../../../docs/operations/orchestrators.md) |
| `raise_unless_succeeded` | Turns an outcome that is not a success into a `Failure`: no retry for a refused input or an unknown outcome, a retry (with the next key) for a failed, cancelled or panicked run | the same page |
| `runnel_assets(pipeline_path=..., streams=[...])` | One multi-asset: one `runnel run` is one step, each selected stream is one asset, with the records and bytes of its `outputs[]` as metadata. Not partitioned: a run reads from the committed cursor to now | the same page |
| `dagster_runnel.result` | A copy of [`lib/runnel_result.py`](../lib/runnel_result.py) (`classify`, `next_idempotency_key`, `run_id`); a test fails when the two differ | [`lib/`](../lib/) |

```python
from dagster import Definitions
from dagster_runnel import RunnelResource, runnel_assets

defs = Definitions(
    assets=[runnel_assets(pipeline_path="/etc/runnel/config/pipelines/example-pipeline/pipeline.yaml", streams=["items", "orders"])],
    resources={"runnel": RunnelResource(runnel_bin="runnel")},
)
```

## What it does not do

- It does not read `runnel status`, start a sensor, or generate assets from the pipeline files: the stream names are listed by hand.
- It starts `runnel` as a subprocess. It has no `runnel serve` path (see `dagster/runnel_serve_asset.py` for that shape) and no repair job (see `dagster/runnel_repair_job.py`).
- It maps a stream whose name is not a valid asset name by replacing every other character with `_`, and refuses two streams that map to the same name. How a real result spells a stream name in `outputs[]` was not checked.
- A key policy beyond the page above, such as keeping the key after a lost acknowledgement, needs a caller that can read the result: the resource returns the classified outcome, and a step retry always takes the next key.

## Tests

`tests/test_dagster_runnel.py` replays the recorded fixtures of [`../fixtures/`](../fixtures/) through a fake `runnel` ([`../tests/fake_runnel.py`](../tests/fake_runnel.py)). It runs in the job `dagster` of [`.github/workflows/orchestrators.yml`](../../../.github/workflows/orchestrators.yml). Those fixtures are hand-written, not recorded from the binary (see their README), so a passing test shows that the package agrees with them and nothing more.

```sh
pip install -r deploy/orchestrators/requirements-test.txt -r deploy/orchestrators/requirements-dagster.txt
python -m pytest deploy/orchestrators/dagster-runnel/tests
```

## Airflow

There is no `airflow-runnel` module, on purpose: see [Orchestrators](../../../docs/operations/orchestrators.md#a-package-for-each-orchestrator).

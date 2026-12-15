# Orchestrator examples

Examples that start `runnel run` from an orchestrator, a classifier for what it returns, and the tests that replay recorded cases. The rules they follow (exit codes, keys, retries) are in [Orchestrators](../../docs/operations/orchestrators.md). Every file is an example: none ran against the orchestrator it names, and each states what it says about an outside product as unverified.

| Folder | What it holds |
|---|---|
| `airflow/`, `dagster/`, `prefect/`, `kestra/`, `argo/`, `github-actions/`, `google-workflows/`, `cloud-scheduler/` | One example per orchestrator and shape |
| `dagster-runnel/` | An example Dagster package (resource and asset factory) around the classifier; unpublished, unverified |
| `e2e/` | End-to-end checks that run the real binary from Airflow, from the Dagster example asset and on a kind cluster; written without a run |
| `lib/` | `runnel_result.py`: the result classifier and the run id function (standard library only; copy it beside the example that uses it) |
| `fixtures/` | One case per outcome kind, written by hand from the source and marked `"recorded": false` |
| `tests/` | `pytest` files and `fake_runnel.py`, a stand-in binary that replays a fixture |
| `requirements-*.txt` | Pinned versions for the hosted job `.github/workflows/orchestrators.yml` |

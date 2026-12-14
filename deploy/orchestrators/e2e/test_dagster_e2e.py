"""The Dagster example asset against the real `runnel`, a loopback source and a `local` destination.

Run only by `.github/workflows/orchestrators.yml`, which builds the binary, starts
`fixture_server.py` and sets `RUNNEL_E2E_BIN` and `RUNNEL_E2E_PIPELINE`; without them the tests fail
on purpose, so a job that forgot them is red, not green. The asset is `runnel_pipeline_extract` of
`deploy/orchestrators/dagster/runnel_asset.py`, unchanged.

Statements about Dagster are unverified (written from memory, not checked against the pinned
version): the metadata value types read below and the `STEP_UP_FOR_RETRY` event name, which the
fixture-replay tests of this folder's neighbour already rely on.
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

import dagster

ROOT = Path(__file__).resolve().parent.parent
sys.path[:0] = [str(ROOT / "lib"), str(ROOT / "dagster")]

import runnel_asset  # noqa: E402

ASSET = runnel_asset.runnel_pipeline_extract


def _materialize(pipeline_path: str):
    return dagster.materialize(
        [ASSET],
        run_config={
            "ops": {
                "runnel_pipeline_extract": {
                    "config": {"pipeline_path": pipeline_path, "runnel_bin": os.environ["RUNNEL_E2E_BIN"]}
                }
            }
        },
        raise_on_error=False,
    )


def _metadata(result) -> dict:
    events = result.get_asset_materialization_events()
    assert len(events) == 1, events
    return events[0].materialization.metadata


def test_the_asset_runs_the_real_binary_twice_with_a_key_of_each_dagster_run() -> None:
    pipeline = os.environ["RUNNEL_E2E_PIPELINE"]
    first = _materialize(pipeline)
    assert first.success
    second = _materialize(pipeline)
    assert second.success
    first_metadata, second_metadata = _metadata(first), _metadata(second)
    assert first_metadata["records"].value >= 1
    assert first_metadata["reused"].value is False
    assert second_metadata["reused"].value is False
    # Each Dagster run has its own run id, so its own key and its own Runnel run.
    assert first_metadata["idempotency_key"].value != second_metadata["idempotency_key"].value
    assert first_metadata["run_id"].value != second_metadata["run_id"].value


def test_a_pipeline_file_that_does_not_exist_fails_the_step() -> None:
    result = _materialize(str(Path(os.environ["RUNNEL_E2E_PIPELINE"]).parent / "missing" / "pipeline.yaml"))
    assert not result.success
    # A refusal before the start (exit 2) is not retried. If the binary answers another exit code the
    # retry policy of the asset waits 60 seconds per try and this assertion is the first to say so.
    assert not [event for event in result.all_events if event.event_type_value == "STEP_UP_FOR_RETRY"]

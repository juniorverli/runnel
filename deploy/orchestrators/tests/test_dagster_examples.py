"""The Dagster examples load and materialize against a fake `runnel` that replays fixtures.

Needs Dagster (see requirements-dagster.txt). Run with `pytest deploy/orchestrators/tests/test_dagster_examples.py`.
A fixture that ends in a retryable failure is not materialized here: the examples' retry policy waits
60 seconds between tries. The classifier tests cover those outcomes.
"""

from __future__ import annotations

import json
import re
import stat
import sys
from pathlib import Path

import pytest

pytest.importorskip("dagster")

import dagster  # noqa: E402

ROOT = Path(__file__).resolve().parent.parent
sys.path[:0] = [str(ROOT / "lib"), str(ROOT / "dagster")]

import runnel_asset  # noqa: E402
import runnel_multi_asset  # noqa: E402
import runnel_repair_job  # noqa: E402
import runnel_serve_asset  # noqa: E402


@pytest.fixture()
def fake(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    script = tmp_path / "runnel"
    script.write_text(f"#!{sys.executable}\n" + (ROOT / "tests" / "fake_runnel.py").read_text().split("\n", 1)[1])
    script.chmod(script.stat().st_mode | stat.S_IXUSR)
    log = tmp_path / "argv.log"
    monkeypatch.setenv("RUNNEL_ARGV_LOG", str(log))
    monkeypatch.setattr(runnel_asset, "BUSY_WAIT_SECONDS", 0)

    def use(fixture: str) -> tuple[str, Path]:
        monkeypatch.setenv("RUNNEL_FIXTURE", str(ROOT / "fixtures" / f"{fixture}.json"))
        log.write_text("")
        return str(script), log

    return use


def _config(binary: str) -> dict:
    return {"pipeline_path": "/etc/runnel/pipeline.yaml", "runnel_bin": binary}


def _run_asset(asset, name: str, binary: str):
    return dagster.materialize(
        [asset],
        run_config={"ops": {name: {"config": _config(binary)}}},
        raise_on_error=False,
    )


@pytest.mark.parametrize("fixture", ["succeeded", "idle", "reused_success"])
def test_a_success_materializes_the_asset(fake, fixture: str) -> None:
    binary, log = fake(fixture)
    result = _run_asset(runnel_asset.runnel_pipeline_extract, "runnel_pipeline_extract", binary)
    assert result.success
    argv = json.loads(log.read_text().splitlines()[0])
    assert argv[:2] == ["run", "--pipeline"]
    key = argv[argv.index("--idempotency-key") + 1]
    assert re.fullmatch(r"dagster-[0-9a-f-]+", key), key


@pytest.mark.parametrize("fixture", ["refused_key_invalid", "refused_usage", "unknown_outcome", "killed"])
def test_a_refusal_or_unknown_outcome_fails_without_a_retry(fake, fixture: str) -> None:
    binary, _ = fake(fixture)
    result = _run_asset(runnel_asset.runnel_pipeline_extract, "runnel_pipeline_extract", binary)
    assert not result.success
    assert not [event for event in result.all_events if event.event_type_value == "STEP_UP_FOR_RETRY"]


def test_a_busy_pipeline_is_tried_again_with_the_same_key(fake, monkeypatch: pytest.MonkeyPatch) -> None:
    """One try of the step: the example waits and calls `runnel run` again with the key it started with.

    The asset is called directly, not through `dagster.materialize`. Materialized, a busy pipeline
    ends the step with a retryable `Failure`, and the example's `RetryPolicy(max_retries=2, delay=60)`
    runs the step again: three tries of `BUSY_ATTEMPTS` calls each, the second and the third with the
    keys `-r1` and `-r2` (docs/operations/orchestrators.md, "Keys and retries"), 60 seconds apart.
    That is the design, and it is why a test that materializes cannot count three calls.
    """
    monkeypatch.setattr(runnel_asset, "BUSY_ATTEMPTS", 3)
    binary, log = fake("busy")
    config = runnel_asset.RunnelPipelineConfig(**_config(binary))
    with pytest.raises(dagster.Failure) as raised:
        runnel_asset.runnel_pipeline_extract(dagster.build_asset_context(), config)
    assert raised.value.allow_retries is not False
    keys = [json.loads(line)[json.loads(line).index("--idempotency-key") + 1] for line in log.read_text().splitlines()]
    assert len(keys) == 3
    assert len(set(keys)) == 1
    assert re.fullmatch(r"dagster-[0-9a-f-]+", keys[0]), keys[0]


def test_the_multi_asset_materializes_one_result_per_stream(fake) -> None:
    binary, _ = fake("succeeded")
    result = dagster.materialize(
        [runnel_multi_asset.runnel_streams],
        run_config={"ops": {"runnel_streams": {"config": _config(binary)}}},
        raise_on_error=False,
    )
    assert result.success
    records = {
        event.materialization.asset_key.to_user_string(): event.materialization.metadata["records"].value
        for event in result.get_asset_materialization_events()
    }
    assert records == {"items": 120, "orders": 0}


def test_the_repair_job_runs_repair_run(fake) -> None:
    binary, log = fake("succeeded")
    result = runnel_repair_job.runnel_repair.execute_in_process(
        run_config={
            "ops": {
                "runnel_repair_run": {
                    "config": {
                        **_config(binary),
                        "stream": "items",
                        "from_instant": "2025-10-01T00:00:00Z",
                        "to_instant": "2026-01-01T00:00:00Z",
                    }
                }
            }
        },
        raise_on_error=False,
    )
    assert result.success
    argv = json.loads(log.read_text().splitlines()[0])
    assert argv[:2] == ["repair", "run"]
    assert "--idempotency-key" not in argv


def test_the_serve_example_defines_its_asset_and_resource() -> None:
    assert runnel_serve_asset.defs is not None
    assert runnel_serve_asset.runnel_serve_extract is not None

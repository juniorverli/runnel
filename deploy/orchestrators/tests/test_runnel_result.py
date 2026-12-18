"""Replay the recorded fixtures through the classifier. Run with `pytest deploy/orchestrators/tests`."""

from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "lib"))

import runnel_result  # noqa: E402

FIXTURES = sorted((ROOT / "fixtures").glob("*.json"))
KINDS = {
    "succeeded",
    "idle",
    "reused_success",
    "refused",
    "busy",
    "failed",
    "unknown_outcome",
    "cancelled",
    "panic",
}


def load(path: Path) -> dict:
    return json.loads(path.read_text())


def test_there_are_fixtures() -> None:
    assert FIXTURES, "no fixtures under deploy/orchestrators/fixtures"


@pytest.mark.parametrize("path", FIXTURES, ids=lambda path: path.stem)
def test_a_fixture_is_classified_as_expected(path: Path) -> None:
    fixture = load(path)
    outcome = runnel_result.classify(fixture["exit_code"], fixture["stdout"], fixture["stderr"])
    assert outcome.as_dict() == fixture["expected"]


def test_every_kind_has_a_fixture() -> None:
    seen = {load(path)["expected"]["kind"] for path in FIXTURES}
    assert seen == KINDS


def test_a_retry_after_a_failure_takes_a_new_key_and_after_busy_keeps_it() -> None:
    by_name = {path.stem: load(path) for path in FIXTURES}
    assert by_name["failed_fresh"]["expected"]["next_key"] == "new"
    assert by_name["failed_reused"]["expected"]["next_key"] == "new"
    assert by_name["busy"]["expected"]["next_key"] == "keep"
    assert by_name["unknown_outcome"]["expected"]["next_key"] == "keep"
    assert by_name["refused_key_invalid"]["expected"]["retryable"] is False


def test_a_failed_run_that_says_it_cannot_succeed_again_is_not_retried() -> None:
    by_name = {path.stem: load(path) for path in FIXTURES}
    for name, retry_class in [
        ("failed_config_error_401", "config"),
        ("failed_input_error_404", "input"),
    ]:
        expected = by_name[name]["expected"]
        assert expected["retry_class"] == retry_class
        assert expected["retryable"] is False
        assert expected["next_key"] == "none"
    for name, retry_class in [("failed_transient_503", "transient"), ("failed_unclassified", "unknown")]:
        expected = by_name[name]["expected"]
        assert expected["retry_class"] == retry_class
        assert expected["retryable"] is True
        assert expected["next_key"] == "new"


def test_next_idempotency_key_numbers_a_retry() -> None:
    assert runnel_result.next_idempotency_key("airflow-demo", 0) == "airflow-demo"
    assert runnel_result.next_idempotency_key("airflow-demo", 2) == "airflow-demo-r2"


def test_next_idempotency_key_refuses_what_runnel_would_refuse() -> None:
    with pytest.raises(ValueError):
        runnel_result.next_idempotency_key("has space", 0)
    with pytest.raises(ValueError):
        runnel_result.next_idempotency_key("a" * 128, 1)
    with pytest.raises(ValueError):
        runnel_result.next_idempotency_key("2026-01-01T00:00:00+00:00", 0)
    assert runnel_result.next_idempotency_key("a" * 128, 0) == "a" * 128


def test_the_run_id_formula_matches_the_vectors_the_orchestrators_page_quotes() -> None:
    assert runnel_result.run_id("example-pipeline", "airflow-demo-1") == "4292e6a0-80d6-58ea-9fab-5429880617b9"
    assert runnel_result.run_id("example-pipeline", "airflow-demo-1", 2) == "158d271f-35f4-5f1b-a72e-d763707216d8"
    assert runnel_result.run_id("example-pipeline", "airflow-demo-1-r1") == "96f4ee55-b6ef-59da-b711-bc984d108351"
    assert runnel_result.run_id("derived-pokemon", "key-1") == "b3b62a2b-e7de-5eb8-a249-e061be87f473"

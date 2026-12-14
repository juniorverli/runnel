"""An asset factory: one `runnel run` of a pipeline is one Dagster step; each selected stream is an asset.

The assets are not partitioned. `runnel run` reads from the committed cursor to now, so a Dagster
partition would not select data (see "Keys and retries" in docs/operations/orchestrators.md). The
unit is the pipeline; the streams are its assets. Per-stream records come from `outputs[]` of the JSON
result (`stream`, `records`, `bytes`); a stream with no output, and every stream of an idle run,
is reported with zero records. A stream name that is not a valid asset name is mapped to one by
`stream_asset_name` (every other character becomes `_`); the stream name itself is what `outputs[]` is
matched against, written as the result spells it (unverified against a real result).

Statements about Dagster are unverified (written from memory, not checked against a pinned version):
`multi_asset`, `AssetSpec(key=...)`, `MaterializeResult(asset_key=...)` and a resource parameter
annotated with its class in the function of a multi-asset. This module does not use
`from __future__ import annotations` on purpose: that annotation is read at runtime.
"""

import re
from typing import Optional, Sequence

from dagster import (
    AssetExecutionContext,
    AssetSpec,
    MaterializeResult,
    MetadataValue,
    RetryPolicy,
    multi_asset,
)

from .resource import RunnelResource, raise_unless_succeeded


def stream_asset_name(stream: str) -> str:
    """The asset name of a stream: its characters outside `[A-Za-z0-9_]` become `_`."""
    return re.sub(r"[^A-Za-z0-9_]", "_", stream)


def runnel_assets(
    *,
    pipeline_path: str,
    streams: Sequence[str],
    name: str = "runnel_streams",
    retry_policy: Optional[RetryPolicy] = None,
):
    """A multi-asset that runs `runnel run` for `pipeline_path` and materializes one asset per stream.

    It needs the resource key `runnel`: `Definitions(assets=[...], resources={"runnel": RunnelResource()})`.
    """
    names = {stream: stream_asset_name(stream) for stream in streams}
    if not names:
        raise ValueError("a pipeline asset needs at least one stream")
    if len(set(names.values())) != len(names):
        raise ValueError(f"two streams map to one asset name: {sorted(names.values())}")

    @multi_asset(
        name=name,
        specs=[AssetSpec(key=asset_name) for asset_name in names.values()],
        retry_policy=retry_policy or RetryPolicy(max_retries=2, delay=60),
    )
    def _runnel_assets(context: AssetExecutionContext, runnel: RunnelResource):
        run = runnel.run_pipeline(
            pipeline_path, context.run_id, context.retry_number, log=context.log.info
        )
        raise_unless_succeeded(run)
        records = {stream: 0 for stream in names}
        sizes = {stream: 0 for stream in names}
        for output in run.result.get("outputs") or []:
            stream = output.get("stream") if isinstance(output, dict) else None
            if stream in records:
                records[stream] += int(output.get("records", 0))
                sizes[stream] += int(output.get("bytes", 0))
        for stream, asset_name in names.items():
            yield MaterializeResult(
                asset_key=asset_name,
                metadata={
                    "run_id": MetadataValue.text(str(run.outcome.run_id or "")),
                    "records": records[stream],
                    "bytes": sizes[stream],
                    "idle": run.outcome.idle,
                    "reused": run.outcome.reused,
                    "idempotency_key": MetadataValue.text(run.key),
                },
            )

    return _runnel_assets

# Windows operator commands

These examples use PowerShell and native Windows x86_64 executables for
`runnel`, `runnel-transform`, `runnel-enrich`, and `runnel-ops`. Set the paths to your binaries
and connection documents. The call operator `&` runs an executable stored in a
variable, including when its path contains spaces. Native Windows builds and
these commands have not yet been verified by the platform CI; use the supported
WSL/Linux path for production until they have been validated.

```powershell
$bin = 'C:\Runnel Tools\bin'
$runnel = Join-Path $bin 'runnel.exe'
$runnelTransform = Join-Path $bin 'runnel-transform.exe'
$runnelEnrich = Join-Path $bin 'runnel-enrich.exe'
$ops = Join-Path $bin 'runnel-ops.exe'

$repo = 'C:\Runnel Projects'
$raw = Join-Path $repo 'connections\pokemon\connection.yaml'
$project = Join-Path $repo 'connections\pokemon-transform\connection.yaml'
$enrich = Join-Path $repo 'connections\surveys-enriched\connection.yaml'
```

For fields that accept native file paths, use YAML single quotes around Windows
paths containing backslashes, such as an `extra_ca_file` of
`'C:\Runnel Projects\certs\private.pem'`. Keep GCS object prefixes and
secret references slash-delimited. The local directory destination currently
requires a slash-rooted namespace and does not accept native Windows drive or
UNC paths, including paths resolved from a relative destination path. Use a GCS
destination for the native examples. If you have a local secrets file, set
`RUNNEL_LOCAL_SECRETS_FILE` to its path. To set the instance memory used for sizing
estimates, set `RUNNEL_INSTANCE_MEMORY_BYTES` in the current PowerShell session.

```powershell
$env:RUNNEL_LOCAL_SECRETS_FILE = Join-Path $repo 'secrets.json'
$env:RUNNEL_INSTANCE_MEMORY_BYTES = '536870912'
```

Windows has no Linux cgroup or peak RSS probe. The explicit instance memory
value is decimal bytes and is used for sizing estimates. For GCS or managed
enrichment, configure the credentials and access required by the connection.

## Validate and run

```powershell
& $runnel validate --connection $raw
& $runnel run --connection $raw --idempotency-key 'pokemon-2026-11-28' --json
$runExit = $LASTEXITCODE

& $runnelTransform validate --connection $project
& $runnelTransform run --connection $project --idempotency-key 'pokemon-transform-2026-11-28' --json

& $runnelEnrich validate --connection $enrich
& $runnelEnrich plan --connection $enrich --json
& $runnelEnrich run --connection $enrich --idempotency-key 'calls-2026-11-28' --json
```

Run validation successfully before starting the corresponding run. `runnel-enrich plan`
estimates calls and cost. `runnel-enrich run` can incur provider charges. Use a new
idempotency key for a new logical run and reuse the original key when retrying it.
Capture `$LASTEXITCODE` immediately after each native command when scripting.
During a foreground run, press Ctrl+C in its console to request cooperative
cancellation. A run that completes cancellation reports exit code `4`.
`Stop-Process` forcibly terminates a process, so use Ctrl+C when you need the
run to record its cancellation.

The companions are their own executables: run `runnel-transform` and
`runnel-enrich` directly. `runnel transform` and `runnel enrich` only point to
them (they refuse with `RNL-COMMAND-MOVED` and exit code 2). `runnel serve` and
the MCP server find the companions in the directory of the running executable;
set the override variables if the executables live elsewhere.

```powershell
$env:RUNNEL_TRANSFORM_BIN = $runnelTransform
$env:RUNNEL_ENRICH_BIN = $runnelEnrich
& $runnelTransform validate --connection $project
& $runnelEnrich validate --connection $enrich
```

## Inspect runs and preview cleanup

For a GCS connection, set the bucket and connection ID from the configuration
and copy the run ID from the JSON run result. Include `--prefix` on both
inspection commands if the destination sets a prefix.

```powershell
$connection = 'CONNECTION_FILE'
$runId = '00000000-0000-0000-0000-000000000001'

& $runnel status --connection $connection --run-id $runId --json
& $ops history audit --connection $connection --json
& $ops gc --connection $raw --json
```

Garbage collection lists candidates by default; it deletes nothing without
`--delete`.

If you use a DuckDB destination, use executables built with the `duckdb`
feature. For dynamically linked executables, copy the matching Windows x86_64
`duckdb.dll` into the executable directory before running them. Pass the DuckDB
Connection document to `--connection`:

```powershell
& $runnel status --connection $connection --run-id $runId --json
& $ops history audit --connection $connection --json
```

See the [CLI reference](cli.md#exit-codes) for process exit codes.

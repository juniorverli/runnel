# Discovering and selecting streams from the terminal

Runnel has no orchestrator UI; the terminal is the control surface. Everything
here is local: nothing is sent to a server, and the result is a `pipeline.yaml`
you keep next to your source manifest.

## See what a source offers

```sh
runnel discover --pipeline ./pipeline.yaml
```

The output lists every stream the manifest declares, including streams a dynamic
resolver produces (`dynamic_streams`), each with `name`, `namespace`,
`supported_sync_modes`, `cursor_field`, `primary_key`, and `json_schema`. A
pipeline with `streams: []` makes `discover` list all of them. The list reflects
the manifest, not an endpoint: Runnel does not probe a bare URL, so a source such
as `https://pokeapi.co/api/v2/` needs a manifest that names its resources (a static
list, or a dynamic resolver over the index, which discovers all 51 PokeAPI
resources in one run).

A native manifest can declare `dynamic_streams`, an experimental feature that makes one
stream for each item of a list (see [example 16](../reference/runnel-manifest.md#16-dynamic-streams-experimental)).
Discovery lists those streams, and a selected stream whose item the list no longer holds is
reported, not dropped: the load stops with `RNL-STREAM-DYNAMIC-INSTANCE-MISSING` at the place of
the stream in the Pipeline's `streams`. Restore the item, or take the stream out of `streams`.

## Choose streams and sync modes

`runnel pipeline create` creates the repository, vendors the manifest and writes one
Pipeline document. It only accepts static streams and never contacts the source. See the
[CLI reference](../reference/cli.md#runnel-pipeline-create).

```sh
# every stream, full refresh
runnel pipeline create --pipeline pokemon --source pokeapi \
  --destination local --destination-value path=/var/lib/runnel/pokemon \
  --destination-value format=parquet --dir ./pipelines-repo --all --yes

# incremental where supported, full refresh elsewhere
# (a manifest of your own goes under ./pipelines-repo/manifests/<id>/manifest.yaml)
runnel pipeline create --pipeline events --source events \
  --destination gcs --destination-value bucket=example-bucket \
  --destination-value format=parquet --dir ./pipelines-repo \
  --all --mode incremental --yes

# named streams, each with its own mode
runnel pipeline create --pipeline selected --source events \
  --destination local --destination-value path=/var/lib/runnel/selected \
  --destination-value format=parquet --dir ./pipelines-repo \
  --stream items --stream events:incremental --source-value page_size=50 --yes

runnel validate --pipeline ./pipelines-repo/pipelines/selected/pipeline.yaml
```

An unknown name or unsupported mode is refused before any files are installed.
`--source-value` and `--destination-value` accept non-secret `NAME=VALUE` pairs. A secret is
given only as a reference, with `--source-secret` or `--destination-secret`; the command never
reads or writes its value.

On a terminal, `runnel pipeline create` asks for each required value no flag gave (with
`--interactive`, for the optional ones without a default too) and prints the equivalent flags
command; without a terminal, or with `--yes`, it never asks and names every missing value with
its flag.

`discover`, `dry-run` and `read` apply the same selection checks as `validate`:
an undeclared or duplicate stream, or an incompatible sync mode, fails with a
`RNL-STREAM-*` or `RNL-SYNC-MODE-*` code before any request.

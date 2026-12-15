# Docker Compose: load PokeAPI into PostgreSQL

![A glowing source feeds a channel of fish-shaped rows that runs to a pool beside a database card.](../assets/runnel-scene-channel-only.svg)

[`deploy/compose/compose.yaml`](../../deploy/compose/compose.yaml) runs PostgreSQL 17 and one `runnel` load of the bundled [PokeAPI source](../../sources/pokeapi/manifest.yaml) into it. `runnel` alone does the load; no companion tool runs.

> **Validated as a file, not run.** The file was checked against the Compose specification schema. It has not been run: its image is built by [`deploy/Dockerfile`](../../deploy/Dockerfile) in the release profile, and that build was not made for this example. Neither `docker compose config` nor `podman compose config` was available on the host that checked it. Expect to fix details when you run it for the first time, and [open an issue](https://github.com/juniorverli/runnel/issues) if the file is wrong.

## What it starts

| Service | What it does |
| --- | --- |
| `postgres` | PostgreSQL 17 with the database `runnel`, the role `runnel` and a volume for its data. It is ready when `pg_isready` answers. |
| `create` | Writes the Pipeline `pokeapi-postgres` into the `bundle` volume with `runnel pipeline create`, then exits. |
| `run` | Runs `runnel run` on that Pipeline once the `create` service has completed, then exits. |

`create` and `run` use one image, built from `deploy/Dockerfile` with `RUNNEL_FEATURES=http,postgres-destination`: the [HTTP source](../reference/sources/api.md) and the [PostgreSQL destination](../reference/destinations/postgres.md), which are separate [build features](build-features.md). The image runs as the user `runnel` and holds the bundled manifests under `/usr/share/runnel/manifests/`, so `--source pokeapi` finds the PokeAPI manifest ([release image](release-image.md)).

The two `runnel` services share the network of the `postgres` service (`network_mode: "service:postgres"`), so they reach the database at `localhost`. That is deliberate: the PostgreSQL destination accepts `ssl_mode: disable` only for a loopback host. For a database at another host name, leave `ssl_mode` out and give the server a certificate, because the default is TLS with host name verification ([TLS](../reference/destinations/postgres.md#tls)).

## The password

The Pipeline holds a reference, never the password: `password_secret: env:POSTGRES_PASSWORD`. Compose gives the variable to the `postgres` service, which uses it to create the role, and to the two `runnel` services, which read it through the reference ([`env:` references](build-features.md#environment-secret-references)).

Copy [`.env.example`](../../deploy/compose/.env.example) to `.env` beside `compose.yaml` and replace the placeholder. Compose stops with a message when the variable is not set. `.env` is ignored by Git; do not commit it.

## Run it

```sh
cd deploy/compose
cp .env.example .env     # replace the placeholder password
docker compose up --build --exit-code-from run
```

The first run builds the image, which compiles `runnel`, `runnel-ops`, `runnel-transform`, `runnel-enrich` and `runnel-mcp` in the release profile, so the build is long. The command ends with the exit code of `run`.

Each run replaces the table `runnel_pokemon` with the current list, as the `overwrite` write mode says. The table also holds the `_runnel_*` control columns of the [output contract](../reference/output-contract.md). To read a record, start the database again; its data is in the `postgres-data` volume:

```sh
docker compose up --detach postgres
docker compose exec postgres psql --username runnel --dbname runnel \
  --command 'SELECT _runnel_data_json FROM runnel_pokemon LIMIT 1'
docker compose down --volumes     # removes the database and the bundle
```

## What this example does not cover

- **Pinning.** `deploy/Dockerfile` pins its base images by digest. The file refers to `postgres:17` by tag; pin it by digest for a deployment you keep ([release procedure](release.md#base-images)).
- **Scheduling.** Compose runs the load once. To repeat it, run `docker compose up` from a scheduler; see [orchestrators](orchestrators.md).
- **Other services.** The [PostgreSQL destination](../reference/destinations/postgres.md) was tested against PostgreSQL 17 servers, not against a managed service.

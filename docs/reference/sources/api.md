# HTTP API (`api`) source

The `api` source type reads an HTTP API described by a manifest. Any API is a source once a manifest describes it; Runnel never executes custom code from a manifest.

- [Create a connector from documentation](../../operations/connector-from-documentation.md): `runnel manifest create`, `manifest import --from openapi` and the MCP prompt `create_connector`.
- [Manifest reference](../runnel-manifest.md): authentication, pagination, record path, cursor and schemas.
- [Streaming forms](../streaming-webhooks.md) and [gRPC streaming](../streaming-grpc.md): reading a stream where an API offers one.
- [Bring your own Airbyte manifest](../../compatibility/bring-your-own-airbyte-manifest.md): the import path.

## At a glance

| Fact | api |
|---|---|
| Status | Tested. |
| Cargo feature | `http` (default build) |
| Sync modes | `full_refresh`; `incremental` by the cursor a manifest stream declares. |
| Change capture | No. Where an API offers a stream, a manifest stream can read it (server-sent events, NDJSON, WebSocket, webhooks, gRPC); those forms are experimental and `incremental` only. |
| What a stream is | One stream of a manifest: an API resource, such as a list endpoint. |
| Required settings | A manifest: `base_url`, `auth` and `streams`. The Connection names it by id. |
| Against a real server | The tests run against loopback servers. The quickstart reads the public PokeAPI. No other third-party API is run by this repository's tests. |

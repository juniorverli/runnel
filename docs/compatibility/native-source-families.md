# Native source-family coverage

This inventory separates Airbyte's catalog connectors from Runnel's family
adapters. A family adapter supports its own documented Runnel connection
contract; it says nothing about any Airbyte connector definition in that family.

| Family adapter | Status | Runnel document | Authentication | Offline evidence | Runtime evidence | Unsupported behavior |
| --- | --- | --- | --- | --- | --- | --- |
| PostgreSQL | Scalar and JSON/JSONB source implemented; log-based CDC (`replication_method: cdc`) implemented; prior PostgreSQL 17 five-check pass; resumed verification tracked separately | [`postgres-source.md`](../reference/sources/postgres.md) | Username/password through `connection.secrets.password`; TLS verified by system roots and hostname by default | Document/TLS/identifier contracts; decoder precision/duplicate-key checks; explicit disposable-selection guard; host-only payload/declared JSON round trips through real Avro/Parquet | Five exact SQL tests cover snapshot/resume, JSON values, cursor boundaries, budgets and committed publication/retry. Previous actual pass: A7 result. Separate source-memory samples: A4 report. Current host/hosted boundary: resumed report. | AWS IAM auth; SQL domain types and unlisted types; duplicate-key JSON values; invalid Unicode/deep JSON; composite cursors; late equal/below-boundary changes; deletes in cursor mode; concurrent DDL protocol; connection pooling |

The baseline local adapter test proves snapshot and resume behavior, while the shared
core fenced-commit tests prove source failure, cancellation, and sink failure
leave the existing destination view and cursor unchanged through the common
adapter contract. The prior server evidence used a disposable loopback container
and made no cloud calls. Resumed local checks keep Docker/Linux VMs off,
exercise host-only formats and require a separately selected disposable database
for SQL tests; they do not silently connect to an ambient service.

The final integration report records the reviewed snapshot and disposable PostgreSQL result. Cloud-managed variants and the unsupported behaviors above are not certified by that test. Future extensions follow the integration roadmap.

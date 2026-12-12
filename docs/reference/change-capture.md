# Change capture

**Experimental.** Change capture (`replication_method: cdc`) is implemented for PostgreSQL, MySQL, SQL Server and BigQuery. It is tested against stand-ins, and PostgreSQL and MySQL each have one test that runs against a real server. Behaviour and settings may change before 0.1.0. Delivery is at-least-once.

A source that sets `replication_method: cdc` reads the change log of the database instead of querying the tables. Each record carries `_runnel_cdc_op`, `_runnel_cdc_cursor` and `_runnel_cdc_deleted_at`; the [output contract](output-contract.md#change-capture-fields) defines them.

## What each database needs

| Source | Needs | Limit |
| --- | --- | --- |
| PostgreSQL | Logical replication. [PostgreSQL source](sources/postgres.md) describes the slot, the snapshot and the refusal of a lost slot. | The first snapshot can wait up to 60 seconds for transactions that were open when it began. A `TRUNCATE` of a captured table is emitted as a marker row with `_runnel_cdc_op` set to `t`; schema changes are not emitted. |
| MySQL | `binlog_format` set to `ROW`, full row images (`binlog_row_image` set to `FULL`), and the `RELOAD` privilege (or `FLUSH_TABLES` on 8.0 and later) at the global level. | The snapshot and the binlog position describe the same point. A run is refused when these settings do not hold. |
| SQL Server | Change Tracking on the tables, and `ALLOW_SNAPSHOT_ISOLATION` on in the database. | The read runs in one snapshot-isolation transaction. Capture is refused without it. |
| BigQuery | The table option `enable_change_history`, and a committed position inside the time travel window. | The first snapshot is read as of ten minutes before the run. Later reads use `CHANGES()` in intervals of at most one day that end ten minutes before the current time. A change committed exactly at an interval boundary can be delivered again. |

## Related

- [Delivery guarantees](delivery-guarantees.md) says what a commit makes visible and where duplicates can appear.
- [SQL Server destination](destinations/mssql.md) and [MySQL destination](destinations/mysql.md) describe the destinations that take change records.

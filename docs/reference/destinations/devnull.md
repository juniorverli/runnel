# devnull destination

Reads the source and discards every record. Use it to test a manifest or to measure a source. Full refresh only.

## At a glance

| Fact | devnull |
|---|---|
| Evidence | Tested. |
| Stability | Stable |
| Cargo feature | Always compiled |
| Full refresh write modes | `append`, `overwrite`, `overwrite_deduped` |
| Incremental write modes | none |
| Deduplication | No. The modes are accepted and nothing is stored. |
| Formats | none |
| How a commit becomes visible | None. Nothing is stored and no committed view exists. |
| Schema drift | No. The destination keeps no typed columns to change. |
| `runnel repair` | No. `runnel repair` is refused with `RNL-REPAIR-DESTINATION-UNSUPPORTED`. |
| Quality-check results stored | No. Checks run, and a result is not stored. |
| Operations | `status`: no. `state reset`: no. `gc`: no. `repartition`: no. |
| Required settings | none |
| Against a live service | Runs anywhere; it discards every record. |

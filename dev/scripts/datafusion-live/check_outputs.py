#!/usr/bin/env python3
"""Checks the Parquet files of one transform output table against what its connection declares.

Run with `python3 -E check_outputs.py TABLE FILE...`. Prints one PASS or FAIL line per check:
the declared columns and types, the `_runnel_*` columns the destination profile adds, nullability
as declared, one row per primary key, and that no declared column is missing or extra. Exit status
is 1 when any check fails. Every file must have the same schema.
"""

import sys

import pyarrow as pa
import pyarrow.parquet as pq

TS = pa.timestamp("us", tz="UTC")
I64, STR, BOOL = pa.int64(), pa.string(), pa.bool_()

# column -> (type, nullable), and the primary key, of each output table of the proof.
DECLARED = {
    "ability_holder": (
        {
            "ability_id": (I64, True),
            "ability_name": (STR, True),
            "pokemon_id": (I64, True),
            "pokemon_name": (STR, True),
            "is_hidden": (BOOL, True),
            "slot": (I64, True),
            "ability_rank": (I64, True),
            "abilities_in_window": (I64, False),
        },
        ["ability_id", "pokemon_id"],
    ),
    "type_membership": (
        {
            "type_id": (I64, True),
            "type_key": (STR, True),
            "type_name": (STR, True),
            "pokemon_id": (I64, True),
            "pokemon_name": (STR, True),
            "slot": (I64, True),
            "slot_kind": (STR, True),
            "listed_name": (STR, True),
            "listed_id": (I64, True),
        },
        ["type_id", "pokemon_id"],
    ),
    "type_summary": (
        {
            "type_id": (I64, True),
            "type_name": (STR, True),
            "damage_class": (STR, True),
            "member_count": (I64, False),
            "primary_count": (I64, True),
            "avg_slot": (pa.decimal128(10, 3), True),
            "big_decimal": (pa.decimal128(38, 6), True),
            "size_class": (STR, True),
            "extracted_at": (TS, True),
        },
        ["type_id"],
    ),
    "pokemon_rows": (
        {
            "source_raw_id": (STR, True),
            "pokemon_id": (I64, True),
            "pokemon_key": (STR, True),
            "json_name": (STR, True),
            "name_class": (STR, True),
            "weighted_id": (pa.decimal128(14, 2), True),
            "extracted_at": (TS, True),
            "tenth_name": (STR, True),
        },
        ["source_raw_id"],
    ),
    "pokemon_segments": (
        {"source_raw_id": (STR, True), "segment": (STR, True), "ordinal": (I64, True)},
        ["source_raw_id", "ordinal"],
    ),
    "pokemon_by_initial": (
        {
            "initial": (STR, True),
            "pokemon_rows": (I64, False),
            "distinct_urls": (I64, True),
            "min_id": (I64, True),
            "max_id": (I64, True),
        },
        ["initial"],
    ),
}
# The columns the destination profile `runnel` adds to every row.
RUNNEL_COLUMNS = [
    "_runnel_data_json",
    "_runnel_raw_id",
    "_runnel_extracted_at",
    "_runnel_loaded_at",
    "_runnel_metadata_json",
    "_runnel_generation_id",
]


def main(argv):
    table, files = argv[1], argv[2:]
    declared, key = DECLARED[table]
    failures = 0

    def check(name, ok, detail=""):
        nonlocal failures
        print(("PASS " if ok else "FAIL ") + f"{table}: {name} {detail}".rstrip())
        failures += 0 if ok else 1

    tables = [pq.read_table(path) for path in files]
    check("output objects exist", len(tables) > 0, f"files={len(tables)}")
    if not tables:
        return 1
    schemas = {t.schema.to_string() for t in tables}
    check("every object has one schema", len(schemas) == 1, f"schemas={len(schemas)}")
    schema = tables[0].schema
    print(f"INFO {table}: schema = " + "; ".join(f"{f.name}:{f.type}{'' if f.nullable else ' not null'}" for f in schema))
    names = [f.name for f in schema]
    for column, (kind, nullable) in declared.items():
        if column not in names:
            check(f"declared column {column} present", False)
            continue
        field = schema.field(column)
        check(f"column {column} type", field.type == kind, f"declared={kind} actual={field.type}")
        check(f"column {column} nullability", field.nullable == nullable, f"declared nullable={nullable} actual={field.nullable}")
    business = [n for n in names if not n.startswith("_runnel_") and n != "_runnel_data_json"]
    check("no undeclared business column", sorted(business) == sorted(declared), f"extra={sorted(set(business) - set(declared))}")
    runnel = [n for n in names if n.startswith("_runnel_")]
    check("_runnel_* columns the destination profile adds", len(runnel) > 0, f"columns={runnel}")
    combined = pa.concat_tables(tables)
    rows = combined.num_rows
    keys = {tuple(r[k] for k in key) for r in combined.select(key).to_pylist()}
    check("one row per primary key", len(keys) == rows, f"rows={rows} distinct_keys={len(keys)} key={key}")
    for column, (_, nullable) in declared.items():
        if column in names and not nullable:
            nulls = combined.column(column).null_count
            check(f"required column {column} holds no null", nulls == 0, f"nulls={nulls}")
    for column in key:
        nulls = combined.column(column).null_count
        check(f"primary key column {column} holds no null", nulls == 0, f"nulls={nulls}")
    for column in names:
        if column in declared:
            nulls = combined.column(column).null_count
            print(f"INFO {table}: {column} nulls={nulls}/{rows}")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))

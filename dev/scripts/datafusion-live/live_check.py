#!/usr/bin/env python3
"""Checks the outputs of the changed-SQL pass (changed-sql.sh) against Python, without DataFusion.

Run with `python3 -E live_check.py SPEC.json`. The spec is JSON:

  {"windows": [{"pokemon": ["a.parquet"], "type": ["b.parquet"]}],   # raw files of each transform run
   "hash_names": ["out.parquet"], "pokemon_type": ["out.parquet"]}   # the output files of the view

It computes `hash_names` (substr, md5, lower, trim, upper, CASE) and `pokemon_type` (a join of the
pokemon list and the type details on the Pokemon id in its URL) per window, and compares every column of
every row, keyed on the primary key. It also checks that every column of `hash_names` is a plain
`string` in the Parquet file. Exit status 1 on any difference.
"""

import hashlib
import json
import sys

import pyarrow as pa
import pyarrow.parquet as pq


def rows(files):
    out = []
    for path in files:
        out.extend(pq.read_table(path).to_pylist())
    return out


def expected(windows):
    hashed, joined = {}, {}
    for window in windows:
        for row in rows(window["pokemon"]):
            name = row["name"]
            hashed[row["_runnel_raw_id"]] = {
                "source_raw_id": row["_runnel_raw_id"],
                "prefix": name[:3],
                "name_md5": hashlib.md5(name.encode()).hexdigest(),
                "lowered": name.strip().lower(),
                "shouted": name.upper() if len(name) > 6 else name,
            }
        types = {t["id"]: t["name"] for t in rows(window.get("type", []))}
        for row in rows(window["pokemon"]):
            number = int(row["url"].split("/")[6])
            if number in types:
                joined[row["name"]] = {"pokemon_name": row["name"], "type_name": types[number]}
    return {"hash_names": hashed, "pokemon_type": joined}


def main(argv):
    with open(argv[1], encoding="utf-8") as handle:
        spec = json.load(handle)
    want = expected(spec["windows"])
    failures = 0
    for table, keyed in want.items():
        files = spec[table]
        actual_rows = rows(files)
        key = "source_raw_id" if table == "hash_names" else "pokemon_name"
        actual = {r[key]: {k: v for k, v in r.items() if not k.startswith("_runnel_") and k != "_runnel_data_json"} for r in actual_rows}
        ok = actual == keyed and len(actual_rows) == len(keyed)
        print(("PASS " if ok else "FAIL ") + f"{table}: rows actual={len(actual_rows)} expected={len(keyed)} equal={actual == keyed}")
        failures += 0 if ok else 1
        if files:
            for path in files:
                schema = pq.read_table(path).schema
                for field in schema:
                    if field.name.startswith("_runnel_") or field.name == "_runnel_data_json":
                        continue
                    plain = field.type == pa.string()
                    print(("PASS " if plain else "FAIL ") + f"{table}.{field.name}: type {field.type}")
                    failures += 0 if plain else 1
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))

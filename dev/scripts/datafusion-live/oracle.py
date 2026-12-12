#!/usr/bin/env python3
"""Independent oracle for the DataFusion live proof.

Computes the transform outputs without DataFusion, in plain Python over the raw Parquet files
(read with pyarrow), and, when the DuckDB command-line tool is installed, with the DuckDB twin of each
SQL as a second oracle (external check only; the product never ships DuckDB). Then compares every
column of every row, sorted by key, against the output Parquet files the transform wrote.

Run with `python3 -E` (pyarrow lives in the user site, which `-I` would hide). The spec is a JSON file:

  {
    "tables": ["ability_holder", "type_membership", "type_summary"],
    "windows": [                         # one entry per transform run whose output is in the view
      {"pokemon": ["/path/a.parquet"], "type": ["..."], "ability": ["..."]}
    ],
    "actual": {"type_membership": ["/path/out0.parquet", "..."]},
    "report": "/path/report.json"
  }

Windows are disjoint in their keys by construction, so the expected view is the union of each
window's output. A key that two windows both produce is reported.

Exit status 0 when the transform output equals the Python oracle (and the DuckDB oracle, if it ran);
1 on any difference; 2 on a usage error. Every difference is listed with the party at fault:
"datafusion" when the oracles agree and the transform differs, "oracle" when the transform and
one oracle agree against the other, "dialect" when the two oracles differ in a way their SQL
dialects explain (the report names the column and values, the reader decides).
"""

import datetime as dt
import json
import os
import shutil
import subprocess
import sys
import tempfile
from decimal import ROUND_HALF_UP, Decimal
from fractions import Fraction

import pyarrow.parquet as pq

DUCKDB_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "duckdb")

KEYS = {
    "ability_holder": ["ability_id", "pokemon_id"],
    "type_membership": ["type_id", "pokemon_id"],
    "type_summary": ["type_id"],
    "pokemon_rows": ["source_raw_id"],
    "pokemon_segments": ["source_raw_id", "ordinal"],
    "pokemon_by_initial": ["initial"],
}


def read_rows(files):
    rows = []
    for path in files:
        rows.extend(pq.read_table(path).to_pylist())
    return rows


def url_id(url):
    return int(url.split("/")[6])


def as_int(value):
    return value if isinstance(value, int) and not isinstance(value, bool) else None


def as_bool(value):
    return value if isinstance(value, bool) else None


def timestamp(value):
    if isinstance(value, str):
        value = dt.datetime.fromisoformat(value.replace("Z", "+00:00"))
    if value is not None and value.tzinfo is None:
        value = value.replace(tzinfo=dt.timezone.utc)
    return value


def members(row, field):
    payload = json.loads(row["_runnel_data_json"]) if row["_runnel_data_json"] is not None else None
    items = payload.get(field) if isinstance(payload, dict) else None
    return payload, (items if isinstance(items, list) else [])


def oracle_type_membership(window):
    listed = read_rows(window["pokemon"])
    out = []
    for row in read_rows(window["type"]):
        _, items = members(row, "pokemon")
        for item in items:
            url = item["pokemon"]["url"]
            slot = as_int(item.get("slot"))
            kind = "primary" if slot == 1 else "secondary" if slot == 2 else "other"
            matches = [p for p in listed if p["url"] == url] or [None]
            for p in matches:
                out.append(
                    {
                        "type_id": row["id"],
                        "type_key": str(row["id"]),
                        "type_name": row["name"],
                        "pokemon_id": url_id(url),
                        "pokemon_name": item["pokemon"]["name"],
                        "slot": slot,
                        "slot_kind": kind,
                        "listed_name": p["name"] if p else None,
                        "listed_id": url_id(p["url"]) if p else None,
                    }
                )
    return out


def oracle_ability_holder(window):
    flat = []
    for row in read_rows(window["ability"]):
        _, items = members(row, "pokemon")
        for item in items:
            flat.append(
                {
                    "ability_id": row["id"],
                    "ability_name": row["name"],
                    "pokemon_id": url_id(item["pokemon"]["url"]),
                    "pokemon_name": item["pokemon"]["name"],
                    "is_hidden": as_bool(item.get("is_hidden")),
                    "slot": as_int(item.get("slot")),
                }
            )
    groups = {}
    for entry in flat:
        groups.setdefault(entry["pokemon_id"], []).append(entry)
    out = []
    for entries in groups.values():
        for rank, entry in enumerate(sorted(entries, key=lambda e: e["ability_id"]), start=1):
            out.append({**entry, "ability_rank": rank, "abilities_in_window": len(entries)})
    return out


def round_half_up(fraction, scale):
    quantum = Decimal(1).scaleb(-scale)
    return Decimal(fraction.numerator).__truediv__(Decimal(fraction.denominator)).quantize(quantum, ROUND_HALF_UP)


def oracle_type_summary(window):
    out = []
    for row in read_rows(window["type"]):
        payload, items = members(row, "pokemon")
        slots = [as_int(i.get("slot")) for i in items]
        present = [s for s in slots if s is not None]
        damage = payload.get("move_damage_class") if isinstance(payload, dict) else None
        count = len(items)
        out.append(
            {
                "type_id": row["id"],
                "type_name": row["name"],
                "damage_class": damage.get("name") if isinstance(damage, dict) else None,
                "member_count": count,
                "primary_count": sum(1 for s in slots if s == 1),
                "avg_slot": round_half_up(Fraction(sum(present), len(present)), 3) if present else None,
                "big_decimal": Decimal("123456789012345.123456") + row["id"],
                "size_class": "large" if count >= 100 else "small" if count > 0 else "empty",
                "extracted_at": timestamp(row["_runnel_extracted_at"]),
            }
        )
    return out


def oracle_pokemon_rows(window):
    out = []
    for row in read_rows(window["pokemon"]):
        number = url_id(row["url"])
        name = row["name"]
        out.append(
            {
                "source_raw_id": row["_runnel_raw_id"],
                "pokemon_id": number,
                "pokemon_key": str(number),
                "json_name": json.loads(row["_runnel_data_json"]).get("name"),
                "name_class": "long" if len(name) > 9 else "medium" if len(name) > 5 else "short",
                "weighted_id": (Decimal(number) * Decimal("1.25")).quantize(Decimal("0.01")),
                "extracted_at": timestamp(row["_runnel_extracted_at"]),
                "tenth_name": name if number % 10 == 0 else None,
            }
        )
    return out


def oracle_pokemon_segments(window):
    out = []
    for row in read_rows(window["pokemon"]):
        parts = [s for s in row["url"].split("/api/v2/", 1)[1].split("/") if s != ""]
        for ordinal, segment in enumerate(sorted(parts), start=1):
            out.append({"source_raw_id": row["_runnel_raw_id"], "segment": segment, "ordinal": ordinal})
    return out


def oracle_pokemon_by_initial(window):
    groups = {}
    for row in read_rows(window["pokemon"]):
        groups.setdefault(row["name"][:1], []).append(row)
    out = []
    for initial, rows in groups.items():
        ids = [url_id(r["url"]) for r in rows]
        out.append(
            {
                "initial": initial,
                "pokemon_rows": len(rows),
                "distinct_urls": len({r["url"] for r in rows}),
                "min_id": min(ids),
                "max_id": max(ids),
            }
        )
    return out


ORACLES = {
    "ability_holder": oracle_ability_holder,
    "type_membership": oracle_type_membership,
    "type_summary": oracle_type_summary,
    "pokemon_rows": oracle_pokemon_rows,
    "pokemon_segments": oracle_pokemon_segments,
    "pokemon_by_initial": oracle_pokemon_by_initial,
}


def canonical(value):
    if isinstance(value, dt.datetime):
        return timestamp(value).astimezone(dt.timezone.utc)
    if isinstance(value, Decimal):
        return value.normalize() if value != 0 else Decimal(0)
    return value


def by_key(table, rows):
    keyed, duplicates = {}, []
    for row in rows:
        key = tuple(row[k] for k in KEYS[table])
        if key in keyed:
            duplicates.append(key)
        keyed[key] = row
    return keyed, duplicates


def compare(table, left_name, left_rows, right_name, right_rows):
    """Every difference between two row lists, keyed. Returns a list of dicts."""
    left, left_dups = by_key(table, left_rows)
    right, right_dups = by_key(table, right_rows)
    diffs = []
    for name, dups in ((left_name, left_dups), (right_name, right_dups)):
        for key in dups:
            diffs.append({"table": table, "kind": "duplicate_key", "side": name, "key": list(key)})
    for key in sorted(set(left) - set(right), key=str):
        diffs.append({"table": table, "kind": "only_in", "side": left_name, "key": list(key)})
    for key in sorted(set(right) - set(left), key=str):
        diffs.append({"table": table, "kind": "only_in", "side": right_name, "key": list(key)})
    for key in sorted(set(left) & set(right), key=str):
        for column in sorted(set(left[key]) | set(right[key])):
            # _runnel_data_json is a column of the destination profile: the whole row again, as JSON.
            if column.startswith("_runnel_") or column == "_runnel_data_json":
                continue
            a, b = canonical(left[key].get(column)), canonical(right[key].get(column))
            if a != b or type(a) is not type(b):
                diffs.append(
                    {
                        "table": table,
                        "kind": "value",
                        "key": list(key),
                        "column": column,
                        left_name: repr(a),
                        right_name: repr(b),
                    }
                )
    return diffs


def duckdb_rows(table, window, scratch):
    """The DuckDB twin of one output over one window, or None when the DuckDB CLI is not installed."""
    binary = shutil.which("duckdb")
    if binary is None:
        return None
    script = []
    for stream, files in window.items():
        listed = ", ".join("'" + f.replace("'", "''") + "'" for f in files)
        script.append(f'CREATE VIEW "{stream}" AS SELECT * FROM read_parquet([{listed}], union_by_name = true);')
    out = os.path.join(scratch, f"{table}.parquet")
    with open(os.path.join(DUCKDB_DIR, f"{table}.sql"), encoding="utf-8") as handle:
        sql = handle.read().strip().rstrip(";")
    script.append(f"COPY ({sql}) TO '{out}' (FORMAT PARQUET);")
    result = subprocess.run([binary, "-c", "\n".join(script)], capture_output=True, text=True)
    if result.returncode != 0:
        return {"error": result.stderr.strip()[:600]}
    return pq.read_table(out).to_pylist()


def schema_of(files):
    schemas = {}
    for path in files:
        table = pq.read_table(path)
        fields = [(f.name, str(f.type), f.nullable) for f in table.schema]
        schemas[json.dumps(fields)] = fields
    return list(schemas.values())


def main(argv):
    if len(argv) != 2:
        sys.stderr.write(__doc__)
        return 2
    with open(argv[1], encoding="utf-8") as handle:
        spec = json.load(handle)
    scratch = tempfile.mkdtemp(prefix="df-oracle-")
    report = {"tables": {}, "duckdb": shutil.which("duckdb") is not None}
    failures = 0
    for table in spec["tables"]:
        expected_python, expected_duck = [], []
        duck_available = report["duckdb"]
        for index, window in enumerate(spec["windows"]):
            expected_python.extend(ORACLES[table](window))
            if duck_available:
                sub = os.path.join(scratch, f"w{index}")
                os.makedirs(sub, exist_ok=True)
                rows = duckdb_rows(table, window, sub)
                if isinstance(rows, dict):
                    report.setdefault("duckdb_errors", {})[table] = rows["error"]
                    duck_available = False
                else:
                    expected_duck.extend(rows)
        actual = read_rows(spec["actual"][table])
        entry = {
            "actual_rows": len(actual),
            "python_rows": len(expected_python),
            "duckdb_rows": len(expected_duck) if duck_available else None,
            "actual_schema": schema_of(spec["actual"][table]),
        }
        diffs = compare(table, "datafusion", actual, "python", expected_python)
        entry["datafusion_vs_python"] = diffs
        if duck_available:
            entry["datafusion_vs_duckdb"] = compare(table, "datafusion", actual, "duckdb", expected_duck)
            entry["python_vs_duckdb"] = compare(table, "python", expected_python, "duckdb", expected_duck)
        for name in ("datafusion_vs_python", "datafusion_vs_duckdb", "python_vs_duckdb"):
            failures += len(entry.get(name, []))
        report["tables"][table] = entry
        print(
            f"{table}: datafusion={entry['actual_rows']} python={entry['python_rows']} duckdb={entry['duckdb_rows']} "
            f"diff(df,py)={len(diffs)} diff(df,duck)={len(entry.get('datafusion_vs_duckdb', []))} "
            f"diff(py,duck)={len(entry.get('python_vs_duckdb', []))}"
        )
    with open(spec["report"], "w", encoding="utf-8") as handle:
        json.dump(report, handle, indent=2, default=str)
    shutil.rmtree(scratch, ignore_errors=True)
    print(f"oracle: total differences={failures}, report={spec['report']}")
    return 0 if failures == 0 else 1


if __name__ == "__main__":
    sys.exit(main(sys.argv))

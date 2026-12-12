"""Reads the Parquet files of one profile's view back with the DuckDB CLI and prints a JSON evidence record.

usage: python3 -I verify.py FILES_TXT RAW_ID_COLUMN EXTRACTED_COLUMN

FILES_TXT lists the local Parquet files of the view, oldest first (one per run). Everything is read
through DuckDB: parquet_schema() for the physical and logical types and the repetition (nullability),
then SQL over the rows. The files are data; nothing in them is executed.
"""
import json
import subprocess
import sys

if len(sys.argv) != 4:
    raise SystemExit("usage: python3 -I verify.py FILES_TXT RAW_ID_COLUMN EXTRACTED_COLUMN")

with open(sys.argv[1], encoding="utf-8") as handle:
    files = [line.strip() for line in handle if line.strip()]
if not files:
    raise ValueError(f"FILES_TXT {sys.argv[1]!r} contains no file paths")

raw_col, ts_col = sys.argv[2], sys.argv[3]
if not raw_col or not ts_col:
    raise ValueError("RAW_ID_COLUMN and EXTRACTED_COLUMN must be non-empty")


def q(sql):
    out = subprocess.run(["duckdb", "-json", "-c", sql], check=True, capture_output=True, text=True).stdout
    return json.loads(out) if out.strip() else []


def lit(path):
    if not path or "'" in path or "\x00" in path:
        raise ValueError(f"invalid path literal for SQL: {path!r}")
    return f"'{path}'"


def ident(name):
    if not name or "\x00" in name:
        raise ValueError(f"invalid SQL identifier: {name!r}")
    return '"' + name.replace('"', '""') + '"'


evidence = {"files": []}
for path in files:
    schema = q(
        "SELECT name, type, repetition_type, converted_type, logical_type, num_children "
        f"FROM parquet_schema({lit(path)}) WHERE name <> 'duckdb_schema' AND num_children IS NULL"
    )
    meta = q(f"SELECT num_rows, num_row_groups, created_by FROM parquet_file_metadata({lit(path)})")[0]
    codec = q(f"SELECT DISTINCT compression FROM parquet_metadata({lit(path)})")
    evidence["files"].append(
        {
            "file": path.rsplit("/", 1)[-1],
            "schema": schema,
            "rows": meta["num_rows"],
            "row_groups": meta["num_row_groups"],
            "created_by": meta["created_by"],
            "compression": [c["compression"] for c in codec],
        }
    )

union = ", ".join(lit(p) for p in files)
cols = q(f"DESCRIBE SELECT * FROM read_parquet([{union}], union_by_name = true)")
evidence["columns"] = [{"name": c["column_name"], "duckdb_type": c["column_type"], "null": c["null"]} for c in cols]
names = [c["column_name"] for c in cols]
evidence["same_columns_in_every_file"] = len({tuple(c["name"] for c in f["schema"]) for f in evidence["files"]}) == 1
evidence["same_types_in_every_file"] = (
    len({tuple((c["name"], c["type"], c["logical_type"], c["repetition_type"]) for c in f["schema"]) for f in evidence["files"]})
    == 1
)

q_raw_col = ident(raw_col)
q_ts_col = ident(ts_col)
q_id = ident("id")

per_file = []
for index, path in enumerate(files):
    sel = ", ".join(
        [
            "count(*) AS rows",
            f"count(DISTINCT {q_raw_col}) AS distinct_raw_ids",
            f"min({q_ts_col}) AS min_extracted_at",
            f"max({q_ts_col}) AS max_extracted_at",
            f"min({q_id}) AS min_id" if "id" in names else "NULL AS min_id",
            f"max({q_id}) AS max_id" if "id" in names else "NULL AS max_id",
        ]
        + [f"count(*) - count({ident(n)}) AS nulls_{i}" for i, n in enumerate(names)]
    )
    row = q(f"SELECT {sel} FROM read_parquet({lit(path)})")[0]
    nulls = {names[i]: row.pop(f"nulls_{i}") for i in range(len(names))}
    row["null_counts"] = nulls
    row["extracted_at_typeof"] = q(f"SELECT typeof({q_ts_col}) AS t FROM read_parquet({lit(path)}) LIMIT 1")[0]["t"]
    per_file.append(row)
evidence["per_file"] = per_file

allrows = q(
    f"SELECT count(*) AS rows, count(DISTINCT {q_raw_col}) AS distinct_raw_ids"
    + (f", count(DISTINCT {q_id}) AS distinct_ids" if "id" in names else "")
    + f" FROM read_parquet([{union}], union_by_name = true)"
)[0]
evidence["all"] = allrows

# A raw id looks like a UUID: version nibble and shape.
sample = q(
    f"SELECT {q_raw_col} AS raw_id, typeof({q_raw_col}) AS t, length({q_raw_col}::VARCHAR) AS len, "
    f"substr({q_raw_col}::VARCHAR, 15, 1) AS version_nibble FROM read_parquet([{union}], union_by_name = true) LIMIT 3"
)
evidence["raw_id_sample"] = sample
versions = q(
    f"SELECT substr({q_raw_col}::VARCHAR, 15, 1) AS v, count(*) AS n FROM read_parquet([{union}], union_by_name = true) GROUP BY 1 ORDER BY 1"
)
evidence["raw_id_versions"] = versions

# The first row of each file, every column, as text (the meta and data columns are JSON text).
first = []
order_col = q_id if "id" in names else q_raw_col
for path in files:
    rows = q(f"SELECT * FROM read_parquet({lit(path)}) ORDER BY {order_col} LIMIT 1")
    first.append(rows[0] if rows else None)
evidence["first_row_of_each_file"] = first

# Meta and envelope columns hold JSON text: do they parse?
for name in names:
    if name.endswith("_meta") or name.endswith("_data"):
        q_name = ident(name)
        evidence.setdefault("json_columns", {})[name] = q(
            f"SELECT count(*) AS rows, count(*) FILTER (WHERE try_cast({q_name} AS JSON) IS NOT NULL) AS parse_as_json, "
            f"count(DISTINCT {q_name}) AS distinct_values FROM read_parquet([{union}], union_by_name = true)"
        )[0]

# Overlap of the id sets of consecutive files (the second run must add only new rows).
if "id" in names and len(files) > 1:
    overlap = q(
        f"SELECT count(*) AS n FROM (SELECT {q_id} FROM read_parquet({lit(files[0])}) INTERSECT SELECT {q_id} FROM read_parquet({lit(files[1])}))"
    )[0]["n"]
    evidence["id_overlap_run1_run2"] = overlap
    evidence["extracted_at_run2_after_run1"] = per_file[1]["min_extracted_at"] > per_file[0]["max_extracted_at"]

print(json.dumps(evidence, indent=1, sort_keys=True, default=str))

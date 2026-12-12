import json, sys

work = sys.argv[1]
for name, label in [("runnel", "runnel / direct"), ("airbyte", "airbyte / direct"), ("airbyte-raw", "airbyte / legacy_raw")]:
    ev = json.load(open(f"{work}/ev-{name}.json"))
    print(f"\n#### Column layout, {label}\n")
    print("| # | Column | Parquet physical | Logical type | Repetition |")
    print("|---|---|---|---|---|")
    for i, c in enumerate(ev["files"][0]["schema"], 1):
        logical = c["logical_type"] or "none"
        if logical.startswith("TimestampType"):
            logical = "Timestamp(isAdjustedToUTC=true, MICROS)"
        elif logical == "StringType()":
            logical = "String (UTF8)"
        print(f"| {i} | `{c['name']}` | {c['type']} | {logical} | {c['repetition_type']} |")
    pf = ev["per_file"]
    print(
        f"\nRun 1 file: {ev['files'][0]['rows']} rows, ids {pf[0]['min_id']} to {pf[0]['max_id']}, "
        f"`extracted_at` {pf[0]['min_extracted_at']}. Run 2 file: {ev['files'][1]['rows']} rows, ids "
        f"{pf[1]['min_id']} to {pf[1]['max_id']}, `extracted_at` {pf[1]['min_extracted_at']}. "
        f"Distinct raw ids across both files: {ev['all']['distinct_raw_ids']} of {ev['all']['rows']}. "
        f"Null count in every column of both files: {sum(sum(f['null_counts'].values()) for f in pf)}."
    )

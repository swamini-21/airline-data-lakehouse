"""Rebuild the Genie space config for gold_serving and fix known description errors.

Reads   genie/airline_flight_performance.geniespace.json  (repo export)
Writes  the same file (updated) and genie/update_request.json (body for `databricks genie update-space`)
"""
import json
from pathlib import Path

EXPORT = Path("genie/airline_flight_performance.geniespace.json")
REQUEST = Path("genie/update_request.json")

export = json.loads(EXPORT.read_text(encoding="utf-8-sig"))
raw = export["serialized_space"]
# 0. Repair dashes garbled by a wrong-encoding save
raw = raw.replace("ΓÇö", "—").replace("ΓÇô", "–")

# 1. Point everything at the governed layer
old_refs = raw.count("airline_analytics.gold.")
raw = raw.replace("airline_analytics.gold.", "airline_analytics.gold_serving.")

# 2. Fix the OH carrier dates (verified against dim_carrier and fct_flights)
fixes = {
    "Comair through 2011, then reused by PSA Airlines starting 2017":
        "Comair through 2010, then reused by PSA Airlines starting 2018",
    "Comair through 2011, then PSA Airlines from 2017":
        "Comair through 2010, then PSA Airlines from 2018",
}
for old, new in fixes.items():
    assert old in raw, f"Text not found, nothing replaced: {old!r}"
    raw = raw.replace(old, new)

space = json.loads(raw)
tables = {t["identifier"]: t for t in space["data_sources"]["tables"]}

# 3. dim_date.year had the date_key description copied by mistake
for col in tables["airline_analytics.gold_serving.dim_date"]["column_configs"]:
    if col["column_name"] == "year":
        col["description"] = ["Calendar year of date_key."]

# 4. fct_flights: drop the removed column, document the tail_number mask
fct = tables["airline_analytics.gold_serving.fct_flights"]
before = len(fct["column_configs"])
fct["column_configs"] = [c for c in fct["column_configs"] if c["column_name"] != "_gold_processed_at"]
assert len(fct["column_configs"]) == before - 1, "_gold_processed_at was not found"
for col in fct["column_configs"]:
    if col["column_name"] == "tail_number":
        col["description"] = [col["description"][0] +
                              " Shown as '****' for non-analyst users (governance mask)."]

new_raw = json.dumps(space, indent=2, ensure_ascii=False)
export["serialized_space"] = new_raw
EXPORT.write_text(json.dumps(export, indent=2, ensure_ascii=False), encoding="utf-8")
REQUEST.write_text(json.dumps({"serialized_space": new_raw}, ensure_ascii=False), encoding="utf-8")

print(f"Table references switched to gold_serving: {old_refs}")
print(f"Remaining 'airline_analytics.gold.' references: {new_raw.count('airline_analytics.gold.')}")
print("Description fixes applied: OH dates (2), dim_date.year, _gold_processed_at removed, tail_number note")
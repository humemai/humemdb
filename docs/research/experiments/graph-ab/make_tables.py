"""Before the cypher-to-sql arm: one SQLite file of the application's tables for every read case,
and the CREATE VIEW statements that show them as its two generic tables (written to /out/views.json).
"""

import json
import os
import re

import tables

inputs = json.load(open("/out/inputs.json"))
os.makedirs("/out/db", exist_ok=True)
views = {start: tables.view_statements(start) for start in ("toy", "chain", "memory0")}
json.dump(views, open("/out/views.json", "w"), indent=1)
count = 0
for case in inputs["cases"]:
    if case["group"] == "memory" or re.search(r"\b(CREATE|MERGE|SET|DELETE|REMOVE)\b", " ".join(case["statements"])):
        continue
    path = f"/out/db/{re.sub('[^a-zA-Z0-9]', '_', case['id'])}.db"
    if os.path.exists(path):
        os.remove(path)
    db = tables.connect(path)
    tables.create(db, case["start"], inputs["graphs"][case["start"]])
    db.close()
    count += 1
print(count, "database files")

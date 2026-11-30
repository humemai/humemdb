"""Fetch LadybugDB's SQLite extension from its official extension server, at image build time."""

import hashlib
import json
from pathlib import Path

import ladybug as lb

conn = lb.Connection(lb.Database(":memory:"))
conn.execute("INSTALL sqlite")
conn.execute("LOAD sqlite")
files = sorted(p for p in Path("/opt/home").rglob("*") if p.is_file())
record = {str(p): {"bytes": p.stat().st_size, "sha256": hashlib.sha256(p.read_bytes()).hexdigest()} for p in files}
Path("/opt/home/extension-files.json").write_text(json.dumps(record, indent=1))
print(json.dumps(record, indent=1))

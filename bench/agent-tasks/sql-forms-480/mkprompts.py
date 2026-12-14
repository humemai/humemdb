"""Writes the prompts of #480 as JSON lines for ask_model.py: uv run --no-project python mkprompts.py OUT.jsonl"""

import json
import sys

import kit

with open(sys.argv[1], "w", encoding="utf-8") as f:
    for p in kit.prompts():
        f.write(json.dumps(p) + "\n")

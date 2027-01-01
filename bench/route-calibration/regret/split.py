"""The split of the regret study (humemdb#616), fixed before any model was fitted.

The unit is the SHAPE of a statement: its text with every literal written as `?` and lists of `?` collapsed. Every
size, repetition, machine, and parameter value of one shape is in one part, so no value leaks from one part to
another. A shape's part follows from the hash of the shape alone: 60% train, 20% validation, 20% test.
Validation picks the features and the model. Test is read once (`analyze.py --final`).

Held out as a whole, whatever their shape: the families `tpch` and `agent` (other schemas), every run on a second
machine, and the largest scale: nothing at 10,000,000 rows trains or validates. Test shapes are `test` at every
size; the other shapes at 10,000,000 rows are `held_scale`.

    uv run --no-project python -I -B split.py <shapes-list.tsv>   # prints the counts of each part
"""

import hashlib
import re
import sys

HELD_OUT = ("tpch", "agent")
HELD_ROWS = 10_000_000


def shape_key(text):
    t = re.sub(r"X?'(?:[^']|'')*'", "?", text)
    t = re.sub(r"(?<![\w.$])\d+(?:\.\d+)?", "?", t)
    t = re.sub(r"\?(?:\s*,\s*\?)+", "?", t)
    return " ".join(t.lower().split())


def part(family, text, rows=0):
    if family in HELD_OUT:
        return "held_" + family
    bucket = int(hashlib.sha256(shape_key(text).encode()).hexdigest()[:8], 16) % 10
    if bucket >= 8:
        return "test"
    if rows >= HELD_ROWS:
        return "held_scale"
    return "train" if bucket < 6 else "val"


if __name__ == "__main__":
    counts, shapes = {}, {}
    with open(sys.argv[1], encoding="utf-8") as f:
        for line in f:
            if line.count("\t") != 2:
                continue
            family, _, text = line.rstrip("\n").split("\t")
            p = part(family, text)
            counts[p] = counts.get(p, 0) + 1
            shapes.setdefault(p, set()).add(shape_key(text))
    for p in sorted(counts):
        print(f"{p}: statements {counts[p]}, shapes {len(shapes[p])}")

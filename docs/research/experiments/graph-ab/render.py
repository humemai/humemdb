"""Write docs/research/graph-engines-ab.md from results/ (summary.json, probes-*.json, versions*).

Every number in the tables comes from the results. The prose and the judgements of the agent-use
table (`JUDGED`) are mine and are written below; change them here, not in the note.

    uv run --no-project python render.py
"""

import json
import os
import re
from pathlib import Path

here = Path(__file__).resolve().parent
results = here / "results"
note = here.parent.parent / "graph-engines-ab.md"
summary = json.loads((results / "summary.json").read_text())
arms = summary["arms"]
probes = {p.stem.removeprefix("probes-"): json.loads(p.read_text()) for p in results.glob("probes-*.json")}
versions = json.loads((results / "versions.json").read_text())

NAMES = {
    "sql": "SQLite, SQL by hand",
    "ladybug-typed": "LadybugDB, typed tables",
    "ladybug-any": "LadybugDB, open graph",
    "graphqlite": "GraphQLite",
    "c2s": "cypher-to-sql",
    "ladybug-sqlite": "LadybugDB over attached tables",
    "ladybug-sqlite-renamed": "same, junction tables renamed",
    "ladybug-sqlite-copies": "same, end columns copied",
    "c2s-views": "cypher-to-sql over views",
}
ORDER = ["sql", "ladybug-typed", "ladybug-any", "graphqlite", "c2s"]
OWN = ["sql", "ladybug-sqlite", "ladybug-sqlite-renamed", "ladybug-sqlite-copies", "c2s-views"]
SHORT = {"same": "S", "same-error": "E", "refused": "R", "different": "D", "cannot-load": "L", "no-sql": "-"}


def cell(entry):
    letter = SHORT[entry["outcome"]]
    adapted = entry.get("adapted")
    if adapted and entry["outcome"] not in ("same", "same-error"):
        letter += ">" + SHORT[adapted["outcome"]]
    return letter


def count(arm, group, kinds):
    return sum(1 for e in arms[arm]["cases"].values() if e["group"] == group and e["outcome"] in kinds)


def total(arm, group):
    return sum(1 for e in arms[arm]["cases"].values() if e["group"] == group)


def best(entry):
    """The outcome after the one allowed rewrite, if it made the case the same."""
    if entry["outcome"] in ("same", "same-error"):
        return entry["outcome"]
    adapted = entry.get("adapted")
    return adapted["outcome"] if adapted and adapted["outcome"] in ("same", "same-error") else entry["outcome"]


def counts_table(names, groups=("memory", "awkward")):
    lines = ["| arm | statements | same | refused | different (silent) | cannot load | same after one rewrite |", "|---|---|---|---|---|---|---|"]
    for arm in names:
        if arm not in arms:
            continue
        for group in groups:
            n = total(arm, group)
            if not n:
                continue
            ok = count(arm, group, ("same", "same-error"))
            fixed = sum(1 for e in arms[arm]["cases"].values()
                        if e["group"] == group and e["outcome"] not in ("same", "same-error") and best(e) in ("same", "same-error"))
            lines.append(f"| {NAMES[arm]}, {group} | {n} | {ok} | {count(arm, group, ('refused',))} | "
                         f"{count(arm, group, ('different',))} | {count(arm, group, ('cannot-load',))} | {fixed} |")
    return "\n".join(lines)


def matrix(names):
    ids = [cid for cid in arms["sql"]["cases"] if arms["sql"]["cases"][cid]["group"] != "own"]
    lines = ["| case | " + " | ".join(NAMES[a] for a in names) + " |", "|---|" + "---|" * len(names)]
    for cid in ids:
        lines.append(f"| `{cid}` | " + " | ".join(cell(arms[a]["cases"][cid]) if a in arms and cid in arms[a]["cases"] else "" for a in names) + " |")
    return "\n".join(lines)


def trim(value, n=70):
    text = json.dumps(value, ensure_ascii=False)
    return text if len(text) <= n else text[: n - 1] + "…"


def silent(arm):
    out = []
    if arm not in arms:
        return ["| (not obtained) | the case results of this arm were not obtained |"]
    for cid, e in arms[arm]["cases"].items():
        if e["outcome"] != "different":
            continue
        if "problems" in e and "reference_rows" in e["problems"][0]:
            p = e["problems"][0]
            what = f"Neo4j `{trim(p['reference_rows'], 60)}`, here `{trim(p['rows'], 60)}`"
        elif "problems" in e:
            what = "the graph afterwards differs: " + trim(e["problems"][-1].get("graph", ""), 80)
        else:
            what = e.get("why", "") + (f" (reference error: {trim(e['reference_error'], 70)})" if "reference_error" in e else "")
        out.append(f"| `{cid}` | {what.replace('|', '/')} |")
    return out


def refusals(arm, limit=40):
    seen, lines = set(), []
    if arm not in arms:
        return ["| (not obtained) | |"]
    for cid, e in arms[arm]["cases"].items():
        if e["outcome"] == "refused":
            text = re.sub(r"\s+", " ", e["error"])[:170]
            key = re.sub(r"\d+", "N", text)
            if key not in seen:
                seen.add(key)
                lines.append(f"| `{cid}` | {text.replace('|', '/')} |")
    return lines[:limit] or ["| (none) | no case was refused |"]


def versions_table():
    rows = ["| tool | version | source | checksum |", "|---|---|---|---|"]
    py = versions["python"]
    for name in ("ladybug", "graphqlite", "neo4j", "apsw"):
        w = py[name]["wheels_used"]
        rows.append(f"| {name} (PyPI) | {py[name]['version']} | {py[name]['registry']} | "
                    + "; ".join(f"`{x['hash'][:23]}…`" for x in w[:1]) + " |")
    n = versions["npm"]
    for name in ("cypher-to-sql", "antlr4ng"):
        rows.append(f"| {name} (npm) | {n[name]['version']} | {n[name]['resolved'].split('/-/')[0]} | `{n[name]['integrity'][:30]}…` |")
    return "\n".join(rows)


def probe_json(arm, section):
    return probes.get(arm, {}).get(section, {})


PROBE_ARMS = ["sql", "neo4j", "ladybug", "graphqlite", "c2s"]


def probe_cell(entry):
    if entry is None:
        return ""
    if entry.get("ok"):
        return "ok: " + re.sub(r"\s+", " ", str(entry.get("result", "")))[:100].replace("|", "/")
    return "error: " + re.sub(r"\s+", " ", str(entry.get("error", "")))[:150].replace("|", "/")


def probe_table(section):
    names = sorted({k for a in PROBE_ARMS for k in probe_json(a, section)})
    lines = ["| probe | " + " | ".join(PROBE_ARMS) + " |", "|---|" + "---|" * len(PROBE_ARMS)]
    for name in names:
        cells = []
        for a in PROBE_ARMS:
            v = probe_json(a, section).get(name)
            cells.append(probe_cell(v) if isinstance(v, dict) and ("ok" in v) else (re.sub(r"\s+", " ", json.dumps(v))[:100] if v is not None else ""))
        lines.append(f"| `{name[:60]}` | " + " | ".join(cells) + " |")
    return "\n".join(lines)


def prose():
    out, key = {}, None
    for line in (here / "prose.md").read_text().splitlines():
        if line.startswith("@@ "):
            key = line[3:].strip()
            out[key] = []
        elif key:
            out[key].append(line)
    return {k: "\n".join(v).strip() for k, v in out.items()}


def figure(arm, group):
    if arm not in arms:
        return "(no result)"
    parts = [(k, count(arm, group, (k,))) for k in ("same", "same-error", "refused", "different", "cannot-load", "no-sql")]
    return ", ".join(f"{n} {k}" for k, n in parts if n) + f" of {total(arm, group)}"


def main():
    text = (here / "note.md.template").read_text()
    fill = {
        **(prose() if (here / "prose.md").exists() else {}),
        "PROBE_MISTAKES": probe_table("mistakes"), "PROBE_SCHEMA": probe_table("schema"),
        "PROBE_READONLY": probe_table("read_only"), "PROBE_LIMITS": probe_table("limits"),
        "PROBE_PARAMS": probe_table("parameter_types"), "PROBE_TX": probe_table("transactions"),
        "VERSIONS": versions_table(),
        "COUNTS": counts_table(ORDER),
        "OWN_COUNTS": counts_table(OWN, ("own", "awkward")),
        "MATRIX": matrix(ORDER),
        "SILENT_GRAPHQLITE": "\n".join(["| case | what differs |", "|---|---|"] + silent("graphqlite")),
        "SILENT_C2S": "\n".join(["| case | what differs |", "|---|---|"] + silent("c2s")),
        "SILENT_TYPED": "\n".join(["| case | what differs |", "|---|---|"] + silent("ladybug-typed")),
        "SILENT_ANY": "\n".join(["| case | what differs |", "|---|---|"] + silent("ladybug-any")),
        "SILENT_SQL": "\n".join(["| case | what differs |", "|---|---|"] + silent("sql")),
        "REFUSALS_TYPED": "\n".join(["| case | message |", "|---|---|"] + refusals("ladybug-typed")),
        "REFUSALS_C2S": "\n".join(["| case | message |", "|---|---|"] + refusals("c2s")),
        "REFUSALS_ANY": "\n".join(["| case | message |", "|---|---|"] + refusals("ladybug-any")),
        "REFUSALS_GRAPHQLITE": "\n".join(["| case | message |", "|---|---|"] + refusals("graphqlite")),
    }
    for key, value in fill.items():
        text = text.replace("{{" + key + "}}", value)
    text = re.sub(r"\{\{FIG:([\w-]+):(\w+)\}\}", lambda m: figure(m.group(1), m.group(2)), text)
    for key in re.findall(r"\{\{(\w+)\}\}", text):
        if not os.environ.get("DRY"):
            raise SystemExit(f"unfilled {key}")
        text = text.replace("{{" + key + "}}", "TODO " + key)
    note.write_text(text)
    print("wrote", note, len(text))


if __name__ == "__main__":
    main()

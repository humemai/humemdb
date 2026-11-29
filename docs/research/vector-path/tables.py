"""Fill the tables of ../vector-path.md from the result files here.  usage: uv run tables.py [--check]"""
import json
import re
import sys
from pathlib import Path

HERE = Path(__file__).parent
DOC = HERE.parent / "vector-path.md"
R = [json.loads(x) for x in (HERE / "results.jsonl").read_text().splitlines()]
Y = [json.loads(x) for x in (HERE / "read-your-writes.jsonl").read_text().splitlines()]
TV = (HERE / "tiervec-result.txt").read_text().splitlines()
SHARES = [0.5, 0.1, 0.01, 0.001]
NAMES = {"plain": "plain table, `vec1_cos_distance` in SQL", "sqlitevec": "sqlite-vec 0.1.9", "vec1flat": "`vec1` flat", "vec1ivf": "`vec1` IVF + OPQ"}


def one(step, **kw):
    hit = [r for r in R if r["step"] == step and all(r.get(k) == v for k, v in kw.items())]
    assert len(hit) == 1, (step, kw, len(hit))
    return hit[0]


def kv(line):
    return dict(re.findall(r"(\S+?)=(\S+)", line))


def tv_search(share, scan_first="false", ef=100):
    for line in TV:
        if line.startswith("SEARCH "):
            d = kv(line)
            if d["share"] == share and d["scanFirst"] == scan_first and int(d["ef"]) == ef:
                return d
    raise KeyError((share, scan_first, ef))


def table(head, rows):
    return "\n".join(["| " + " | ".join(head) + " |", "|" + "---|" * len(head)] + ["| " + " | ".join(r) + " |" for r in rows])


def mb(b):
    return f"{b / 1e6:.0f}"


def build():
    rows = []
    for arm in ("plain", "sqlitevec", "vec1flat", "vec1ivf"):
        b = one("build", arm=arm)
        secs = f"load {b['load_s']}"
        if "train_s" in b:
            secs += f", train {b['train_s']}"
        if "rebuild_s" in b:
            secs += f", build {b['rebuild_s']}"
        mem = one("memory", arm=arm)["vmhwm_kb_after"] / 1024
        rows.append([NAMES[arm], secs, mb(b["db_bytes"]), f"{mem:.0f}"])
    bl = kv(next(x for x in TV if x.startswith("BUILD load")))
    disk = kv(next(x for x in TV if x.startswith("DISK ")))
    idx = kv(next(x for x in TV if x.startswith("MEMORY-INDEX")))
    peak = kv(next(x for x in TV if x.startswith("MEMORY end")))
    rows.append(["tiervec (index only)", f"add and settle {bl['settledSeconds']}", f"{mb(int(disk['bytes']))} (checkpoint)",
                 f"{peak['rssPeakMB']} (whole harness; the index holds {mb(int(idx['searchBytes']))} MB)"])
    return table(["Engine", "Seconds to build", "File, MB", "Peak process memory, MiB"], rows)


def search():
    rows = []
    for arm in ("plain", "sqlitevec", "vec1flat"):
        q = one("query", arm=arm, share=1.0)
        rows.append([NAMES[arm], "exact", f"{q['recall']:.3f}", f"{q['p50_ms']:.1f}"])
    for n in (4, 8, 16, 32, 64):
        q = one("query", arm="vec1ivf", share=1.0, plan=f"metadata filter, nprobe {n}, rerank 100")
        rows.append([NAMES["vec1ivf"], f"`nprobe` {n}, rerank 100", f"{q['recall']:.3f}", f"{q['p50_ms']:.2f}"])
    for ef in (20, 50, 100, 200):
        d = tv_search("none", ef=ef)
        rows.append(["tiervec", f"`ef` {ef}", f"{float(d['recall']):.3f}", f"{int(d['p50us']) / 1000:.2f}"])
    return table(["Engine", "Setting", "Recall@10", "Median ms"], rows)


def cell(q):
    s = f"{q['recall']:.3f} / {q['p50_ms']:.2f}"
    return s + (f" ({q['returned']:.1f} rows)" if q["returned"] < 9.995 else "")


def filtered():
    plans = [
        ("exact scan of the rows an ordinary index selects", lambda s: cell({**one("query", arm="plain+index", share=s), "returned": 10})),
        ("sqlite-vec, metadata column", lambda s: cell(one("query", arm="sqlitevec", share=s))),
        ("`vec1` flat, metadata column", lambda s: cell(one("query", arm="vec1flat", share=s))),
    ]
    for label, plan in (
        ("`vec1` IVF, metadata column, `nprobe` 16", "metadata filter, nprobe 16, rerank 100"),
        ("`vec1` IVF, metadata column, `nprobe` 64", "metadata filter, nprobe 64, rerank 100"),
        ("`vec1` IVF, filter in a join after the search", "post-filter by join, nprobe 16, K 100"),
        ("`vec1` IVF, streaming query with a join", "streaming join, nprobe 16, rerank 100"),
    ):
        plans.append((label, lambda s, p=plan: cell(one("query", arm="vec1ivf", share=s, plan=p))))
    for label, first in (("tiervec, graph walk, `ef` 100", "false"), ("tiervec, exact scan of the allowed ids", "true")):
        def f(s, first=first):
            d = tv_search(str(s), first)
            return f"{float(d['recall']):.3f} / {int(d['p50us']) / 1000:.2f}"
        plans.append((label, f))
    return table(["Plan"] + [f"{s * 100:g}% of rows pass" for s in SHARES], [[n] + [f(s) for s in SHARES] for n, f in plans])


def writes():
    rows = []
    for op in ("insert", "update", "delete"):
        cells = []
        for arm in ("plain", "sqlitevec", "vec1flat", "vec1ivf"):
            w = one("writes", arm=arm, op=op)
            cells.append(f"{w['wal_kib_per_commit']} KiB, {w['p50_ms']:.3f} ms")
        rows.append([op] + cells)
    return table(["One row per commit", "plain table", "sqlite-vec", "`vec1` flat", "`vec1` IVF + OPQ"], rows)


def small():
    rows = [[f"{n:,}"] + [f"{one('small', arm=a, n=n)['p50_ms']:.1f}" for a in ("plain", "sqlitevec", "vec1flat")] for n in (1000, 10000)]
    return table(["Vectors", "plain table", "sqlite-vec", "`vec1` flat"], rows)


def ryw():
    yes = {True: "yes", False: "**no**"}
    rows = []
    for mode in ("no index (default)", "flat", "IVF + PQ"):
        cells = []
        for src in ("sqlite-3.54.1 release", "trunk 2026-11-30"):
            r = next(x for x in Y if x["source"] == src and x["mode"] == mode)
            cells.append(yes[r["inserted row in search"]])
        rows.append([mode] + cells)
    return table(["`vec1` mode", "SQLite 3.54.1 release", "trunk, 2026-11-30"], rows)


def main():
    text = DOC.read_text()
    new = text
    for name, fn in (("build", build), ("search", search), ("filtered", filtered), ("writes", writes), ("small", small), ("ryw", ryw)):
        pat = re.compile(rf"(<!-- table:{name} -->\n).*?(<!-- /table -->)", re.S)
        assert len(pat.findall(new)) == 1, name
        new = pat.sub(lambda m: m.group(1) + fn() + "\n" + m.group(2), new)
    if "--check" in sys.argv:
        sys.exit(0 if new == text else "tables differ from the result files")
    DOC.write_text(new)


main()

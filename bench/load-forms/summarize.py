"""The two questions of humemdb#751 ("To measure before building it") from the files of `load-forms`: read only.

Usage: summarize.py <file.jsonl> [...]              the tables, with the verdict of every cell and every model
       summarize.py --check <file.jsonl>            exit 1 unless every planned cell has scored runs on every arm

Rules (written before any number exists; the kit README repeats them):
  work     every run of a cell must end with the same row count and the same content hash (every row, in key order) and,
           for Q2, the same answers from the indexes. A cell where they differ is INVALID and decides nothing.
  noise    per cell, the A/A control: arm A (`rows`, `during`, `keep`) is run twice per repetition (A and A2).
           noise = the larger of (a) the largest |A2/A - 1| over repetitions and (b) (max - min) / median over all A and A2 runs.
  better   arm B is faster (or smaller, or lighter) than A only when median(B) / median(A and A2 pooled) - 1 lies beyond
           the noise (below -noise) and B is the smaller in at least all but one repetition of the pair. Slower is the
           mirror. Otherwise: no difference beyond noise.
  Q1 model one form is recommended for a model when it is faster beyond noise at both 10,000 and 100,000 rows and not
           slower beyond noise at 1,000; when neither form wins both, `rows` is recommended (it needs no JSON text of the rows,
           has no limit of one text and its memory does not grow with the rows). Memory (peak minus the rows held in memory)
           and file size are shown beside, and a form that is slower is not recommended for being lighter.
  Q2 model during, after and the bulk command: `after` (or `during+cmd`) is recommended for an empty table when it is faster
           beyond noise at both sizes; `drop` is recommended for an existing table of 10 times the rows only at the sizes of
           the load where it is faster beyond noise; otherwise the index stays and is kept during the load.
"""

import json
import statistics as st
import sys
from collections import defaultdict

BASE = {"rows": "rows2", "during": "during2", "keep": "keep2"}
CONTROL = {v: k for k, v in BASE.items()}
Q1_B = ["json", "rows-vec1json"]
Q2_B = ["after", "during+cmd", "drop"]


def load(paths):
    rows = []
    for k, p in enumerate(paths):
        with open(p) as f:
            for x in f:
                if x.strip():
                    r = json.loads(x)
                    if r["kind"] == "run":
                        r["rep"] += 1000 * k  # several files are several runs: their repetitions never collide
                    rows.append(r)
    return rows


def cells(rows):
    g = defaultdict(lambda: defaultdict(list))
    for r in rows:
        if r["kind"] == "run":
            g[(r["q"], r["model"], r["n"], r["base"])][r["arm"]].append(r)
    return g


def check(rows):
    """Every file: a start line, a plan line, a done line, and every planned cell and arm with exactly `reps` scored runs."""
    bad = []
    starts = [r for r in rows if r["kind"] == "start"]
    plans = [r for r in rows if r["kind"] == "plan"]
    dones = [r for r in rows if r["kind"] == "done"]
    if not starts or len(plans) != len(starts) or len(dones) != len(starts):
        bad.append(f"{len(starts)} start, {len(plans)} plan and {len(dones)} done lines: a file is incomplete")
    reps = starts[0]["reps"] if starts else 0
    g = cells(rows)
    expect = {}
    for p_ in plans:
        for arm in p_["arms"]:
            key = (p_["q"], p_["model"], p_["n"], p_["base"], arm)
            expect[key] = expect.get(key, 0) + reps
    for key, want in sorted(expect.items()):
        rs = g.get(key[:4], {}).get(key[4], [])
        if len(rs) != want:
            bad.append(f"{key}: {len(rs)} runs, {want} planned")
        elif any(r["ms"] <= 0 or r["peak_kib"] <= 0 or r["bytes_final"] <= 0 for r in rs):
            bad.append(f"{key}: a run is not scored")
    for key, arms in g.items():
        for arm in arms:
            if key + (arm,) not in expect:
                bad.append(f"{key} {arm}: a run that is not in the plan")
        if len({(r["rows"], r["hash"], r["check"]) for rs in arms.values() for r in rs}) != 1:
            bad.append(f"{key}: the arms did not do the same work (rows, hash, or index answers differ)")
        a = "rows" if key[0] == "q1" else ("during" if key[3] == 0 else "keep")
        if a not in arms or BASE[a] not in arms:
            bad.append(f"{key}: no A/A control")
    if not g:
        bad.append("no runs")
    for b in bad:
        print("CHECK FAILED:", b, file=sys.stderr)
    return 1 if bad else 0


def spread(xs):
    m = st.median(xs)
    return (max(xs) - min(xs)) / m if m else 0.0


def verdict(arms, a, b, field):
    """b against a on one field: ('faster'|'slower'|'same', ratio, noise)."""
    ra, rc, rb = arms[a], arms[BASE[a]], arms[b]

    def by(rs):
        return {r["rep"]: r[field] for r in rs}

    A, C, B = by(ra), by(rc), by(rb)
    reps = sorted(set(A) & set(C) & set(B))
    noise = max(
        max(abs(C[k] / A[k] - 1) for k in reps),
        spread(list(A.values()) + list(C.values())),
    )
    pool = st.median(list(A.values()) + list(C.values()))
    ratio = st.median(B.values()) / pool
    lower = sum(B[k] < min(A[k], C[k]) for k in reps)
    higher = sum(B[k] > max(A[k], C[k]) for k in reps)
    if ratio < 1 - noise and lower >= len(reps) - 1:
        return "faster", ratio, noise
    if ratio > 1 + noise and higher >= len(reps) - 1:
        return "slower", ratio, noise
    return "same", ratio, noise


def fmt_ms(ms):
    return f"{ms / 1000:.2f} s" if ms >= 1000 else f"{ms:.1f} ms"


def extra_mib(rs):
    return st.median((r["peak_kib"] - r["rss_input_kib"]) / 1024 for r in rs)


def table(g, q):
    out = []
    models = sorted({k[1] for k in g if k[0] == q})
    for m in models:
        out.append(f"\n### {q.upper()} {m}\n")
        out.append(
            "| load rows | base rows | arm | median time | spread | peak extra MiB | file MiB | vs A | verdict |"
        )
        out.append("|---|---|---|---|---|---|---|---|---|")
        for key in sorted(k for k in g if k[0] == q and k[1] == m):
            arms = g[key]
            a = "rows" if q == "q1" else ("during" if key[3] == 0 else "keep")
            for arm in sorted(arms, key=lambda x: (x != a, x)):
                rs = arms[arm]
                ms = [r["ms"] for r in rs]
                v = ""
                ratio = ""
                if arm not in (a, BASE[a]) and a in arms and BASE[a] in arms:
                    word, r_, noise = verdict(arms, a, arm, "ms")
                    ratio = f"{r_:.2f}x"
                    v = f"{arm} {word} (noise {noise * 100:.1f}%)"
                elif arm == BASE[a]:
                    v = "A/A control"
                out.append(
                    f"| {key[2]:,} | {key[3]:,} | {arm} | {fmt_ms(st.median(ms))} | {spread(ms) * 100:.1f}% | "
                    f"{extra_mib(rs):.0f} | {st.median(r['bytes_final'] for r in rs) / 2**20:.1f} | {ratio} | {v} |"
                )
    return out


def decisions(g):
    out = ["\n## Decision by the rules\n"]
    for m in sorted({k[1] for k in g if k[0] == "q1"}):
        wins = {}
        for b in Q1_B:
            res = {}
            for n in (1000, 10_000, 100_000):
                arms = g.get(("q1", m, n, 0), {})
                if "rows" in arms and "rows2" in arms and b in arms:
                    res[n] = verdict(arms, "rows", b, "ms")[0]
            wins[b] = res
        j = wins["json"]
        rec = "rows"
        if j.get(10_000) == "faster" and j.get(100_000) == "faster" and j.get(1000) != "slower":
            rec = "json_each"
        out.append(
            f"- Q1 {m}: json_each vs rows at 1,000 / 10,000 / 100,000 = {j.get(1000)} / {j.get(10_000)} / {j.get(100_000)}; recommended form: **{rec}**"
        )
        if m == "vec":
            v = wins["rows-vec1json"]
            out.append(
                f"  - vectors as JSON text per row (`vec1_from_json`) vs blob rows: {v.get(1000)} / {v.get(10_000)} / {v.get(100_000)}"
            )
    for m in sorted({k[1] for k in g if k[0] == "q2"}):
        empty = {n: g[k] for k in g if k[0] == "q2" and k[1] == m and k[3] == 0 for n in [k[2]]}
        for b in ("after", "during+cmd"):
            res = {n: verdict(a, "during", b, "ms")[0] for n, a in sorted(empty.items()) if b in a and "during2" in a}
            if res:
                out.append(
                    f"- Q2 {m}, empty table, {b} vs during, by load size {', '.join(f'{n:,}: {v}' for n, v in res.items())}"
                )
        ex = {k[2]: g[k] for k in g if k[0] == "q2" and k[1] == m and k[3] > 0}
        res = {n: verdict(a, "keep", "drop", "ms")[0] for n, a in sorted(ex.items()) if "drop" in a and "keep2" in a}
        if res:
            out.append(
                f"- Q2 {m}, existing table of 10x rows, drop and rebuild vs keep, by load size {', '.join(f'{n:,}: {v}' for n, v in res.items())}"
            )
    return out


def main(argv):
    if argv and argv[0] == "--check":
        return check(load(argv[1:]))
    rows = load(argv)
    g = cells(rows)
    bad = check(rows)
    print("# load-forms summary (humemdb#751)\n")
    if bad:
        print("**INVALID: the check failed (see stderr); decisions below are void.**\n")
    print(
        "Durability: HumemDB default (`relaxed`: WAL, synchronous=NORMAL). Time is BEGIN to COMMIT including index work; peak extra = process peak minus the memory held by the input rows."
    )
    for line in table(g, "q1") + table(g, "q2") + decisions(g):
        print(line)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

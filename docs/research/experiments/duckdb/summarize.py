"""Tables for the note from the result files. Every figure of the note outside routing.md comes from here.

Single run (CI): build-*.json, oracle.json, attach.json, copy.json, freshness-*.json, *.time.
Run: uv run --no-project python summarize.py RESULTS_DIR > RESULTS_DIR/summary.md

Timed study: a folder holding timed_study.sh's output as study/ beside the kit's env.txt, lanes-start.txt, lanes-end.txt
and lane-evidence.json, with N repetitions of each arm. It writes the note's banner and its timed section between their
markers: host and validity first, then per arm the median over the repetitions with a bootstrap 95% interval (end to
end first, then the parts the study records), and the answers to what section 8 says the study decides. Statement
picks for routing come from route_eval.py; the CI run's results (--ci) give the comparison columns.
Run: uv run --no-project python summarize.py --timed results/<study> --note ../../duckdb-integration.md [--comment FILE]
"""

import argparse
import datetime
import functools
import glob
import json
import math
import os
import random
import re
import statistics
import sys

import route_eval


def load(res, name):
    p = os.path.join(res, name)
    return json.load(open(p)) if os.path.exists(p) else None


def table(head, rows):
    out = ["| " + " | ".join(head) + " |", "|" + "|".join("---" for _ in head) + "|"]
    return "\n".join(out + ["| " + " | ".join(str(c) for c in r) + " |" for r in rows])


def gmean(xs):
    return math.exp(sum(math.log(x) for x in xs) / len(xs))


def main(res):
    b = load(res, "build-oracle.json")
    o = load(res, "oracle.json")
    a = load(res, "attach.json")
    c = load(res, "copy.json")
    out = []

    out += ["## Data and files", "", table(["item", "value"], [
        ["rows", ", ".join(f"{k} {v:,}" for k, v in sorted(b["rows"].items(), key=lambda kv: -kv[1]))],
        ["SQLite file with indexes (MiB)", b["sqlite_size_mib"]],
        ["DuckDB copy file, same tables (MiB)", b["duckdb_size_mib"]],
        ["Parquet snapshot, same tables (MiB)", a["snapshot_size_mib"]],
        ["load into SQLite (ms)", f"{b['steps_ms']['load_sqlite']:,}"],
        ["SQLite indexes and ANALYZE (ms)", f"{b['steps_ms']['sqlite_indexes'] + b['steps_ms']['sqlite_analyze']:,}"],
        ["load into DuckDB (ms)", f"{b['steps_ms']['load_duckdb']:,}"],
        ["SQLite page cache", f"PRAGMA cache_size = {b['sqlite_cache_size']} (the default)"],
    ]), ""]

    # Options: speed against SQLite, geometric mean over the statements where each family wins.
    sts = o["statements"]
    ana = [s for s in sts if s["duckdb"]["median_ms"] < s["sqlite"]["median_ms"]]
    look = [s for s in sts if s not in ana]
    rows = []
    for label, get in (("DuckDB copy", lambda s: s["duckdb"]["median_ms"]),
                       ("DuckDB on the attached file (separate process)", lambda s: a["attach"][s["id"]]["median_ms"]),
                       ("DuckDB on a Parquet snapshot", lambda s: a["parquet"][s["id"]]["median_ms"])):
        sp = gmean([s["sqlite"]["median_ms"] / get(s) for s in ana])
        lk = gmean([get(s) / s["sqlite"]["median_ms"] for s in look])
        worst = max(ana, key=lambda s: get(s) / s["sqlite"]["median_ms"])
        slower = sum(get(s) > s["sqlite"]["median_ms"] for s in ana)
        rows.append([label, f"{sp:.1f}x faster", f"{gmean([get(s) / s['duckdb']['median_ms'] for s in ana]):.1f}x",
                     f"{slower} of {len(ana)}", f"{worst['id']}, {get(worst) / worst['sqlite']['median_ms']:.2f}",
                     f"{lk:.0f}x slower"])
    out += [f"## Speed of each option against SQLite ({len(ana)} analytical statements, {len(look)} lookups; "
            "geometric means of the per-statement median ratios)", "",
            table(["option", "analytical, against SQLite", "analytical, time against the copy",
                   "analytical statements slower than SQLite", "worst analytical statement, time / SQLite's",
                   "lookups, against SQLite"], rows), ""]
    out += [f"Answers: {sum(s['same_answer'] for s in sts)} of {len(sts)} statements returned the same answer in SQLite "
            "and in the DuckDB copy.", ""]
    out += [f"Parquet snapshot: {a['snapshot_ms_total']:,} ms for all tables through the attached file "
            f"(lineitem {a['snapshot_ms']['lineitem']:,} ms), {a['snapshot_size_mib']} MiB.", ""]

    # The maintained copy.
    ap = c["apply"]
    rows = []
    for n in (1, 100, 10_000, 100_000):
        rows.append([f"{n:,}"] + [ap[f"{v}_{n}"]["total_ms"] for v in ("no_index", "index", "memory_no_index")]
                    + [ap[f"no_index_{n}"]["read_sqlite_ms"], ap[f"no_index_{n}"]["peak_rss_delta_mib"]])
    out += [f"## Applying changes to a copy of lineitem ({c['copy_rows']:,} rows; medians of 3, ms)", "",
            table(["changes (a third each inserts, updates, deletes)", "file copy, no index", "file copy, unique index on the key",
                   "copy in memory, no index", "of which reading SQLite (no index)", "peak RSS +MiB (no index)"], rows), ""]
    w = c["writer_txn_median_ms"]
    out += [table(["item", "value"], [
        ["initial copy of lineitem through the store's own connection (ms)", f"{c['initial_copy_ms']:,}"],
        ["peak RSS above start during it (MiB)", c["initial_copy_peak_rss_delta_mib"]],
        ["lineitem copy file after the initial copy, then after all applies (MiB)", f"{c['copy_size_mib']}, {c['copy_size_mib_end']}"],
        ["building the unique index on the copy's key (ms)", c["copy_index_build_ms"]],
        ["copying the file copy into memory (ms), and its RSS growth (MiB)", f"{c['memory_copy_ms']:,}, {c['memory_copy_rss_delta_mib']:,}"],
        ["process RSS at the end, with the file and the memory copy open (MiB)", f"{c['rss_mib_end']:,}"],
        ["copy equals SQLite afterwards (rows, sum, key sum): file, memory", f"{c['equal_after_file'][2]}, {c['equal_after_memory'][2]}"],
        ["writer transaction, 1 row, without and with the triggers (ms)", f"{w['none_1']}, {w['triggers_1']}"],
        ["writer transaction, 100 rows, without and with the triggers (ms)", f"{w['none_100']}, {w['triggers_100']}"],
    ]), ""]

    # Freshness.
    rows = []
    for store in ("file", "memory"):
        f = load(res, f"freshness-{store}.json")
        alone = {r["rate"]: r["writer"] for r in f["runs"] if r["mode"] == "writer alone"}
        for r in f["runs"]:
            if r["mode"] == "writer alone":
                continue
            rows.append([store, f"{r['rate']:g} x {r['rows']}", r["mode"], r["apply_ms"]["p50"], r["apply_ms"]["p95"],
                         r["changed_rows_per_apply"]["p50"], r["staleness_ms_at_query"]["p50"], r["staleness_ms_at_query"]["p95"],
                         r["staleness_ms_at_query"]["max"], r["duckdb_query_ms_p50"], r["sqlite_query_ms_p50_under_writes"],
                         f"{alone[r['rate']]['commit_p99_ms']} / {r['writer']['commit_p99_ms']}"])
        out_eq = f["equal_after"][2]
    out += ["## Freshness while a writer commits (memories, 15 s per row, a query every 100 ms)", "",
            table(["copy", "commits/s x rows", "mode", "apply p50 ms", "apply p95 ms", "changed rows per apply p50",
                   "staleness p50 ms", "staleness p95 ms", "staleness max ms", "DuckDB query p50 ms",
                   "SQLite same query p50 ms", "writer commit p99 ms alone / with reader"], rows), "",
            f"Copy equals SQLite after the runs: {out_eq}.", ""]

    # Peak memory of each step's process (GNU time).
    rows = []
    for p in sorted(glob.glob(os.path.join(res, "*.time"))):
        txt = open(p).read()
        m = re.search(r"Maximum resident set size \(kbytes\): (\d+)", txt)
        e = re.search(r"Elapsed \(wall clock\) time \(h:mm:ss or m:ss\): (\S+)", txt)
        if m:
            rows.append([os.path.basename(p)[:-5], f"{int(m.group(1)) / 1024:,.0f}", e.group(1) if e else ""])
    out += ["## Peak resident memory and wall time of each step's process", "",
            table(["step", "peak RSS MiB", "wall time"], rows), ""]
    print("\n".join(out))



# ---------------------------------------------------------------------------------------------------------------------
# The timed form: one folder of timed_study.sh with N repetitions per arm.

TIMED = ("<!-- timed:begin -->", "<!-- timed:end -->")
BANNER = ("<!-- timed-banner:begin -->", "<!-- timed-banner:end -->")
TIE = 1.3  # section 8, rule 1: a ratio under 1.3 is reported as a tie, never as a win
N_BOOT = 2000
APPROACHES = (
    ("a. hard rules only (every other read to SQLite)", lambda st: False),
    ("always DuckDB", lambda st: True),
    ("b1. statement shape, March 2026 rule", lambda st: route_eval.march_2026(route_eval.shape(st["sql"]))),
    ("b2. shape plus plan anchor", route_eval.shape_plan),
    ("c. plan estimate, loop rows >= 100,000", lambda st: st["loop_rows"] >= 100_000),
    ("f. caller hint (reports marked analytics)", lambda st: st["caller_hint"] == "analytics"),
)
fmt = route_eval.fmt


def med(xs):
    return statistics.median(xs)


def resample(xs, rng):
    return [rng.choice(xs) for _ in xs]


def boot(stat, rng):
    """The 2.5th and 97.5th percentiles of N_BOOT bootstrap values of stat(rng)."""
    bs = sorted(stat(rng) for _ in range(N_BOOT))
    return bs[N_BOOT // 40], bs[N_BOOT - N_BOOT // 40 - 1]


def med_ci(xs, rng):
    """The median over the repetitions and its bootstrap 95% interval."""
    return (med(xs),) + boot(lambda r: med(resample(xs, r)), rng)


def ratio_ci(a, b, rng):
    """med(a) / med(b) over the repetitions, with a bootstrap 95% interval (each side resampled)."""
    return (med(a) / med(b),) + boot(lambda r: med(resample(a, r)) / med(resample(b, r)), rng)


def gmean_ci(pairs, rng):
    """Geometric mean over statements of med(a) / med(b), with a bootstrap 95% over each statement's repetitions."""
    return (gmean([med(a) / med(b) for a, b in pairs]),) + boot(
        lambda r: gmean([med(resample(a, r)) / med(resample(b, r)) for a, b in pairs]), rng)


def iv(x, f=fmt):
    """A figure with its interval: 'median (lo to hi)'."""
    return f"{f(x[0])} ({f(x[1])} to {f(x[2])})"


def x1(v):
    return f"{v:.1f}"


def reps(d, prefix):
    """The repetitions of one arm in order: study/<prefix>-<r>.json."""
    found = {}
    for p in glob.glob(os.path.join(d, "study", f"{prefix}-*.json")):
        m = re.fullmatch(re.escape(prefix) + r"-(\d+)\.json", os.path.basename(p))
        if m:
            found[int(m.group(1))] = json.load(open(p, encoding="utf-8"))
    if not found:
        sys.exit(f"no {prefix}-N.json in {d}/study")
    return [found[k] for k in sorted(found)]


def expand(cpus):
    out = set()
    for part in cpus.split(","):
        a, _, b = part.partition("-")
        out.update(range(int(a), int(b or a) + 1))
    return out


def host(d):
    """Host conditions and the validity rules (section 8, rule 7, and the kit's own checks), from env.txt,
    study/machine.txt, study/arms.txt, lanes-start.txt, lanes-end.txt and lane-evidence.json."""
    env = open(os.path.join(d, "env.txt"), encoding="utf-8").read().splitlines()
    mach = open(os.path.join(d, "study", "machine.txt"), encoding="utf-8").read().splitlines()
    arms = [x.split() for x in open(os.path.join(d, "study", "arms.txt"), encoding="utf-8").read().splitlines() if x]

    def field(prefix):
        return next(x[len(prefix):].strip() for x in env if x.startswith(prefix))

    def words(prefix):
        return dict(w.partition("=")[::2] for x in env if x.startswith(prefix) for w in x.split())

    def throttle(tag):
        out = {}
        for w in (x.split() for x in env):
            if len(w) > 2 and w[0] == "throttle" and w[1] == tag:
                out[w[2]] = {k: int(v) for k, v in zip(w[3::2], w[4::2])}
        return out

    lane, duck = words("HUMEM_HOST_LANE="), words("HUMEMDB_DUCKDB_THREADS=")
    allowed = field("Cpus_allowed_list ")
    t0, t1 = throttle("start"), throttle("end")
    if not t0 or set(t0) != set(t1):
        sys.exit("env.txt: no throttle counters, or not the same cpus at the start and the end")
    start, end = mach[0].strip(), next(x.split()[1] for x in mach if x.startswith("end "))
    wall = (datetime.datetime.fromisoformat(end) - datetime.datetime.fromisoformat(start)).total_seconds()
    temps = [int(w[2].split("=")[1]) / 1000 for w in arms if not w[1].endswith("-end")]
    pkg = [int(w[3].split("=")[1]) for w in arms]
    busy = [next(x for x in open(os.path.join(d, f), encoding="utf-8").read().splitlines() if x.startswith("busy: "))[6:]
            for f in ("lanes-start.txt", "lanes-end.txt")]
    e = json.load(open(os.path.join(d, "lane-evidence.json"), encoding="utf-8"))
    rc = field("finished ").split()[-1]
    deltas = "; ".join(f"{c}: core +{t1[c]['core'] - t0[c]['core']:,} events (+{(t1[c]['core_ms'] - t0[c]['core_ms']) / 1000:.1f} s), "
                       f"package +{t1[c]['package'] - t0[c]['package']:,} events "
                       f"(+{(t1[c]['package_ms'] - t0[c]['package_ms']) / 1000:.1f} s)" for c in sorted(t0))
    beside = [f"`{x['job']}` on lane `{x['host_lane']}`" for x in e.get("host_co_runners", [])]
    text = (f"Host: lane `{lane['HUMEM_HOST_LANE']}`, cores {lane['HUMEM_HOST_CPUS']} (`Cpus_allowed_list` {allowed}), "
            f"governor `{field('governor ')}`, turbo {'on' if field('no_turbo ') == '0' else 'off'}, DuckDB with "
            f"{duck['HUMEMDB_DUCKDB_THREADS']} threads and a {duck['HUMEMDB_DUCKDB_MEMORY']} memory limit, {start} to {end} "
            f"({wall / 60:.0f} min). Package temperature {e['pkg_c_start']:.0f} °C at the start and {e['pkg_c_end']:.0f} °C "
            f"at the end, {min(temps):.0f} to {max(temps):.0f} °C before the {len(temps)} steps (`arms.txt`). Other lanes "
            f"busy at the start and the end: {busy[0]}, {busy[1]}. Beside it on the host: {', '.join(beside) or 'nothing'}. "
            f"Throttle counters of the lane's cores during the run: {deltas}. Package throttle time read before and after "
            f"every step: +{(pkg[-1] - pkg[0]) / 1000:.1f} s.")
    own = expand(allowed) == expand(lane["HUMEM_HOST_CPUS"])
    alone = busy == ["none", "none"] and not beside
    flat = t0 == t1 and pkg[-1] == pkg[0]
    yn = {True: "yes", False: "no"}
    ok = own and alone and flat and rc == "0"
    valid = (f"Validity by the rules written before the run (section 8, rule 7, and the kit's own checks): the cores are the "
             f"lane's own, {yn[own]}; no other lane or job was busy and nothing ran beside it, {yn[alone]}; the throttle "
             f"counters did not grow, {yn[flat]}; the study exited 0, {yn[rc == '0']}. "
             + ("The run is valid." if ok else "The run is not valid by these rules: its figures are reported and decide nothing."))
    return {"text": text, "valid": valid, "ok": ok, "commit": field("humemdb ").split()[0],
            "cpu": field("model name").split(":", 1)[1].strip(), "date": field("started ")[:10],
            "threads": duck["HUMEMDB_DUCKDB_THREADS"], "lane": lane["HUMEM_HOST_LANE"]}


def oracle_by(ors, ats):
    """Per statement: the oracle record of the first repetition, and per arm the records of every repetition."""
    by = {}
    for o in ors:
        for s in o["statements"]:
            x = by.setdefault(s["id"], {"st": s, "sqlite": [], "duckdb": [], "same": []})
            x["sqlite"].append(s["sqlite"])
            x["duckdb"].append(s["duckdb"])
            x["same"].append(s["same_answer"])
    for a in ats:
        for arm in ("attach", "parquet"):
            for i, v in a[arm].items():
                by[i].setdefault(arm, []).append(v)
    return by


def t(x, arm, key="median_ms"):
    return [r[key] for r in x[arm]]


def score(sts, best):
    """route_eval.py's approaches on per-statement medians {id: (st, sqlite_ms, duckdb_ms)}: agreement, agreement on
    the statements that are not ties, time lost on wrong picks, the worst loss."""
    rows = {}
    for name, pick in APPROACHES:
        agree, decisive, lost, worst = 0, 0, 0.0, (0.0, "")
        for i, (st, sq, dk) in sts.items():
            choice = dk if pick(st) else sq
            right = (choice <= min(sq, dk))
            agree += right
            decisive += right and best[i]
            loss = choice - min(sq, dk)
            lost += loss
            if loss > worst[0]:
                worst = (loss, i)
        rows[name] = (agree, decisive, lost, worst)
    return rows


def timed(d, ci_dir):
    rng = random.Random(22)
    h = host(d)
    b = json.load(open(os.path.join(d, "study", "build.json"), encoding="utf-8"))
    ors, ats, cps = reps(d, "oracle"), reps(d, "attach"), reps(d, "copy")
    by = oracle_by(ors, ats)
    ids = [s["id"] for s in ors[0]["statements"]]
    ci_o = json.load(open(os.path.join(ci_dir, "oracle.json"), encoding="utf-8"))
    ci_a = json.load(open(os.path.join(ci_dir, "attach.json"), encoding="utf-8"))
    ci = {s["id"]: s for s in ci_o["statements"]}
    ana = [i for i in ids if med(t(by[i], "duckdb")) < med(t(by[i], "sqlite"))]
    look = [i for i in ids if i not in ana]
    ci_ana = [i for i in ids if ci[i]["duckdb"]["median_ms"] < ci[i]["sqlite"]["median_ms"]]
    ci_look = [i for i in ids if i not in ci_ana]
    nrep = len(ors)
    vers = ors[0]["versions"]
    header = (f"Generated by `summarize.py --timed {os.path.relpath(d)}`: {len(ors)} repetitions of the oracle, "
              f"{len(ats)} of the attach and Parquet arm, {len(cps)} of the copy arm and of each freshness arm, humemdb "
              f"commit `{h['commit'][:7]}`, DuckDB {vers['duckdb']} with {ors[0]['threads']} threads, SQLite {vers['sqlite']} "
              f"(apsw {vers['apsw']}), pyarrow {vers['pyarrow']}, TPC-H SF{b['sf']:g} and {b['n']:,} memory rows and "
              f"persons, on {h['cpu']}.")

    # The oracle, per statement: medians over the repetitions; ratio = slower over faster, with its interval.
    srow, ratio = [], {}
    for i in ids:
        x = by[i]
        sq, dk = t(x, "sqlite"), t(x, "duckdb")
        fast = "duckdb" if i in ana else "sqlite"
        r = ratio_ci(sq, dk, rng) if fast == "duckdb" else ratio_ci(dk, sq, rng)
        ratio[i] = (fast, r)
        claim = "tie" if r[0] < TIE else ("2x or more" if r[0] >= 2 else "1.3 to 2")
        if r[0] >= TIE and r[1] < TIE:
            claim += ", interval under 1.3"
        c = ci[i]
        cfast = "duckdb" if i in ci_ana else "sqlite"
        cr = max(c["sqlite"]["median_ms"], c["duckdb"]["median_ms"]) / min(c["sqlite"]["median_ms"], c["duckdb"]["median_ms"])
        srow.append([i, x["st"]["family"], len(sq), fmt(med(sq)), fmt(med(dk)), fast, f"{r[0]:.1f}x",
                     f"{r[1]:.1f} to {r[2]:.1f}", claim, f"{cfast} {cr:.1f}x", "yes" if all(x["same"]) else "**no**",
                     fmt(med(t(x, "attach"))), fmt(med(t(x, "parquet")))])
    ties = [i for i in ids if ratio[i][1][0] < TIE]
    n_same = sum(all(by[i]["same"]) for i in ids)
    same_side = sum(ratio[i][0] == ("duckdb" if i in ci_ana else "sqlite") for i in ids)

    # Each option against SQLite.
    opt, orow = {}, []
    for label, arm in (("DuckDB copy", "duckdb"), ("DuckDB on the attached file (separate process)", "attach"),
                       ("DuckDB on a Parquet snapshot", "parquet")):
        sp = gmean_ci([(t(by[i], "sqlite"), t(by[i], arm)) for i in ana], rng)
        lk = gmean_ci([(t(by[i], arm), t(by[i], "sqlite")) for i in look], rng)
        vs_copy = gmean([med(t(by[i], arm)) / med(t(by[i], "duckdb")) for i in ana])
        slower = sum(med(t(by[i], arm)) > med(t(by[i], "sqlite")) for i in ana)
        worst = max(ana, key=lambda i: med(t(by[i], arm)) / med(t(by[i], "sqlite")))
        cget = (lambda i: ci[i]["duckdb"]["median_ms"]) if arm == "duckdb" else (lambda i: ci_a[arm][i]["median_ms"])
        ci_sp = gmean([ci[i]["sqlite"]["median_ms"] / cget(i) for i in ci_ana])
        ci_lk = gmean([cget(i) / ci[i]["sqlite"]["median_ms"] for i in ci_look])
        opt[arm] = (sp, lk, slower, ci_sp, ci_lk)
        orow.append([label, f"{iv(sp, x1)}x faster", f"{ci_sp:.1f}x", f"{vs_copy:.1f}x", f"{slower} of {len(ana)}",
                     f"{worst}, {med(t(by[worst], arm)) / med(t(by[worst], 'sqlite')):.2f}", f"{iv(lk, lambda v: f'{v:.0f}')}x slower",
                     f"{ci_lk:.0f}x"])

    # Memory and reads per statement (medians over the repetitions).
    mrow = [[i, x1(med(t(by[i], "sqlite", "peak_rss_delta_mib"))), x1(med(t(by[i], "duckdb", "peak_rss_delta_mib"))),
             f"{med(t(by[i], 'sqlite', 'rchar_mib_per_run')):.2f}", f"{med(t(by[i], 'duckdb', 'rchar_mib_per_run')):.2f}",
             f"{med(t(by[i], 'sqlite', 'read_bytes_mib_per_run')):.2f}", f"{med(t(by[i], 'duckdb', 'read_bytes_mib_per_run')):.2f}",
             x1(med(t(by[i], "sqlite", "sqlite_heap_high_water_mib"))), x1(med(t(by[i], "attach", "peak_rss_delta_mib"))),
             x1(med(t(by[i], "parquet", "peak_rss_delta_mib")))] for i in ids]

    # Short write transactions.
    trow = [[k, fmt(med([o["short_transactions"][k]["median_ms"] for o in ors])),
             fmt(med([o["short_transactions"][k]["p99_ms"] for o in ors])),
             fmt(ci_o["short_transactions"][k]["median_ms"])] for k in ors[0]["short_transactions"]]

    # Routing on the medians, with ties (under 1.3) apart; the same approaches on the CI run's single medians.
    decisive = {i: ratio[i][1][0] >= TIE for i in ids}
    sc = score({i: (by[i]["st"], med(t(by[i], "sqlite")), med(t(by[i], "duckdb"))) for i in ids}, decisive)
    sc_ci = score({i: (ci[i], ci[i]["sqlite"]["median_ms"], ci[i]["duckdb"]["median_ms"]) for i in ids},
                  {i: True for i in ids})
    nd = sum(decisive.values())
    best_total = sum(min(med(t(by[i], "sqlite")), med(t(by[i], "duckdb"))) for i in ids)
    rrow = [[n, f"{a}/{len(ids)}", f"{dd}/{nd}", fmt(lost), f"{fmt(w[0])} ({w[1]})" if w[1] else "0",
             f"{sc_ci[n][0]}/{len(ids)}"] for n, (a, dd, lost, w) in sc.items()]

    # The copy: apply cost per batch, medians over the repetitions with the interval of the total.
    ap = lambda key, f="total_ms": [c["apply"][key][f] for c in cps]
    crow = []
    for n in (1, 100, 10_000, 100_000):
        crow.append([f"{n:,}"] + [iv(med_ci(ap(f"{v}_{n}"), rng)) for v in ("no_index", "index", "memory_no_index")]
                    + [fmt(med(ap(f"no_index_{n}", "read_sqlite_ms"))), fmt(med(ap(f"no_index_{n}", "duckdb_txn_ms"))),
                       x1(med(ap(f"no_index_{n}", "peak_rss_delta_mib")))])
    cm = lambda k: med([c[k] for c in cps])
    wt = lambda k: [c["writer_txn_median_ms"][k] for c in cps]
    trig = {n: ratio_ci(wt(f"triggers_{n}"), wt(f"none_{n}"), rng) for n in (1, 100, 10_000)}
    citems = [
        ["initial copy of lineitem through the store's own connection (ms)", f"{cm('initial_copy_ms'):,.0f}"],
        ["peak RSS above start during it (MiB)", f"{cm('initial_copy_peak_rss_delta_mib'):,.0f}"],
        ["lineitem copy file after the initial copy, then after all applies (MiB)", f"{cm('copy_size_mib')}, {cm('copy_size_mib_end')}"],
        ["building the unique index on the copy's key (ms)", f"{cm('copy_index_build_ms'):,.0f}"],
        ["copying the file copy into memory (ms), and its RSS growth (MiB)", f"{cm('memory_copy_ms'):,.0f}, {cm('memory_copy_rss_delta_mib'):,.0f}"],
        ["process RSS at the end, with the file and the memory copy open (MiB)", f"{cm('rss_mib_end'):,.0f}"],
        ["copy equals SQLite afterwards (rows, sum, key sum), repetitions: file, memory",
         f"{sum(c['equal_after_file'][2] for c in cps)} of {len(cps)}, {sum(c['equal_after_memory'][2] for c in cps)} of {len(cps)}"],
    ] + [[f"writer transaction, {n:,} row{'s' if n > 1 else ''}, without and with the triggers (ms); with / without",
          f"{fmt(med(wt(f'none_{n}')))}, {fmt(med(wt(f'triggers_{n}')))}; {iv(trig[n], lambda v: f'{v:.2f}')}"]
         for n in (1, 100, 10_000)]

    # Freshness: per store, rate and arm, medians over the repetitions.
    frow, srow2, rdrow, fitems, fr = [], [], [], [], {}
    for store in ("file", "memory"):
        frs = reps(d, f"freshness-{store}")
        rates = sorted({(r["rate"], r["rows"]) for r in frs[0]["runs"]})
        for rate, rows in rates:
            alone = [next(r for r in f["runs"] if r["mode"] == "writer alone" and r["rate"] == rate)["writer"] for f in frs]
            for mode in ("catchup", "background"):
                rs = [next(r for r in f["runs"] if r["mode"] == mode and r["rate"] == rate) for f in frs]
                g = lambda *ks: [functools.reduce(lambda v, k: v[k], ks, r) for r in rs]
                e2e = med_ci(g("e2e_ms", "p50"), rng)
                vs = ratio_ci(g("sqlite_query_ms_p50_under_writes"), g("e2e_ms", "p50"), rng)
                fr[(store, rate, mode)] = {"e2e": e2e, "vs": vs, "wait": med(g("parts_ms_p50", "catch_up")), "exe": med(g("parts_ms_p50", "execute")),
                                           "stale50": med(g("staleness_ms_at_query", "p50")),
                                           "stalemax": med(g("staleness_ms_at_query", "max")),
                                           "p99": (med([w["commit_p99_ms"] for w in alone]), med(g("writer", "commit_p99_ms")))}
                lab = [store, f"{rate:g} x {rows}", mode]
                frow.append(lab + [f"{med(g('queries')):.0f}", iv(e2e), fmt(med(g("e2e_ms", "p95"))),
                                   fmt(med(g("parts_ms_p50", "catch_up"))), fmt(med(g("parts_ms_p50", "execute"))),
                                   fmt(med(g("parts_ms_p50", "rows_to_results"))), fmt(med(g("sqlite_query_ms_p50_under_writes"))),
                                   f"{iv(vs, x1)}x"])
                srow2.append(lab + [fmt(med(g("staleness_ms_at_query", "p50"))), fmt(med(g("staleness_ms_at_query", "p95"))),
                                    fmt(med(g("staleness_ms_at_query", "max"))), fmt(med(g("apply_ms", "p50"))),
                                    f"{med(g('changed_rows_per_apply', 'p50')):.0f}", f"{med(g('applies')):.0f}",
                                    f"{fmt(med([w['commit_p50_ms'] for w in alone]))} / {fmt(med(g('writer', 'commit_p50_ms')))}",
                                    f"{fmt(med([w['commit_p99_ms'] for w in alone]))} / {fmt(med(g('writer', 'commit_p99_ms')))}"])
                rdrow.append(lab + [f"{med(g('rchar_mib')):,.0f}", f"{med(g('read_bytes_mib')):.2f}",
                                    f"{med(g('sqlite_cache_misses')):,.0f}", f"{med(g('log_rows_left')):,.0f}"])
        fitems.append([store, f"{med([f['peak_rss_mib'] for f in frs]):,.0f}", f"{med([f['files_mib']['sqlite'] for f in frs]):,.1f}",
                       f"{med([f['files_mib']['duckdb_copy'] for f in frs]):,.1f}" if frs[0]["files_mib"]["duckdb_copy"] else "n/a (memory)",
                       f"{med([f['copy_load_ms'] for f in frs]):,.0f}", fmt(med([f["sqlite_query_ms_idle"] for f in frs])),
                       f"{sum(f['equal_after'][2] for f in frs)} of {len(frs)}"])

    # The answers to what section 8 says the study decides.
    sp, lk, _, ci_sp, ci_lk = opt["duckdb"]
    at, pq = opt["attach"], opt["parquet"]
    mem = [i for i in ana if by[i]["st"]["family"] == "memory"]
    graph = [i for i in ana if by[i]["st"]["family"] == "graph"]
    cg = [max(ci[i]["sqlite"]["median_ms"], ci[i]["duckdb"]["median_ms"]) / min(ci[i]["sqlite"]["median_ms"], ci[i]["duckdb"]["median_ms"]) for i in graph]
    catch = [v for k, v in fr.items() if k[2] == "catchup"]
    back = [v for k, v in fr.items() if k[2] == "background"]
    rng_of = lambda xs, f=fmt: f"{f(min(xs))} to {f(max(xs))}"
    hint, b2, c_ = (sc[APPROACHES[k][0]] for k in (5, 3, 4))
    answers = [
        f"Answers (rule 3): {n_same} of {len(ids)} statements returned the same answer in SQLite and in the DuckDB copy in "
        f"all {nrep} repetitions, so no statement is dropped.",
        f"The copy against SQLite: over the {len(ana)} statements where DuckDB is faster, the geometric mean is {sp[0]:.1f} "
        f"times faster (bootstrap 95% {sp[1]:.1f} to {sp[2]:.1f}; the CI run gave {ci_sp:.1f}), and over the {len(look)} "
        f"lookups it is {lk[0]:.0f} times slower ({lk[1]:.0f} to {lk[2]:.0f}; CI {ci_lk:.0f}). The faster engine is the "
        f"CI run's for {same_side} of {len(ids)} statements. Ties under {TIE} times (rule 1): {', '.join(ties) or 'none'}.",
        f"The connection: the attached file is {at[0][0]:.1f} times faster than SQLite on the same {len(ana)} statements "
        f"({at[0][1]:.1f} to {at[0][2]:.1f}) and slower than SQLite on {at[2]} of them; the Parquet snapshot is "
        f"{pq[0][0]:.1f} times faster ({pq[0][1]:.1f} to {pq[0][2]:.1f}), slower on {pq[2]}. The copy stays the fastest arm.",
        f"W2-shaped statements (the memory statements where DuckDB is faster: {', '.join(mem)}): the copy is "
        f"{rng_of([ratio[i][1][0] for i in mem], x1)} times faster. Under a writer, catching up first, the query "
        f"`mem-agent-kind` took {rng_of([v['e2e'][0] for v in catch])} ms end to end (median p50 over the four "
        f"store and rate rows) against SQLite's {rng_of([v['vs'][0] * v['e2e'][0] for v in catch])} ms for the same query "
        f"under the same writes, {rng_of([v['vs'][0] for v in catch], x1)} times faster.",
        "What the copy costs: with the triggers, a write transaction of 1, 100 and 10,000 rows took "
        + ", ".join(f"{trig[n][0]:.2f} ({trig[n][1]:.2f} to {trig[n][2]:.2f})" for n in (1, 100, 10_000))
        + " times as long as without; the writer's commit p99 over the four store and rate rows is "
        f"{rng_of([v['p99'][0] for v in catch])} ms alone and {rng_of([v['p99'][1] for v in catch])} ms with a "
        f"catching-up reader; the copy of every table is {b['duckdb_size_mib']} MiB beside the {b['sqlite_size_mib']} "
        f"MiB SQLite file; applying 100,000 changes to the lineitem file copy took "
        f"{fmt(med(ap('no_index_100000')))} ms.",
        f"Freshness: catching up made each query wait {rng_of([v['wait'] for v in catch])} ms (p50) and left it "
        f"{rng_of([v['stale50'] for v in catch])} ms behind (p50); the background apply waits for nothing, its queries took "
        f"{rng_of([v['e2e'][0] for v in back])} ms end to end against {rng_of([v['e2e'][0] for v in catch])} ms, and its "
        f"answers were {rng_of([v['stale50'] for v in back])} ms behind (p50), up to {fmt(max(v['stalemax'] for v in back))} ms. "
        f"DuckDB's execution (p50) took {rng_of([v['exe'] for k, v in fr.items() if k[0] == 'file'])} ms on the file copy "
        f"and {rng_of([v['exe'] for k, v in fr.items() if k[0] == 'memory'])} ms on the copy in memory.",
        f"Graph analytics: the {len(graph)} graph statements where DuckDB is faster run "
        f"{rng_of([ratio[i][1][0] for i in graph], x1)} times faster on the copy (CI {rng_of(cg, x1)}).",
        f"Routing on the medians: the caller's hint agrees on {hint[0]} of {len(ids)} ({hint[1]} of the {nd} that are not "
        f"ties), shape plus plan on {b2[0]} ({b2[1]}), the plan estimate on {c_[0]} ({c_[1]}).",
    ]
    banner = (
        f"**Every recommendation in this note is provisional.** The answer below and sections 3 to 6 are from GitHub's shared runners. The timed "
        f"study ran once, on {h['date']}, on the laptop's compare lane `{h['lane']}` with DuckDB on {h['threads']} threads "
        f"at TPC-H SF{b['sf']:g}, {nrep} repetitions ([section 9](#9-timed-run-of-2026-12-01-on-the-laptop)); "
        f"{'it is valid by the rules written before it' if h['ok'] else 'it is not valid by the rules written before it'}. "
        + ("The faster engine is the CI run's for every statement: " if same_side == len(ids) else
           f"The faster engine differs from the CI run's for {len(ids) - same_side} of {len(ids)} statements: ")
        + f"the copy is {sp[0]:.1f} times faster than SQLite over {len(ana)} analytical statements (95% {sp[1]:.1f} to "
        f"{sp[2]:.1f}; CI {ci_sp:.1f}) and {lk[0]:.0f} times slower over {len(look)} lookups (CI {ci_lk:.0f}), with "
        f"{n_same} of {len(ids)} answers the same in every repetition. The attached file ({at[0][0]:.1f} times) and the "
        f"Parquet snapshot ({pq[0][0]:.1f}) are "
        + ("both behind the copy" if max(at[0][0], pq[0][0]) < sp[0] else "not both behind the copy")
        + f". It says nothing about more than "
        f"{h['threads']} threads, about SF10, or about the mini, and it does not decide whether the gain pays for the copy "
        f"(the W2 condition): no limit for that was written before the run.")
    block = "\n".join([
        header, "", h["text"], "", h["valid"], "", "What the run answers:", "", *[f"- {s}" for s in answers], "",
        f"Each option against SQLite ({len(ana)} statements where the copy is faster, {len(look)} lookups; geometric means "
        f"of the per-statement ratios of the medians over the repetitions, bootstrap 95%):", "",
        table(["option", "analytical, against SQLite", "on CI", "analytical, time against the copy",
               "analytical statements slower than SQLite", "worst analytical statement, time / SQLite's",
               "lookups, against SQLite", "on CI"], orow), "",
        "Per statement, end to end (statement in, every row fetched as Python tuples, warm connection), ms, median over the "
        "repetitions of each repetition's median. \"By\" is the slower median over the faster one, with its bootstrap 95%; "
        "\"rule 1\" reads it against the 1.3 of section 8; \"on CI\" is the faster engine and factor of the CI run:", "",
        table(["statement", "family", "reps", "SQLite ms", "DuckDB copy ms", "faster", "by", "bootstrap 95%", "rule 1",
               "on CI", "same answer, every rep", "attached ms", "Parquet ms"], srow), "",
        "<details><summary>Memory and reads per statement</summary>", "",
        "Medians over the repetitions. Peak RSS is above the process's value at the start of the statement's runs; "
        "\"read\" is the kernel's `rchar` per run (page cache included); \"from disk\" is `read_bytes` per run.", "",
        table(["statement", "SQLite peak RSS +MiB", "DuckDB copy peak RSS +MiB", "SQLite read MiB", "DuckDB read MiB",
               "SQLite from disk MiB", "DuckDB from disk MiB", "SQLite heap high water MiB", "attached peak RSS +MiB",
               "Parquet peak RSS +MiB"], mrow), "", "</details>", "",
        "Short write transactions (insert one row, update one row, commit; 500 each), medians over the repetitions:", "",
        table(["engine", "median ms", "p99 ms", "median ms on CI"], trow), "",
        f"Routing (the approaches of `route_eval.py`, scored on the medians over the repetitions; {len(ties)} tie"
        f"{'s' if len(ties) != 1 else ''} under {TIE} times shown apart; sum of the best engine's medians {fmt(best_total)} ms):", "",
        table(["approach", "agrees", f"agrees, the {nd} that are not ties", "time lost ms", "worst single loss ms",
               "agrees on CI"], rrow), "",
        f"Applying changes to a copy of lineitem ({cps[0]['copy_rows']:,} rows), ms; each repetition's figure is a median of "
        f"3, and the table gives the median over the {len(cps)} repetitions with its bootstrap 95%:", "",
        table(["changes (a third each inserts, updates, deletes)", "file copy, no index", "file copy, unique index on the key",
               "copy in memory, no index", "of which reading SQLite (no index)", "of which the DuckDB transaction (no index)",
               "peak RSS +MiB (no index)"], crow), "",
        table(["item (median over the repetitions)", "value"], citems), "",
        "Freshness while a writer commits (`mem-agent-kind` every 100 ms for 14 s), medians over the repetitions of each "
        "run's statistic. End to end is query in to rows out, including the catch-up the query waited for; its parts follow "
        "(routing and translation are not on this path):", "",
        table(["copy", "commits/s x rows", "arm", "queries", "end to end p50 ms (95%)", "end to end p95 ms", "catch-up p50 ms",
               "DuckDB execution p50 ms", "rows p50 ms", "SQLite same query p50 ms, same writes", "SQLite / DuckDB end to end"],
              frow), "",
        "How far behind the answers were, the apply, and the writer's commit latency (alone, then with the reader):", "",
        table(["copy", "commits/s x rows", "arm", "staleness p50 ms", "staleness p95 ms", "staleness max ms", "apply p50 ms",
               "changed rows per apply p50", "applies", "writer commit p50 ms alone / with", "writer commit p99 ms alone / with"],
              srow2), "",
        "What the reader read during each arm (`rchar`, `read_bytes`, SQLite page cache misses of the store's connection, "
        "the background thread's included) and the change-log rows left at its end:", "",
        table(["copy", "commits/s x rows", "arm", "read MiB", "from disk MiB", "SQLite page cache misses", "log rows left"], rdrow), "",
        table(["copy", "reader peak RSS MiB", "SQLite file MiB", "DuckDB copy file MiB", "copy load ms", "SQLite query, no writer, ms",
               "copy equals SQLite after the runs"], fitems), "",
        "Data and files (one build per run):", "",
        table(["item", "value"], [
            ["rows", ", ".join(f"{k} {v:,}" for k, v in sorted(b["rows"].items(), key=lambda kv: -kv[1]))],
            ["SQLite file with indexes, DuckDB copy file, Parquet snapshot (MiB)",
             f"{b['sqlite_size_mib']}, {b['duckdb_size_mib']}, {med([a['snapshot_size_mib'] for a in ats])}"],
            ["load into SQLite, its indexes and ANALYZE, load into DuckDB (ms)",
             f"{b['steps_ms']['load_sqlite']:,}, {b['steps_ms']['sqlite_indexes'] + b['steps_ms']['sqlite_analyze']:,}, "
             f"{b['steps_ms']['load_duckdb']:,}"],
            ["Parquet snapshot through the attached file (ms, median)", f"{med([a['snapshot_ms_total'] for a in ats]):,.0f}"],
            ["process RSS at the end (MiB, median): oracle, attach and Parquet arm",
             f"{med([o['rss_mib_end'] for o in ors]):,.0f}, {med([a['rss_mib_end'] for a in ats]):,.0f}"],
        ]),
    ])
    comment = "\n".join([
        header, "", h["text"], "", h["valid"], "",
        table(["figure", "timed run (bootstrap 95%)", "CI run"], [
            [f"copy against SQLite, {len(ana)} analytical statements, geometric mean", f"{iv(sp, x1)}x faster", f"{ci_sp:.1f}x"],
            [f"copy against SQLite, {len(look)} lookups", f"{iv(lk, lambda v: f'{v:.0f}')}x slower", f"{ci_lk:.0f}x"],
            ["attached file against SQLite, analytical", f"{iv(at[0], x1)}x faster, slower on {at[2]}", f"{at[3]:.1f}x"],
            ["Parquet snapshot against SQLite, analytical", f"{iv(pq[0], x1)}x faster, slower on {pq[2]}", f"{pq[3]:.1f}x"],
            ["same answer in every repetition", f"{n_same} of {len(ids)}", ""],
            ["`mem-agent-kind` under writes, catch-up first, SQLite / copy end to end", rng_of([v['vs'][0] for v in catch], x1) + "x", ""],
            ["catch-up wait per query, p50 ms", rng_of([v["wait"] for v in catch]), ""],
            ["background apply, staleness p50 ms", rng_of([v["stale50"] for v in back]), ""],
            ["triggers, one-row write transaction, with / without", iv(trig[1], lambda v: f"{v:.2f}"), ""],
            ["routing: caller's hint, shape plus plan, plan estimate (agrees of 30)", f"{hint[0]}, {b2[0]}, {c_[0]}",
             f"{sc_ci[APPROACHES[5][0]][0]}, {sc_ci[APPROACHES[3][0]][0]}, {sc_ci[APPROACHES[4][0]][0]}"],
        ]), "",
        "<details><summary>What the run answers, in full</summary>", "", *[f"- {s}" for s in answers], "", "</details>",
    ]) + "\n"
    return banner, block, comment


def splice(path, begin, end, block):
    text = open(path, encoding="utf-8").read()
    if text.count(begin) != 1 or text.count(end) != 1:
        sys.exit(f"{path}: expected one {begin} and one {end}")
    head, rest = text.split(begin, 1)
    _, tail = rest.split(end, 1)
    open(path, "w", encoding="utf-8").write(f"{head}{begin}\n{block}\n{end}{tail}")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("results", nargs="?", help="a single run's results (CI): prints the note's tables")
    ap.add_argument("--timed", help="a timed study's folder: the timed section and the banner of the note")
    ap.add_argument("--ci", default=os.path.join(os.path.dirname(os.path.abspath(__file__)), "results"),
                    help="the CI run's results, for the comparison columns")
    ap.add_argument("--note", help="write the timed section and the banner between their markers in this note")
    ap.add_argument("--comment", help="write the summary for the issue comment to this file")
    a = ap.parse_args()
    if a.timed:
        banner, block, comment = timed(a.timed, a.ci)
        if a.note:
            splice(a.note, *BANNER, banner)
            splice(a.note, *TIMED, block)
        if a.comment:
            open(a.comment, "w", encoding="utf-8").write(comment)
        if not a.note and not a.comment:
            print(banner + "\n\n" + block)
    elif a.results:
        main(a.results)
    else:
        ap.error("give a results folder, or --timed")

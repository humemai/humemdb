"""How often the engine choice is wrong, what it costs, and whether a small model does better (humemdb#616).

    uv run --no-project --with scikit-learn==1.7.2 python -I -B analyze.py [--final] <host>=<kit-folder>...

The first host is the one trained on. A host may be named twice, when its claims lie in two kit folders. Reads `shapes.jsonl`, `tpch.jsonl`, and `agent.jsonl` of every finished, valid
claim (or of a folder that holds them itself, as a smoke's), each statement as the median of its repetitions.
Without `--final` only train and validation are read: features, model, and fallback are chosen there. `--final` also
scores test, TPC-H, the agent statements, and the other hosts; run it once, when the choice is made.
`--smoke` takes a single run of each statement, to try the script on a smoke; its output says nothing.

A model predicts the run time of each engine with no change waiting, or the ratio of the two (then SQLite's time
is the refitted formula's, and DuckDB's that times the ratio). The catch-up of the copy is added on top, as
the router does today: predicted with the constants of `worth.rs`, and in the truth with what `catchup-large`
measured, over the rows of the whole copy (a catch-up applies every table's changes, and no table is taken to be
spared); the prediction uses the rows of the tables the statement reads, as the router does. Every rule gets the same treatment of a read that may end early (SQLite first, `worth.rs`).
"""

import json
import pathlib
import statistics
import sys
from collections import defaultdict

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import features as F  # noqa: E402
import split  # noqa: E402

PENDING = (0, 100, 10_000)
FORCED = "forced"
REPS = 3
NOW = {"lite": (30_000.0, 450.0, 4.0), "duck": (500_000.0, 8.0), "catch": (300_000.0, 2.3, 5_000.0)}
# what the model may be where HumemDB runs: a small table of numbers or plain code on a CPU with no AVX, on 2 cores
MAX_KB, MAX_NS = 64.0, 5_000.0


def load(hosts):
    raw, stats, extra = defaultdict(list), {}, defaultdict(list)
    expected, claims = defaultdict(set), {}
    for host, folder in hosts:
        root = pathlib.Path(folder)
        # the statements there are to run, as each data claim lists them (family, name, text)
        for f in sorted(root.rglob("statements.tsv")):
            key = list_key(f.parent.name)
            if key:
                lines = f.read_text(encoding="utf-8").splitlines()
                expected[key].update("/".join(x.split("\t")[:2]) for x in lines if x.strip())
        for f in sorted(root.rglob("*.jsonl")):
            claim = f.parent.name
            finished = (f.parent / "done").exists() and not (f.parent / "INVALID.txt").exists()
            if f.parent != root and (not finished or claim == "smoke" or claim.startswith("data-")):
                continue
            if f.parent != root and claims.setdefault((host, claim, f.name), f) != f:
                sys.exit(f"claim {claim} is in two folders of {host}: {claims[host, claim, f.name]} and {f}")
            records = [json.loads(x) for x in f.read_text(encoding="utf-8").splitlines() if x.strip()]
            if f.name in ("catchup.jsonl", "infer.jsonl"):
                extra[host, f.name] += records
                continue
            kind = f.stem
            if kind not in ("shapes", "tpch", "agent"):
                continue
            for r in records:
                if kind == "shapes":
                    data, stat = (
                        str(r["rows"]),
                        root
                        / f"data-{ {10_000: '10k', 100_000: '100k', 1_000_000: '1m', 10_000_000: '10m'}.get(r['rows'], '') }"
                        / "stats.json",
                    )
                elif kind == "tpch":
                    sf = claim.split("-")[1] if claim.startswith("tpch-") else "sf0.1"
                    data, stat = sf, root / f"data-tpch-{sf}" / "stats.json"
                else:
                    data = "-".join(r["query"].split("-")[:2])
                    stat = root / "data-agent" / f"{data}.stats.json"
                # only the generated fixture's may lie beside the results (a smoke's)
                if not stat.exists() and kind == "shapes":
                    stat = f.parent / "stats.json"
                if not stat.exists():
                    sys.exit(f"no stats.json of {kind} {data} for {f}")
                stats.setdefault((host, kind, data), json.loads(stat.read_text(encoding="utf-8")))
                raw[host, kind, data, r["threads"], r["family"] + "/" + r["query"]].append(r)
    return raw, stats, extra, expected


def list_key(folder):
    """(kind, data) of the statements that a data claim lists."""
    sizes = {"data-10k": "10000", "data-100k": "100000", "data-1m": "1000000", "data-10m": "10000000"}
    if folder in sizes:
        return "shapes", sizes[folder]
    if folder.startswith("data-tpch-"):
        return "tpch", folder.removeprefix("data-tpch-")
    return None


def missing(raw, expected, host):
    """What the verdict needs and does not have: a statement list, or a run without an error of a listed statement."""
    needed = [("shapes", str(n), 4) for n in (10_000, 100_000, 1_000_000, 10_000_000)]
    needed += [("shapes", str(n), 1) for n in (100_000, 1_000_000)]
    needed += [("tpch", sf, 4) for sf in ("sf0.1", "sf1")]
    out = []
    for kind, data, threads in needed:
        ids = expected.get((kind, data))
        if not ids:
            out.append(f"{kind} {data}: no statement list")
            continue
        short = sum(
            not {1, 2, 3} <= {r.get("rep") for r in raw.get((host, kind, data, threads, i), []) if "error" not in r}
            for i in ids
        )
        if short:
            out.append(f"{kind} {data} on {threads} threads: {short} of {len(ids)} statements lack a run")
    return out


def cells(raw, stats, keep, reps):
    out, counts, refused, seen = [], defaultdict(int), [], set()
    for (host, kind, data, threads, query), rs in sorted(raw.items()):
        # without --final nothing of the test set or of what was held out is even looked at
        if not keep(host, split.part(rs[0]["family"], rs[0]["text"], rs[0]["rows"])):
            continue
        counts["statements"] += 1
        good = list({r["rep"]: r for r in rs if "error" not in r}.values())
        if not good:
            counts["failed (" + kind + ")"] += 1
            continue
        if len(good) < reps:
            counts["fewer than 3 runs, left out"] += 1
            continue
        if not all(r["equal"] for r in good):
            counts["another answer"] += 1
            print(f"DIFFERENT ANSWER: {host} {kind} {data} t{threads} {query}: {good[0]['text']}")
            continue
        # one statement listed under two names weighs once
        if (host, kind, data, threads, good[0]["text"]) in seen:
            counts["the same statement under another name, counted once"] += 1
            continue
        seen.add((host, kind, data, threads, good[0]["text"]))
        if not all(r["eligible"] for r in good):
            counts["refused by the copy (" + kind + ")"] += 1
            direct = [r["refused_duckdb"] for r in good if r.get("refused_duckdb")]
            if direct:
                lite = statistics.median(r["sqlite_ns"] for r in good)
                ns = statistics.median(d["ns"] for d in direct)
                part = split.part(good[0]["family"], good[0]["text"], good[0]["rows"])
                refused.append((host, kind, part, all(d["same"] for d in direct), lite, ns))
            continue
        first = good[0]
        if F.formula(first) is None:
            counts["no estimate"] += 1
            continue

        def med(key):
            return statistics.median(r[key] for r in good)

        c = dict(
            host=host,
            kind=kind,
            data=data,
            threads=threads,
            query=query,
            reps=len(good),
            part=split.part(first["family"], first["text"], first["rows"]),
            shape=split.shape_key(first["text"]),
            family=first["family"],
            record=first,
            lite=med("sqlite_ns"),
            duck=med("duckdb_ns"),
            routed=med("routed_ns"),
            cold_lite=med("sqlite_first_ns"),
            cold_duck=med("duckdb_first_ns"),
            plan_ns=med("plan_ns"),
            estimate_ns=med("estimate_ns"),
            mem_lite=statistics.median(r["sqlite_peak_kb"] - r["sqlite_rss_kb"] for r in good),
            mem_duck=statistics.median(r["duckdb_peak_kb"] - r["duckdb_rss_kb"] for r in good),
            first_engine=statistics.mode(r["first_engine"] for r in good),
        )
        stat = stats[host, kind, data]
        c["copy_rows"] = sum(t["rows"] for t in stat["tables"].values())
        c["x"] = F.features(first, stat)
        c["rows_read"] = c["x"]["plan", "p_read_rows"]
        out.append(c)
    return out, counts, refused


def fit_catchup(records):
    """base + per row * rows + per change * changes, least squares on the relative error, none negative."""
    import numpy as np
    from scipy.optimize import lsq_linear

    # where the rule finds a new copy cheaper (`worth.rs`), the read rebuilds: that time is not a catch-up
    pts = [
        r
        for r in records
        if r.get("kind") == "catchup" and wait(NOW["catch"], r["rows"], r["pending"]) <= 78e6 + 450 * r["rows"]
    ]
    # one size cannot tell the fixed cost from the cost of a row
    if len(pts) < 3 or len({r["rows"] for r in pts}) < 2:
        return None
    a = np.array([[1.0, r["rows"], r["pending"]] for r in pts])
    t = np.array([max(r["catchup_ns"], 1.0) for r in pts])
    return tuple(lsq_linear(a / t[:, None], np.ones(len(t)), bounds=(0, np.inf)).x)


def wait(k, rows, pending):
    return k[0] + k[1] * rows + k[2] * pending if pending else 0.0


def inference_ns(family, name, n_train, n_features, infer):
    """What one choice costs: the walk that `infer.py` timed for at least as many trees and levels, and for the
    others their multiply-adds at 1 ns each. None where nothing was timed."""
    if family == "linear":
        return 2.0 * n_features
    if family == "net":
        return 2.0 * (n_features * 16 + 16 * 16 + 16)
    if family == "nearest":
        return 2.0 * n_train * n_features
    trees, depth = (int(v) for v in name.split()[-1].split("x"))
    timed = [r for r in infer if r["trees"] >= trees and r["depth"] >= depth]
    if not timed:
        return None
    least = min((r["trees"], r["depth"]) for r in timed)
    ns = statistics.median(r["ns_per_choice"] for r in timed if (r["trees"], r["depth"]) == least)
    return ns / 2 if name.startswith("ratio") else ns


def outcome(c, pred_lite, pred_duck, pending, measured_catch):
    """(picks DuckDB, time it takes, best time) for a rule that predicts these two times."""
    rows = __import__("math").expm1(c["x"]["formula", "f_duck_rows"])
    duck = c["duck"] + wait(measured_catch, c["copy_rows"], pending)
    best = min(c["lite"], duck)
    if pred_lite == FORCED:
        return (True, duck, best) if pred_duck else (False, c["lite"], best)
    predicted = pred_duck + wait(NOW["catch"], rows, pending)
    if c["x"]["formula", "f_whole_table"] or pred_lite <= predicted:
        return False, c["lite"], best
    if c["x"]["formula", "f_may_end_early"]:
        # as the router: a share of DuckDB's own time, not of the wait
        first = max(pred_duck * 0.25, 100_000.0)
        if c["cold_lite"] <= first:
            return False, c["lite"], best
        return True, first + duck, best
    return True, duck, best


def today(c):
    import math

    sqlite_ns, rows, touched = (math.expm1(c["x"]["formula", k]) for k in ("f_sqlite_ns", "f_duck_rows", "f_touched"))
    return NOW["lite"][0] + sqlite_ns, NOW["duck"][0] + NOW["duck"][1] * rows


def score(cs, preds, pending, catch):
    """right picks, regret ms, geometric mean of time over the best, for `preds[i] = (lite, duck)`."""
    import math

    right, regret, ratio = 0, 0.0, 0.0
    for c, (pl, pd) in zip(cs, preds):
        chose, ns, best = outcome(c, pl, pd, pending, catch)
        chosen = c["duck"] + wait(catch, c["copy_rows"], pending) if chose else c["lite"]
        right += chosen - best <= max(0.05 * best, 1e5)
        regret += ns - best
        ratio += math.log(max(ns / best, 1.0))
    n = max(len(cs), 1)
    return right / n, regret / 1e6, math.exp(ratio / n)


def fixed(cs, name):
    return [(FORCED, name == "always DuckDB") for _ in cs]


def refit(train):
    """The formula's five constants again, least squares on the error of the log, none negative."""
    import math

    import numpy as np
    from scipy.optimize import least_squares

    def parts(c):
        sqlite_ns, rows, touched = (
            math.expm1(c["x"]["formula", k]) for k in ("f_sqlite_ns", "f_duck_rows", "f_touched")
        )
        other = min(max((sqlite_ns - 4.0 * touched) / 446.0, 0.0), touched)
        return (1.0, other, touched - other), (1.0, rows)

    models = []
    for i, key, start in ((0, "lite", NOW["lite"]), (1, "duck", NOW["duck"])):
        a = np.array([parts(c)[i] for c in train])
        t = np.log([c[key] for c in train])
        fit = least_squares(lambda k: np.log(a @ np.exp(k)) - t, np.log(start), loss="soft_l1")
        models.append(np.exp(fit.x))

    def predict(cs):
        return [tuple(float(np.dot(parts(c)[i], models[i])) for i in (0, 1)) for c in cs]

    return predict, 5 * 8 / 1024, models


def matrix(cs, columns):
    import numpy as np

    return np.array([[c["x"][k] for k in columns] for c in cs], dtype=float)


def candidates():
    from sklearn.ensemble import HistGradientBoostingRegressor, RandomForestRegressor
    from sklearn.linear_model import Ridge
    from sklearn.neighbors import KNeighborsRegressor
    from sklearn.neural_network import MLPRegressor

    yield "linear on log time", "linear", lambda: Ridge(alpha=1.0), True
    yield "nearest past statement", "nearest", lambda: KNeighborsRegressor(n_neighbors=1), True
    for trees, depth in ((10, 4), (30, 6), (100, 8)):
        yield (
            f"random forest {trees}x{depth}",
            "tree",
            lambda t=trees, d=depth: RandomForestRegressor(
                n_estimators=t, max_depth=d, min_samples_leaf=3, random_state=616
            ),
            False,
        )
    for trees, depth in ((10, 3), (30, 3), (30, 4), (100, 4), (100, 6)):
        yield (
            f"boosted trees {trees}x{depth}",
            "tree",
            lambda t=trees, d=depth: HistGradientBoostingRegressor(
                max_iter=t, max_depth=d, learning_rate=0.1 if t >= 100 else 0.3, min_samples_leaf=10, random_state=616
            ),
            False,
        )
    for layers in ((8,), (16, 16)):
        yield (
            f"neural net {'x'.join(map(str, layers))}",
            "net",
            lambda w=layers: MLPRegressor(hidden_layer_sizes=w, alpha=1e-2, max_iter=5000, random_state=616),
            True,
        )


def size_kb(model, family, n_train, n_features):
    """The model as a table of numbers, both engines."""
    if family == "nearest":
        return 2 * n_train * (n_features + 1) * 4 / 1024
    if family == "linear":
        return 2 * (n_features + 1) * 4 / 1024
    if family == "net":
        return sum(w.size for w in model[0].coefs_) * 2 * 4 / 1024
    total = 0
    for m in model:
        if hasattr(m, "estimators_"):
            total += sum(t.tree_.node_count for t in m.estimators_)
        else:
            total += sum(len(p[0].nodes) for p in m._predictors)
    return total * 12 / 1024


def train_model(make, scale, train, columns):
    import numpy as np
    from sklearn.preprocessing import StandardScaler

    x = matrix(train, columns)
    scaler = StandardScaler().fit(x) if scale else None
    if scaler:
        x = scaler.transform(x)
    # a mistake costs the time it loses: statements where the engines differ more weigh more, capped
    gap = np.array([abs(c["lite"] - c["duck"]) for c in train])
    weight = np.clip(np.sqrt(gap / np.median(gap + 1.0)), 0.2, 20.0)
    models = []
    for key in ("lite", "duck"):
        m = make()
        y = np.log([c[key] for c in train])
        try:
            m.fit(x, y, sample_weight=weight)
        except TypeError:
            m.fit(x, y)
        models.append(m)

    def predict(cs):
        z = matrix(cs, columns)
        if scaler:
            z = scaler.transform(z)
        return list(zip(*(np.exp(np.clip(m.predict(z), 0, 30)) for m in models)))

    return predict, models


def train_ratio(make, train, columns, base):
    """One model of log(DuckDB / SQLite); `base` gives SQLite's time, for the wait and the reads that end early."""
    import numpy as np
    from sklearn.preprocessing import StandardScaler

    x = matrix(train, columns)
    scaler = StandardScaler().fit(x)
    y = np.log([c["duck"] / c["lite"] for c in train])
    gap = np.array([abs(c["lite"] - c["duck"]) for c in train])
    weight = np.clip(np.sqrt(gap / np.median(gap + 1.0)), 0.2, 20.0)
    model = make()
    model.fit(scaler.transform(x), y, sample_weight=weight)

    def predict(cs):
        ratios = np.exp(np.clip(model.predict(scaler.transform(matrix(cs, columns))), -20, 20))
        return [(lite, lite * r) for (lite, _), r in zip(base(cs), ratios)]

    return predict, [model], scaler


def lost_by_cause(cs, refused, rule, catch):
    """The time lost against a copy that holds everything, is fresh, and is always picked rightly, by cause."""

    print("\n## Where the time is lost (ms, today's rule)\n")
    print(
        "| changes waiting | refused by safety | copy not ready (catch-up) | wrong engine picked |\n|---:|---:|---:|---:|"
    )
    safety = sum(max(lite - duck, 0) for _, same, lite, duck in refused if same)
    for pending in PENDING:
        waiting = wrong = 0.0
        preds = rule(cs)
        for c, (pl, pd) in zip(cs, preds):
            _, ns, best = outcome(c, pl, pd, pending, catch)
            waiting += best - min(c["lite"], c["duck"])
            wrong += ns - best
        print(f"| {pending:,} | {safety / 1e6:,.1f} | {waiting / 1e6:,.1f} | {wrong / 1e6:,.1f} |")
    build = sum(max(c["lite"] - c["duck"], 0) for c in cs)
    print(
        f"\nWith no copy at all (before its build) every gain is lost: {build / 1e6:,.1f} ms a pass over the statements."
    )
    print(
        "A refused read is counted only where DuckDB ran its text and gave SQLite's answer, which proves nothing about other data."
    )


def unsure(preds, base, margin):
    """The model's times, or the formula's where the model has its two too close to say."""
    import math

    return [b if abs(math.log(p[0] / p[1])) < margin else p for p, b in zip(preds, base)]


def table(title, groups, rules, catch):
    print(f"\n## {title}\n")
    print(
        "Per cell: share of right picks, time lost against the better engine (ms, summed), geometric mean of time over the best.\n"
    )
    print("| group | statements | changes waiting | " + " | ".join(name for name, _ in rules) + " |")
    print("|---" * (len(rules) + 3) + "|")
    for group, cs in groups:
        if not cs:
            continue
        preds = [(name, rule(cs)) for name, rule in rules]
        for pending in PENDING:
            out = []
            for _, p in preds:
                right, regret, ratio = score(cs, p, pending, catch)
                out.append(f"{right:.0%}, {regret:,.1f}, {ratio:.3f}")
            print(f"| {group} | {len(cs)} | {pending:,} | " + " | ".join(out) + " |")


def by(cs, key):
    return [(f"{key} {v}", [c for c in cs if c[key] == v]) for v in sorted({c[key] for c in cs}, key=str)]


def spread(values):
    v = sorted(values)
    return f"{v[len(v) // 2]:,.0f} | {v[int(len(v) * 0.9)]:,.0f} | {v[-1]:,.0f}" if v else "- | - | -"


def verdict(groups, chosen, rules, catch, complete):
    """The adoption rule of README.md, written before any result."""
    by_name = dict(rules)
    print("\n## Adoption\n")
    held = [(n, cs) for n, cs in groups if n in ("test", "held_scale", "held_tpch") and cs]
    ok = chosen[1] <= MAX_KB
    for name, cs in held:
        refit_lost = sum(score(cs, by_name["formula refitted"](cs), p, catch)[1] for p in PENDING)
        # the policy that validation chose, fallback and all
        model = by_name["model, formula when unsure"]
        model_lost = sum(score(cs, model(cs), p, catch)[1] for p in PENDING)
        now, new = by_name["formula today"](cs), model(cs)
        moved = sum(
            any(outcome(c, *new[i], p, catch)[0] and not outcome(c, *now[i], p, catch)[0] for p in PENDING)
            for i, c in enumerate(cs)
            if c["family"] == "lookup"
        )
        good = model_lost <= 0.5 * refit_lost and moved == 0
        ok &= good
        print(
            f"{name}: time lost {refit_lost:,.1f} ms refitted, {model_lost:,.1f} ms model, "
            f"lookups newly sent to DuckDB {moved}: {'passes' if good else 'fails'}"
        )
    if not complete or len(held) != 3:
        print("\nundecided: a size, a scale factor, or a run of some statement is missing")
    elif ok:
        print(
            "\nthe model passes on lost time; adopt it only after its features and its walk are timed together in Rust"
        )
    else:
        print("\ndo not adopt the model")


def main(args):
    final = "--final" in args
    # a smoke has one run of each statement and says nothing
    smoke = "--smoke" in args
    hosts = [a.split("=", 1) for a in args if not a.startswith("--")]
    raw, stats, extra, expected = load(hosts)
    main_host = hosts[0][0]

    def keep(host, part):
        return final or (host == main_host and part in ("train", "val"))

    cs, counts, refused = cells(raw, stats, keep, 1 if smoke else REPS)
    here = [c for c in cs if c["host"] == main_host]
    train = [c for c in here if c["part"] == "train"]
    val = [c for c in here if c["part"] == "val"]
    measured = fit_catchup(extra.get((main_host, "catchup.jsonl"), []))
    catch = measured or NOW["catch"]
    infer = extra.get((main_host, "infer.jsonl"), [])
    print("# The engine choice, its regret, and models for it (humemdb#616)\n")
    print("| count | value |\n|---|---:|")
    for k, v in sorted(counts.items()):
        print(f"| {k} | {v} |")
    for p in sorted({c["part"] for c in cs}):
        part = [c for c in here if c["part"] == p]
        print(f"| {p}: statements with sizes, shapes | {len(part)}, {len({c['shape'] for c in part})} |")
    source = "measured" if measured else "NOT MEASURED, the constants of worth.rs: no verdict"
    print(f"\ncatch-up in the truth ({source}): {catch[0]:,.0f} ns + {catch[1]:.2f} a row + {catch[2]:,.0f} a change")
    if len(train) < 20 or len(val) < 5:
        sys.exit("too few statements to fit anything")

    formula_now = lambda part: [today(c) for c in part]  # noqa: E731
    predict_refit, refit_kb, constants = refit(train)
    print(
        f"\nformula refitted on train: SQLite {constants[0].round(2).tolist()}, DuckDB {constants[1].round(2).tolist()}"
    )

    # choose on validation, by time lost summed over the numbers of waiting changes
    def lost(predict):
        preds = predict(val)
        return sum(score(val, preds, p, catch)[1] for p in PENDING)

    found = [(lost(formula_now), 0.0, "formula today", "-", formula_now, None, None, 0.0)]
    found.append((lost(predict_refit), refit_kb, "formula refitted", "-", predict_refit, None, None, 0.0))
    every = sorted({k for c in train for k in c["x"]})
    for set_name, groups in F.SETS.items():
        columns = [k for k in every if k[0] in groups]
        for name, family, make, scale in candidates():
            predict, models = train_model(make, scale, train, columns)
            kb = size_kb(models, family, len(train), len(columns))
            ns = inference_ns(family, name, len(train), len(columns), infer)
            found.append((lost(predict), kb, name, set_name, predict, models, columns, ns))
            if family == "tree":
                predict, models, _ = train_ratio(make, train, columns, predict_refit)
                kb = size_kb(models, family, len(train), len(columns)) + refit_kb
                ns = inference_ns(family, "ratio: " + name, len(train), len(columns), infer)
                found.append((lost(predict), kb, "ratio: " + name, set_name, predict, models, columns, ns))
    print("\n## Every candidate on validation\n")
    print(
        f"Budget: at most {MAX_KB:.0f} KB and {MAX_NS:,.0f} ns a choice; `after_a_run` needs a result and is not eligible for a first run.\n"
    )
    print("| model | features | KB | ns a choice | time lost, ms | eligible |\n|---|---|---:|---:|---:|---|")
    ok = []
    for f in sorted(found, key=lambda f: f[0]):
        ns = f[7]
        fast = ns <= MAX_NS if ns is not None else not infer
        eligible = f[1] <= MAX_KB and fast and f[3] != "after_a_run"
        cost = "not timed" if ns is None else f"{ns:,.0f}"
        print(f"| {f[2]} | {f[3]} | {f[1]:.1f} | {cost} | {f[0]:,.1f} | {'yes' if eligible else 'no'} |")
        if eligible and f[5] is not None:
            ok.append(f)
    # the smallest model within 5% of the best one
    least = min(f[0] for f in ok)
    chosen = min((f for f in ok if f[0] <= 1.05 * least), key=lambda f: f[1])
    margins = (0.0, 0.25, 0.5, 1.0, 2.0)
    margin = min(margins, key=lambda m: lost(lambda part: unsure(chosen[4](part), formula_now(part), m)))
    print(f"\nchosen: {chosen[2]} on `{chosen[3]}`, {chosen[1]:.1f} KB; formula instead when |log ratio| < {margin}")

    rules = [
        ("formula today", formula_now),
        ("formula refitted", predict_refit),
        ("model", chosen[4]),
        ("model, formula when unsure", lambda part: unsure(chosen[4](part), formula_now(part), margin)),
        ("always SQLite", lambda part: fixed(part, "always SQLite")),
        ("always DuckDB", lambda part: fixed(part, "always DuckDB")),
    ]
    lost_by_cause(
        val,
        [(h, same, lite, duck) for h, k, p, same, lite, duck in refused if h == main_host and p == "val"],
        formula_now,
        catch,
    )
    table("Validation", [("all", val)] + by(val, "data") + by(val, "family") + by(val, "threads"), rules, catch)

    if final:
        groups = []
        for p in ("test", "held_scale", "held_tpch", "held_agent"):
            part = [c for c in here if c["part"] == p]
            groups += [(p, part)] + [(f"{p} {n}", g) for n, g in by(part, "data")]
        for host in dict.fromkeys(h for h, _ in hosts if h != main_host):
            groups.append((f"test on {host}", [c for c in cs if c["host"] == host and c["part"] == "test"]))
        table("Test and what was held out (read once)", groups, rules, catch)
        if measured and infer and not smoke:
            # every listed statement with all its runs, at every size, thread count, and scale factor
            gaps = missing(raw, expected, main_host)
            for gap in gaps:
                print(f"missing: {gap}")
            complete = not gaps and not counts.get("fewer than 3 runs, left out")
            verdict(groups, chosen, rules, catch, complete)
        else:
            print("\n## Adoption\n\nNo verdict: the catch-up and the inference must both be measured.")

    same = sum(outcome(c, *today(c), 0, catch)[0] == (c["first_engine"] == "duckdb") for c in val)
    print(
        f"\nReplay check: on {same} of {len(val)} validation statements the replay of today's rule picks the engine of the router's first read."
    )
    print("\n## The router as it is on a repeated statement (its memory of earlier times), no change waiting\n")
    print("| part | statements | time lost, ms |\n|---|---:|---:|")
    for p, part in [("train", train), ("validation", val)] + (
        [("test", [c for c in here if c["part"] == "test"])] if final else []
    ):
        print(
            f"| {p} | {len(part)} | {sum(max(c['routed'] - min(c['lite'], c['duck']), 0) for c in part) / 1e6:,.1f} |"
        )

    if chosen[3] != "formula":
        from sklearn.inspection import permutation_importance
        import numpy as np

        print(
            "\n## Which features carry the chosen model (validation, permutation, rise of the squared error of log time)\n"
        )
        columns, models = chosen[6], chosen[5]
        x = matrix(val, columns)
        if chosen[2].startswith(("linear", "nearest", "neural")):
            from sklearn.preprocessing import StandardScaler

            x = StandardScaler().fit(matrix(train, columns)).transform(x)
        total = np.zeros(len(columns))
        targets = [[c[k] for c in val] for k in ("lite", "duck")]
        if len(models) == 1:
            targets = [[c["duck"] / c["lite"] for c in val]]
            from sklearn.preprocessing import StandardScaler

            x = StandardScaler().fit(matrix(train, columns)).transform(matrix(val, columns))
        for m, target in zip(models, targets):
            y = np.log(target)
            total += permutation_importance(
                m, x, y, scoring="neg_mean_squared_error", n_repeats=5, random_state=616
            ).importances_mean
        print("| feature | cost at query time | rise |\n|---|---|---:|")
        for i in np.argsort(-total)[:20]:
            print(f"| {columns[i][1]} | {F.COST[columns[i][0]]} | {total[i]:.3f} |")

    print("\n## What the choice itself costs\n")
    print("| what, ns | median | p90 | max |\n|---|---:|---:|---:|")
    print(f"| SQLite's plan | {spread([c['plan_ns'] for c in here])} |")
    print(f"| the router's estimate (facts, plan, rows) | {spread([c['estimate_ns'] for c in here])} |")
    for host in dict.fromkeys(h for h, _ in hosts):
        infer = extra.get((host, "infer.jsonl"), [])
        if infer:
            print(f"\n### Walking trees on {host} (two models, plain x86-64)\n")
            print(
                f"| trees each | depth | ns a choice (median) | within {MAX_NS:,.0f} ns | code KB |\n|---:|---:|---:|---|---:|"
            )
            for key in sorted({(r["trees"], r["depth"]) for r in infer}):
                rs = [r for r in infer if (r["trees"], r["depth"]) == key]
                ns = statistics.median(r["ns_per_choice"] for r in rs)
                print(
                    f"| {key[0]} | {key[1]} | {ns:,.0f} | {'yes' if ns <= MAX_NS else 'no'} | {rs[0]['binary_bytes'] / 1024:,.0f} (whole program) |"
                )

    print("\n## Memory each engine's runs add at their peak, KiB\n")
    print("| data | engine | median | p90 | max |\n|---|---|---:|---:|---:|")
    for name, part in by(here, "data"):
        print(f"| {name} | SQLite | {spread([c['mem_lite'] for c in part])} |")
        print(f"| {name} | DuckDB | {spread([c['mem_duck'] for c in part])} |")

    print("\n## First call over the median of the warm ones (new connection, file in the page cache)\n")
    print("| engine | median | p90 |\n|---|---:|---:|")
    for name, cold, warm in (("SQLite", "cold_lite", "lite"), ("DuckDB", "cold_duck", "duck")):
        v = sorted(c[cold] / c[warm] for c in here)
        print(f"| {name} | {v[len(v) // 2]:.2f} | {v[int(len(v) * 0.9)]:.2f} |")

    cu = extra.get((main_host, "catchup.jsonl"), [])
    if cu:
        print("\n## Building and catching up the copy\n")
        print("| rows | what | pending | median ms |\n|---:|---|---:|---:|")
        keys = sorted(
            {
                (r["rows"], r.get("op", ""), r.get("pending", 0), r["kind"])
                for r in cu
                if r["kind"] in ("rebuild", "catchup")
            }
        )
        for rows, op, pending, kind in keys:
            v = [
                r.get("catchup_ns", r.get("ns", r.get("first_ns", 0)))
                for r in cu
                if (r["rows"], r.get("op", ""), r.get("pending", 0), r["kind"]) == (rows, op, pending, kind)
            ]
            print(f"| {rows:,} | {kind} {op} | {pending:,} | {statistics.median(v) / 1e6:,.1f} |")


if __name__ == "__main__":
    main(sys.argv[1:])

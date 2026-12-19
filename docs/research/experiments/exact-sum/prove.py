"""Does the exact-sum check ever say yes when SQLite's bits differ? (humemai/humemdb#678)

The check is the one of `crates/humemdb/src/exact_sum.rs`, written again here in Python so that it can be
tried against SQLite's own `sum` and `avg` and against exact arithmetic (`fractions.Fraction`):

* the state keeps `n` (the count), `m` (the number of additions made into the state, which grows by 3 when two
  states are combined), a triple-double sum `hi + mid + lo` (two-sum chain, only `lo` is added plainly), and
  `A = sum |x|` in double-double form;
* at the end it asks: do all real numbers within `W` of the state's value round to one double? If yes that
  double is SQLite's answer;
* else it asks whether any rounding error was lost (7b of the module comment, #719): all values are multiples of
  `q`, their smallest set bit, and when `4 m u A < 2^53 q` every error was added exactly, so SQLite's answer is the
  exact sum rounded once. If neither holds the read goes back to SQLite.

Run: `uv run --no-project python prove.py [--quick] [--jobs N]` (needs the stdlib `sqlite3` of SQLite >= 3.43, for the
Kahan-Babuska-Neumaier `sum`; the version is printed). Prints one table.
"""

import math
import random
import sqlite3
import struct
import sys
from fractions import Fraction
from multiprocessing import Pool

U = 2.0**-53
MAXD = sys.float_info.max


def two_sum(a, b):
    s = a + b
    bb = s - a
    return s, (a - (s - bb)) + (b - bb)


NO_BIT = 2**31 - 1


def lowest_bit(x):
    """k, when x is an odd multiple of 2^k; NO_BIT for zero."""
    if x == 0 or not math.isfinite(x):
        return NO_BIT
    p, q = x.as_integer_ratio()
    return (p & -p).bit_length() - q.bit_length()


class State:
    __slots__ = ("n", "m", "hi", "mid", "lo", "ah", "al", "low")

    def __init__(self):
        self.n = self.m = 0
        self.hi = self.mid = self.lo = self.ah = self.al = 0.0
        self.low = NO_BIT

    def _add(self, x, absx):
        self.hi, e1 = two_sum(self.hi, x)
        self.mid, e2 = two_sum(self.mid, e1)
        self.lo += e2
        self.ah, e = two_sum(self.ah, absx)
        self.al += e

    def update(self, x):
        self.n += 1
        self.m += 1
        self.low = min(self.low, lowest_bit(x))
        self._add(x, abs(x))

    def combine(self, o):
        self.n += o.n
        self.m += o.m + 3
        self.low = min(self.low, o.low)
        for x in (o.hi, o.mid, o.lo):
            self.hi, e1 = two_sum(self.hi, x)
            self.mid, e2 = two_sum(self.mid, e1)
            self.lo += e2
        for x in (o.ah, o.al):
            self.ah, e = two_sum(self.ah, x)
            self.al += e


def ulp_bits(e):
    return ((e - 52) << 52) if e >= 53 else (1 << (max(e, 1) - 1))


def gaps(vh):
    """(gap toward larger magnitude, gap toward smaller magnitude) of the double vh, both exact doubles."""
    bits = struct.unpack("<Q", struct.pack("<d", abs(vh)))[0]
    e, man = bits >> 52, bits & ((1 << 52) - 1)
    up = struct.unpack("<d", struct.pack("<Q", ulp_bits(e)))[0]
    down = up / 2 if (man == 0 and e > 1) else up
    return up, down


def window(st):
    """(A_up, W): an upper bound of sum|x| and the half width of the interval around the state's value."""
    ah = st.ah + st.al
    a_up = ah * (1 + 2.0**-20)
    c1 = 1.001 * (st.n * 1.0) ** 2 * 2.0**-106 + 1.01 * (st.m * 1.0) ** 3 * 2.0**-159 + 4 * 2.0**-106
    w = (c1 * a_up) * (1 + 2.0**-40) + 2.0**-1070
    return a_up, w


def nothing_lost(st, a_up):
    """7b: no addition of rounding errors was itself rounded."""
    top = st.low + 53
    return top > 1023 or 4.0 * st.m * U * a_up < 2.0**top


def verdict(st):
    """None: raise (SQLite answers). ('null',) for n = 0. (value, n, proof) otherwise: SQLite's sum is `value`."""
    if st.n == 0:
        return ("null",)
    if st.n > 2**40 or st.m > 2**40:
        return None
    parts = (st.hi, st.mid, st.lo, st.ah, st.al)
    if not all(math.isfinite(p) for p in parts):
        return None
    a_up, w = window(st)
    if not (a_up <= 2.0**1022) or not math.isfinite(w):
        return None
    s1, e1 = two_sum(st.hi, st.mid)
    s2, e2 = two_sum(e1, st.lo)
    vh, e3 = two_sum(s1, s2)
    vl = e3 + e2
    if not math.isfinite(vh):
        return None
    up, down = gaps(vh)
    sign = -1.0 if math.copysign(1.0, vh) < 0 and vh != 0 else 1.0
    v = vl * sign
    for d, gap in ((v, up), (-v, down)):
        s, err = two_sum(d, w)
        s2x = 2.0 * s
        if not (s2x < gap or (s2x == gap and err < 0)):
            return (vh + vl + 0.0, st.n, 2) if nothing_lost(st, a_up) else None
    return (vh + 0.0, st.n, 1)


def exact_verdict(st):
    """The same question in exact arithmetic: both ends of [V - W, V + W] round to one double."""
    if st.n == 0:
        return ("null",)
    parts = (st.hi, st.mid, st.lo, st.ah, st.al)
    if not all(math.isfinite(p) for p in parts):
        return None
    _, w = window(st)
    v = Fraction(st.hi) + Fraction(st.mid) + Fraction(st.lo)
    try:
        a, b = float(v - Fraction(w)), float(v + Fraction(w))
    except OverflowError:
        return None
    return (a + 0.0, st.n) if a == b else None


def scaled(x):
    """x * 2^1074 as an integer (every double is a multiple of 2^-1074)."""
    p, q = x.as_integer_ratio()
    return p << (1074 - (q.bit_length() - 1))


def neumaier(xs):
    """SQLite's sumStep, written out: returns (s, c, s + c)."""
    s = c = 0.0
    for r in xs:
        t = s + r
        c += ((s - t) + r) if abs(s) > abs(r) else ((r - t) + s)
        s = t
    return s, c, (s + c) if math.isfinite(c) else s


# ---- data -------------------------------------------------------------------------------------------------


def halfway(rng, n):
    """Values whose exact sum is half way between two doubles (a tie), hidden among cancelling noise."""
    b = rng.choice([1.0, 3.0, 0.1, 1e10, 123456.789, 2.0**60, 1e-5]) * rng.choice([1, -1])
    ulp = math.ulp(b)
    xs = [b]
    rest = ulp / 2  # exactly half an ulp more, a tie
    k = 0
    while rest > 0 and len(xs) < max(2, n // 2) and k < 40:
        part = rest / 2 if rng.random() < 0.5 else rest
        xs.append(part)
        rest -= part
        k += 1
    if rest > 0:
        xs.append(rest)
    xs = xs[: max(n, 1)] if len(xs) > n and n < 3 else xs
    while len(xs) + 2 <= n:
        p = rng.uniform(-1, 1) * abs(b) * rng.choice([1e-3, 1.0, 10.0])
        xs += [p, -p]
    while len(xs) < n:
        xs.append(0.0)
    return xs


def make(kind, rng, n):
    if kind == "prices":
        return [round(rng.uniform(0, 1000), 2) for _ in range(n)]
    if kind == "uniform":
        return [rng.random() for _ in range(n)]
    if kind == "normal":
        return [rng.gauss(0, 1) for _ in range(n)]
    if kind == "lognormal":
        return [rng.lognormvariate(0, 3) for _ in range(n)]
    if kind == "mixed signs":
        return [rng.gauss(0, 1) * 10 ** rng.uniform(-6, 6) for _ in range(n)]
    if kind == "extremes":
        pool = [1e300, -1e300, 1e-300, -1e-300, 1.0, 0.1, 1.7976931348623157e308 / 4]
        return [rng.choice(pool) if rng.random() < 0.3 else rng.uniform(-1, 1) for _ in range(n)]
    if kind == "above 2^53 beside 0.1":
        return [rng.choice([2.0**53 * rng.uniform(1, 16), 0.1, 0.1, 1e-300, -2.0**53]) for _ in range(n)]
    if kind == "half way":
        return halfway(rng, n)
    if kind == "cancelling":
        xs = [rng.gauss(0, 1) * 1e8 for _ in range((n + 1) // 2)]
        xs = xs + [-x for x in xs]
        xs = xs[:n]
        xs[-1] += rng.random()
        return xs
    if kind == "subnormal":
        return [rng.choice([5e-324, -5e-324, 1e-310, 2.2250738585072014e-308, -1e-320]) for _ in range(n)]
    if kind == "cents less 500,000":
        return [rng.randint(0, 100_000_000) / 100.0 - 500_000.0 for _ in range(n)]
    if kind == "coarse step":
        step = 2.0 ** rng.randint(-40, 900)
        big = [0.0, 0.0, 0.0, 2.0 ** rng.randint(40, 60)]
        return [(rng.randint(-(2**30), 2**30) + rng.choice(big)) * step for _ in range(n)]
    raise ValueError(kind)


KINDS = [
    "prices",
    "uniform",
    "normal",
    "lognormal",
    "mixed signs",
    "extremes",
    "above 2^53 beside 0.1",
    "half way",
    "cancelling",
    "subnormal",
    "cents less 500,000",
    "coarse step",
]


def bits(x):
    return struct.pack("<d", x)


def one(args):
    kind, n, seed = args
    rng = random.Random(seed * 1000003 + n)
    xs = make(kind, rng, n)
    xs = [x for x in xs if math.isfinite(x)]
    n = len(xs)
    con = sqlite3.connect(":memory:")
    con.execute("CREATE TABLE t (x REAL)")
    # SQLite adds in the order of the rows, so each trial inserts in a fresh random order
    out = {"trials": 0, "yes": 0, "second": 0, "wrong": 0, "exact_unsound": 0, "bound_bad": 0, "avg_wrong": 0, "orders": 0}
    for order in range(2):
        rng.shuffle(xs)
        con.execute("DELETE FROM t")
        con.executemany("INSERT INTO t VALUES (?)", ((x,) for x in xs))
        sq_sum, sq_avg = con.execute("SELECT sum(x), avg(x) FROM t").fetchone()
        s, c, tot = neumaier(xs)
        out["orders"] += 1
        if bits(tot + 0.0) != bits(sq_sum + 0.0):
            out["bound_bad"] += 1000  # our transcription of sumStep is not SQLite's
        # the bound |s + c - T| <= E
        T = Fraction(sum(scaled(x) for x in xs), 1 << 1074)
        st = State()
        for x in xs:
            st.update(x)
        a_up, w = window(st)
        if math.isfinite(w) and a_up <= 2.0**1022 and abs(Fraction(s) + Fraction(c) - T) > Fraction(w):
            out["bound_bad"] += 1
        # one state, and the same rows split over 1 to 8 states in random pieces and combined in random order
        for split in range(3):
            if split == 0:
                states = [st]
            else:
                k = rng.randint(2, 8)
                cuts = sorted(rng.sample(range(n + 1), min(k - 1, n + 1))) if n else []
                pieces = [xs[a:b] for a, b in zip([0] + cuts, cuts + [n])]
                states = []
                for p in pieces:
                    q = State()
                    for x in p:
                        q.update(x)
                    states.append(q)
                rng.shuffle(states)
                while len(states) > 1:
                    i = rng.randrange(len(states) - 1)
                    states[i].combine(states.pop(i + 1))
            v = verdict(states[0])
            out["trials"] += 1
            if v is None:
                continue
            if n == 0:
                continue
            out["yes"] += 1
            if bits(v[0] + 0.0) != bits(sq_sum + 0.0):
                out["wrong"] += 1
            if bits((v[0] / v[1]) + 0.0) != bits(sq_avg + 0.0):
                out["avg_wrong"] += 1
            if v[2] == 1 and exact_verdict(states[0]) is None:
                out["exact_unsound"] += 1
            if v[2] == 2:
                out["second"] += 1
                # the exact sum, rounded once by exact arithmetic
                if bits(float(T) + 0.0) != bits(v[0]):
                    out["exact_unsound"] += 1
    return kind, n, out


def main():
    quick = "--quick" in sys.argv
    plan = {10: 300, 100: 200, 1000: 100, 10000: 24, 100000: 6, 1000000: 2}
    if quick:
        plan = {10: 40, 100: 20, 1000: 10, 10000: 3}
    jobs = [(k, n, s) for k in KINDS for n, t in plan.items() for s in range(t)]
    # the slowest first
    jobs.sort(key=lambda j: -j[1])
    table = {}
    workers = int(sys.argv[sys.argv.index("--jobs") + 1]) if "--jobs" in sys.argv else None
    with Pool(workers) as pool:
        for kind, n, o in pool.imap_unordered(one, jobs, chunksize=1):
            row = table.setdefault((kind, plan_n(n, plan)), dict.fromkeys(o, 0))
            for k, v in o.items():
                row[k] += v
    print(f"SQLite {sqlite3.sqlite_version}")
    print("| data | rows | checks | said yes | by the second proof | said no | yes but SQLite differs (sum) | (avg) | bound broken | exact check disagrees |")
    print("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    bad = 0
    for kind in KINDS:
        for n in plan:
            r = table[(kind, n)]
            no = r["trials"] - r["yes"]
            print(
                f"| {kind} | {n:,} | {r['trials']} | {r['yes']} | {r['second']} | {no} ({100 * no / max(1, r['trials']):.1f}%) | "
                f"{r['wrong']} | {r['avg_wrong']} | {r['bound_bad']} | {r['exact_unsound']} |"
            )
            bad += r["wrong"] + r["avg_wrong"] + r["bound_bad"] + r["exact_unsound"]
    print("FAIL" if bad else "OK: no wrong yes, no broken bound")
    sys.exit(1 if bad else 0)


def plan_n(n, plan):
    """The planned size a (possibly filtered) data set belongs to."""
    return min(plan, key=lambda p: abs(p - n))


if __name__ == "__main__":
    main()

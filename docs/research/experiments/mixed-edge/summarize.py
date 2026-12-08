"""Markdown tables and the decision figures of docs/research/mixed-edge.md, from one result file of run.py."""

import json
import sys

r = json.load(open(sys.argv[1]))
s = r["summary"]
m = lambda w, k: s[w][k]["median"]
reads = ["read_out_us", "read_back_us"]
writes = ["write_insert_us", "write_key_change_us", "write_delete_us"]
print(f"SQLite {r['sqlite']}, {r['persons']} mapped rows, {r['edges']} edges, {len(r['runs']['N'])} runs, {r['ops']} reads and inserts per run, {r['ops'] // 2} key changes and {r['ops'] // 2} deletes per run\n")
print("| statement | none | none again (A/A) | registry | pair |\n|---|---|---|---|---|")
for k in reads + writes:
    cells = []
    for w in ["N", "N2", "R", "P"]:
        v = s[w].get(k)
        cells.append("n/a" if v is None else f"{v['median']:.1f} ({v['min']:.1f} to {v['max']:.1f})")
    print(f"| {k[:-3]} | " + " | ".join(cells) + " |")
print("\nCorrectness cases passed: " + ", ".join(f"{w} {sum(c.values())} of {len(c)}" for w, c in r["correctness"].items()))
print("File size MiB: " + ", ".join(f"{w} {v}" for w, v in r["size_mib"].items()))
aa = max(abs(m("N2", k) / m("N", k) - 1) for k in writes)
print(f"A/A: largest difference between the two baseline copies {aa * 100:.1f} percent")
tot = {}
for w in ["R", "P"]:
    rd = sum(m(w, k) for k in reads)
    ov = sum(m(w, k) - m("N", k) for k in writes)
    tot[w] = (rd, ov)
    print(f"{w}: reads {rd:.1f} us, write overhead {ov:.1f} us, sum {rd + ov:.1f} us")
d = lambda k: m("P", k) - m("R", k)
# P beats R on a mix of x reads (the mean of the two) per (insert + key change + delete) when
# x * (R - P read mean) > P overhead - R overhead
read_gain = (-d("read_out_us") - d("read_back_us")) / 2
over = sum(d(k) for k in writes)
print(f"P reads faster than R by {read_gain:.1f} us per read on average; P writes slower by {over:.1f} us per insert+key change+delete set")
if read_gain > 0 and over > 0:
    print(f"P wins when there are more than {over / read_gain:.1f} reads per set of one insert, one key change and one delete (forward and back reads in equal numbers)")
else:
    print("no crossover: one way is better on both reads and writes, or the figures do not give a sign")

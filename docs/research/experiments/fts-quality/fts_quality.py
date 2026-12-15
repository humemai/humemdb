"""Ranking quality of SQLite FTS5 as HumemDB creates it, on BEIR 2.2.0 (humemai/humemdb#615). Untimed: no latency figure is produced.

Arms (the tokenizer of the FTS5 table): `unicode61` (HumemDB's default today), `porter unicode61`, `porter unicode61 remove_diacritics 2`.
Engine: the SQLite that HumemDB bundles, reached through the HumemDB Python binding with raw SQL (the version is read from `humemdb.sqlite_version`).
Documents: title and text as ONE column (Pyserini's flat index). Ranking: `ORDER BY bm25(t), rowid`, FTS5's `bm25()` with its fixed k1 1.2 and b 0.75.
FTS5 does not expose k1 and b: `bm25(t, w1, ...)` and the `rank` option only take column weights, so the k1 0.9 / b 0.4 arm of the issue cannot be run and is not.
Queries: the BEIR query text of every query in `qrels/test.tsv`, cut into tokens by `re.findall(r"\\w+", text.lower())`, each token double-quoted (a quoted
token is one FTS5 string, so FTS5 syntax characters and the words AND, OR, NOT cannot act as syntax), joined by ` OR `. The tokenizer of the table then
splits and stems each string. No stop words. A query with no token returns no result and scores 0. Top 100 per query.
Scoring: our own trec_eval-equivalent functions (`ndcg_cut_10` with linear gain, `recall_100` over the judged relevant documents), copied from
humemai/mmdbbench `experiments/tools/check_bm25_anchors.py` (commit 3ef05b7a); the TREC run files are written so `trec_eval` can recheck them.

    uv run --no-project --with humemdb==0.3.0 python -I fts_quality.py run --zips ~/build-scratch/beir --anchors-html ~/build-scratch/beir/pyserini-beir.html --out .
"""

import argparse
import hashlib
import json
import math
import os
import re
import sys
import zipfile

MMDB_COMMIT = "3ef05b7a"
DATASETS = ["scifact", "nfcorpus", "arguana", "scidocs", "fiqa"]
ARMS = {
    "unicode61": "unicode61",
    "porter": "porter unicode61",
    "porter-rd2": "porter unicode61 remove_diacritics 2",
}
HERE = os.path.dirname(os.path.abspath(__file__))
ANCHOR_URL = "https://raw.githubusercontent.com/castorini/pyserini/master/docs/2cr/beir.html"
README_URL = "https://raw.githubusercontent.com/beir-cellar/beir/main/README.md"
README_NAMES = {"scifact": "SciFact", "nfcorpus": "NFCorpus", "arguana": "ArguAna", "scidocs": "SCIDOCS", "fiqa": "FiQA-2018"}


def read_zip(path):
    """(corpus list of (id, title, text), queries {id: text}, qrels {qid: {docid: rel}}) of the test split."""
    z = zipfile.ZipFile(path)
    root = [n for n in z.namelist() if n.endswith("/corpus.jsonl") or n == "corpus.jsonl"][0][: -len("corpus.jsonl")]
    qrels = {}
    with z.open(root + "qrels/test.tsv") as f:
        next(f)
        for line in f:
            q, d, r = line.decode("utf-8").rstrip("\n").split("\t")
            qrels.setdefault(q, {})[d] = int(r)
    queries = {}
    with z.open(root + "queries.jsonl") as f:
        for line in f:
            o = json.loads(line)
            if o["_id"] in qrels:
                queries[o["_id"]] = o["text"]
    corpus = []
    with z.open(root + "corpus.jsonl") as f:
        for line in f:
            o = json.loads(line)
            corpus.append((o["_id"], o.get("title", ""), o.get("text", "")))
    return corpus, queries, qrels


def ndcg_at(ranked, rels, k=10):
    """trec_eval ndcg_cut: gain = the relevance level, discount 1 / log2(rank + 1), ideal from all judged documents."""
    dcg = sum(rels.get(d, 0) / math.log2(i + 2) for i, d in enumerate(ranked[:k]))
    ideal = sorted((r for r in rels.values() if r > 0), reverse=True)[:k]
    idcg = sum(r / math.log2(i + 2) for i, r in enumerate(ideal))
    return dcg / idcg if idcg > 0 else 0.0


def recall_at(ranked, rels, k=100):
    rel = {d for d, r in rels.items() if r > 0}
    return len(rel & set(ranked[:k])) / len(rel) if rel else 0.0


def evaluate(run, qrels):
    """Means over the queries of `qrels`; a query with no result counts as 0."""
    n = len(qrels)
    return (
        sum(ndcg_at(run.get(q, []), r) for q, r in qrels.items()) / n,
        sum(recall_at(run.get(q, []), r) for q, r in qrels.items()) / n,
    )


def fts_query(text):
    toks = re.findall(r"\w+", text.lower())
    return " OR ".join('"' + t + '"' for t in toks)


def run_arm(humemdb, corpus, queries, tokenizer):
    c = humemdb.connect(":memory:")
    c.execute(f"CREATE VIRTUAL TABLE t USING fts5(body, tokenize = '{tokenizer}')")
    c.executemany("INSERT INTO t(rowid, body) VALUES (?, ?)", [(i + 1, (ti + " " + tx).strip()) for i, (_, ti, tx) in enumerate(corpus)])
    ids = [d for d, _, _ in corpus]
    run = {}
    for q, text in queries.items():
        m = fts_query(text)
        if not m:
            run[q] = []
            continue
        rows = c.execute("SELECT rowid FROM t WHERE t MATCH ? ORDER BY bm25(t), rowid LIMIT 100", (m,)).fetchall()
        run[q] = [ids[r[0] - 1] for r in rows]
    c.close()
    return run


def parse_anchors(html_path):
    """Pyserini BM25 flat (nDCG@10, R@100): the first two number cells of each dataset row of the 2CR page."""
    h = open(html_path, encoding="utf-8").read()
    out = {}
    for d in DATASETS:
        m = re.search(r'<td width="200">' + d + r"</td>\s*<td>\s*([0-9.]+)</td>\s*<td>\s*([0-9.]+)</td>", h)
        out[d] = [float(m.group(1)), float(m.group(2))]
    return out


def md5_sha(path):
    md5, sha = hashlib.md5(), hashlib.sha256()
    with open(path, "rb") as f:
        for b in iter(lambda: f.read(1 << 22), b""):
            md5.update(b)
            sha.update(b)
    return md5.hexdigest(), sha.hexdigest()


def cmd_pin(a):
    import urllib.request

    readme = urllib.request.urlopen(README_URL).read().decode("utf-8")
    html = urllib.request.urlopen(ANCHOR_URL).read()
    inputs = {"readme_url": README_URL, "anchor_url": ANCHOR_URL, "anchor_html_sha256": hashlib.sha256(html).hexdigest(), "datasets": {}}
    for d in DATASETS:
        m = re.search(r"\|\s*" + re.escape(README_NAMES[d]) + r"\s*\|(?:[^\n]*?)\b([0-9a-f]{32})\b", readme) or re.search(
            re.escape(README_NAMES[d]) + r"\s*\|[^\n]*\n?[^\n]*?([0-9a-f]{32})", readme
        )
        md5, sha = md5_sha(os.path.join(a.zips, d + ".zip"))
        inputs["datasets"][d] = {
            "url": f"https://public.ukp.informatik.tu-darmstadt.de/thakur/BEIR/datasets/{d}.zip",
            "bytes": os.path.getsize(os.path.join(a.zips, d + ".zip")),
            "md5": md5,
            "sha256": sha,
            "readme_md5": m.group(1) if m else None,
        }
    open(os.path.join(HERE, "anchors.json"), "w").write(json.dumps({"source": ANCHOR_URL, "anchor_html_sha256": inputs["anchor_html_sha256"]}, indent=1) + "\n")
    with open(os.path.join(HERE, "inputs.json"), "w") as f:
        json.dump(inputs, f, indent=1)
        f.write("\n")
    print(json.dumps(inputs, indent=1))


def cmd_run(a):
    import humemdb

    inputs = json.load(open(os.path.join(HERE, "inputs.json")))
    anchors = parse_anchors(a.anchors_html)
    html_sha = hashlib.sha256(open(a.anchors_html, "rb").read()).hexdigest()
    if html_sha != inputs["anchor_html_sha256"]:
        sys.exit(f"anchor page SHA-256 {html_sha} is not the pinned {inputs['anchor_html_sha256']}")
    res = {"sqlite_version": humemdb.sqlite_version, "humemdb_version": humemdb.__version__, "mmdbbench_commit": MMDB_COMMIT, "arms": ARMS, "datasets": {}}
    os.makedirs(os.path.join(a.out, "runs"), exist_ok=True)
    for d in DATASETS:
        p = os.path.join(a.zips, d + ".zip")
        md5, sha = md5_sha(p)
        pin = inputs["datasets"][d]
        if (md5, sha) != (pin["md5"], pin["sha256"]) or md5 != pin["readme_md5"]:
            sys.exit(f"{d}.zip differs from the pinned md5/sha256 or the BEIR README md5")
        corpus, queries, qrels = read_zip(p)
        row = {"passages": len(corpus), "queries": len(qrels), "anchor_ndcg_at_10": anchors[d][0], "anchor_recall_at_100": anchors[d][1], "arms": {}}
        for name, tok in ARMS.items():
            run = run_arm(humemdb, corpus, queries, tok)
            nd, rc = evaluate(run, qrels)
            row["arms"][name] = {"ndcg_at_10": round(nd, 4), "recall_at_100": round(rc, 4)}
            with open(os.path.join(a.out, "runs", f"{d}-{name}.trec"), "w") as f:
                for q, docs in run.items():
                    for r, x in enumerate(docs):
                        f.write(f"{q} Q0 {x} {r + 1} {100 - r} fts5-{name}\n")
            print(d, name, row["arms"][name], flush=True)
        res["datasets"][d] = row
    json.dump(res, open(os.path.join(a.out, "results.json"), "w"), indent=1)
    open(os.path.join(a.out, "results.json"), "a").write("\n")
    write_md(res, os.path.join(a.out, "results.md"))


def write_md(res, path):
    L = [
        "# FTS5 ranking quality on BEIR 2.2.0 (generated by `fts_quality.py`, do not edit)",
        "",
        f"SQLite {res['sqlite_version']} bundled in HumemDB {res['humemdb_version']}, `bm25()` with its fixed k1 1.2 and b 0.75, title and text as one column, OR query of quoted tokens, top 100, test queries. Untimed. Scoring functions from humemai/mmdbbench `{res['mmdbbench_commit']}`. Figures are nDCG@10 / recall@100.",
        "",
        "| dataset | passages | queries | unicode61 (today) | porter | porter, remove_diacritics 2 | Pyserini BM25 flat (context) |",
        "|---|---|---|---|---|---|---|",
    ]
    mean = {k: [0, 0] for k in ARMS}
    for d, r in res["datasets"].items():
        cells = [f"{r['arms'][k]['ndcg_at_10']:.3f} / {r['arms'][k]['recall_at_100']:.3f}" for k in ARMS]
        L.append(f"| {d} | {r['passages']} | {r['queries']} | " + " | ".join(cells) + f" | {r['anchor_ndcg_at_10']:.3f} / {r['anchor_recall_at_100']:.3f} |")
        for k in ARMS:
            mean[k][0] += r["arms"][k]["ndcg_at_10"]
            mean[k][1] += r["arms"][k]["recall_at_100"]
    n = len(res["datasets"])
    am = [sum(r["anchor_ndcg_at_10"] for r in res["datasets"].values()) / n, sum(r["anchor_recall_at_100"] for r in res["datasets"].values()) / n]
    L.append("| mean | | | " + " | ".join(f"{mean[k][0] / n:.3f} / {mean[k][1] / n:.3f}" for k in ARMS) + f" | {am[0]:.3f} / {am[1]:.3f} |")
    L.append("")
    open(path, "w").write("\n".join(L))


def cmd_selfcheck(a):
    """Re-score the saved TREC run files, and for ArguAna also with a document whose id equals the query id removed (BEIR's `ignore_identical_ids`)."""
    out = {}
    for d in DATASETS:
        _, _, qrels = read_zip(os.path.join(a.zips, d + ".zip"))
        for arm in ARMS:
            run = {}
            for line in open(os.path.join(a.out, "runs", f"{d}-{arm}.trec")):
                q, _, x, *_ = line.split()
                run.setdefault(q, []).append(x)
            nd, rc = evaluate(run, qrels)
            row = {"ndcg_at_10": round(nd, 4), "recall_at_100": round(rc, 4)}
            if d == "arguana":
                nd2, rc2 = evaluate({q: [x for x in v if x != q] for q, v in run.items()}, qrels)
                row["self_excluded"] = {"ndcg_at_10": round(nd2, 4), "recall_at_100": round(rc2, 4)}
            out[f"{d}/{arm}"] = row
    json.dump(out, open(os.path.join(a.out, "selfcheck.json"), "w"), indent=1)
    open(os.path.join(a.out, "selfcheck.json"), "a").write("\n")
    print(json.dumps(out, indent=1))


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("pin")
    p.add_argument("--zips", required=True)
    p.set_defaults(f=cmd_pin)
    p = sub.add_parser("run")
    p.add_argument("--zips", required=True)
    p.add_argument("--anchors-html", required=True)
    p.add_argument("--out", required=True)
    p.set_defaults(f=cmd_run)
    p = sub.add_parser("selfcheck")
    p.add_argument("--zips", required=True)
    p.add_argument("--out", required=True)
    p.set_defaults(f=cmd_selfcheck)
    a = ap.parse_args()
    a.f(a)

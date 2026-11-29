"""Cut the 100k DBpedia OpenAI set to 768 dimensions, hold out queries, compute exact truth (cosine).

Writes the four files that tiervec's Bench --data reads, so all three engines use the same bytes.
"""
import sys
from pathlib import Path

import numpy as np

src = Path(sys.argv[1])
out = Path(sys.argv[2])
out.mkdir(parents=True, exist_ok=True)
DIM, NQ, K = 768, 1000, 10
raw = np.fromfile(src, dtype=np.float32).reshape(-1, 1536)
x = raw[:, :DIM].astype(np.float64)
x /= np.linalg.norm(x, axis=1, keepdims=True)
x = x.astype(np.float32)
rng = np.random.default_rng(42)
perm = rng.permutation(len(x))
q = x[perm[:NQ]]
base = x[np.sort(perm[NQ:])]
sims = q @ base.T
top = np.argpartition(-sims, K, axis=1)[:, :K]
order = np.argsort(-np.take_along_axis(sims, top, axis=1), axis=1, kind="stable")
truth = np.take_along_axis(top, order, axis=1).astype(np.int32)
base.tofile(out / "vectors.f32")
q.tofile(out / "queries.f32")
truth.tofile(out / "truth.i32")
(out / "meta.properties").write_text(
    f"format=1\ndim={DIM}\ncount={len(base)}\nqueries={NQ}\ntruth-k={K}\nnormalized=true\n"
    "source=Qdrant/dbpedia-entities-openai3-text-embedding-3-large-1536-1M first 100000 rows cut to 768\n"
)
print("base", base.shape, "queries", q.shape)

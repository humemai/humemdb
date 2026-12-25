humemdb-float16-vectors (humemai/humemdb#658), commit @COMMIT@, humemdb 0.6.0 from PyPI

Question: what does a float16 vector column lose and save against float32: recall@10 with and without a rerank against
the exact answer, bytes on disk and in memory, query and load time?

HumemDB 0.6.0 has no float16 column (its vector functions and index read a BLOB as 32-bit floats), so recall is a
numpy study. Disk size, load time, and the reading and scoring of rerank candidates are measured with both forms stored
in HumemDB as BLOBs; the index build and the SQL query exist for float32 only.

Data: public sets already on the mini, 100,000 rows and 1,000 queries each, from
Qdrant/dbpedia-entities-openai3-text-embedding-3-large-1536-1M at 768 (truncated and renormalised) and 1536
dimensions, pinned by data.sha256. First stage: 8-bit scalar codes and 1-bit sign codes, built from the stored column;
rerank of the first 20, 50, 100, and 200.

Reading rule, fixed before the run (the issue's): float16 passes recall when, at every rerank depth of both sets, its
recall@10 is not below float32's by more than the run-to-run spread. The computation is deterministic, so that spread
is near 0: read any loss by its size (one place in 10,000 is 0.0001).

Labels: smoke (untimed), run-r1, run-r2, run-r3 (timed), summary (untimed, after the three).
Resources: 4 cpus of one type, 6 GB (about 3.5 GB expected), 3 GB of disk, about 0.3 hours per run. Needs uv and
PyPI. Not for the laptop, except the smoke (KIT_DRYRUN=1, generated vectors).

# DiskANN code width ([#1195](https://github.com/humemai/humemdb/issues/1195))

Compare 8, 4, 2, and 1 bits per dimension in the same embedded HumemDB build, with MinMax codes at 8 and 4 bits and spherical codes at 2 and 1, and 16 and 32 bits,
which keep the vectors themselves as float16 and float32.
Keep the stored precision constant within each comparison (`vector` or `halfvec`). HumemDB
ranks candidates again using the stored vectors. Both precisions use the same float32 queries
and full-precision answers. The test leaves the product defaults and file format alone.

## Run

Use Linux with Python 3.13, NumPy 2.6.0, and a local development wheel containing #1197.
Record the commit, wheel SHA-256, CPU, core allocation, and run order with the JSON lines.
From this directory, use the same wheel for all arms. The smoke uses 320 generated rows and
16 queries for each metric, checks all 24 combinations, and records no times.

```sh
uv run --offline --no-project --python 3.13 --with numpy==2.6.0 --with "$WHEEL" python study.py --smoke
```

For a measurement, give each arm a fresh process. Use a new local SSD directory for
`WORK`, shared only within this study. Keep the database files and JSON output separate
from the input directory. A run refuses to overwrite an existing database.

```sh
uv run --offline --no-project --python 3.13 --with numpy==2.6.0 --with "$WHEEL" python study.py \
  --root "$DATA" --work "$WORK" --dataset sift --rows 100000 --precision vector --bits 8 --repeat 1
```

Run `sift` and `cohere` at 100000 rows, then 1000000. For each dataset, size, and precision,
run the widths in order 8, 4, 2, 1, then 1, 2, 4, 8, then 4, 8, 1, 2. Use the same host
and CPU class, one arm at a time with the same build budget. Record actual overlap and
host pressure. Keep failed runs and external invalidations separate. Replace only invalid
runs. Use five valid repeats if qualification differs or a metric's range exceeds 5% of
its median. Report the median and range per metric, including each run's selected limit.

## Recall only

`--recall` builds one index and prints its recall@10 on the 1,000 held-out queries at the default search, with rescoring and
with none (`search_oversampling=0`, where the codes pick the ten rows). It records no times. The table under "Vector storage
and index codes" in [docs/cypher.md](../../../docs/cypher.md#vector-storage-and-index-codes) comes from it, at 100,000 rows.

```sh
uv run --offline --no-project --python 3.13 --with numpy==2.6.0 --with "$WHEEL" python study.py \
  --recall --root "$DATA" --work "$WORK" --dataset sift --rows 100000 --precision vector --bits 16
```

## Inputs and scoring

The script checks SHA-256 before using each file. All IDs start at zero. Use the first
N rows and the first 1,500 queries. The first 500 tune the search and the next 1,000 score it.

- BIGANN SIFT, 128 dimensions, squared L2. Use `bigann-128/{base_prefix10M,query.public.10K}.u8bin`.
  These prefixes differ from SIFT1M. The script computes exact distances in float64 in
  blocks and caches the result in `WORK` once per size. Let the first run finish before
  reusing its cache. The script publishes the completed archive with a hard link. An
  interruption can leave a temporary file, which later runs ignore. A hit at the tenth
  distance counts even when tied with another ID.
  The SQL L2 distance takes a square root, which preserves the ranking.
- Cohere Wikipedia, 768 dimensions, cosine. Use
  `wiki-cohere-768/{wikipedia_base_prefix1M,wikipedia_query}.bin` and
  `own-answers/wikipedia-{100K,1M}-cosine`. Use the first ten IDs of the corresponding
  exact cosine answers, with ties ordered by ID.

The fixed comparison uses `LIMIT 10` and the default search effort of 200. The Python API
has no separate effort knob. The sweep uses SQL limits 10, 100, 200, 400, and 800 to request
`max(200, 3 * limit)` candidates plus the graph's start point. Take only the first ten
for recall. This is a wider **SQL result**, so the timed query includes returning more rows.
It cannot isolate the cost of changing effort at fixed output size. The script checks the
index plan, which does not rule out an internal fallback to a full scan.

Select the smallest tested limit reaching 0.97 recall@10 on tuning. Score both the default
and the selected limit on held-out queries. A null selection means the target was unreachable
on this grid. If the selected limit misses on held-out queries, retain the miss and do not
retune. Compare costs at the target only when both arms qualify in every counted repeat.
Keep actual recall beside each cost. A common minimum target can leave a recall difference.

## Reading the results

- Build covers `CREATE VECTOR INDEX` on a loaded table. File sizes follow a truncated WAL
  checkpoint. Code and link bytes count stored payloads including the start point.
  They exclude row, page, and allocator overhead. They are not estimates of graph RAM.
- The first search starts after opening a fresh connection, with the OS cache intact.
  Search p50 and p99 include the SQL call and fetching all rows. Phase CPU and wall time
  include validating all returned IDs and retaining only the first ten per query.
  Recall scoring runs after the phase, so reading SIFT inputs for ties cannot inflate
  search RSS. Peak RSS is the process high-water mark reset for the phase.
  End RSS and anonymous RSS include the interpreter and caches. These are process
  measurements, not the whole machine's memory use.
- The lifecycle checks cover an edit under ID 0, three deleted IDs, rollback, commit, reopen,
  and a series of single-row updates. A duplicate, out-of-range, or deleted hit fails the
  run. Each stage reports ID 0's rank for the replacement query and recall against the
  current eligible rows for 10% and 1% filters. Larger filters can use approximate search.
  Never score changed rows against the initial answers. Write cost covers 100 individual
  updates after reopening, each with its own commit and index maintenance. The lifecycle
  checks run outside that measurement.

## Changing windows

Repeat the [changing-data check](https://github.com/humemai/humemdb/pull/1102)
on BIGANN SIFT (L2) and Cohere Wikipedia (cosine). The earlier study used DBpedia
for both metrics. From this directory use the same wheel and NumPy as above.
Give each invocation a fresh work directory.

```sh
export OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 RAYON_NUM_THREADS=2
uv run --offline --no-project --python 3.13 --with numpy==2.6.0 --with "$WHEEL" python window.py \
  --dataset sift --root "$DATA" --work "$WORK"
```

Repeat with `--dataset cohere`. For an untimed synthetic smoke use `--smoke`
without `--root`. The real run shuffles the first 80,000 rows with seed 1 and
normalizes them. Each stream uses 40,000 inserts. It visits topic clusters in
order, switches to negated vectors from the second half of the sample after
15,000 inserts, or adds a growing offset along one direction. Each width uses
identical FP32 inputs. Use `--stream jump` to run just the abrupt change.

The index keeps the last 10,000 rows in transactions of 100 inserts with
matching expirations once full. At five checkpoints the script builds a fresh
index on the same live rows. It scores both indexes on 200 queries blending
recent rows, with k=10 and default effort 200. Each JSON line records the
exact SQL IDs, both ordered answers, recall@10, and the count with fewer than
eight hits. The full SQL ranking breaks distance ties by ID. These are
correctness checks, with one run per width and no timing claim.

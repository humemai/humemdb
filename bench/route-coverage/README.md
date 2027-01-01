# What of agents' reads may run on DuckDB

The scripts behind the coverage numbers of [#857](https://github.com/humemai/humemdb/issues/857), written up in [routing and the SQL dialect](../../docs/research/routing-and-dialect.md#coverage-with-the-typed-check-2027-01-01). They force the engine to DuckDB on small tables and compare with SQLite. No model is called and no speed is measured.

## Inputs

- The repository at `1b36f188` for the published numbers (the scripts also run on later commits, with other counts).
- MMDBBench at `202bd515`, as `MMDBBENCH=<checkout>` (`snb.py`, `lanes.py`).
- The CI-sized SNB set that MMDBBench's graph lane generates, as `SNB_DATA=<folder with ops.jsonl and load/>` (`snb.py`, `lanes.py`). It is not in this repository.
- The 1,200 statements are in [`sql-extras`](../../docs/research/experiments/sql-extras/results/classified.jsonl).

## Run

Build the two runners, which are examples of `humemdb` only while they are built. `--planner-flags` applies [`planner-flags.patch`](planner-flags.patch) for the build, so that `snb.py` can say why a Cypher read has no form for the copy, and takes it back:

```bash
bash bench/route-coverage/build.sh --planner-flags   # prints the export line for PROBE and RUNNER
```

Then run from an empty folder, since every script writes its files where it is started, in this order:

```bash
S=<repository>/bench/route-coverage
for c in sql.py order.py lift.py snb.py "snb.py --bi" lanes.py minimal.py tables.py wide.py cywide.py wide_tables.py; do
    uv run --no-project --with duckdb==2.0.1 python $S/$c
done
```

| script | what it does | writes |
|---|---|---|
| `sql.py` | the 1,200 statements, on both engines and plain DuckDB | `sql.jsonl`, one line a statement |
| `order.py` | checks that the allowed statements with other rows differ in row order alone | prints |
| `lift.py` | replaces a refused construct with an allowed stand-in and asks the router again | prints |
| `snb.py`, `snb.py --bi` | SNB interactive complex and BI reads in Cypher | `ic.res.json`, `bi.res.json` |
| `lanes.py` | document reads, graph lane G01 to G09, and SNB statements sent as SQL | `doc.res.json`, `g.res.json`, `bisql.res.json`, `icsql.res.json` |
| `minimal.py` | one small Cypher read for each suspected cause | prints |
| `tables.py` | the report on the above | `sql.md` |
| `wide.py` | generated SQL on hard data | `wide.jsonl` |
| `cywide.py` | generated Cypher on hard data | `cywide.jsonl` |
| `wide_tables.py` | the report on the two | `wide.md` |

The counts in the column "freed by this change alone" of `tables.py` and the rule conditions in `wide_tables.py` are written into those scripts: they were read off `lift.py` and `wide.py`, so check them against the output when the router changes.

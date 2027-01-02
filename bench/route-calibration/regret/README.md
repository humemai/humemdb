# How often the engine choice is wrong, and whether a small model does better (humemdb#616)

Written before any result of this study. An amendment is dated and posted on #616 first. The safety rules (which statements may run on DuckDB at all) are not in question here and stay hand-written.

## Questions

1. How often does today's rule pick the slower engine, and how much time does it lose, beside always SQLite, always DuckDB, and the better of the two?
2. Of the time lost against a copy that holds everything, is fresh, and is always picked rightly: how much is the safety rules, how much a copy that is not ready (build, catch-up), and how much a wrong pick?
3. Does a refit of the formula, or a small model, lose less on statements it did not see?
4. What does the choice cost, and how much memory does each engine use?

## What is measured

Each statement on a freshly opened database: the router's first read, its repeated reads, SQLite alone, and DuckDB alone, every call's time kept; SQLite's plan (`id`, `parent`, text) and what it costs to get; the rule's estimate and what that costs; SQLite's work counters (VM steps, full-scan steps, sorts, automatic indexes); result rows, columns, and bytes; the memory peak of each arm; a fixed read on each engine as the machine's calibration. A statement that the copy refuses is also run on DuckDB as it stands, to price the safety rules (only where the answer is SQLite's, which proves nothing about other data). A time is the median of 3 runs, each the median of its timed calls.

Statements: about 550 generated shapes-and-values on fixtures of 10,000 to 10,000,000 rows (`../src/shapes.rs`), the 22 TPC-H queries at SF0.1 and SF1, and the reads that models wrote for the agent tasks. DuckDB on 4 threads, and on 1 thread at 100,000 and 1,000,000 rows. No change waits for the copy in these runs; the build and the catch-up are measured apart (`catchup-*`).

## Splits (`split.py`), fixed before any model

* The unit is the statement's shape (literals removed). Train 60%, validation 20%, test 20% by the hash of the shape.
* Held out as a whole: TPC-H and the agent statements (other schemas), 10,000,000 rows (a larger scale), and a second machine.
* Validation chooses features, model, and the fallback. Test and the held-out sets are read once, with `analyze.py --final`.

## Models, cheapest first

Today's formula; the formula refitted on train (the baseline to beat, with the router's memory for a repeated statement); a linear model on log time; the nearest past statement; random forests; boosted trees; a very small neural net. Each learned family predicts the two times, and the tree families also the log ratio of DuckDB's to SQLite's time. The model runs inside the library on a small CPU-only machine, ARM too: plain Rust or a table of numbers, no ML dependency, no AVX, at most 64 KB and 5 microseconds a choice. A family that cannot meet that is reported and not chosen. Among candidates within 5% of the least time lost on validation, the smallest is taken.

## Adoption rule

The model replaces the refitted formula only if, on each of test, the 10,000,000-row set, and TPC-H:

* it loses at most half as much time as the refitted formula (summed over 0, 100, and 10,000 changes waiting), and
* it sends no lookup to DuckDB that today's rule keeps on SQLite,

and it is within 64 KB and 5 microseconds. The 5 microseconds are judged first on the walk alone (`infer`); before a change of the router, the features and the walk are timed together in Rust, since this study does not time the collection of features beyond the plan and the estimate. Otherwise the refitted formula is the proposal, and only if it loses less than today's on test. The marks of #616 stand whatever is adopted: a small lookup at most 10% or 1 microsecond over SQLite, the choice under 1% of a large read. A repeated statement reuses the remembered decision and pays no inference.

## Running

The kit folder for the Tower is made by `../make-regret-kit.sh <commit> <dest>`; the claims are listed at the head of `run_ab.sh`. Order: `build`, `smoke`, the `data-*` claims, then the timed ones. Analysis, untimed, over copies of the kit folders:

```sh
OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 \
    uv run --no-project --with scikit-learn==1.7.2 python -I -B analyze.py ex63=<folder> ex63=<tpch-folder> mini=<folder>
```

The verdict checks every statement against the lists of the `data-*` claims. A kit whose `data-<size>` claims ran before they wrote `statements.tsv` needs the lists made from its commit, in a folder passed as one more `ex63=<lists>`:

```sh
for s in 10k:10000 100k:100000 1m:1000000 10m:10000000; do
    mkdir -p <lists>/data-${s%:*}
    <kit>/target/release/route-calibration shapes-list ${s#*:} ><lists>/data-${s%:*}/statements.tsv
done
```

Agent results come only from the newest kit: leave `agent-*` and `data-agent` of older kits out of the copies.

One thread, because the libraries' own threads slow these small fits down on a machine that is busy.

## Amendments

**2027-01-02**, after looking at partial train and validation data; no test or held-out timing was read. [#616](https://github.com/humemai/humemdb/issues/616) has the text.

* TPC-H: the date columns of the fixture are declared `TEXT`, not `DATE` (the values are the same text). With `DATE`, HumemDB keeps 16 of the queries that SQLite takes from the copy, which leaves too few for the adoption rule. That refusal is a coverage finding of its own ([#1409](https://github.com/humemai/humemdb/issues/1409)).
* TPC-H: q13 is no longer left out. The column names after its subquery's alias move inside the subquery.
* The catch-up is fitted only from two row counts or more, so there is no verdict from one size.
* The TPC-H claims run from a kit of their own, made from a later commit.

**2027-01-02, second**, after a review of the code; no test or held-out timing was read for it. [#616](https://github.com/humemai/humemdb/issues/616#issuecomment-8302077626) has the text.

* The agent fixtures get the unique index on relationship tables with properties; the agent claims run again.
* No verdict unless every listed statement has its three runs at every size, thread count, and TPC-H scale.
* The measured catch-up is priced by the rows of the whole copy, the predicted one by the rows the statement reads.
* A smoke keeps the statistics of each fixture.
* A statement listed under two names is counted once.

## Not covered

Cold OS page cache (the first call of each arm has a new connection and a warm file), ARM (no bench host), and changes waiting for the copy inside a statement's own run (they are added from the catch-up runs).

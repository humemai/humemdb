# Kit: the speed test on a bench host (#945)

One run of the selected operations of `../audit.py` at `--scale full` on one host, against the standard library `sqlite3` (and, for the rows that need `vector_distance`, the SQL on the SQLite inside HumemDB) in the same process. The SQLite table is sorted by ratio, with every action above 3 times plain SQLite marked. With two commits a second table compares the time spent in HumemDB before and after.

## Make the kit

```
bash make_kit.sh <40-hex commit> <target folder>
bash make_kit.sh <40-hex commit A> <40-hex commit B> <target folder>
bash make_kit.sh --only writes,vec <40-hex commit A> <40-hex commit B> <target folder>
```

Select [Cypher point reads](../README.md#cypher-point-reads) with `--only point`. This diagnostic and [date lookups](../README.md#indexed-date-lookups) are opt-in. Select `--only dates` for two wheels with Cypher date comparisons. Use `--only` for a comma-separated list of distinct, exact names from the `OPS` table in the last commit's `audit.py`. For example, `vec` selects just `vec`, and `v` is invalid. The kit records the list in order in `K_ONLY` and checksums it with the other pins.

For a feature PR, test answers and a bound on work as inputs grow in CI. For affected operations, use the base commit as A and the feature commit as B. Run the labels below on the same benchmark host. Report both commits, median and p95 changes, repeat spread, and validity checks. For a new operation with no comparable baseline, use the single-commit form and record the initial measurements. For a release, omit `--only` for the embedded suite and use a separate HTTP kit when both wheels support it.

For HTTP changes, run `bash make_kit.sh --only http "$base" "$feature" "$folder"` with server-capable wheels (0.9.0 or later). Each pass starts the installed wheel's loopback server and reuses one validated connection. The [HTTP audit](../README.md) times whole calls. The SQLite ratio gives local context only. Use the direct table for the change in HTTP latency between wheels.

For [MCP forwarding](../README.md#mcp-forwarding), select `--only mcp` or `--only http,mcp` with two wheels that include the stdio forwarder (0.10.0 or later). Compare each action between wheels. Embedded SQLite gives context only.

Both wheels run each selected operation, and one that fails ends the attempt, so A cannot be older than the actions: 0.5.2 is the oldest release checked. A `(bundled)` row gets a direct latency verdict only, since its plain side runs on each wheel's own SQLite.

Writes `run_ab.sh`, `summary.py`, the `audit.py` of the (last) commit, `config.env` (the commits and the operations) and `SHA256SUMS`. `run_ab.sh` refuses to start when a file differs from the sums, and every label needs a fresh results folder.

## Server suite (#1194)

Use `bash make_kit.sh --only server "$base" "$feature" "$folder"` or omit the base for a single wheel. This suite runs alone and pins `server.py` from the last commit and httpx2 2.18.4. Use the same host, two performance CPUs and 4 GiB total per audit label, including the HTTP child, all clients, and the temporary files. Run the labels below in order. Compare three valid runs with matched overlap. Check the raw intervals and repeat disturbed runs. Compare a targeted change against the same base with both wheels in each run.

Each pass uses fresh processes and files for embedded and loopback HTTP with one client, then both with four clients. Each thread keeps its own connection and ID range. Every call checks its result. The driver inserts successive blocks of 16 deterministic 768-dimensional float32 vectors with `executemany`, then reads the first block by point, 16 independent calls, one atomic batch, and one ordered range. It checks insert counts, last IDs, all stored bytes and the total count, and probes duplicate-key rollback outside the measured calls. Smoke uses one warm and one checked group, skips pacing and timing, and drops a successful HTTP write reply to check that the client reports the error once and the committed row survives reconnect.

Full runs use 20 warm and 1,000 measured groups per client per operation. All clients share the phase start and target one group per millisecond. Late groups start immediately. Call time includes fetching results. Delay runs from the scheduled group arrival to each call's start, so later independent calls include earlier calls in the same group. Group time spans the first start through the final completion. The report uses nearest ranks within a pass and keeps the median and range across runs. For two wheels, B/A compares the paired values within each run. Inspect raw results before attributing a change to any particular cost.

`results.jsonl` records each cell's wall-clock bounds, group deadlines and call intervals in monotonic nanoseconds, and per-client counts of HTTP sends and body bytes excluding headers, warmup and verification. Embedded wire counts are zero. CPU seconds include setup and verification. Linux `VmHWM` gives each process’s peak RSS through verification, sampled before server shutdown and before the client serializes the report. Embedded includes the database in the client. HTTP reports client and server separately. The peaks can occur at different times. Database bytes count files after close.

## Labels

Started by the Worker as `OUT=<label> bash ./run_ab.sh` in the kit folder; output goes to `results/<label>/`.

| label | timed | what |
|---|---|---|
| `build` | no | fetches the commits from GitHub, builds their wheels with `uvx maturin==1.16.0` (toolchain from each commit's `rust-toolchain.toml`), writes `build-info.txt` with commits, wheel sha256 and compiler |
| `smoke` | no | the pass at scale smoke (with two commits A, B, B, A); fails on an error, an answer that differs, or no rows; a setup check, never a result |
| `audit-r1`, `audit-r2`, `audit-r3` | yes | the pass at full scale, one process per operation and wheel (with two commits in the order A, B, B, A), in `results/<label>/<op>-<pos>-<arm>/`. Refuses without `HUMEMOPS_RUN_SAMPLES`; the throttled time of the allowed cpus is read at the start and the end, and an attempt in which one counter grew by more than `HUMEMOPS_THROTTLE_MAX_PCT` percent of the wall time (default 1) is marked `INVALID.txt` (exit 3, to be redone in a new kit folder) |
| `summary` | no | `summary.py` over the three runs: `results/summary/summary.md` |

The database files are in a folder of their own under `/dev/shm`, removed when the label ends (`AUDIT_DATA` names another, which stays), so the `strict` commit rows cost no disk sync on either side and say nothing about one. Their memory counts against the claim.

`build` and `audit-rN` must run on the same host (the wheels stay in `work/`). The three audit labels run one after another, never beside each other. The kit asks for no particular cpus: the claim gives a core type and a number of cores.

## Reading the summary

The SQLite table shows each operation and size, with the median and the value the slowest 5% start at (p95) for each side. It also shows the ratio of the medians. Each cell takes the median over runs.

For a release comparison, use the previous release as A and the proposed release as B. The report reads the commit IDs from `env.txt`. It rejects invalid, refused, or unfinished runs, repeated directories, and inconsistent pins. It lists missing actions and incomplete pairs by run and omits those actions from both tables. Each action and size needs one result at each of the four positions A, B, B, A in every run.

The direct table shows how long a HumemDB call took on each wheel. For each run, average the two passes of each wheel, then divide B by A. The table shows the median of those paired ratios and their minimum and maximum. It does this separately for median latency and p95. For example, if HumemDB and SQLite both take twice as long, the SQLite ratio stays flat and the direct B/A is 2.

Both tables use the same verdict rule. A `higher` or `lower` verdict requires at least two runs, all ratios strictly on the same side of 1, and a change `|median B/A - 1|` larger than both the full range of the ratios and the largest half spread. The half spread is the absolute difference between the two passes of one wheel divided by their mean, measured for each wheel in each run. Otherwise the verdict is `unreadable`. These timings are measurements only. PR checks use synthetic inputs for the report and check answers and coverage at smoke scale.

To reproduce the report or exercise the synthetic cases from this directory, run

```
uv run --no-project python summary.py /path/to/kit/results/audit-r{1,2,3}
uv run --no-project --with pytest python -m pytest -q test_summary.py
```

`KIT_DRYRUN=1` skips the Worker-only check (run samples) for a setup check on another host; its numbers are never a result. `BUILD_WRAP` replaces the default `nice -n 10` in front of the builds (on the laptop: `flock ~/build-scratch/cargo.lock systemd-run --user --scope -q -p MemoryMax=6G nice -n 10`).

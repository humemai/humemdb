### The engine choice on a large read (mark: under 1% of the read's own time; the sync is apart)

`decision` is the time the router measured inside its own choice on the routed calls of the large file (same text each call): the facts, the column names and the check that writes the text for DuckDB, then the estimate and the first break-even check, then the gate (the second check; the first count of the changes waiting is in the estimate, the second one is part of the catch-up). The catch-up and the read are not in it. `unseen` is the same timer on a 5-row file with texts never seen (no gate, it stops at the cost rule): the statement cache is cold there. The mark is judged on the WORSE of the two p50 against the read's own p50. `routed - forced` is the difference of two whole reads: an extra, not judged.

| rows | statement | waiting | picked | read p50 ms | decision p50 us | facts | estimate | gate | decision p99 us | unseen p50 us | worse of the two us | share of read | routed - forced us (extra) | sync p50 ms | pairs dropped (routed ran elsewhere) | reps met | mark |
|---:|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|
| 1,000,000 | g10 | 0 | DuckDb | 15.54 | 312.2 | 50.5 | 259.8 | 1.8 | 350.6 | 95.4 | 312.2 | 2.01% | +235.8 | 0 waiting | 0 | 0/3 | NOT met |
| 1,000,000 | g10 | 10,000 | DuckDb | 18.51 | 349.7 | 56.0 | 278.3 | 12.0 | 431.3 | 95.4 | 349.7 | 1.89% | -6196.1 | 81.64 | 6 | 0/3 | NOT met |
| 1,000,000 | g100 | 0 | DuckDb | 77.54 | 259.4 | 43.0 | 213.3 | 1.3 | 401.9 | 131.8 | 259.4 | 0.33% | +296.7 | 0 waiting | 0 | 3/3 | met |
| 1,000,000 | g100 | 10,000 | DuckDb | 90.59 | 421.0 | 56.0 | 337.0 | 20.1 | 492.1 | 131.8 | 421.0 | 0.46% | -7857.2 | 90.30 | 2 | 3/3 | met |
| 1,000,000 | g1000 | 0 | DuckDb | 1155.12 | 299.8 | 42.3 | 251.7 | 1.4 | 402.6 | 184.3 | 299.8 | 0.03% | +36749.7 | 0 waiting | 0 | 3/3 | met |
| 1,000,000 | g1000 | 10,000 | DuckDb | 1200.59 | 422.6 | 51.6 | 353.1 | 17.3 | 742.4 | 184.3 | 422.6 | 0.04% | +117477.5 | 260.32 | 0 | 3/3 | met |

Read the `read p50 ms` column (the statement's own time, nothing to catch up) against the tier: g10 is meant to be about 10 ms, g100 about 100 ms, g1000 about 1 s on the engine picked.
Where the engine picked is SQLite, the choice is the router's own work on a statement it keeps on SQLite. The `unseen` cell needs the `choice` section in the same file; without it the mark prints NOT met. Where `decision` is large against the read, `facts`, `estimate` and `gate` say where the time goes.

### Memory of the process, per section (no mark)

The peak is reset before each section. `at start` holds what earlier sections left with the allocator. `large` uses both engines, so its peak is the two together; SQLite alone against the engine choice is in `bench/route-scenario`.

| build | rows | section | at start MiB | peak MiB | at end MiB | reps |
|---|---:|---|---:|---:|---:|---:|
| analytics | 1,000,000 | choice | 137 | 138 | 111 | 3 |
| analytics | 1,000,000 | large | 104 | 1230 | 777 | 3 |


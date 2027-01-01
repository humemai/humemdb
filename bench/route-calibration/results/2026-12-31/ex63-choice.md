### The engine choice on a large read (mark: under 1% of the read's own time; the sync is apart)

`decision` is the time the router measured inside its own choice on the routed calls of the large file (same text each call): the facts, the column names and the check that writes the text for DuckDB, then the estimate and the first break-even check, then the gate (the second check; the first count of the changes waiting is in the estimate, the second one is part of the catch-up). The catch-up and the read are not in it. `unseen` is the same timer on a 5-row file with texts never seen (no gate, it stops at the cost rule): the statement cache is cold there. The mark is judged on the WORSE of the two p50 against the read's own p50. `routed - forced` is the difference of two whole reads: an extra, not judged.

| rows | statement | waiting | picked | read p50 ms | decision p50 us | facts | estimate | gate | decision p99 us | unseen p50 us | worse of the two us | share of read | routed - forced us (extra) | sync p50 ms | pairs dropped (routed ran elsewhere) | reps met | mark |
|---:|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|
| 1,000,000 | g10 | 0 | DuckDb | 7.08 | 159.1 | 23.6 | 134.1 | 0.8 | 171.4 | 50.1 | 159.1 | 2.25% | +195.9 | 0 waiting | 0 | 0/3 | NOT met |
| 1,000,000 | g10 | 10,000 | DuckDb | 9.21 | 152.5 | 24.4 | 122.9 | 5.5 | 171.8 | 50.1 | 152.5 | 1.66% | -3063.8 | 29.19 | 73 | 0/3 | NOT met |
| 1,000,000 | g100 | 0 | DuckDb | 47.06 | 162.8 | 22.5 | 139.3 | 0.9 | 189.8 | 68.3 | 162.8 | 0.35% | -539.2 | 0 waiting | 0 | 3/3 | met |
| 1,000,000 | g100 | 10,000 | DuckDb | 48.24 | 184.1 | 25.1 | 151.0 | 8.5 | 210.1 | 68.3 | 184.1 | 0.38% | -3779.9 | 30.80 | 12 | 3/3 | met |
| 1,000,000 | g1000 | 0 | DuckDb | 678.35 | 197.7 | 28.2 | 169.8 | 1.0 | 222.0 | 93.6 | 197.7 | 0.03% | +1401.7 | 0 waiting | 0 | 3/3 | met |
| 1,000,000 | g1000 | 10,000 | DuckDb | 675.18 | 231.6 | 28.8 | 193.5 | 9.8 | 269.6 | 93.6 | 231.6 | 0.03% | -8058.4 | 38.42 | 2 | 3/3 | met |

Read the `read p50 ms` column (the statement's own time, nothing to catch up) against the tier: g10 is meant to be about 10 ms, g100 about 100 ms, g1000 about 1 s on the engine picked.
Where the engine picked is SQLite, the choice is the router's own work on a statement it keeps on SQLite. The `unseen` cell needs the `choice` section in the same file; without it the mark prints NOT met. Where `decision` is large against the read, `facts`, `estimate` and `gate` say where the time goes.

### Memory of the process, per section (no mark)

The peak is reset before each section. `at start` holds what earlier sections left with the allocator. `large` uses both engines, so its peak is the two together; SQLite alone against the engine choice is in `bench/route-scenario`.

| build | rows | section | at start MiB | peak MiB | at end MiB | reps |
|---|---:|---|---:|---:|---:|---:|
| analytics | 1,000,000 | choice | 104 | 106 | 106 | 3 |
| analytics | 1,000,000 | large | 102 | 1334 | 414 | 3 |


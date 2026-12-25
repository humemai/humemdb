humemdb-wal-autocheckpoint (humemai/humemdb#911), commit @COMMIT@, humemdb 0.6.0 from PyPI

Question: does a wal_autocheckpoint of 4,000 or 16,000 pages, instead of 1,000, lower the slowest 1% of commits, and
what does it cost: reads while the log is large, the size of the log, the time to open after a kill, the total time,
and the bytes written?

Workload: a database of 200,000 rows and 20,000 indexed vectors on the disk of the host, then small autocommit writes
in turn (one row, one Cypher node, one 384-dimension vector into an indexed column): 240,000 at durability relaxed,
20,000 at strict (about 4 pages a commit, so a run of strict holds only about 5 checkpoints at 16,000 pages: read the
p99.9 of that cell with its count). Without a reader, and with one reader process (a read a millisecond). Arms: wal_autocheckpoint
1,000, 4,000, 16,000, and 4,000 with a second process running PRAGMA wal_checkpoint(PASSIVE) every 50 ms when the log
changed (a stand-in for a background thread; HumemDB has no setting for that). Then reads with a log of 0, 1,000,
4,000, and 16,000 pages, and the open after SIGKILL with a full log (page cache dropped for the files, and warm).

A commit is counted as a checkpoint commit when the database file changed during it, and as a truncating commit when
the log file got shorter during it (journal_size_limit is 64 MiB; 16,000 pages are just under it).

Reading rule, fixed before the run (the issue's): change the default only if the p99 of commits is clearly better and
neither the p99.9 nor the time to open is clearly worse. "Clearly": all 3 runs on the same side and the median ratio
more than 10% away from 1. results/summary/summary.md has that ratio per cell.

Labels: smoke (untimed), run-r1, run-r2, run-r3 (timed), summary (untimed, after the three).
Resources: 4 cpus of one type, 4 GB (about 1 GB expected), 5 GB of disk, about 0.6 hours per run (most of it the strict cells: it follows the disk's sync time). Needs uv and PyPI.
Not for the laptop, except the smoke (KIT_DRYRUN=1).

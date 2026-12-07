# Key-value for agents: SQL convention against a `kv(namespace)` handle

Research note, 2026-12-07, for issue [#383](https://github.com/humemai/humemdb/issues/383). **The decision stays open.** This is the measurement that the issue asks for: one set of agent tasks written against both forms, counting statements and errors. The tasks, the prompts, and the checkers were all written by the same author as the handle prototype, so read the result as a pilot and not as a benchmark.

## Answer

- On these six tasks, a small model (Claude Haiku) passed every run in both arms: 30 of 30 with the SQL convention, 30 of 30 with the handle. Neither arm hit a single error, so the measurement shows no difference in outcome (observed).
- The statement count is set by the task, not by the form: the median is the same in both arms for four tasks, and the handle used 2 more calls on the counter task and 3 more on the namespace task (observed). The handle solutions are shorter, 9 to 37 code lines against 21 to 63 (observed).
- The prefix scan was the case to watch, and the SQL arm got it right: all five runs built the upper bound by incrementing the last byte of the prefix, none used `LIKE`, and all five returned the right keys for `user:` and for `a;b` (observed). The counter was also right in all five SQL runs: each used a single upsert statement and each added a retry for a locked database that never fired (observed).
- What this does not show: how a weaker prompt, a smaller model, or a longer task behaves, or whether the handle's error messages help, because no run hit an error (inferred from the tables below).

## Method

- **Prototype.** `kvhandle.py` is a throwaway Python wrapper over HumemDB 0.2.0, not merged. It lives on the branch [`exp/383-kv-handle-prototype`](https://github.com/humemai/humemdb/blob/exp/383-kv-handle-prototype/docs/research/experiments/kv-handle/kvhandle.py). It has `get`, `put(key, value, ttl=None)`, `delete`, `scan(prefix)` (builds the upper bound itself), `sweep()`, and `incr(key)`, with errors that name the fix. It uses the table of the issue (`ns`, `k` BLOB, `v` BLOB, `expires`), so both arms write the same table. It has no call to delete a whole namespace, because the issue's list has none.
- **Tasks.** Six: store and read a session value (T1), upsert the same key twice (T2), list keys by prefix with traps (T3), expire a key after 2 seconds and read it after (T4), a counter incremented 100 times from each of two threads (T5), delete one namespace and keep another (T6). T3 has keys such as `user:`, `user:~z`, `user:\xff`, `user:\U0010ffff`, `user;1`, `User:1`, `user_1`, and a second prefix `a;b` that contains a `;`. Each task has an automatic checker: the returned value is compared with the expected value, and T2, T4 and T6 also read the table afterwards to check the physical rows. No human judgement.
- **Arms.** Arm SQL got only the snippet of the issue (the table, the upsert, and the table of results) and one line on the connection. It did not get the scan statement from the comment on the issue. Arm HANDLE got only the docstring of the handle, not its source. See `briefs/`.
- **Agents.** One fresh Claude Haiku subagent per task, arm, and repeat: 6 tasks, 2 arms, 5 repeats, 60 runs, 60 subagent runs. Each read its brief, wrote one file with `solve(connect)`, and ran nothing. The harness ran each file in a fresh process on cores 0-3 with a 90 second limit, counting SQL statements (SQL arm) or handle calls plus direct statements (HANDLE arm), and every exception raised, caught or not.
- **Checker test.** Before the agent runs, reference solutions in `oracle/` passed in both forms, and two deliberately naive solutions (a `LIKE` scan, and a read-then-write counter) failed, so the checkers can fail.

## Result

Table made by `summarize.py` from `results.jsonl`:

| task | arm | pass | median ops | errors hit | median code lines |
|---|---|---|---|---|---|
| T1_session | sql | 5/5 | 5 | 0 | 21 |
| T1_session | handle | 5/5 | 5 | 0 | 9 |
| T2_upsert | sql | 5/5 | 5 | 0 | 23 |
| T2_upsert | handle | 5/5 | 5 | 0 | 9 |
| T3_prefix | sql | 5/5 | 22 | 0 | 50 |
| T3_prefix | handle | 5/5 | 22 | 0 | 19 |
| T4_expiry | sql | 5/5 | 7 | 0 | 37 |
| T4_expiry | handle | 5/5 | 7 | 0 | 13 |
| T5_counter | sql | 5/5 | 202 | 0 | 63 |
| T5_counter | handle | 5/5 | 204 | 0 | 37 |
| T6_namespace | sql | 5/5 | 7 | 0 | 24 |
| T6_namespace | handle | 5/5 | 10 | 0 | 11 |

## Limits

- The tasks, the prompts, and the checkers were written by me, together with the handle. A task that favours one form would not show here.
- One small model, five repeats per cell, and every cell is 5 of 5, so the pass rate cannot separate the arms. The statement counts follow the task text (for example 22 for T3 is 19 puts, one table creation, and 2 scans).
- The tasks gave the key list and the exact names. A real agent has to find the convention first.
- The SQL arm read the issue's snippet and a one-line connection note. A `scan` statement was left out on purpose.
- Subagents could in principle read files on this laptop; the briefs said not to, and each run made 2 tool calls (read the brief, write the file), one run 3 for loading its hand-back tool.

## Files

- `experiments/kv-handle/kvexp.py`: tasks, checkers, briefs, runner. `summarize.py`: the table. `briefs/`, `sol/`, `results.jsonl`: the inputs, the 60 solutions, and the raw results. `oracle/`: the checker tests.
- `kvhandle.py` is only on the prototype branch (link above); `kvexp.py briefs` needs it.

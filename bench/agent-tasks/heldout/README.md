# The held-out task set

A second set of agent-memory tasks, written by a model that saw neither HumemDB's code, nor its documentation, nor the first 100 tasks, to test whether the first set is overfitted: its tasks were written by hand while the compiler was built against them ([#226](https://github.com/humemai/humemdb/issues/226)). It is used with `AGENT_TASKS_SET=heldout` (`common.py`): the schema, the pin, and the checkers are the first set's; the data, the tasks, and the expected results are new.

## How it was made

`make_heldout.py generate` asked `claude-sonnet-5-5` once for each of the four schemas, with only a short fixed brief of what agents do with a memory store (the text is in the script) and the schema, for a fresh fixture and 34 tasks over it, each with the expected result in plain rows or as a change, and reference SQL and Cypher. The four replies are in `generated/` as they came (8,768 input tokens, 103,145 output tokens, 1.05 USD). `make_heldout.py assemble` ran no model. It loaded every fixture into SQLite (vectors scaled to length 1), ran every task's reference SQL, and kept a task only if the result equals the expected result the model wrote separately and the checks of `validate.py` pass. It dropped near copies (text similarity above 0.8) of the first 100 tasks and of earlier tasks of the set, and kept up to 25 tasks per schema, the search tasks first and the others by kind in turn.

| step | tasks |
|---|---:|
| written by the model | 136 |
| dropped by the assembly | 38 |
| kept | 98 |

| why dropped | tasks |
|---|---:|
| near copy of an earlier task | 15 |
| over the 25 of the schema | 15 |
| checker: a wrong name could give this answer | 8 |

The tables `user_account` and `history_entry` were renamed to `User` and `HistoryEntry` on 2027-01-01 ([versions of the set](../README.md#versions-of-the-set)). `generated/` keeps the old names, and `assemble` renames them as it reads. `assemble` no longer gives the committed files: run on the sources before that change, it kept 95 tasks, not 98, so do not overwrite the set with its output.

`dropped.md` lists every dropped task. No task was dropped because its reference SQL disagreed with the expected result the model had written. The reference Cypher was not checked at this stage.

## Review

I read every one of the 98 kept tasks, with its expected result, for being answerable from the text and the schema alone and checkable. I dropped none. One wording is loose and kept: HM07 says "preference memories" for the category `preference`. Where a task names the writing it wants (ids, values, vectors), a write task has one right end state.

## What it is

| | |
|---|---|
| schemas | chat 25, facts 24, knowledge 24, store 25 |
| reads and writes | read 62, write 36 |
| kinds | abstention 1, add 12, delete 12, extraction 19, multi-session 17, temporal 17, update 20 |
| search | none 84, text 8, text+vector 2, vector 4 |

It is not the first set's mix (65 reads and 35 writes, 28 searches, 4 abstention): abstention tasks have no expected row and the checker rejects them, and fewer search tasks were kept than the model wrote (24 against 14), mostly because tasks that differ from an earlier one by a single word, such as the word to search for, were dropped as near copies. The data is new but small, like the first set's. The tasks were written by a Claude model and the answers are judged by the same checkers, so a flaw that both share would not show.

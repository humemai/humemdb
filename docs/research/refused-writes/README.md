# Do agents recover from a refused write?

Added 2026-12-31. A follow-up promised when the `open_graph` option was removed (#1329): a Cypher data write that uses a label or a relationship type nobody declared is now refused.

## Question

A model that has not heard of the rule writes plain Cypher into an empty database. Does it get its facts stored after reading the refusals?

## Method

- Engine: a debug Python wheel built from `0ea9017e457516f4a761bd794917e5529b5f510f`. Every refusal text comes from that engine.
- Five small sets of synthetic facts, in the domains of the five tasks of the [graph schema study](../graph-schema-ddl/): 5 or 6 nodes and 4 to 6 relationships each. The prompt lists the facts with the exact labels, relationship types, and property names, and says nothing about a schema.
- Models `claude-haiku-5-5` and `claude-sonnet-5-6`, 3 samples per task and model, default settings.
- Statements run one at a time with `conn.cypher`. The run stops at the first error. The model gets the accepted statements, the refused one, and the exact error text, and replies with the statements still to run. At most 3 such retries.
- Success is checked by query: exactly the intended nodes and relationships, with their property values, and no extra ones. Column types and keys are not part of success. A date stored as text passes.
- Code and data: [study.py](study.py) (`run`, `replay`, `table`), [raw/](raw/) (every prompt, answer, result, and error), [ledger.jsonl](ledger.jsonl). `replay` runs the recorded answers on a fresh database without calling a model, and gave the same results for all 30 runs.

## Results

<!-- table -->
| | haiku-5-5 | sonnet-5-6 |
| --- | --- | --- |
| runs | 15 | 15 |
| success after the first answer | 0/15 | 0/15 |
| success within 1 retry | 14/15 | 13/15 |
| success within 2 retries | 15/15 | 14/15 |
| success within 3 retries | 15/15 | 15/15 |
| undeclared-name refusals with statements to run | 16 | 15 |
| ... next answer ran them as given | 15/16 | 15/15 |
| ... next answer wrote its own declarations instead | 1/16 | 0/15 |
| undeclared-name refusals with a note only | 0 | 0 |
| other refusals | 0 | 3 |
| ... of them with a note only | 0 | 3 |
| runs where the answer after the first refusal declared every label and type | 14/15 | 15/15 |
| node tables not keyed on the property the facts find rows by | 3/39 | 6/39 |
| date and time columns declared STRING | 18/18 | 13/18 |

Cost: 0.38 USD over 64 calls.
<!-- /table -->

## Observed

- Every run ended with the intended data. None did on its first answer, as expected for an empty database.
- Every refusal about an undeclared name carried statements to run. In all but one of them the next answer ran those statements unchanged. The exception was Haiku on the projects task, one sample: offered `Employee` with a generated `id`, it declared the tables itself, keyed `Employee` on `login` and `Team` on `name`, and succeeded on that retry.
- The first refusal names one label. In all but one run (Haiku, projects), the next answer declared every label and relationship type at once, without having been refused for them. That run declared the three labels, was then refused for the relationship type `MEMBER_OF`, ran what was offered, and finished on retry 2.
- The other refusals were all Sonnet on the documents task, in two runs, after it had declared `created_at TIMESTAMP` itself. It then wrote the value as text, or with `timestamp('...')`, or with `datetime('...Z')`. Each was refused with a note and no statement. Sonnet changed how it wrote the value, not the declaration, and succeeded on retry 2 in one run and retry 3, the last allowed, in the other.
- The statements offered type a column from the value in the refused write, so a date written as text is offered as `STRING`. Where a model wrote its other tables by following that pattern, dates were declared `STRING` too.
- Where the refused write had no `id`, the statement offered was `id SERIAL, ..., PRIMARY KEY (id)`. The `Employee` and `Team` tables made this way are not keyed on `login` or `name`, so nothing stops a second row with the same value.

## Inferred, not measured

- An agent that gets a `STRING` date column will probably meet trouble later, at a date comparison or a date function. No run queried the dates after storing them.
- Models seem to take one refusal as the rule for the whole database. That is why one retry was usually enough, although each refusal names only what one statement writes. With a longer script whose later names appear only after earlier retries, more retries might be needed.

## Limits

- Small tasks (first answers of 10 to 12 statements), 3 samples each, two models from one vendor.
- The database was empty. Writes against tables that already exist were not tested.
- The prompt gave every name and value. An agent choosing its own names was not tested.
- No undeclared-name refusal with only a note occurred, so this says nothing about how models handle that path.
- A driver that stops at the first error and reports which statements ran is assumed.

# Changes in 0.2.0.dev0

The 61 pull requests merged from 2026-12-02 to `origin/main`, from `git log --first-parent`, grouped by `scripts/changelog.py` (newest first). The earlier work of the first release is in [the milestones](https://github.com/humemai/humemdb/milestones) and [the state of the research](docs/README.md).

## Language (Cypher and SQL)

- Parser: read schema commands from decypher 0.5.0's tree, not its tokens (#139) ([#339](https://github.com/humemai/humemdb/pull/339)), 2026-12-03
- SEARCH subclause with a filter inside it, and the plan choice (#160) ([#338](https://github.com/humemai/humemdb/pull/338)), 2026-12-03
- Parser: move decypher from 0.4.1 to 0.5.0 (#160, #139) ([#336](https://github.com/humemai/humemdb/pull/336)), 2026-12-03
- A list or a datetime passed as text: the refusals name the form that a JSON reply can use (#326) ([#327](https://github.com/humemai/humemdb/pull/327)), 2026-12-03
- Cypher: a number carried by WITH is tested for its stored type like the column it came from (#318) ([#319](https://github.com/humemai/humemdb/pull/319)), 2026-12-03
- Cypher: a column of numbers that holds text gives Neo4j's answer for orderings, order by, min, max, sum, and avg (#316) ([#317](https://github.com/humemai/humemdb/pull/317)), 2026-12-03
- Notice for an unknown label names the label that differs only in case (#309) ([#310](https://github.com/humemai/humemdb/pull/310)), 2026-12-03
- Cypher: duration.inDays(date(a), date(b)).days (#304) ([#305](https://github.com/humemai/humemdb/pull/305)), 2026-12-03
- Cypher: date('...'), datetime('...'), and localdatetime('...') with a string literal ([#292](https://github.com/humemai/humemdb/pull/292)), 2026-12-03
- Cypher: CREATE, WITH, MATCH, and more writes in one statement (#297) ([#302](https://github.com/humemai/humemdb/pull/302)), 2026-12-03
- Cypher: any(), all(), none(), and single() over a list (#296) ([#301](https://github.com/humemai/humemdb/pull/301)), 2026-12-03
- Cypher: vector.similarity.cosine() and euclidean() (#298) ([#299](https://github.com/humemai/humemdb/pull/299)), 2026-12-03

## Safety

- Page checksums: a flipped byte in a page is an error that names the fix, never a wrong answer (#343) ([#350](https://github.com/humemai/humemdb/pull/350)), 2026-12-03
- Process tests: a second process with a block open, and a writer that is not this handle (#158) ([#346](https://github.com/humemai/humemdb/pull/346)), 2026-12-03
- Damage tests: a cut or flipped log gives a consistent prefix, a cut file is refused, a flipped page byte is not always caught (#158, #343) ([#344](https://github.com/humemai/humemdb/pull/344)), 2026-12-03
- Write-pattern test: every way to write doc, in SQL and Cypher, leaves both search indexes equal to the table; 5 seeds of 4000 statements, 0 broken invariants (#158) ([#335](https://github.com/humemai/humemdb/pull/335)), 2026-12-03
- I/O error and read error tests: a failing operation the process survives (#158) ([#334](https://github.com/humemai/humemdb/pull/334)), 2026-12-03
- Power-cut test: a VFS that drops and tears unsynced writes at a cut; 6000 cuts, 0 broken invariants (#158) ([#333](https://github.com/humemai/humemdb/pull/333)), 2026-12-03
- Fault test: a full disk rolls a block back whole and leaves the search indexes equal to their table (#158) ([#332](https://github.com/humemai/humemdb/pull/332)), 2026-12-03
- Nightly: Neo4j still gives the recorded answers of the 83 search cases (record_search.py --check) (#244) ([#314](https://github.com/humemai/humemdb/pull/314)), 2026-12-03

## Speed

- Cypher path: no key, parameter copy, bind vector or names vector made per call on a cached program (#347) ([#348](https://github.com/humemai/humemdb/pull/348)), 2026-12-03
- Fixed cost: a statement cache of the connection's own, with a cheap hash and no allocation on a hit (#161) ([#342](https://github.com/humemai/humemdb/pull/342)), 2026-12-03
- Fixed cost: read the first word of a SQL text once per call, not three times (#161) ([#341](https://github.com/humemai/humemdb/pull/341)), 2026-12-03
- Python binding: a Record holds no Python strings for its keys; data() makes them once per call (#161) ([#337](https://github.com/humemai/humemdb/pull/337)), 2026-12-03
- Pool: lend the connection boxed, not by value: a trivial call 17 percent faster in screening (#161) ([#330](https://github.com/humemai/humemdb/pull/330)), 2026-12-03
- Python binding: Result.data() builds its dicts from the rows when no record exists, and the records share the strings of their keys (#161) ([#328](https://github.com/humemai/humemdb/pull/328)), 2026-12-03
- Rows no longer carry the declared types of the columns ([#290](https://github.com/humemai/humemdb/pull/290)), 2026-12-02
- Pool: wake a waiter only when one waits ([#289](https://github.com/humemai/humemdb/pull/289)), 2026-12-02
- Python binding note: abi3 stays (measured), the free-threaded build works, the Cypher question is #287 (#161) ([#288](https://github.com/humemai/humemdb/pull/288)), 2026-12-02
- Python binding note: the figures from clean builds after the bisect, and why the first screening passed the fixed cost (#161) ([#280](https://github.com/humemai/humemdb/pull/280)), 2026-12-02
- bench: the sqlite3 cursors that are held run on a connection of their own (#161) ([#277](https://github.com/humemai/humemdb/pull/277)), 2026-12-02
- Release profile: one codegen unit and fat LTO (#161) ([#279](https://github.com/humemai/humemdb/pull/279)), 2026-12-02
- Python: SQL rows take a path of their own for the five SQLite types (#161) ([#278](https://github.com/humemai/humemdb/pull/278)), 2026-12-02
- Python binding note: where the binding stands against the targets, from clean builds (#161) ([#276](https://github.com/humemai/humemdb/pull/276)), 2026-12-02
- Python: a node that is a column is a dict built from its columns (#268) ([#274](https://github.com/humemai/humemdb/pull/274)), 2026-12-02
- Value::Entity: a node or relationship of a read kept as its columns (#268) ([#273](https://github.com/humemai/humemdb/pull/273)), 2026-12-02
- RETURN n as typed columns: the contract between humemdb-cypher and the engine (#268) ([#271](https://github.com/humemai/humemdb/pull/271)), 2026-12-02
- Cypher call: the program cache is looked up by the borrowed text, and its key needs no map of types (#161) ([#270](https://github.com/humemai/humemdb/pull/270)), 2026-12-02
- Node values: one pass in SQLite and one in Rust (#161) ([#267](https://github.com/humemai/humemdb/pull/267)), 2026-12-02
- Python binding: no PRAGMA foreign_keys per Cypher call, tuple parameters without an iterator, a larger page cache in memory (#161) ([#265](https://github.com/humemai/humemdb/pull/265)), 2026-12-02

## Python and install

- Release: the tag is a bare version (0.2.0, 0.2.0.dev0, 0.2.0.post1), checked by one script (#25) ([#340](https://github.com/humemai/humemdb/pull/340)), 2026-12-03
- Release files that publish nothing: the sdist and its CI job, a by-hand publish workflow, the docs tag path, and the LICENSE in the package (#25, #285) ([#323](https://github.com/humemai/humemdb/pull/323)), 2026-12-03
- wheels: run the docs snippets on every wheel target in a clean environment (gate 3 of #226) ([#315](https://github.com/humemai/humemdb/pull/315)), 2026-12-03
- Ctrl-C stops a long statement (#161) ([#286](https://github.com/humemai/humemdb/pull/286)), 2026-12-02

## Evidence (agent tasks)

- Agent tasks: the held-out set with Cypher asked for, claude-haiku-5-5, three runs (96, 91, 95 of 98), 0.23 USD (#226) ([#325](https://github.com/humemai/humemdb/pull/325)), 2026-12-03
- Agent tasks: pre-register a Cypher-only run of claude-haiku-5-5 on the held-out set; prompt.py has AGENT_TASKS_LANGUAGE=cypher; the pin moves to current main (#226) ([#324](https://github.com/humemai/humemdb/pull/324)), 2026-12-03
- Agent tasks: from the next pre-registration on, a reply may carry prose around one JSON object (AGENT_TASKS_PROSE=1); earlier results stay as scored (#226) ([#322](https://github.com/humemai/humemdb/pull/322)), 2026-12-03
- Agent tasks: the held-out set, claude-sonnet-5-5 at high effort, one run: 55 of 98 as pre-registered (43 replies with prose before the JSON), 98 of 98 with the JSON taken out; 0.73 USD (#226) ([#321](https://github.com/humemai/humemdb/pull/321)), 2026-12-03
- Agent tasks: pre-register one run of claude-sonnet-5-5 on the held-out set, ask_model.py can cache the shared documentation, the docs pin moves to 9f9f2b9 (#226) ([#320](https://github.com/humemai/humemdb/pull/320)), 2026-12-03
- Agent tasks: CI checks the held-out set, reference_table.py counts the set ([#313](https://github.com/humemai/humemdb/pull/313)), 2026-12-03
- Agent tasks: the held-out set, claude-haiku-5-5, three runs (96, 96, 96 of 98), 0.95 USD (#226) ([#312](https://github.com/humemai/humemdb/pull/312)), 2026-12-03
- Agent tasks: a held-out set of 98 tasks written by a model that saw neither the code nor the first set, its pre-registration, and AGENT_TASKS_SET (#226) ([#311](https://github.com/humemai/humemdb/pull/311)), 2026-12-03
- Agent tasks: the first model run, claude-haiku-5-5, three runs (99, 100, 99 of 100), 0.99 USD (#226) ([#308](https://github.com/humemai/humemdb/pull/308)), 2026-12-03
- Agent tasks: pre-register the first model run, move the docs pin to the code under test (d8713d5), add ask_model.py (#226) ([#307](https://github.com/humemai/humemdb/pull/307)), 2026-12-03
- Agent tasks: the reference table after #291, #296, #297, #298 (98 of 100 Cypher), written by reference_table.py ([#303](https://github.com/humemai/humemdb/pull/303)), 2026-12-03
- Agent tasks: relationship tables carry a unique key, vector SQL uses vec1 (#293) ([#294](https://github.com/humemai/humemdb/pull/294)), 2026-12-03
- Agent tasks: the 7 search indexes are created now, a refusal fails the runner check (#226, #238) ([#266](https://github.com/humemai/humemdb/pull/266)), 2026-12-02

## Docs and notes

- Docs: SEARCH ... WHERE, the numeric-column rules, and the typed refusals where a reader starts; the install wording and the PyPI project (#160, #285) ([#345](https://github.com/humemai/humemdb/pull/345)), 2026-12-03
- docs: vector.similarity.cosine ranks the rows that the MATCH filter selects (#295) ([#306](https://github.com/humemai/humemdb/pull/306)), 2026-12-03
- Docs: writes with MERGE, the M5 move, the release bar, and the fixture counts ([#284](https://github.com/humemai/humemdb/pull/284)), 2026-12-02
- Docs: record the decisions of 2026-12-02 in the README (#281) ([#282](https://github.com/humemai/humemdb/pull/282)), 2026-12-02


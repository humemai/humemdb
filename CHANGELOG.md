# Changes in 0.2.0

The 74 pull requests merged from 2026-12-02 to `origin/main`, from `git log --first-parent`, grouped by `scripts/changelog.py` (newest first). The earlier work of the first release is in [the milestones](https://github.com/humemai/humemdb/milestones) and [the state of the research](docs/README.md).

## Language (Cypher and SQL)

- Rows: a SQL result holds no types and builds no empty Arcs: the fixed cost of #367 goes (Part of #347) ([#372](https://github.com/humemai/humemdb/pull/372)), 2026-12-03
- Cypher results share the column names and types of the program instead of cloning them per call (#347) ([#367](https://github.com/humemai/humemdb/pull/367)), 2026-12-03
- Rows: one flat buffer of cells and one text string, not a Vec per row and a String per text value (#331) ([#349](https://github.com/humemai/humemdb/pull/349)), 2026-12-03
- Cypher statements: the program's statements, the schema version read and the savepoint pair run through the connection's own statement cache (#347) ([#358](https://github.com/humemai/humemdb/pull/358)), 2026-12-03
- Cypher read: a cached read of one statement runs with no savepoint and no version read before it, and the version is read after (#347) ([#351](https://github.com/humemai/humemdb/pull/351)), 2026-12-03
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

## Python and install

- Release candidate 0.2.0.dev0 (#285): version, CHANGELOG, install wording, what the first release does and does not do ([#352](https://github.com/humemai/humemdb/pull/352)), 2026-12-03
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

## Docs and notes

- docs: restate the node-values target of the Python binding plan as a reading (#374) ([#376](https://github.com/humemai/humemdb/pull/376)), 2026-12-03
- docs: how versions are kept current (Dependabot, security.yml, canary.yml, what to do on red) ([#366](https://github.com/humemai/humemdb/pull/366)), 2026-12-03
- Docs: SEARCH ... WHERE, the numeric-column rules, and the typed refusals where a reader starts; the install wording and the PyPI project (#160, #285) ([#345](https://github.com/humemai/humemdb/pull/345)), 2026-12-03
- docs: vector.similarity.cosine ranks the rows that the MATCH filter selects (#295) ([#306](https://github.com/humemai/humemdb/pull/306)), 2026-12-03
- Docs: writes with MERGE, the M5 move, the release bar, and the fixture counts ([#284](https://github.com/humemai/humemdb/pull/284)), 2026-12-02
- Docs: record the decisions of 2026-12-02 in the README (#281) ([#282](https://github.com/humemai/humemdb/pull/282)), 2026-12-02

## Other

- Tasks gate on main at 34595a3: Sonnet 5.5 meets the bar on both sets (#226) ([#377](https://github.com/humemai/humemdb/pull/377)), 2026-12-03
- Pre-register the Sonnet 5.5 gate run on 34595a3, for 0.2.0 (#226) ([#375](https://github.com/humemai/humemdb/pull/375)), 2026-12-03
- Cursor.fetchall: the garbage collector is off while many tuples are built (#347) ([#373](https://github.com/humemai/humemdb/pull/373)), 2026-12-03
- Per-call overheads of a cached Cypher read: the thread is asked for only when a block holds the writer, the program cache hashes with Fx, CypherResult drops its duplicate of the column names (Part of #347) ([#371](https://github.com/humemai/humemdb/pull/371)), 2026-12-03
- Cached Cypher read: the statement's own count of reprepares says the schema did not change, so no PRAGMA schema_version statement runs per call (Part of #347) ([#369](https://github.com/humemai/humemdb/pull/369)), 2026-12-03
- SQL rows: the column names are one Arc kept with the statement, not collected per call (#347) ([#370](https://github.com/humemai/humemdb/pull/370)), 2026-12-03
- Python Cypher results: the garbage collector is off while the records and dicts are built, and the column hints are not collected into a Vec per call (Part of #347) ([#368](https://github.com/humemai/humemdb/pull/368)), 2026-12-03
- Strict durability by default, a relaxed setting, the consistency test, one transaction for a batch, and a humemdb command (#17, #12, #19) ([#362](https://github.com/humemai/humemdb/pull/362)), 2026-12-03
- Weekly canary: build and test against the latest of everything, and open an issue when it breaks ([#364](https://github.com/humemai/humemdb/pull/364)), 2026-12-03
- Weekly security check: cargo deny, cargo audit, uv audit, and pip-audit, with an issue on a finding ([#363](https://github.com/humemai/humemdb/pull/363)), 2026-12-03
- Tasks gate on main at 4fbd1c1: Sonnet 5.5 at high effort, both sets met (#226) ([#361](https://github.com/humemai/humemdb/pull/361)), 2026-12-03
- Python Connection.cypher: the parameter names are borrowed from their Python strings, not copied into a String each (#347) ([#360](https://github.com/humemai/humemdb/pull/360)), 2026-12-03
- Pre-register the Sonnet 5.5 gate run on 4fbd1c1, and the gate.sh kit (#226) ([#359](https://github.com/humemai/humemdb/pull/359)), 2026-12-03
- Install check of the published package on six targets, and the docs say 0.2.0.dev0 is on PyPI (#226, #285) ([#356](https://github.com/humemai/humemdb/pull/356)), 2026-12-03
- Connections: 512 lookaside slots, so a connection that keeps statements still has one for a lookup (#161, #347) ([#357](https://github.com/humemai/humemdb/pull/357)), 2026-12-03
- Statement cache: a statement goes back into its slot by number, not out of a map and in again (#161, #347) ([#355](https://github.com/humemai/humemdb/pull/355)), 2026-12-03
- Fuzz the compiler with seeded mutations and hostile shapes (#107); refuse a statement with over 64 hops or 128 clauses ([#353](https://github.com/humemai/humemdb/pull/353)), 2026-12-03


"""Write docs/research/graph-storage-designs.md from the files in results/.

Every figure and every SQL block in the note comes from those files through this script. `--check`
fails when the note on disk differs from what the results give.

Run:  uv run --no-project python render.py [--check]
"""

import json
import re
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
NOTE = HERE.parent.parent / "graph-storage-designs.md"
DESIGNS = ["A", "B", "C", "C2"]
SIZES = [10, 100, 500, 1000]


def load(name):
    return json.loads((HERE / "results" / f"{name}.json").read_text())


def n(x):
    return f"{x:,}"


def table(head, rows):
    lines = ["| " + " | ".join(head) + " |", "|" + "---|" * len(head)]
    lines += ["| " + " | ".join(str(c).replace("|", "\\|") for c in r) + " |" for r in rows]
    return "\n".join(lines)


def block(text, language="sql"):
    return f"```{language}\n{text.strip()}\n```"


def section(design, key):
    """The SQL that ran for one statement: what the user wrote first, and what the compiler sent."""
    text = (HERE / "results" / f"compiled-{design}.sql").read_text()
    part = text.split(f"\n-- {key}  ")[1].split("\n-- s")[0].split("\n")[1:]
    user, compiled, mine = [], [], False
    for line in part:
        if line.startswith("-- written by the user"):
            mine = True
        elif line.startswith("-- compiled"):
            mine = False
        elif line and not line.startswith("--"):
            (user if mine else compiled).append(line)
    return user, compiled


def pretty(line):
    line = line.split("  -- params")[0]
    if line.startswith("CREATE TRIGGER"):
        return re.split(r" WHEN | BEGIN ", line)[0] + " ...;  -- body in results/"
    return re.sub(r" (FROM|WHERE|VALUES|LEFT JOIN|(?<!LEFT )JOIN) ", r"\n  \1 ", line)


def code(lines):
    return "\n".join(pretty(x) for x in lines)


def short_error(text):
    if "too many terms" in text:
        return "fails: too many terms in compound SELECT"
    if "nested too deep" in text:
        return "fails: nested too deep"
    return "fails: " + text


def cell(m):
    if "error" in m:
        return short_error(m["error"])
    plural = "statement" if m["statements"] == 1 else "statements"
    return f"{n(m['vm_steps'])} ({m['statements']} {plural})"


def verdict(key, run):
    errors = [s["error"] for s in run["steps"] if s["error"]]
    a, b, query = run["after"], run["before"], run["current_facts_query"]
    if key == "drop_type":
        if errors:
            return "later node deletes and column renames fail: `no such table`"
        if "unreadable" in a:
            return "the mapping is stale: queries on that type fail"
        if a["allergy_props"] == [{}]:
            return "the relationships stay, their properties are gone"
        assert a["allergy_props"] == []
        return "clean: only those relationships go"
    if errors:
        return f"refused: {errors[0].split(':')[0]}"
    if "unreadable" in a:
        return f"Cypher fails: {a['unreadable']}"
    lost = b["relationships"] - a["relationships"]
    if key in ("delete", "replace", "replace_name", "rekey", "missing"):
        if a["dangling"]:
            word = "relationship points" if a["dangling"] == 1 else "relationships point"
            return f"**accepted: {a['dangling']} {word} nowhere**"
        if key == "delete":
            return f"clean: the node and {lost} relationships go"
        assert key == "replace", (key, run)
        return f"**{lost} relationships lost**" if lost else "relationships kept"
    if key == "same_name":
        assert a["named_ada"] == 2
        return "**accepted: two people named Ada**"
    if key == "same_allergen":
        assert a["nodes"] == b["nodes"] + 1
        return "**accepted: a second peanut**"
    if key == "reuse":
        return "**Eve takes the old id and is an Agent**" if "Agent" in a["eve_labels"][0] else "clean"
    if key == "own_id":
        (edge,) = a["new_edges"]
        return f"right: `{edge}`" if edge.endswith("calendar") else f"**wrong node: `{edge}`**"
    if key in ("flag", "broken"):
        props = a["allergy_props"][0]
        bad = props["confirmed"] == "yes" if key == "flag" else not isinstance(props["tags"], list)
        assert bad
        return "**accepted: wrong value stored**"
    assert key == "rename_property", key
    if query["error"]:
        return f"Cypher fails: {query['error']}"
    return f"**query returns {query['rows']} rows, no error**"


def note():
    st, side, grow = load("statements"), load("sqlside"), load("growth")
    d = st["designs"]
    keys = list(d["A"]["statements"])
    count = len(keys)
    version = st["sqlite"]

    def total(design, field):
        return sum(s[field] for s in d[design]["statements"].values())

    def matching(design):
        return sum(not s["problems"] and not s["refused"] for s in d[design]["statements"].values())

    for design in ("A-untyped", "B", "C", "C2"):
        assert matching(design) == count, design
    assert d["A"]["statements"]["s16"]["problems"] and d["A"]["statements"]["s17"]["problems"]
    assert all(not d["A"]["statements"][k]["problems"] for k in keys[:15])

    blocked = [k for k, v in st["a_as_is"].items() if v["sqlite"]]
    writes = [k for k in keys if d["A"]["statements"][k]["write"]]
    blocked_writes = [k for k in blocked if k in writes and k != "s18"]
    blocked_reads = [k for k in blocked if k not in writes]
    user_ddl = sum(s["user"]["ddl"] for s in d["A"]["statements"].values())
    entries = total("A", "mapping_entries")

    g = {(r["design"], r["types"]): r for r in grow["runs"]}
    top = SIZES[-1]
    labels = g["B", top]["labels"]
    fk = {r["design"]: r for r in grow["with_foreign_keys"]}

    def objects(design, size):
        r = g[design, size]
        return sum(r.get(k, 0) for k in ("tables", "indexes", "triggers", "views"))

    # every form of a query that succeeded returns the same answer
    for size in SIZES:
        paths = {g[x, size][k]["answer"][0] for x in DESIGNS for k in g[x, size]
                 if k.startswith("untyped_path") and "error" not in g[x, size][k]}
        hops = {g[x, size][k]["rows"] for x in DESIGNS for k in ("untyped_hop", "untyped_hop_split")
                if "error" not in g[x, size][k]}
        assert len(paths) == 1 and len(hops) == 1, (size, paths, hops)

    tasks, breakage, naming, traps = side["tasks"], side["breakage"], side["naming"], side["traps"]
    assert all(r["correct"] for t in tasks.values() for r in t.values())
    name_cases = [k for k in naming["cases"] if k != "two_kinds"]

    def refused(design):
        return sum(naming["cases"][k]["runs"][design].startswith("refused") for k in name_cases)

    assert refused("B") == 0
    assert all(v["ids"] != traps["expected"] for v in traps["numeric_filter"].values())
    assert naming["rollback"]["objects_before"] == naming["rollback"]["objects_after"]
    naive = breakage["replace"]["runs"]["C naive trigger fk=off"]
    naive_lost = naive["before"]["relationships"] - naive["after"]["relationships"]
    assert naive_lost > 0
    col = grow["column_limit"]

    def path_text(design):
        r = g[design, top]
        if design in ("A", "C"):
            assert "error" in r["untyped_path"]
            return "host loop only: " + cell(r["untyped_path_host"])
        return cell(r["untyped_path"])

    out = []
    p = out.append
    p("# Thinking in graphs over one SQLite file: three designs, tried\n")
    p(f"Research note, 2026-11-30, for [#32](https://github.com/humemai/humemdb/issues/32) (with [#15](https://github.com/humemai/humemdb/issues/15), [#33](https://github.com/humemai/humemdb/issues/33), and [#35](https://github.com/humemai/humemdb/issues/35)). The SQL is written by hand and run on SQLite {version}. Nothing here is in the product and nothing is decided. This file is written by `experiments/graph-storage/render.py` from `experiments/graph-storage/results/`; change the script, not the file.\n")
    p("**Question.** How can a user think in graphs while the source of truth stays one SQLite file that is also good to use from SQL? I tried three designs on an agent memory (people, sessions, messages, facts that get superseded, tools, and relationship types a model makes up). The user starts with six tables of their own.\n")
    p("The [graph-first use note](graph-first-use.md) ([#62](https://github.com/humemai/humemdb/issues/62)) weighs the same choice from other systems' documents and code; this note runs it. The [storage prior art note](storage-prior-art.md) ([#430](https://github.com/humemai/humemdb/issues/430)) surveys how other systems store a graph on relational and embedded engines, and lists designs this note does not measure. **The letters differ:** its B (a table per new name) is C here, its C (generic tables only) is B here, and its D (mapped tables and an open graph) is the combination I recommend below.\n")
    p("## The choice\n")
    p(table(["", "A: mapping over your tables ([today's plan](cypher-mapping.md))", "B: generic tables", "C: graph first, typed tables"], [
        ["A label or relationship type the agent invents", "refused until a person adds a table and a mapping entry", "rows in `node`, `node_label`, and `edge`; no schema change", "a new table, made by the compiler"],
        ["What a SQL user reads", "their own tables", "three generic tables and JSON paths", "typed tables, joined through a registry (`_node`, which numbers every node)"],
        ["What the database checks", "your keys and constraints (references only with foreign keys on)", "relationship ends exist, properties are a JSON object", "your tables as in A, relationship ends, flags and lists; no unique names for invented labels"],
        ["What fails first", "the agent cannot say anything new", "no types and no unique name per label; a renamed key gives an empty answer, not an error", "SQLite's naming rules, then the size of the schema"],
    ]))
    p("\nI also measured **C2**, a variant of C: a new label still makes a table, all relationships live in one `_edge` table, and a new type makes a table for its properties only.\n")
    p("### One request, three designs\n")
    p("`Allergen` appeared a moment ago and `ALLERGIC_TO` is new.\n")
    p(block(d["A"]["statements"]["s06"]["cypher"], "cypher"))
    user = section("A", "s02")[0] + section("A", "s06")[0]
    p(f"\n**A.** On the starting tables the SQL does not compile (`{st['a_as_is']['s06']['sqlite']}`). A person writes this first, and declares the two new mapping entries:\n")
    p(block(code(user)))
    p("\nThen it compiles to:\n")
    p(block(code(section("A", "s06")[1])))
    p("\nA SQL user asks who is allergic to what:\n")
    p(block(tasks["allergy"]["A"]["sql"][0]))
    p("\n**B.** No schema change. The statement compiles to:\n")
    p(block(code(section("B", "s06")[1])))
    p("\nThe SQL user:\n")
    p(block(tasks["allergy"]["B"]["sql"][0]))
    p("\n**C.** The compiler changes the schema, then writes (`_kind` and `_edge_type` are its own catalog):\n")
    p(block(code(section("C", "s06")[1])))
    p("\nThe SQL user (`src` and `dst` are registry numbers, not the ids of the tables):\n")
    p(block(tasks["allergy"]["C"]["sql"][0]))

    p("\n## Recommendation (open)\n")
    p("1. Keep **A** as the model for every label and type that a person declared. It is the only design where existing rows stay the truth with no copy, no trigger on the user's tables, and ids a SQL user already knows.")
    p(f"2. A alone is not enough if the agent may invent names: {len(blocked_writes)} of the {len(writes)} writes in this workload needed schema that did not exist.")
    p("3. For invented names I would add **B's generic tables as a second source in the same mapping**, and move a name into a typed table only when a person asks. Model output then never becomes schema, so it never meets SQLite's naming rules or limits. This is design D of the graph-first use note, which I reach here from measurements of its parts. As there, the tables should exist only when someone asks for them.")
    p(f"4. I would **not take C** as written: its schema grows with every invention ({n(objects('C', top))} objects at {n(top)} types), and untyped patterns outgrow one statement. **C2** is the better typed form if readable per-type tables matter more than accepting every name.")
    p("\n**Not built, not measured:** the combination in item 3. Its parts are measured here, the joins between them are not. A relationship in a generic table that points at a row of your table needs a way to name that row (C's registry and its triggers, or a table and key pair on the relationship), so it inherits part of C's cost and the wrong-node mistake below. The graph-first use note asks for a prototype of it before it is built, and this note covers only a part: one of its two ways to join a mapped row (a registry with triggers), under writes from plain SQL. The table and key pair, and a comparison with GraphQLite or LadybugDB, are not done.\n")
    p("**To decide:**\n")
    p("- May a Cypher write create a label, type, or property that the schema does not have? I recommend yes, into generic tables.")
    p("- Is that compatible with \"the graph is a mapping over your tables\" in the [product note](product-note.md)? I recommend yes for invented data only, with the generic tables listed as HumemDB's own.\n")

    p("## What I measured\n")
    rows = [
        [f"Steps (of {count}) that need a person to change the schema first", f"{len(blocked_writes) + len(blocked_reads)} ({len(blocked_writes)} writes, {len(blocked_reads)} reads)", 0, 0, 0],
        ["Results equal to the in-memory graph", f"{matching('A')} of {count} with `confidence REAL`; {matching('A-untyped')} with an untyped column", f"{matching('B')} of {count}", f"{matching('C')} of {count}", f"{matching('C2')} of {count}"],
        [f"Schema statements during the {count} steps", f"{user_ddl} by a person, plus {entries} mapping entries", total("B", "ddl"), f"{total('C', 'ddl')} by the compiler", f"{total('C2', 'ddl')} by the compiler"],
        ["SQL statements that are not schema statements", *[n(total(x, "statements")) for x in DESIGNS]],
        ["Table accesses in the query plans (a join of k tables counts k)", *[n(total(x, "loops")) for x in DESIGNS]],
        ["Rows changed, trigger work included", *[n(total(x, "changed")) for x in DESIGNS]],
        ["Virtual machine steps (16 nodes, so mostly fixed costs)", *[n(total(x, "vm_steps")) for x in DESIGNS]],
        ["SQL user, who is allergic to what: table accesses", *[tasks["allergy"][x]["loops"] for x in DESIGNS]],
        ["SQL user, add a message: statements / VM steps", *[f"{tasks['message'][x]['statements']} / {tasks['message'][x]['vm_steps']}" for x in DESIGNS]],
        [f"Invented names refused (of {len(name_cases)} cases)", "not run: the mapping can rename", *[refused(x) for x in DESIGNS[1:]]],
        [f"At {n(top)} types: schema objects", *[n(objects(x, top)) for x in DESIGNS]],
        [f"At {n(top)} types: schema memory per connection, KB", *[n(round(g[x, top]["schema_memory"] / 1024)) for x in DESIGNS]],
        [f"At {n(top)} types: first query on a new connection, ms (indicative)", *[f"{g[x, top]['first_query_ms']:.2f}" for x in DESIGNS]],
        [f"At {n(top)} types: untyped path `*1..3`, VM steps", *[path_text(x) for x in DESIGNS]],
        [f"At {n(top)} types: delete one node, VM steps", *[n(g[x, top]["delete_node"]["vm_steps"]) for x in DESIGNS]],
    ]
    p(table(["", *DESIGNS], rows))
    p(f"\nThe A columns of the {n(top)} type rows assume that a person already wrote the {n(g['A', top]['ddl'] - d['A']['setup']['ddl'])} schema statements ({labels} labels, one table for every type and label pair).\n")

    p("## Where each design fails\n")
    p("### A: mapping over your tables\n")
    p(f"- The agent cannot add anything. In the {count} steps a person wrote {user_ddl} schema statements and {entries} mapping entries. A type between three label pairs (`MENTIONS`) needed three tables.")
    p("- Declared column types change values. The text `'0.95'` written to the `REAL` column became the number 0.95, and the later numeric filter returned one row too many. A column without a type kept it.")
    p(f"- Plain SQL connections have foreign keys off. Deleting a person then left {breakage['delete']['runs']['A fk=off']['after']['dangling']} relationships pointing nowhere, and Cypher silently stops seeing them.")
    p("- Labels beyond one per table need tables that share a key, which is outside the [version 0 subset](cypher-subset.md) (steps 9 and 10 go beyond it). With foreign keys off, a reused id inherits the old label.")
    p("- A relationship stored as a foreign key column holds one target. Cypher allows a second `SUPERSEDED_BY` from the same fact; this design has to refuse it (by construction, not run).")
    p("- Triggers on the user's tables could close the dangling references, as they do in B. Today's plan adds none, and I added none.")
    p("- Strengths: a SQL user reads and writes the tables they know, and their own ids work as relationship ends.\n")
    p("### B: generic tables\n")
    p(f"- No unique name per label. A second Ada was accepted. While labels live in their own table, SQLite refuses the obvious partial unique index (`{traps['unique_per_label']}`). A trigger or a label column on the node row could do it; I built neither.")
    p("- No types. Plain SQL stored `'yes'` in a flag. A renamed property key made the query return no rows and no error.")
    p(f"- An expression index serves only the same expression: `{traps['same_expression']['expression']}` took {n(traps['same_expression']['vm_steps'])} VM steps on 10,000 nodes, `{traps['json_extract']['expression']}` took {n(traps['json_extract']['vm_steps'])} (a full scan).")
    p(f"- SQL users work harder: current facts took {tasks['facts']['B']['loops']} table accesses against {tasks['facts']['A']['loops']}, and adding a message took {tasks['message']['B']['statements']} statements.")
    p("- `node.id` is not the `id` property. Linking \"person 2 to tool 1\" by number linked the wrong node.")
    p("- Tables that already exist are not in the graph unless they are copied (by construction), which is the main reason it cannot replace A.")
    p("- It needs its triggers: they, not foreign keys, kept plain SQL deletes clean.")
    p(f"- Strengths: all {len(name_cases)} invented names stored, booleans, lists, and mixed value types kept, no schema change, and the same schema memory at {n(top)} types as at {SIZES[0]} (its steps follow the neighbourhood, not the number of names).\n")
    p("### C: graph first, typed tables\n")
    p(f"- SQLite names are not Cypher names. {refused('C')} of {len(name_cases)} cases were refused: types that differ in case, a label that differs in case from a table, a label and a type with one name, `Name` beside `name`, a property called `src` (a column name my design takes for itself), and a label starting with `sqlite_`. Mangled table names or reserved prefixes would fix most, and cost the readable tables that are the point of C.")
    p(f"- One label takes at most {n(col['c_properties'])} properties (`{col['c_error']}`). B stored {n(col['b_properties'])} keys on one node.")
    p("- Model output becomes schema, including new columns on the user's own tables (`last_seen` and `pronouns` on `person`). Every name has to be quoted correctly in table definitions and trigger bodies; one hostile name was tested and stayed a name.")
    p("- One `DROP TABLE` of a relationship type from plain SQL broke every later node delete and column rename, because a trigger still names the table.")
    p(f"- Cost grows with names: a node delete runs one trigger per type ({n(g['C', top]['delete_node']['vm_steps'])} VM steps and {n(round(g['C', top]['delete_node']['memory'] / 1024))} KB for the prepared statement at {n(top)} types, against {n(g['B', top]['delete_node']['vm_steps'])} steps in B).")
    p(f"- An untyped pattern is a `UNION ALL` over every type. At {n(top)} types one hop needs {g['C', top]['untyped_hop_split']['statements']} statements, and the untyped path needs a loop in the host program.")
    p("- A second label lives in `_label`, not in a table: a SQL user finds no `Agent` table, and which tables a label query reads depends on the data.")
    p("- Triggers go on the user's tables. The identity of a node is a registry number, and using a table's own id as a relationship end silently linked the wrong node.")
    p(f"- Trigger details matter: with the obvious registry trigger, `INSERT OR REPLACE` of a person lost {naive_lost} relationships. The version used here keeps them, but a replace that gives a new id still disconnects the person.")
    p("- Strengths: one typed table per label and type, `CHECK` constraints on flags and lists, and a failed statement rolls its schema changes back (tested).\n")
    p("### C2: typed tables over one relationship table\n")
    p("- Same naming limits and registry as C. The schema still grows with every name.")
    p("- A SQL user needs two inserts for one relationship with properties, and one more join to read it.")
    p("- `DROP TABLE` of a type silently drops its properties; the relationships stay.")
    p("- A plain SQL delete leaves property rows behind (by construction, not counted). Relationship ids are never reused, so they stay invisible.")
    p("- Strength: untyped patterns and paths are the same single statements as in B.\n")
    fkc, fkc2 = fk["C with foreign keys"]["delete_node"], fk["C2 with foreign keys"]["delete_node"]
    p(f"**A design change the growth test forced.** My first C and C2 declared a foreign key on each per-type table. SQLite then visits every such table when a node goes: at {n(top)} types one delete took {n(fkc['vm_steps'])} VM steps in C and {n(fkc2['vm_steps'])} in C2. Without those declarations it takes {n(g['C', top]['delete_node']['vm_steps'])} and {n(g['C2', top]['delete_node']['vm_steps'])}, with triggers (C) or the compiler (C2) doing the cleanup. The price is that SQL tools no longer see the references.\n")

    p("## One rule for every design\n")
    numeric = traps["numeric_filter"]
    p(f"After `confidence` held `0.9`, `'certain'`, and `'0.95'`, the plain filter `confidence > 0.5` returned facts {numeric['B']['ids']} in all four designs, where Cypher returns {traps['expected']}: SQLite orders every text above every number. A compiler has to add a type test (`typeof` or `json_type`), and a SQL user has to know to.\n")

    p("## The twenty steps\n")
    p("An agent memory: people, sessions, messages, facts that get superseded, tools, and relationship types a model makes up. The steps run in order. Cells are SQL statements / schema statements / table accesses / VM steps. For A, `+n` is what a person wrote first.\n")
    rows = []
    for k in keys:
        s = d["A"]["statements"][k]
        row = [f"{k[1:].lstrip('0')}. {s['title']}"]
        for x in DESIGNS:
            m = d[x]["statements"][k]
            text = f"{m['statements']} / {m['ddl']} / {m['loops']} / {n(m['vm_steps'])}"
            if m["user"]["ddl"]:
                text += f" (+{m['user']['ddl']})"
            if m["problems"]:
                text += " differs"
            row.append(text)
        rows.append(row)
    p(table(["step", *DESIGNS], rows))
    p("\nA differs from step 16 on only because of the converted value. The Cypher and the exact SQL of every step are in `experiments/graph-storage/results/compiled-*.sql`, and the schema each design ends with is in `results/schema-*.sql`.\n")
    p("<details><summary>The Cypher of the twenty steps</summary>\n")
    p(block("\n\n".join(f"// {k[1:].lstrip('0')}. {d['A']['statements'][k]['title']}\n{d['A']['statements'][k]['cypher']}" for k in keys), "cypher"))
    p("\n</details>\n")

    p("## What a SQL user sees and writes\n")
    p(table(["after the 20 steps", *DESIGNS], [
        [kind + ("es" if kind == "index" else "s"), *[d[x]["objects"][kind] for x in DESIGNS]]
        for kind in ("table", "index", "trigger")]))
    names = {"facts": "current facts about Ada", "allergy": "who is allergic to what", "message": "add a message by Bo", "add_allergy": "add an allergy for Bo"}
    p("\nStatements / table accesses / VM steps. Every result matched the reference graph.\n")
    p(table(["task", *DESIGNS], [[names[t], *[f"{r[x]['statements']} / {r[x]['loops']} / {r[x]['vm_steps']}" for x in DESIGNS]] for t, r in tasks.items()]))
    for t, title in names.items():
        p(f"\n<details><summary>SQL: {title}</summary>\n")
        for x in DESIGNS:
            p(f"{x}:\n")
            p(block(";\n".join(tasks[t][x]["sql"]) + ";"))
        p("\n</details>")

    p("\n## SQL writes against the graph's assumptions\n")
    p("Plain SQL on a connection with foreign keys off, which is SQLite's default. Where turning them on changes the result, the cell says so. Each case starts from the state after step 12. \"Nowhere\" means a relationship whose end no longer exists.\n")
    rows = []
    for key, case in breakage.items():
        row = [case["title"]]
        for x in DESIGNS:
            if f"{x} fk=off" not in case["runs"]:
                row.append("no such operation")
                continue
            off = verdict(key, case["runs"][f"{x} fk=off"])
            on = verdict(key, case["runs"][f"{x} fk=on"])
            row.append(off if on == off else f"{off}; foreign keys on: {on.replace('*', '')}")
        rows.append(row)
    p(table(["plain SQL does", *DESIGNS], rows))

    p("\n## Names a model invents\n")
    p("A is left out: its table and column names are the user's choice, and the mapping declares the Cypher name.\n")
    p(table(["the agent writes", "B", "C", "C2"], [
        [c["title"].replace('x\'"; DROP TABLE person; --', "`x'\"; DROP TABLE person; --`"), *["stored" if c["runs"][x] == "accepted" else "refused" for x in ("B", "C", "C2")]]
        for c in naming["cases"].values()]))

    p("\n## Schema growth\n")
    p(f"The size of the data stays the same ({n(grow['nodes'])} nodes, {n(grow['relationships'])} relationships) and the number of names changes: T relationship types and T / 2 labels, each type between three label pairs. The wiring changes with T, so compare designs within one column. VM steps and memory repeat exactly. **Times are indicative only** (a laptop doing other work).\n")

    def grid(title, value):
        p(f"\n**{title}**\n")
        p(table(["design", *[f"T = {s:,}" for s in SIZES]], [[x, *[value(x, g[x, s]) for s in SIZES]] for x in DESIGNS]))

    grid("Schema statements needed for the names (A: written by a person)", lambda x, r: n(r["ddl"] - d[x]["setup"]["ddl"]))
    grid("Schema objects (tables, indexes, triggers)", lambda x, r: n(objects(x, r["types"])))
    grid("Schema memory per connection, KB", lambda x, r: n(round(r["schema_memory"] / 1024)))
    grid("First query on a new connection, ms (indicative)", lambda x, r: f"{r['first_query_ms']:.2f}")
    grid("One more relationship type: schema statements, ms (indicative)", lambda x, r: f"{r['new_type']['ddl']}, {r['new_type']['ms']:.1f}")
    grid("One hop of one type, VM steps", lambda x, r: cell(r["typed_hop"]))
    grid("One hop of any type, as one statement", lambda x, r: cell(r["untyped_hop"]))
    grid("One hop of any type, split at 500 terms", lambda x, r: cell(r["untyped_hop_split"]))
    grid("Any-type path `*1..3`, one statement with a union of all types (B and C2: their one table)", lambda x, r: cell(r["untyped_path"]))
    grid("The same path, one recursive branch per table", lambda x, r: cell(r["untyped_path_per_table"]) if "untyped_path_per_table" in r else "as above")
    grid("The same path, recursion in the host program", lambda x, r: cell(r["untyped_path_host"]) if "untyped_path_host" in r else "not needed")
    grid("Delete one node with its relationships, VM steps", lambda x, r: cell(r["delete_node"]))
    p("\nEvery form that ran returned the same answer at each size. A is cheap on one hop because the mapping says which tables touch a label, so it reads only those. C could keep such a record per type; I did not build that, and plain SQL writes would have to keep it true. The union form of the path in C copies every relationship before it recurses (its query plan says `MATERIALIZE e`), so its cost follows the size of the data and not the neighbourhood. A's union form costs about as many steps.\n")

    p("## Method and limits\n")
    p("- The reference is a small graph model in plain Python (`common.py`, `statements.py`) with the meaning of each step written by hand. After every step the whole graph read back from the database is compared with it, with value types (true is not 1, the text `'0.95'` is not 0.95). Reads are compared as rows.")
    p("- All SQL is hand-written and parameterized per design. A compiler could do better or worse. Every design got the guards I would ship with it (B: four triggers; C and C2: registry and check triggers), so the SQL tests judge the design and not a missing trigger. A has only the constraints of the user's tables.")
    p("- Counted: SQL statements and schema statements sent (not transaction control, and not the compiler's reads of the catalog), `SCAN` and `SEARCH` lines of `EXPLAIN QUERY PLAN`, VM steps from `sqlite3_stmt_status`, trigger programs included. C and C2 read their catalog more often than A and B; only the lookup that depends on data (which tables hold a second label) is counted.")
    p("- A `MERGE` here is a read followed by a write inside one write transaction. That is enough with SQLite's single writer; it is not a uniqueness guarantee against plain SQL.")
    p("- Not measured: concurrent readers during schema changes, `ANALYZE`, statement caches, other SQLite versions, larger neighbourhoods, a Cypher parser or compiler, and the combination recommended above.\n")
    p("## Run it\n")
    p(block("""cd docs/research/experiments/graph-storage
W=(--with 'apsw==3.54.1.0')
uv run --no-project $W python run.py
uv run --no-project $W python sqlside.py
uv run --no-project $W python growth.py /path/to/a/scratch/directory
uv run --no-project python render.py""", "bash"))
    return "\n".join(out).rstrip() + "\n"


def main():
    text = note()
    assert "—" not in text and "–" not in text
    if "--check" in sys.argv:
        sys.exit(0 if NOTE.read_text() == text else "graph-storage-designs.md differs from the results")
    NOTE.write_text(text)
    print(f"wrote {NOTE} ({len(text.splitlines())} lines)")


if __name__ == "__main__":
    main()

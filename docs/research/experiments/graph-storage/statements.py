"""The workload: an agent memory, the Cypher an agent sends, and what each statement means.

The meaning is hand-written Python on the in-memory graph in common.py. It is the reference that
every design is compared with. Statements run in order and build on each other.
"""

from common import Graph


def seed():
    g = Graph()
    ada = g.node(["Person"], id=1, name="Ada", city="Utrecht")
    bo = g.node(["Person"], id=2, name="Bo", city="Delft")
    s1 = g.node(["Session"], id=1, title="trip planning", started_at="2026-11-01")
    s2 = g.node(["Session"], id=2, title="health", started_at="2026-11-20")
    messages = {}
    for key, seq, text, session, author in [
        (1, 1, "I live in Utrecht", s1, ada),
        (2, 2, "Book a train", s1, ada),
        (3, 1, "Hi", s2, bo),
    ]:
        messages[key] = m = g.node(["Message"], id=key, seq=seq, text=text)
        g.rel("IN_SESSION", m, session)
        g.rel("AUTHOR", m, author)
    calendar = g.node(["Tool"], id=1, name="calendar", version="1")
    g.node(["Tool"], id=2, name="search", version="3")
    f1 = g.node(["Fact"], id=1, predicate="lives_in", object="Utrecht")
    f2 = g.node(["Fact"], id=2, predicate="likes", object="trains")
    f4 = g.node(["Fact"], id=4, predicate="lives_in", object="Leiden")
    for fact in (f1, f2, f4):
        g.rel("ABOUT", fact, ada)
    g.rel("SOURCE", f1, messages[1])
    g.rel("SOURCE", f2, messages[2])
    g.rel("SUPERSEDED_BY", f4, f1)
    g.rel("USED", messages[2], calendar, ok=True)
    return g


def first(props, *keys):
    return next((props[k] for k in keys if k in props), None)


def one(g, label, **props):
    (found,) = g.match(label, **props)
    return found


def s01(g):
    found = g.match("Person", name="Ada")
    for node in found:
        g.assign(g.nodes[node][1], last_seen="2026-11-30")
    if not found:
        g.node(["Person"], name="Ada", id=9)


def s02(g):
    if not g.match("Allergen", name="peanut"):
        g.node(["Allergen"], name="peanut")


def s03(g):
    session, ada = one(g, "Session", id=2), one(g, "Person", name="Ada")
    m = g.node(["Message"], id=10, seq=2, text="I moved to Delft and I am allergic to peanuts")
    g.rel("IN_SESSION", m, session)
    g.rel("AUTHOR", m, ada)


def s04(g):
    m, ada = one(g, "Message", id=10), one(g, "Person", name="Ada")
    f = g.node(["Fact"], id=3, predicate="lives_in", object="Delft", confidence=0.9)
    g.rel("ABOUT", f, ada)
    g.rel("SOURCE", f, m)


def s05(g):
    new = one(g, "Fact", id=3)
    ada = one(g, "Person", name="Ada")
    olds = [
        old
        for old in g.match("Fact", predicate="lives_in")
        if old != new
        and any(e[2] == ada for _, e in g.out(old, "ABOUT"))
        and not g.out(old, "SUPERSEDED_BY")
    ]
    for old in olds:
        g.rel("SUPERSEDED_BY", old, new)
        g.assign(g.nodes[old][1], valid_to="2026-11-30")


def s06(g):
    g.rel(
        "ALLERGIC_TO",
        one(g, "Person", name="Ada"),
        one(g, "Allergen", name="peanut"),
        severity="high",
        confirmed=True,
        tags=["food", "epipen"],
    )


def s07(g):
    m = one(g, "Message", id=10)
    g.rel("MENTIONS", m, one(g, "Person", name="Ada"))
    g.rel("MENTIONS", m, one(g, "Allergen", name="peanut"), span="peanuts")
    g.rel("MENTIONS", m, one(g, "Tool", name="calendar"))


def s08(g):
    ada, tool = one(g, "Person", name="Ada"), one(g, "Tool", name="calendar")
    found = [i for i, e in g.out(ada, "PREFERS") if e[2] == tool]
    for edge in found:
        g.edges[edge][3]["times"] += 1
    if not found:
        g.rel("PREFERS", ada, tool, times=1)


def s09(g):
    g.node(["Person", "Agent"], id=3, name="Botty")
    g.nodes[one(g, "Person", name="Ada")][0].add("Customer")


def s10(g):
    both = [
        (g.nodes[n][1]["name"], sorted(g.nodes[n][0]))
        for n in g.match("Person")
        if "Customer" in g.nodes[n][0]
    ]
    agents = [(g.nodes[n][1]["name"],) for n in g.match("Agent")]
    return [both, agents]


def s11(g):
    ada = g.nodes[one(g, "Person", name="Ada")][1]
    g.assign(ada, city="Delft", pronouns="she", last_seen=None)


def s12(g):
    ada = one(g, "Person", name="Ada")
    rows = []
    for _, (_, source, _, _) in g.into(ada, "ABOUT"):
        if "Fact" in g.nodes[source][0] and not g.out(source, "SUPERSEDED_BY"):
            rows.append((g.nodes[source][1]["predicate"], g.nodes[source][1]["object"]))
    return [sorted(rows)]


def s13(g):
    ada = one(g, "Person", name="Ada")
    return [
        [
            (g.edges[e][0], sorted(g.nodes[x][0]), first(g.nodes[x][1], "name", "object", "text"))
            for e, x in g.around(ada)
        ]
    ]


def s14(g):
    start = one(g, "Fact", id=4)

    def step(node):
        return [(i, e[2]) for i, e in g.out(node, "SUPERSEDED_BY")]

    return [[(g.nodes[n][1]["id"], g.nodes[n][1]["object"]) for n in g.trails(start, 1, 5, step)]]


def s15(g):
    start = one(g, "Allergen", name="peanut")
    ends = g.trails(start, 1, 3, lambda n: list(g.around(n)))
    seen = {}
    for n in set(ends):
        labels, props = g.nodes[n]
        row = (sorted(labels), first(props, "name", "object", "text", "title"))
        seen[repr(row)] = row
    return [list(seen.values())]


def s16(g):
    g.nodes[one(g, "Fact", id=1)][1]["confidence"] = "certain"
    g.nodes[one(g, "Fact", id=2)][1]["confidence"] = "0.95"


def s17(g):
    return [
        [
            (g.nodes[n][1]["id"],)
            for n in g.match("Fact")
            if isinstance(g.nodes[n][1].get("confidence"), (int, float))
            and g.nodes[n][1]["confidence"] > 0.5
        ]
    ]


def s18(g):
    ada, peanut = one(g, "Person", name="Ada"), one(g, "Allergen", name="peanut")
    for edge, e in g.out(ada, "ALLERGIC_TO"):
        if e[2] == peanut:
            del g.edges[edge]


def s19(g):
    g.detach_delete(one(g, "Message", id=10))


def s20(g):
    g.delete(one(g, "Person", name="Ada"))


# id, title, Cypher, what the statement needs from a schema, meaning, options
def S(key, title, cypher, meaning, needs=(), times=1, ordered=False, error=False):
    return dict(
        key=key, title=title, cypher=cypher, meaning=meaning, needs=list(needs),
        times=times, ordered=ordered, error=error,
    )


STATEMENTS = [
    S("s01", "MERGE a node that exists, set a new property",
      "MERGE (p:Person {name: 'Ada'}) ON CREATE SET p.id = 9 ON MATCH SET p.last_seen = '2026-11-30'",
      s01, needs=[("property", "Person.last_seen")]),
    S("s02", "MERGE a node with a new label",
      "MERGE (a:Allergen {name: 'peanut'})", s02, needs=[("label", "Allergen")]),
    S("s03", "CREATE a node and two relationships",
      "MATCH (s:Session {id: 2}), (p:Person {name: 'Ada'})\n"
      "CREATE (m:Message {id: 10, seq: 2, text: 'I moved to Delft and I am allergic to peanuts'}),\n"
      "       (m)-[:IN_SESSION]->(s), (m)-[:AUTHOR]->(p)", s03),
    S("s04", "CREATE a node with a new property",
      "MATCH (m:Message {id: 10}), (p:Person {name: 'Ada'})\n"
      "CREATE (f:Fact {id: 3, predicate: 'lives_in', object: 'Delft', confidence: 0.9}),\n"
      "       (f)-[:ABOUT]->(p), (f)-[:SOURCE]->(m)", s04, needs=[("property", "Fact.confidence")]),
    S("s05", "Supersede a fact",
      "MATCH (old:Fact {predicate: 'lives_in'})-[:ABOUT]->(:Person {name: 'Ada'}), (new:Fact {id: 3})\n"
      "WHERE old.id <> 3 AND NOT (old)-[:SUPERSEDED_BY]->()\n"
      "CREATE (old)-[:SUPERSEDED_BY]->(new) SET old.valid_to = '2026-11-30'",
      s05, needs=[("property", "Fact.valid_to")]),
    S("s06", "A relationship type the model invented, with a boolean and a list",
      "MATCH (p:Person {name: 'Ada'}), (a:Allergen {name: 'peanut'})\n"
      "CREATE (p)-[:ALLERGIC_TO {severity: 'high', confirmed: true, tags: ['food', 'epipen']}]->(a)",
      s06, needs=[("label", "Allergen"), ("type", "ALLERGIC_TO (Person to Allergen)")]),
    S("s07", "One relationship type between three label pairs",
      "MATCH (m:Message {id: 10}), (p:Person {name: 'Ada'}),\n"
      "      (a:Allergen {name: 'peanut'}), (t:Tool {name: 'calendar'})\n"
      "CREATE (m)-[:MENTIONS]->(p), (m)-[:MENTIONS {span: 'peanuts'}]->(a), (m)-[:MENTIONS]->(t)",
      s07, needs=[("label", "Allergen"), ("type", "MENTIONS (Message to Person, Allergen, Tool)")]),
    S("s08", "MERGE a relationship (run twice)",
      "MATCH (p:Person {name: 'Ada'}), (t:Tool {name: 'calendar'})\n"
      "MERGE (p)-[r:PREFERS]->(t) ON CREATE SET r.times = 1 ON MATCH SET r.times = r.times + 1",
      s08, times=2, needs=[("type", "PREFERS (Person to Tool)")]),
    S("s09", "Two labels: create a node with both, add one to another node",
      "CREATE (:Person:Agent {id: 3, name: 'Botty'});\n"
      "MATCH (p:Person {name: 'Ada'}) SET p:Customer",
      s09, needs=[("label", "Agent"), ("label", "Customer"), ("several labels", "on one node")]),
    S("s10", "Read by label",
      "MATCH (x:Person:Customer) RETURN x.name, labels(x);\n"
      "MATCH (x:Agent) RETURN x.name",
      s10, needs=[("label", "Agent"), ("label", "Customer"), ("several labels", "on one node")]),
    S("s11", "SET += a map that holds a null",
      "MATCH (p:Person {name: 'Ada'}) SET p += {city: 'Delft', pronouns: 'she', last_seen: null}",
      s11, needs=[("property", "Person.pronouns"), ("property", "Person.last_seen")]),
    S("s12", "Current facts (a pattern predicate)",
      "MATCH (:Person {name: 'Ada'})<-[:ABOUT]-(f:Fact) WHERE NOT (f)-[:SUPERSEDED_BY]->()\n"
      "RETURN f.predicate, f.object ORDER BY f.predicate, f.object", s12, ordered=True),
    S("s13", "Untyped pattern, both directions",
      "MATCH (:Person {name: 'Ada'})-[r]-(x)\n"
      "RETURN type(r), labels(x), coalesce(x.name, x.object, x.text)", s13),
    S("s14", "Variable length, one type",
      "MATCH (:Fact {id: 4})-[:SUPERSEDED_BY*1..5]->(g) RETURN g.id, g.object", s14),
    S("s15", "Variable length, untyped",
      "MATCH (:Allergen {name: 'peanut'})-[*1..3]-(x)\n"
      "RETURN DISTINCT labels(x), coalesce(x.name, x.object, x.text, x.title)",
      s15, needs=[("label", "Allergen")]),
    S("s16", "The same property, now with text",
      "MATCH (a:Fact {id: 1}), (b:Fact {id: 2}) SET a.confidence = 'certain', b.confidence = '0.95'",
      s16, needs=[("property", "Fact.confidence")]),
    S("s17", "A numeric filter over that property",
      "MATCH (f:Fact) WHERE f.confidence > 0.5 RETURN f.id",
      s17, needs=[("property", "Fact.confidence")]),
    S("s18", "DELETE a relationship",
      "MATCH (:Person {name: 'Ada'})-[r:ALLERGIC_TO]->(:Allergen {name: 'peanut'}) DELETE r",
      s18, needs=[("label", "Allergen"), ("type", "ALLERGIC_TO (Person to Allergen)")]),
    S("s19", "DETACH DELETE a node",
      "MATCH (m:Message {id: 10}) DETACH DELETE m", s19),
    S("s20", "DELETE a connected node (Cypher requires an error)",
      "MATCH (p:Person {name: 'Ada'}) DELETE p", s20, error=True),
]

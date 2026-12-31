import datetime
import gc
import sys
import uuid
import warnings
from types import MappingProxyType

import pytest

import humemdb


@pytest.fixture
def people(mem):
    mem.executescript(
        """
        CREATE TABLE person(id INTEGER PRIMARY KEY, name TEXT, age INTEGER, active BOOLEAN);
        INSERT INTO person VALUES (1, 'Ada', 36, 1), (2, 'Bob', 41, 0);
        """
    )
    return mem


def test_records_answer_the_five_accessors(people):
    result = people.cypher(
        "MATCH (p:person) WHERE p.age > $min RETURN p.name AS name, p.age AS age ORDER BY name",
        {"min": 30},
    )
    assert result.keys() == ["name", "age"] and len(result) == 2
    first, second = result
    assert first["name"] == "Ada" and first[1] == 36 and first[-1] == 36
    assert first.get("name") == "Ada" and first.get("nope") is None and first.get("nope", 7) == 7
    assert first.data() == {"name": "Ada", "age": 36}
    assert dict(second) == {"name": "Bob", "age": 41}
    assert list(first) == ["Ada", 36] and first.values() == ["Ada", 36]
    assert first.items() == [("name", "Ada"), ("age", 36)]
    assert result.data() == [{"name": "Ada", "age": 36}, {"name": "Bob", "age": 41}]
    assert [r["name"] for r in result.records] == ["Ada", "Bob"]
    assert repr(first) == "<Record name='Ada' age=36>"
    with pytest.raises(KeyError):
        first["nope"]
    with pytest.raises(IndexError):
        first[2]


def test_single(people):
    one = people.cypher("MATCH (p:person) WHERE p.id = $id RETURN p.name AS name", id=1)
    assert one.single()["name"] == "Ada" and one.single(strict=True)["name"] == "Ada"
    none = people.cypher("MATCH (p:person) WHERE p.id = 9 RETURN p.name AS name")
    assert none.single() is None
    with pytest.raises(humemdb.ProgrammingError, match="exactly one"):
        none.single(strict=True)
    many = people.cypher("MATCH (p:person) RETURN p.name AS name ORDER BY name")
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        assert many.single()["name"] == "Ada"
    assert "got 2" in str(caught[0].message)


def test_values_come_from_the_compiled_program(people):
    record = people.cypher(
        "MATCH (p:person) WHERE p.id = 1 RETURN p.active AS active, [p.age, 1] AS l, {name: p.name} AS m, p AS node"
    ).single()
    assert record["active"] is True
    assert record["l"] == [36, 1]
    assert record["m"] == {"name": "Ada"}
    node = record["node"]
    assert node["name"] == "Ada" and node["_labels"] == ["person"]


def test_errors_and_notices(people):
    with pytest.raises(humemdb.ProgrammingError):
        people.cypher("MATCH (p:person RETURN p")
    with pytest.raises(humemdb.ProgrammingError) as missing:
        people.cypher("MATCH (p:person) WHERE p.id = $id RETURN p")
    assert missing.value.neo4j_code == "Neo.ClientError.Statement.ParameterMissing"
    assert missing.value.code == "parameter"
    with pytest.raises(humemdb.NotSupportedError, match="read.temporal"):
        people.cypher("RETURN time() AS t")
    result = people.cypher("MATCH (x:Nope) RETURN x")
    assert len(result) == 0 and "Nope" in result.notices[0]


EVENTS = """
CREATE PROPERTY GRAPH g VERTEX TABLES (
    event LABEL Event PROPERTIES (name, CAST(day AS DATE) AS day, CAST(at AS TIMESTAMP WITH TIME ZONE) AS at)
)
"""


@pytest.fixture
def events():
    conn = humemdb.connect(":memory:")
    conn.executescript(
        """
        CREATE TABLE event(id INTEGER PRIMARY KEY, name TEXT, day TEXT, at TEXT);
        INSERT INTO event VALUES (1, 'launch', '2026-01-01', '2026-01-01T09:30:00+00:00'),
                                 (2, 'review', '2026-02-01', '2026-02-01T09:00:00+00:00');
        """
    )
    conn.execute(EVENTS)
    # the indexes that comparing the two columns asks for
    run_the_named_sql(conn, "MATCH (e:Event) WHERE e.day = e.day AND e.at = e.at RETURN e.id")
    yield conn
    conn.close()


def run_the_named_sql(conn, query, parameters=None):
    """The result of a statement, after running the SQL that each of its refusals names."""
    ran = []
    for _ in range(8):
        try:
            return conn.cypher(query, parameters or {}), ran
        except humemdb.NotSupportedError as e:
            assert "read.temporal" in str(e) and "run: " in str(e), str(e)
            sql = str(e).split("run: ", 1)[1]
            assert sql not in ran, f"the SQL did not help: {sql}"
            ran.append(sql)
            conn.executescript(sql)
    raise AssertionError(f"still refused after {ran}")


def test_dates_are_stdlib_dates(events):
    day = datetime.date(2026, 1, 1)
    at = datetime.datetime(2026, 1, 1, 9, 30, tzinfo=datetime.timezone.utc)
    r = events.cypher("MATCH (e:Event) WHERE e.day = $day RETURN e.day AS day, e.at AS at", day=day).single()
    assert (r["day"], r["at"]) == (day, at)
    assert type(r["day"]) is datetime.date and type(r["at"]) is datetime.datetime
    # inside a map the {"$date": ...} tags are unwrapped
    p = events.cypher("MATCH (e:Event) WHERE e.name = 'launch' RETURN properties(e) AS p").single()["p"]
    assert p == {"name": "launch", "day": day, "at": at}
    m = events.cypher("MATCH (e:Event) WHERE e.name = 'review' RETURN e {.day, .at} AS m").single()["m"]
    plus_one = datetime.timezone(datetime.timedelta(hours=1))
    assert m == {"day": datetime.date(2026, 2, 1), "at": datetime.datetime(2026, 2, 1, 10, tzinfo=plus_one)}
    days = events.cypher("MATCH (e:Event) RETURN collect(e.day) AS days").single()["days"]
    assert sorted(days) == [day, datetime.date(2026, 2, 1)]


def test_dates_and_datetimes_are_temporal_parameters(events):
    names = "MATCH (e:Event) WHERE e.{} {} $t RETURN e.name AS n ORDER BY n"
    day = datetime.date(2026, 1, 1)
    assert events.cypher(names.format("day", ">"), t=day).data() == [{"n": "review"}]
    assert events.cypher("MATCH (e:Event) WHERE e.day IN $days RETURN e.name AS n", days=[day]).data() == [
        {"n": "launch"}
    ]
    at = datetime.datetime(2026, 1, 15, tzinfo=datetime.timezone.utc)
    assert events.cypher(names.format("at", "<"), t=at).data() == [{"n": "launch"}]
    # a string stays a string: equal to no date, and not ordered against one
    assert events.cypher(names.format("day", "="), t="2026-01-01").data() == []
    with pytest.raises(humemdb.NotSupportedError, match="date or datetime parameter"):
        events.cypher(names.format("day", "<"), t="2026-01-15")
    # the same statement with a date again, from the cache of its types
    assert events.cypher(names.format("day", "="), t=day).data() == [{"n": "launch"}]
    r = events.cypher("RETURN $d AS d, $t AS t, $n AS n", d=day, t=at, n=at.replace(tzinfo=None))
    assert r.single().data() == {"d": day, "t": at, "n": at.replace(tzinfo=None)}


def test_a_datetime_finer_than_a_microsecond_is_refused(events):
    class Fine(datetime.datetime):
        def isoformat(self, *args, **kwargs):
            return "2026-01-01T00:00:00.000000001"

    with pytest.raises(humemdb.Error, match="microsecond"):
        events.cypher("RETURN $t AS t", t=Fine(2026, 1, 1))


# neither table declares a foreign key, so nothing of this graph can be inferred
GRAPH = """
CREATE PROPERTY GRAPH g
VERTEX TABLES (
    person LABEL Person PROPERTIES (id, name, city),
    town LABEL City PROPERTIES (id, name)
)
EDGE TABLES (
    knows KEY (src, dst)
        SOURCE KEY (src) REFERENCES person (id) DESTINATION KEY (dst) REFERENCES person (id)
        LABEL KNOWS PROPERTIES (since),
    -- a foreign key of a node table: from the person to the city
    person AS lives_in
        SOURCE KEY (id) REFERENCES person (id) DESTINATION KEY (city) REFERENCES town (id)
        LABEL LIVES_IN NO PROPERTIES,
    -- an end that references a column other than the key
    visit KEY (who, place)
        SOURCE KEY (who) REFERENCES person (id) DESTINATION KEY (place) REFERENCES town (name)
        LABEL VISITED NO PROPERTIES
)
"""


@pytest.fixture
def graph():
    conn = humemdb.connect(":memory:")
    conn.executescript(
        """
        CREATE TABLE town(id TEXT PRIMARY KEY, name TEXT UNIQUE);
        CREATE TABLE person(id TEXT PRIMARY KEY, name TEXT, city TEXT);
        CREATE TABLE knows(src TEXT, dst TEXT, since INTEGER);
        CREATE TABLE visit(who TEXT, place TEXT);
        INSERT INTO town VALUES ('c1', 'Delft'), ('c2', 'Leiden');
        INSERT INTO person VALUES ('p1', 'Ada', 'c1'), ('p2', 'Bob', 'c2'), ('p3', 'Cyn', NULL);
        INSERT INTO knows VALUES ('p1', 'p2', 2020), ('p2', 'p3', 2024), ('p3', 'p3', 2025);
        INSERT INTO visit VALUES ('p1', 'Leiden');
        """
    )
    conn.execute(GRAPH)
    yield conn
    conn.close()


@pytest.mark.parametrize(
    "query, rows",
    [
        (
            "MATCH (a:Person)-[k:KNOWS]->(b) RETURN a.name, k.since, b.name",
            [["Ada", 2020, "Bob"], ["Bob", 2024, "Cyn"], ["Cyn", 2025, "Cyn"]],
        ),
        ("MATCH (:Person {name: 'Bob'})<-[:KNOWS]-(a) RETURN a.name", [["Ada"]]),
        # undirected: both directions, and the relationship from Cyn to Cyn once
        ("MATCH (:Person {name: 'Cyn'})-[k:KNOWS]-(x) RETURN x.name, k.since", [["Bob", 2024], ["Cyn", 2025]]),
        ("MATCH (:Person {name: 'Ada'})-[:KNOWS*1..2]->(x) RETURN x.name", [["Bob"], ["Cyn"]]),
        ("MATCH (p:Person)-[:LIVES_IN]->(c:City) RETURN p.name, c.name", [["Ada", "Delft"], ["Bob", "Leiden"]]),
        ("MATCH (:City {name: 'Leiden'})<-[:LIVES_IN]-(p) RETURN p.name", [["Bob"]]),
        ("MATCH (p)-[:VISITED]->(c:City) RETURN p.name, c.id", [["Ada", "c2"]]),
        (
            "MATCH (a:Person)-[:KNOWS]->(b)-[:LIVES_IN]->(c) WHERE a.name = 'Ada' RETURN b.name, c.name",
            [["Bob", "Leiden"]],
        ),
        (
            "MATCH (p:Person) OPTIONAL MATCH (p)-[r]->(c:City) RETURN p.name, type(r), c.name",
            [
                ["Ada", "LIVES_IN", "Delft"],
                ["Ada", "VISITED", "Leiden"],
                ["Bob", "LIVES_IN", "Leiden"],
                ["Cyn", None, None],
            ],
        ),
    ],
)
def test_property_graph_relationships_match(graph, query, rows):
    result = graph.cypher(query)
    assert result.notices == []
    assert sorted((list(r.values()) for r in result), key=repr) == sorted(rows, key=repr)


def test_a_property_graph_is_stored_in_the_file(tmp_path):
    path = tmp_path / "graph.db"
    first = humemdb.connect(path)
    first.executescript(
        """
        CREATE TABLE town(id TEXT PRIMARY KEY, name TEXT UNIQUE);
        CREATE TABLE person(id TEXT PRIMARY KEY, name TEXT, city TEXT);
        INSERT INTO town VALUES ('c1', 'Delft');
        INSERT INTO person VALUES ('p1', 'Ada', 'c1');
        """
    )
    first.execute("CREATE PROPERTY GRAPH g VERTEX TABLES (person LABEL Human, town LABEL City)")
    first.close()
    # a later connection, and a read back that runs again
    second = humemdb.connect(path)
    assert second.cypher("MATCH (h:Human) RETURN h.name AS n").data() == [{"n": "Ada"}]
    text = second.property_graph()
    assert text.startswith("CREATE PROPERTY GRAPH g") and "LABEL Human" in text
    second.execute("DROP PROPERTY GRAPH g")
    assert second.cypher("MATCH (h:person) RETURN h.name AS n").data() == [{"n": "Ada"}]
    second.execute(text)
    assert second.property_graph() == text
    second.close()


def test_a_property_graph_in_a_script_and_in_a_block():
    conn = humemdb.connect(":memory:")
    conn.executescript(
        """
        CREATE TABLE person(id INTEGER PRIMARY KEY, name TEXT);
        INSERT INTO person VALUES (1, 'Ada');
        CREATE PROPERTY GRAPH g VERTEX TABLES (person LABEL Human);
        """
    )
    assert conn.cypher("MATCH (h:Human) RETURN h.name AS n").data() == [{"n": "Ada"}]
    with pytest.raises(RuntimeError):
        with conn:
            conn.execute("DROP PROPERTY GRAPH g")
            raise RuntimeError("undo")
    assert conn.cypher("MATCH (h:Human) RETURN h.name AS n").data() == [{"n": "Ada"}]
    conn.close()


@pytest.mark.parametrize(
    "statement, says",
    [
        ("CREATE PROPERTY GRAPH g VERTEX TABLES (nobody)", "the table nobody does not exist"),
        ("CREATE PROPERTY GRAPH g VERTEX TABLES (person PROPERTIES (nope))", "has no column nope"),
        ("CREATE PROPERTY GRAPH g VERTEX TABLES (log)", "add KEY"),
        ("CREATE PROPERTY GRAPH g VERTEX TABLES (person) EDGE TABLES (knows)", "needs `SOURCE` and `DESTINATION`"),
        (
            "CREATE PROPERTY GRAPH g VERTEX TABLES (person) EDGE TABLES (knows KEY (src, dst) "
            "SOURCE KEY (src) REFERENCES person (id) DESTINATION KEY (dst) REFERENCES nobody (id))",
            "not a vertex table",
        ),
        (
            "CREATE PROPERTY GRAPH g VERTEX TABLES (person) EDGE TABLES (knows KEY (src, dst) "
            "SOURCE KEY (src, dst) REFERENCES person (id) DESTINATION KEY (dst) REFERENCES person (id))",
            "KEY columns for 1 REFERENCES",
        ),
        (
            "CREATE PROPERTY GRAPH g VERTEX TABLES (person PROPERTIES (CAST(name AS money) AS name))",
            "not a property type",
        ),
        (
            "CREATE PROPERTY GRAPH g VERTEX TABLES (person) EDGE TABLES (knows KEY (src, dst) "
            "SOURCE KEY (src) REFERENCES person (id) DESTINATION KEY (dst) REFERENCES person (id) "
            "DYNAMIC LABEL (src))",
            "DYNAMIC LABEL on the edge table",
        ),
        ("CREATE PROPERTY GRAPH g VERTEX TABLES (person DYNAMIC PROPERTIES (nope))", "nope"),
        ("CREATE PROPERTY GRAPH g VERTEX TABLES person", "expected `\\(`"),
        ("DROP PROPERTY GRAPH g", "nothing to drop"),
    ],
)
def test_a_wrong_property_graph_is_refused_with_the_fix(statement, says):
    conn = humemdb.connect(":memory:")
    conn.executescript(
        """
        CREATE TABLE person(id INTEGER PRIMARY KEY, name TEXT);
        CREATE TABLE knows(src INTEGER, dst INTEGER);
        CREATE TABLE log(line TEXT);
        """
    )
    with pytest.raises(humemdb.ProgrammingError, match=says):
        conn.execute(statement)
    # nothing was stored
    assert conn.property_graph().startswith("CREATE PROPERTY GRAPH inferred")
    conn.close()


UTC = datetime.timezone.utc


@pytest.mark.parametrize(
    "stored",
    [
        "2026-01-01T09:30:00Z",
        "2026-01-01T09:30:00.000000+00:00",
        "2026-01-01T09:30:00.000000000+00:00",
        "2026-01-01T09:30:00.000Z",
        "2026-01-01T10:30:00+01:00",
        "2026-01-01T09:30:00-00:00",
        "2026-01-01 09:30:00+00:00",
        "2026-01-01T09:30Z",
        "2026-01-01 09:30:00",
    ],
)
def test_another_stored_form_is_refused_until_the_named_sql_rewrites_it(stored):
    conn = humemdb.connect(":memory:")
    conn.execute("CREATE TABLE event(id INTEGER PRIMARY KEY, name TEXT, day TEXT, at TEXT)")
    conn.execute(EVENTS)
    conn.execute("INSERT INTO event(id, name, at) VALUES (1, 'launch', ?)", (stored,))
    at = datetime.datetime(2026, 1, 1, 9, 30, tzinfo=UTC)
    query = "MATCH (e:Event) WHERE e.at = $t RETURN e.name AS n"
    # reading the value compares nothing
    assert len(conn.cypher("MATCH (e:Event) RETURN e.at AS at")) == 1
    result, ran = run_the_named_sql(conn, query, {"t": at})
    assert result.data() == [{"n": "launch"}]
    assert [sql.split()[0] for sql in ran] == ["CREATE", "UPDATE"]
    assert conn.execute("SELECT at FROM event").fetchone() == ("2026-01-01T09:30:00+00:00",)
    # the check stays: a value of another form written later is refused again
    conn.execute("INSERT INTO event(id, at) VALUES (2, 'soon')")
    with pytest.raises(humemdb.NotSupportedError, match="'soon', which is not the standard form"):
        conn.cypher(query, t=at)
    conn.close()


def test_datetime_parameters_compare_as_cypher_does(events):
    at = datetime.datetime(2026, 1, 1, 9, 30, tzinfo=UTC)
    plus_one = at.astimezone(datetime.timezone(datetime.timedelta(hours=1)))
    minus_five = at.astimezone(datetime.timezone(datetime.timedelta(hours=-5)))
    names = "MATCH (e:Event) WHERE e.at {} $t RETURN e.name AS n ORDER BY n"

    def found(op, t):
        return [r["n"] for r in events.cypher(names.format(op), t=t)]

    # the same instant with another offset is not equal, and orders by its offset
    assert found("=", at) == ["launch"]
    assert found("=", plus_one) == [] and found("=", minus_five) == []
    assert found("<", plus_one) == ["launch"] and found(">=", plus_one) == ["review"]
    assert found(">", minus_five) == ["launch", "review"] and found("<=", minus_five) == []
    # a parameter comes back with its offset, also from a list
    back = events.cypher("UNWIND $ts AS t RETURN t ORDER BY t", ts=[plus_one, at, minus_five]).data()
    offsets = [t.utcoffset() for t in (minus_five, at, plus_one)]
    assert [r["t"].utcoffset() for r in back] == offsets
    one = events.cypher("RETURN $t AS t, {k: $t} AS m, [$t] AS l", t=plus_one).single()
    assert one["t"] == plus_one and one["t"].utcoffset() == plus_one.utcoffset()
    assert one["m"]["k"].utcoffset() == plus_one.utcoffset()
    assert one["l"][0].utcoffset() == plus_one.utcoffset()
    # a datetime without an offset is another type than the column
    naive = at.replace(tzinfo=None)
    assert found("=", naive) == []
    with pytest.raises(humemdb.NotSupportedError, match="localdatetime"):
        found("<", naive)


def test_a_localdatetime_property_takes_naive_datetimes():
    conn = humemdb.connect(":memory:")
    conn.execute("CREATE TABLE n(id INTEGER PRIMARY KEY, at TEXT)")
    conn.execute("CREATE PROPERTY GRAPH g VERTEX TABLES (n LABEL N PROPERTIES (CAST(at AS TIMESTAMP) AS at))")
    conn.execute("INSERT INTO n VALUES (1, '2026-01-01 09:30:00'), (2, '2026-01-01T10:00:00.500')")
    at = datetime.datetime(2026, 1, 1, 9, 30)
    result, ran = run_the_named_sql(conn, "MATCH (n:N) WHERE n.at <= $t RETURN n.at AS at, {at: n.at} AS m", {"t": at})
    assert result.data() == [{"at": at, "m": {"at": at}}]
    assert [sql.split()[0] for sql in ran] == ["CREATE", "UPDATE"]
    conn.close()


def test_a_write_has_counters_and_a_read_has_none(people):
    read = people.cypher("MATCH (p:person) RETURN p.name AS name")
    assert read.counters is None
    made = people.cypher("CREATE (p:person {name: 'Cy', age: 29}) RETURN p.id AS id")
    counters = made.counters
    assert isinstance(counters, humemdb.Counters)
    assert (counters.nodes_created, counters.properties_set) == (1, 2)
    assert (counters.nodes_deleted, counters.relationships_created) == (0, 0)
    assert counters.relationships_deleted == 0 and counters.contains_updates
    assert repr(counters) == (
        "Counters(nodes_created=1, nodes_deleted=0, relationships_created=0, relationships_deleted=0, properties_set=2)"
    )
    changed = people.cypher("MATCH (p:person {name: 'Cy'}) SET p.age = 30")
    assert changed.counters.properties_set == 1 and changed.counters != counters
    same = people.cypher("MATCH (p:person {name: 'Cy'}) SET p.age = 30")
    assert same.counters == changed.counters
    gone = people.cypher("MATCH (p:person {name: 'Cy'}) DETACH DELETE p")
    assert gone.counters.nodes_deleted == 1
    nothing = people.cypher("MATCH (p:person {name: 'Nobody'}) SET p.age = 1")
    assert nothing.counters is not None and not nothing.counters.contains_updates
    with pytest.raises(AttributeError):
        counters.nodes_created = 5


def test_a_write_names_the_defaults_it_takes(mem):
    mem.execute("CREATE TABLE note(id INTEGER PRIMARY KEY, body TEXT, kind TEXT DEFAULT 'plain')")
    result = mem.cypher("CREATE (n:note {body: 'hi'}) RETURN n.kind AS kind")
    assert result.data() == [{"kind": "plain"}]
    assert result.notices and "kind" in result.notices[0] and "default" in result.notices[0]


KNOWLEDGE = """
CREATE PROPERTY GRAPH g
VERTEX TABLES (
    person LABEL Person PROPERTIES (id, name, CAST(met AS TIMESTAMP WITH TIME ZONE) AS met),
    town LABEL Town PROPERTIES (id, name)
)
EDGE TABLES (
    knows KEY (src, dst)
        SOURCE KEY (src) REFERENCES person (id) DESTINATION KEY (dst) REFERENCES person (id)
        LABEL KNOWS PROPERTIES (since),
    person AS lives_in
        SOURCE KEY (id) REFERENCES person (id) DESTINATION KEY (town_id) REFERENCES town (id)
        LABEL LIVES_IN NO PROPERTIES
)
"""


@pytest.fixture
def knowledge():
    graph = humemdb.connect(":memory:")
    graph.executescript(
        """
        CREATE TABLE town(id INTEGER PRIMARY KEY, name TEXT);
        CREATE TABLE person(id INTEGER PRIMARY KEY, name TEXT, met TEXT,
                            town_id INTEGER REFERENCES town(id));
        CREATE TABLE knows(src INTEGER REFERENCES person(id), dst INTEGER REFERENCES person(id),
                           since INTEGER, PRIMARY KEY (src, dst));
        INSERT INTO town VALUES (1, 'Delft');
        INSERT INTO person VALUES (1, 'Ada', NULL, NULL), (2, 'Grace', NULL, NULL);
        """
    )
    graph.execute(KNOWLEDGE)
    yield graph
    graph.close()


def test_relationships_of_a_property_graph_are_written(knowledge):
    made = knowledge.cypher(
        "MATCH (a:Person {name: 'Ada'}), (b:Person {name: 'Grace'}), (t:Town {name: 'Delft'}) "
        "CREATE (a)-[:KNOWS {since: 2020}]->(b) CREATE (b)-[:LIVES_IN]->(t)"
    )
    assert made.counters.relationships_created == 2 and made.counters.nodes_created == 0
    assert knowledge.execute("SELECT src, dst, since FROM knows").fetchall() == [(1, 2, 2020)]
    assert knowledge.execute("SELECT town_id FROM person WHERE id = 2").fetchall() == [(1,)]
    back = knowledge.cypher(
        "MATCH (a:Person)-[k:KNOWS]->(b:Person)-[:LIVES_IN]->(t:Town) "
        "RETURN a.name AS a, k.since AS since, b.name AS b, t.name AS town"
    )
    assert back.data() == [{"a": "Ada", "since": 2020, "b": "Grace", "town": "Delft"}]
    # a relationship that is there is matched by MERGE, one that is not is created
    merge = "MATCH (a:Person {name: $a}), (b:Person {name: $b}) MERGE (a)-[k:KNOWS]->(b) ON CREATE SET k.since = 2021"
    assert knowledge.cypher(merge, a="Ada", b="Grace").counters.relationships_created == 0
    again = knowledge.cypher(merge, a="Grace", b="Ada")
    assert again.counters.relationships_created == 1
    assert knowledge.execute("SELECT since FROM knows WHERE src = 2").fetchall() == [(2021,)]
    assert knowledge.execute("SELECT count(*) FROM knows").fetchall() == [(2,)]
    # a delete takes the relationship over a foreign key to null and the edge row away
    gone = knowledge.cypher("MATCH (:Person {name: 'Ada'})-[k:KNOWS]->() DELETE k")
    assert gone.counters.relationships_deleted == 1
    assert knowledge.execute("SELECT count(*) FROM knows").fetchall() == [(1,)]


def test_datetime_and_timestamp_are_written_as_values(knowledge):
    result = knowledge.cypher("MATCH (p:Person) SET p.met = datetime() RETURN p.met AS met, p.id AS id ORDER BY id")
    first, second = result.data()
    assert first["met"] == second["met"]
    assert first["met"].tzinfo is not None
    now = datetime.datetime.now(datetime.timezone.utc)
    assert abs((now - first["met"]).total_seconds()) < 60
    # the stored text is the standard form, which a datetime parameter finds again
    stored = knowledge.execute("SELECT met FROM person WHERE id = 1").fetchall()[0][0]
    assert stored.endswith("+00:00") and "T" in stored
    with pytest.raises(humemdb.NotSupportedError, match="read.temporal"):
        knowledge.cypher("MATCH (p:Person) RETURN datetime.realtime() AS now")


def test_explain_describes_a_statement_and_runs_nothing(mem):
    mem.executescript(
        """
        CREATE TABLE town(id INTEGER PRIMARY KEY, name TEXT);
        CREATE TABLE log(town INTEGER REFERENCES town(id) ON DELETE CASCADE);
        INSERT INTO town VALUES (1, 'Delft'), (2, 'Leiden');
        INSERT INTO log VALUES (2);
        """
    )
    read = mem.explain("MATCH (t:town) WHERE t.id = $id RETURN t.name AS name", id=1)
    assert read["access"] == "read" and read["parameters"] == ["id"]
    assert read["columns"] == [{"name": "name", "type": read["columns"][0]["type"]}]
    query = [s for s in read["steps"] if s["kind"] == "query"][0]
    assert "town" in query["sql"] and query["parameters"] == ["id"]
    plan = mem.explain("MATCH (t:town {id: $id}) DELETE t", {"id": 2})
    assert plan["access"] == "write"
    assert [t for s in plan["steps"] if s["kind"] == "delete" for t in s["tables"]] == ["town"]
    assert any("log" in n and "ON DELETE CASCADE" in n for n in plan["notices"])
    assert mem.execute("SELECT count(*) FROM town").fetchall() == [(2,)]
    assert mem.execute("SELECT count(*) FROM log").fetchall() == [(1,)]
    # in a block it sees the block's tables
    with mem.transaction():
        mem.execute("CREATE TABLE sight(id INTEGER PRIMARY KEY, what TEXT)")
        assert mem.explain("MATCH (s:sight) RETURN s.what AS what")["notices"] == []
    with pytest.raises(humemdb.NotSupportedError, match="read.temporal"):
        mem.explain("MATCH (t:town) RETURN time() AS now")


def test_the_keys_of_a_result_are_made_once_and_each_dict_is_its_own(people):
    """`data()` reuses the key strings of the result (#161); the dicts, the node maps, and their lists are separate."""
    result = people.cypher("MATCH (p:person) RETURN p AS person_node ORDER BY p.id")
    first, second = result.data()
    assert first == {"person_node": {"_labels": ["person"], "id": 1, "name": "Ada", "age": 36, "active": 1}}
    assert second["person_node"]["name"] == "Bob" and second["person_node"]["_labels"] == ["person"]
    assert next(iter(first)) is next(iter(second)), "one str for the key of every record"
    assert first["person_node"]["_labels"] is not second["person_node"]["_labels"], "a node's labels list is its own"
    # each call of data() makes new dicts around the same values of the records
    first["extra"] = 1
    again = result.data()
    assert "extra" not in again[0] and again[0] is not first
    assert next(iter(again[0])) is next(iter(first))
    # a relationship map holds its type
    people.executescript(
        "CREATE TABLE knows(a INTEGER REFERENCES person(id), b INTEGER REFERENCES person(id), PRIMARY KEY (a, b));"
        "INSERT INTO knows VALUES (1, 2);"
    )
    rel = people.cypher("MATCH (:person)-[r:knows]->(:person) RETURN r").data()
    assert rel == [{"r": {"_type": "knows"}}]


def test_data_is_the_same_before_and_after_the_records_are_read(people):
    """`data()` builds its dicts from the rows when no record exists yet, and from the records when they do (#161)."""
    query = "MATCH (p:person) RETURN p AS node, p.name AS name, p.age + 1 AS next, [p.age, 2] AS pair, 1.5 AS x, null AS nothing ORDER BY p.id"
    cold = people.cypher(query).data()
    warm = people.cypher(query)
    list(warm)  # reads the records first
    assert warm.data() == cold
    assert warm.data() == cold == people.cypher(query).data()
    assert cold[0] == {
        "node": {"_labels": ["person"], "id": 1, "name": "Ada", "age": 36, "active": 1},
        "name": "Ada",
        "next": 37,
        "pair": [36, 2],
        "x": 1.5,
        "nothing": None,
    }
    # a call that finds no record makes dicts of its own, and the records stay what they were
    result = people.cypher(query)
    first = result.data()
    first[0]["name"] = "changed"
    first[0]["node"]["name"] = "changed"
    assert result.data() == cold
    assert [r["name"] for r in result] == ["Ada", "Bob"]
    assert people.cypher("MATCH (p:person) WHERE p.id = 99 RETURN p").data() == []


def test_reading_the_records_interns_no_column_name(people):
    """Building the records of a result makes no interned `str` of its column names (#161).

    Records that held them cost each Cypher lookup three interned strings and a shared
    allocation that the caller never read, which the timed key lookup showed as 0.5 us (r12 on
    humemdb#161); `data()` makes the strings itself, once for its call. A column name that no
    other code can have interned shows it: after the records are built, interning an equal
    string makes that string the canonical one.
    """
    unique = "k" + uuid.uuid4().hex
    probe = "".join([unique[:5], unique[5:]])  # a `str` of its own, not a constant
    result = people.cypher(f"MATCH (p:person) RETURN p.name AS {unique}, p.age AS age ORDER BY p.id")
    records = list(result)
    assert sys.intern(probe) is probe, "building the records interned a column name"
    assert records[0][unique] == "Ada" and records[1].data() == {unique: "Bob", "age": 41}
    assert result.data() == [{unique: "Ada", "age": 36}, {unique: "Bob", "age": 41}]


def test_parameters_come_from_the_dict_and_the_keywords_and_names_are_strings(people):
    query = "MATCH (p:person) WHERE p.age > $min AND p.age < $max RETURN p.name AS name"
    assert people.cypher(query, {"min": 30}, max=40).data() == [{"name": "Ada"}]
    assert people.cypher(query, min=30, max=50).data() == [{"name": "Ada"}, {"name": "Bob"}]
    # the keys are strings that live in a dict that may change while the statement runs
    params = {"min": 30, "max": 40}
    assert people.explain(query, params)["parameters"] == ["max", "min"]
    with pytest.raises(humemdb.ProgrammingError, match="parameter names are strings"):
        people.cypher(query, {1: 30})
    with pytest.raises(humemdb.ProgrammingError, match="parameter names are strings"):
        people.explain(query, {None: 30})


def test_building_the_records_does_not_run_the_garbage_collector_and_leaves_it_as_it_was(people):
    """The collector is off while a result becomes Python objects, and back as the caller had it (#347).

    On Python 3.11 a result of 30,000 rows made the collector walk the new tuples 85 times, one
    run for every 700 containers; on 3.14 it makes one walk of all of them. The tuples hold
    no cycle, and the walks were an eighth of the instructions of the read.
    """
    people.executemany("INSERT INTO person VALUES (?, ?, ?, ?)", ((i, f"p{i}", i % 90, 1) for i in range(3, 30003)))

    def collections():
        return sum(s["collections"] for s in gc.get_stats())

    query = "MATCH (p:person) RETURN p.id, p.name, p.age"
    try:
        for state in (True, False):
            gc.enable() if state else gc.disable()
            result = people.cypher(query)
            gc.collect()
            before = collections()
            records = result.records
            assert len(records) == 30002 and records[5].data() == {"p.id": 6, "p.name": "p6", "p.age": 6}
            assert gc.isenabled() is state
            # the collector is back after the build, and the containers that were counted may ask
            # for one run of it
            assert collections() - before <= 1, "the collector ran while the records were built"
            before = collections()
            assert len(people.cypher(query).data()) == 30002 and gc.isenabled() is state
            assert collections() - before <= 1, "the collector ran while the dicts were built"
    finally:
        gc.enable()


def test_node_results_leave_the_garbage_collector_as_it_was(people):
    """A result of nodes builds a dict and a list for each, and keeps the collector running while it does.

    Pausing it did not save work for them (the one run after the build walked the whole heap while
    it was cold, which cost more cycles than the runs between, #347), so only a result of plain
    columns pauses it. Either way the collector is as the caller had it.
    """
    try:
        for state in (True, False):
            gc.enable() if state else gc.disable()
            nodes = people.cypher("MATCH (p:person) RETURN p").data()
            assert nodes and "p" in nodes[0] and gc.isenabled() is state
            assert people.cypher("MATCH (p:person) RETURN p").records and gc.isenabled() is state
    finally:
        gc.enable()


def test_a_cached_read_sees_a_schema_change_made_by_another_process(tmp_path):
    """The cached read does not read the schema cookie each call: SQLite's own check must show it (#347)."""
    import subprocess

    path = tmp_path / "cached.db"
    c = humemdb.connect(str(path))
    try:
        c.executescript("CREATE TABLE person(id INTEGER PRIMARY KEY, name TEXT); INSERT INTO person VALUES (1, 'Ada');")
        query = "MATCH (p:person) WHERE p.id = $id RETURN p.age AS age"
        for _ in range(4):
            assert c.cypher(query, id=1).single()["age"] is None
        # a column that the compiled program did not have: its SQL still runs, and says null
        script = (
            "import sqlite3, sys; d = sqlite3.connect(sys.argv[1]); "
            "d.execute('ALTER TABLE person ADD COLUMN age INTEGER'); "
            "d.execute('UPDATE person SET age = 36 WHERE id = 1'); d.commit(); d.close()"
        )
        subprocess.run([sys.executable, "-I", "-c", script, str(path)], check=True)
        for _ in range(3):
            assert c.cypher(query, id=1).single()["age"] == 36
    finally:
        c.close()


def test_parameters_are_a_mapping_or_keywords(mem):
    for given in ({"x": 1}, MappingProxyType({"x": 1})):
        assert mem.cypher("RETURN $x AS x", given).single()["x"] == 1
    assert mem.cypher("RETURN $x AS x", x=1).single()["x"] == 1
    for wrong in ((1,), [1], "x", 1):
        with pytest.raises(humemdb.ProgrammingError, match=r'given by name.*{"name": "Ada"}'):
            mem.cypher("RETURN $x AS x", wrong)


def test_unwind_mixed_calendar_days(mem):
    days = [
        datetime.date(2026, 3, 1),
        datetime.datetime.fromisoformat("2026-01-01T00:15:00+05:00"),
        datetime.datetime(2025, 12, 31, 23, 45),
        None,
    ]
    query = "UNWIND $days AS d RETURN date(d) AS day"
    expected = [datetime.date(2026, 3, 1), datetime.date(2026, 1, 1), datetime.date(2025, 12, 31), None]
    for values, want in [(days, expected), (days[::-1], expected[::-1])]:
        assert mem.cypher(query, days=values).data() == [{"day": day} for day in want]
    with pytest.raises(humemdb.NotSupportedError):
        mem.cypher(query, days=[days[0], "2026-01-02"])
    projected = "UNWIND $days AS d WITH date(d) AS day WHERE day.year = 2026 RETURN day"
    assert mem.cypher(projected, days=days).data() == [{"day": day} for day in expected[:2]]
    mem.executescript(
        "CREATE TABLE event(id INTEGER PRIMARY KEY, day TEXT);"
        "CREATE PROPERTY GRAPH g VERTEX TABLES (event LABEL Event PROPERTIES (id, CAST(day AS DATE) AS day));"
    )
    write = "UNWIND $days AS d WITH date(d) AS day CREATE (:Event {day: day}) RETURN day"
    assert mem.cypher(write, days=days).data() == [{"day": day} for day in expected]


def test_planning_checks_nested_mixed_dates_like_execution(mem):
    days = [datetime.date(2026, 3, 1), datetime.datetime(2026, 1, 1, 0, 15)]
    for method in (mem.explain, mem.advise, mem.cypher):
        method("UNWIND $days AS d RETURN date(d) AS day", days=days)
        with pytest.raises(humemdb.NotSupportedError, match="read.temporal"):
            method("UNWIND $lists AS r UNWIND r AS d RETURN date(d) AS day", lists=[days])


def test_a_field_of_a_json_text_column_reads(mem):
    mem.execute("CREATE TABLE person(id INTEGER PRIMARY KEY, profile TEXT)")
    mem.execute("""INSERT INTO person VALUES (1, '{"city":"Delft","tags":["a"]}')""")
    result = mem.cypher("MATCH (p:person) RETURN p.profile.city AS city, p.profile.tags AS tags")
    assert result.data() == [{"city": "Delft", "tags": ["a"]}]

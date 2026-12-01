import datetime
import warnings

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
        "MATCH (p:person) WHERE p.id = 1 "
        "RETURN p.active AS active, [p.age, 1] AS l, {name: p.name} AS m, p AS node"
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
    assert missing.value.code == "Neo.ClientError.Statement.ParameterMissing"
    with pytest.raises(humemdb.NotSupportedError, match="read.temporal"):
        people.cypher("RETURN date('2026-01-01') AS d")
    result = people.cypher("MATCH (x:Nope) RETURN x")
    assert len(result) == 0 and "Nope" in result.notices[0]


EVENTS = {
    "nodes": [
        {
            "table": "event",
            "labels": ["Event"],
            "key": ["id"],
            "properties": {"name": "string", "day": "date", "at": "datetime"},
        }
    ]
}


@pytest.fixture
def events():
    conn = humemdb.connect(":memory:", mapping=EVENTS)
    conn.executescript(
        """
        CREATE TABLE event(id INTEGER PRIMARY KEY, name TEXT, day TEXT, at TEXT);
        INSERT INTO event VALUES (1, 'launch', '2026-01-01', '2026-01-01T09:30:00+00:00'),
                                 (2, 'review', '2026-02-01', '2026-02-01T09:00:00+00:00');
        """
    )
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
    r = events.cypher(
        "MATCH (e:Event) WHERE e.day = $day RETURN e.day AS day, e.at AS at", day=day
    ).single()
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
    assert events.cypher(
        "MATCH (e:Event) WHERE e.day IN $days RETURN e.name AS n", days=[day]
    ).data() == [{"n": "launch"}]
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


def test_a_declared_mapping_is_checked():
    with pytest.raises(humemdb.NotSupportedError, match="relationships"):
        humemdb.connect(":memory:", mapping={"nodes": [], "relationships": [{}]})
    with pytest.raises(humemdb.ProgrammingError, match="unknown type"):
        humemdb.connect(
            ":memory:",
            mapping={"nodes": [{"table": "t", "labels": ["T"], "key": ["id"], "properties": {"x": "point"}}]},
        )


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
    conn = humemdb.connect(":memory:", mapping=EVENTS)
    conn.execute("CREATE TABLE event(id INTEGER PRIMARY KEY, name TEXT, day TEXT, at TEXT)")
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
    back = events.cypher(
        "UNWIND $ts AS t RETURN t ORDER BY t", ts=[plus_one, at, minus_five]
    ).data()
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
    mapping = {"nodes": [{"table": "n", "labels": ["N"], "key": ["id"], "properties": {"at": "localdatetime"}}]}
    conn = humemdb.connect(":memory:", mapping=mapping)
    conn.execute("CREATE TABLE n(id INTEGER PRIMARY KEY, at TEXT)")
    conn.execute("INSERT INTO n VALUES (1, '2026-01-01 09:30:00'), (2, '2026-01-01T10:00:00.500')")
    at = datetime.datetime(2026, 1, 1, 9, 30)
    result, ran = run_the_named_sql(
        conn, "MATCH (n:N) WHERE n.at <= $t RETURN n.at AS at, {at: n.at} AS m", {"t": at}
    )
    assert result.data() == [{"at": at, "m": {"at": at}}]
    assert [sql.split()[0] for sql in ran] == ["CREATE", "UPDATE"]
    conn.close()


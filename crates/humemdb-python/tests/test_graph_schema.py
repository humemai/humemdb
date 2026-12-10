"""The graph schema in graph terms (#511), through the Python connection."""

import pytest

import humemdb


def test_a_graph_is_declared_written_and_read(mem):
    mem.executescript(
        """
        CREATE NODE TABLE person(id INT64, name STRING, PRIMARY KEY (id));
        CREATE NODE TABLE city(id INT64, name STRING, PRIMARY KEY (id));
        CREATE REL TABLE lives_in(FROM person TO city, since INT64);
        """
    )
    mem.cypher("CREATE (:person {id: 1, name: 'Ada'}), (:city {id: 1, name: 'Delft'})")
    mem.cypher("MATCH (p:person), (c:city) CREATE (p)-[:lives_in {since: 2020}]->(c)")
    rows = mem.cypher("MATCH (p:person)-[l:lives_in]->(c:city) RETURN p.name AS p, l.since AS s")
    assert rows.data() == [{"p": "Ada", "s": 2020}]
    plan = mem.execute("EXPLAIN QUERY PLAN SELECT * FROM lives_in WHERE dst = 1").fetchall()
    assert any("humemdb_traversal_" in row[3] for row in plan)


def test_a_failed_script_leaves_nothing(mem):
    with pytest.raises(humemdb.Error, match="CREATE NODE TABLE c"):
        mem.executescript(
            """
            CREATE NODE TABLE a(id INT64, PRIMARY KEY (id));
            CREATE REL TABLE r(FROM a TO c);
            """
        )
    assert mem.execute("SELECT count(*) FROM sqlite_schema WHERE name = 'a'").fetchone() == (0,)


def test_constraints_make_the_node_table(mem):
    mem.cypher("CREATE CONSTRAINT FOR (u:User) REQUIRE u.id IS NODE KEY")
    mem.cypher("CREATE CONSTRAINT FOR (u:User) REQUIRE u.age IS :: INTEGER")
    mem.cypher("CREATE (:User {id: 1, age: 36})")
    assert mem.cypher("MATCH (u:User) RETURN u.age AS a").data() == [{"a": 36}]
    with pytest.raises(humemdb.Error, match="CREATE REL TABLE FOLLOWS"):
        mem.cypher("CREATE CONSTRAINT FOR ()-[r:FOLLOWS]-() REQUIRE r.since IS :: INTEGER")

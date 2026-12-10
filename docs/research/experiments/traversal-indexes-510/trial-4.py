conn.executescript(
    """
    CREATE TABLE city(id INTEGER PRIMARY KEY, name TEXT NOT NULL);
    CREATE TABLE person(
        id INTEGER PRIMARY KEY,
        name TEXT NOT NULL,
        city_id INTEGER NOT NULL REFERENCES city(id)
    );
    CREATE TABLE knows(
        src INTEGER REFERENCES person(id),
        dst INTEGER REFERENCES person(id),
        PRIMARY KEY (src, dst)
    );
    INSERT INTO city VALUES (1, 'Amsterdam'), (2, 'Delft'), (3, 'Utrecht');
    INSERT INTO person VALUES
        (1, 'Ada', 1),
        (2, 'Grace', 2),
        (3, 'Alan', 1),
        (4, 'Edsger', 3),
        (5, 'Barbara', 2),
        (6, 'Donald', 3);
    INSERT INTO knows VALUES (1, 2), (1, 3), (2, 3), (3, 4), (4, 5), (5, 6);
    """
)
# make the traversal indexes of the inferred mapping, once
conn.executescript(conn.property_graph())

people_of_city = conn.cypher(
    """
    MATCH (p:person)-[:city]->(c:city {name: $city})
    RETURN p.name AS name ORDER BY name
    """,
    city="Amsterdam",
).data()
print("People in Amsterdam:", [row["name"] for row in people_of_city])

known_by_ada = conn.cypher(
    """
    MATCH (a:person {name: $name})-[:knows]->(b:person)
    RETURN b.name AS name ORDER BY name
    """,
    name="Ada",
).data()
print("Ada knows:", [row["name"] for row in known_by_ada])

who_knows_alan = conn.cypher(
    """
    MATCH (a:person)-[:knows]->(b:person {name: $name})
    RETURN a.name AS name ORDER BY name
    """,
    name="Alan",
).data()
print("Who knows Alan:", [row["name"] for row in who_knows_alan])

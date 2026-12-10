conn.executescript(
    """
    CREATE TABLE city(id INTEGER PRIMARY KEY, name TEXT NOT NULL);
    CREATE TABLE person(
        id INTEGER PRIMARY KEY,
        name TEXT NOT NULL,
        city_id INTEGER NOT NULL REFERENCES city(id)
    );
    CREATE TABLE knows(
        src INTEGER NOT NULL REFERENCES person(id),
        dst INTEGER NOT NULL REFERENCES person(id),
        PRIMARY KEY (src, dst)
    );
    INSERT INTO city VALUES (1, 'Amsterdam'), (2, 'Delft'), (3, 'Utrecht');
    INSERT INTO person VALUES
        (1, 'Ada', 1),
        (2, 'Grace', 1),
        (3, 'Alan', 2),
        (4, 'Edsger', 2),
        (5, 'Barbara', 3),
        (6, 'Donald', 3);
    INSERT INTO knows VALUES (1, 2), (1, 3), (2, 4), (3, 4), (4, 5), (5, 6);
    """
)
# create the traversal indexes of the inferred mapping, once
conn.executescript(conn.property_graph())

city_people = conn.cypher(
    """
    MATCH (p:person)-[:city]->(c:city {name: $city})
    RETURN p.name AS name ORDER BY name
    """,
    city="Amsterdam",
)
print("People in Amsterdam:", city_people.data())

knows_from = conn.cypher(
    """
    MATCH (a:person {name: $name})-[:knows]->(b:person)
    RETURN b.name AS name ORDER BY name
    """,
    name="Ada",
)
print("Ada knows:", knows_from.data())

known_by = conn.cypher(
    """
    MATCH (a:person)-[:knows]->(b:person {name: $name})
    RETURN a.name AS name ORDER BY name
    """,
    name="Edsger",
)
print("Who knows Edsger:", known_by.data())

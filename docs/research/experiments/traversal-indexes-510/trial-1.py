import humemdb

conn = humemdb.connect(":memory:")
conn.executescript(
    """
    CREATE TABLE city(id INTEGER PRIMARY KEY, name TEXT);
    CREATE TABLE person(
        id INTEGER PRIMARY KEY,
        name TEXT,
        city_id INTEGER REFERENCES city(id)
    );
    CREATE TABLE knows(
        src INTEGER REFERENCES person(id),
        dst INTEGER REFERENCES person(id),
        PRIMARY KEY (src, dst)
    );
    INSERT INTO city VALUES (1, 'Amsterdam'), (2, 'Delft'), (3, 'Leiden');
    INSERT INTO person VALUES
        (1, 'Ada', 1),
        (2, 'Grace', 1),
        (3, 'Alan', 2),
        (4, 'Edsger', 2),
        (5, 'Barbara', 3),
        (6, 'Donald', 3);
    INSERT INTO knows VALUES (1, 2), (1, 3), (2, 3), (3, 4), (4, 5), (5, 6);
    """
)
# create the traversal indexes of the mapping, once
conn.executescript(conn.property_graph())

people_of_city = conn.cypher(
    """
    MATCH (c:city {name: $city})<-[:city]-(p:person)
    RETURN p.name AS name ORDER BY name
    """,
    city="Amsterdam",
)
print("people in Amsterdam:", people_of_city.data())

whom_person_knows = conn.cypher(
    """
    MATCH (a:person {name: $person})-[:knows]->(b:person)
    RETURN b.name AS name ORDER BY name
    """,
    person="Ada",
)
print("Ada knows:", whom_person_knows.data())

who_knows_person = conn.cypher(
    """
    MATCH (a:person)-[:knows]->(b:person {name: $person})
    RETURN a.name AS name ORDER BY name
    """,
    person="Alan",
)
print("who knows Alan:", who_knows_person.data())

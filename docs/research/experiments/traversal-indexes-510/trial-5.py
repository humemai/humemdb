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
    INSERT INTO city VALUES (1, 'Amsterdam'), (2, 'Delft'), (3, 'Utrecht');
    INSERT INTO person VALUES
        (1, 'Ada', 1), (2, 'Grace', 2), (3, 'Alan', 3),
        (4, 'Linus', 2), (5, 'Barbara', 1), (6, 'Edsger', 3);
    INSERT INTO knows VALUES (1, 2), (1, 3), (2, 4), (3, 4), (5, 1), (6, 2);
    """
)
# create the traversal indexes of the mapping, once
conn.executescript(conn.property_graph())

# 1. the people of one city
city_people = conn.cypher(
    """
    MATCH (c:city {name: $city})<-[:city]-(p:person)
    RETURN p.name AS name ORDER BY name
    """,
    city="Delft",
)
print("people of Delft:", city_people.data())

# 2. who one person knows
knows = conn.cypher(
    """
    MATCH (a:person {name: $name})-[:knows]->(b:person)
    RETURN b.name AS name ORDER BY name
    """,
    name="Ada",
)
print("Ada knows:", knows.data())

# 3. who knows that person
known_by = conn.cypher(
    """
    MATCH (a:person)-[:knows]->(b:person {name: $name})
    RETURN a.name AS name ORDER BY name
    """,
    name="Grace",
)
print("who knows Grace:", known_by.data())

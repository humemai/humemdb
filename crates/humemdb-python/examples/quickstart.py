"""HumemDB from Python: SQL, a transaction block, and Cypher over the same tables.

    uv run python examples/quickstart.py
"""

import humemdb

conn = humemdb.connect(":memory:")  # or a file: humemdb.connect("memory.db")
conn.executescript(
    """
    CREATE TABLE person(id INTEGER PRIMARY KEY, name TEXT);
    CREATE TABLE knows(
        src INTEGER REFERENCES person(id),
        dst INTEGER REFERENCES person(id),
        PRIMARY KEY (src, dst)  -- a key of exactly two references: a relationship
    );
    """
)

# SQL follows PEP 249; outside a block each statement commits on its own
conn.executemany("INSERT INTO person(name) VALUES (?)", [("Ada",), ("Grace",)])

# a block commits when it ends and rolls back when it raises
with conn.transaction():
    conn.execute("INSERT INTO knows VALUES (?, ?)", (1, 2))
    # Cypher reads the tables as a graph and sees the block's own writes
    pair = conn.cypher(
        "MATCH (a:person)-[:knows]->(b:person) RETURN a.name AS a, b.name AS b"
    ).single()
    print(pair["a"], "knows", pair["b"])

for record in conn.cypher("MATCH (p:person) RETURN p.name AS name ORDER BY name"):
    print(record.data())

print(conn.execute("SELECT count(*) FROM knows").fetchone())
conn.close()

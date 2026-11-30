import ladybug as lb, sqlite3
s = sqlite3.connect("/tmp/u3.db"); s.executescript("CREATE TABLE person(id INTEGER PRIMARY KEY, name TEXT, age INTEGER); CREATE TABLE knows_t(id INTEGER, a INTEGER, b INTEGER, since INTEGER); CREATE TABLE knows_lb(a INTEGER, b INTEGER, id INTEGER, since INTEGER); INSERT INTO person VALUES (1,'a',30),(2,'b',null),(5,'e',41); INSERT INTO knows_t VALUES (10,1,2,2020); INSERT INTO knows_lb VALUES (1,2,10,2020);"); s.commit()
c = lb.Connection(lb.Database(":memory:"))
def t(q):
    try:
        r = c.execute(q); rows = []
        while r.has_next(): rows.append(r.get_next())
        print("OK ", q[:100], "->", rows)
    except Exception as e: print("ERR", q[:100], "->", str(e)[:160])
t("LOAD EXTENSION sqlite"); t("ATTACH '/tmp/u3.db' AS u (dbtype sqlite)")
t("MATCH (p:Person) RETURN p.id"); t("MATCH (p:Person {id: 5}) RETURN p.name"); t("MATCH (p:Person) WHERE p.id = 5 RETURN p.name"); t("MATCH (p:Person) WHERE p.age = 41 RETURN p.id"); t("MATCH (p:u.person) WHERE p.id = 5 RETURN p.name")
t("CREATE REL TABLE K1(FROM u.person TO u.person, id INT64, since INT64) WITH (storage = 'u.knows_lb')")
t("MATCH (a:Person)-[r:K1]->(b:Person) RETURN a.id, b.id"); t("MATCH (a:Person {id: 1})-[r:K1]->(b) RETURN b.id"); t("MATCH (a:Person)-[r:K1*1..2]->(b) RETURN b.id")
t("CREATE REL TABLE K2(FROM u.person TO u.person, id INT64, since INT64) WITH (storage = 'u.knows_t')")
t("MATCH (a:Person)-[r:K2]->(b:Person) RETURN a.id, r.id, b.id")

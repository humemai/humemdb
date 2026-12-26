"""Makes `060.db`, a file of HumemDB 0.6.0 whose vector indexes are tables of SQLite's `vec1`.

Run in this folder, once:
`uv run --no-project --with humemdb==0.6.0 python make.py 060.db`
"""

import sqlite3
import sys

import humemdb

OUT = sys.argv[1]

# small pages keep the file small: HumemDB takes the size of a file that exists
with sqlite3.connect(OUT) as raw:
    raw.execute("PRAGMA page_size = 512")
    raw.execute("VACUUM")
raw.close()

db = humemdb.connect(OUT)
db.executescript("""
CREATE TABLE doc(id INTEGER PRIMARY KEY, title TEXT, embedding BLOB);
CREATE TABLE note(id TEXT PRIMARY KEY, embedding BLOB);
CREATE TABLE fact(id INTEGER PRIMARY KEY, src INTEGER REFERENCES doc(id), dst INTEGER REFERENCES doc(id),
                  embedding BLOB);
CREATE TABLE aged(id INTEGER PRIMARY KEY, embedding);
CREATE TABLE loose(id INT PRIMARY KEY, embedding BLOB);
CREATE TABLE twin(id INTEGER PRIMARY KEY, embedding BLOB);
INSERT INTO doc VALUES (1, 'one', vec1_from_json('[1, 0]')), (2, 'two', vec1_from_json('[0, 1]')),
                       (3, 'three', vec1_from_json('[0.9, 0.1]')), (4, 'none', NULL);
INSERT INTO note VALUES ('a', vec1_from_json('[1, 1]')), ('b', vec1_from_json('[5, 5]'));
INSERT INTO fact VALUES (1, 1, 2, vec1_from_json('[1, 0]')), (2, 2, 3, vec1_from_json('[0, 1]'));
INSERT INTO aged VALUES (1, NULL);
INSERT INTO loose VALUES (20, vec1_from_json('[1, 0]')), (10, vec1_from_json('[0, 1]'));
INSERT INTO twin VALUES (1, vec1_from_json('[1, 0]'));
CREATE PROPERTY GRAPH g VERTEX TABLES (doc LABEL doc, note LABEL note, aged LABEL aged,
                                      loose LABEL loose, twin LABEL twin)
  EDGE TABLES (fact SOURCE KEY (src) REFERENCES doc (id) DESTINATION KEY (dst) REFERENCES doc (id) LABEL FACT);
""")
for name, pattern, metric in [
    ("doc vectors", "(x:doc)", "cosine"),
    ("note_v", "(x:note)", "euclidean"),
    ("fact_v", "()-[x:FACT]-()", "cosine"),
    ("aged_v", "(x:aged)", "cosine"),
    # a key that is not the row id, and a name that is how humemdb-vector writes the other
    ("a-b", "(x:loose)", "cosine"),
    ("a_2db", "(x:twin)", "cosine"),
]:
    db.cypher(
        f"CREATE VECTOR INDEX `{name}` IF NOT EXISTS FOR {pattern} ON x.embedding OPTIONS "
        f"{{indexConfig: {{`vector.dimensions`: 2, `vector.similarity_function`: '{metric}'}}}}"
    )
db.cypher("CREATE FULLTEXT INDEX doc_text IF NOT EXISTS FOR (x:doc) ON EACH [x.title]")

# what a version before the vectors were blobs left: JSON text in the column
db.executescript("""
DROP TRIGGER humemdb_vec_aged_v_insert;
DROP TRIGGER humemdb_vec_aged_v_update;
DROP TRIGGER humemdb_vec_aged_v_delete;
CREATE TRIGGER humemdb_vec_aged_v_insert AFTER INSERT ON aged BEGIN
  INSERT INTO humemdb_vec_aged_v(rowid, vector) SELECT new.id, vec1_from_json(new.embedding); END;
CREATE TRIGGER humemdb_vec_aged_v_delete AFTER DELETE ON aged BEGIN
  DELETE FROM humemdb_vec_aged_v WHERE rowid = old.id; END;
CREATE TRIGGER humemdb_vec_aged_v_update AFTER UPDATE ON aged BEGIN
  DELETE FROM humemdb_vec_aged_v WHERE rowid = old.id;
  INSERT INTO humemdb_vec_aged_v(rowid, vector) SELECT new.id, vec1_from_json(new.embedding); END;
UPDATE humemdb_objects SET sql = (SELECT sql FROM sqlite_schema WHERE name = object)
  WHERE name = 'aged_v' AND type = 'trigger';
UPDATE aged SET embedding = '[1, 0]';

-- a table of vec1 that a person made, which HumemDB has no record of
CREATE VIRTUAL TABLE mine
USING vec1(vector);
INSERT INTO mine(rowid, vector) VALUES (1, vec1_from_json('[1, 0]'));
""")
print(humemdb.__version__, list(db.execute("SELECT name, type, object FROM humemdb_objects")))
print(
    list(
        db.cypher(
            "CALL db.index.vector.queryNodes('doc vectors', 2, [1.0, 0.0]) YIELD node, score RETURN node.id, score"
        )
    )
)
print(
    list(db.cypher("CALL db.index.vector.queryNodes('note_v', 2, [1.0, 1.0]) YIELD node, score RETURN node.id, score"))
)
print(
    list(
        db.cypher(
            "CALL db.index.vector.queryRelationships('fact_v', 1, [0.0, 1.0]) YIELD relationship AS r, score RETURN r.id, score"
        )
    )
)
db.execute("VACUUM")
db.close()

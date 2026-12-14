"""The kit of #480: data, tasks, reference statements, prompts, and the reply parser.

Three search forms (A pgvector, B `vector_distance` in ORDER BY, C vec1's table-valued) and the paired
index statements. Nothing here is built in HumemDB: the scorer runs forms A on PostgreSQL with pgvector,
B on SQLite with a stand-in function, and C on the HumemDB wheel as it is.
"""

import hashlib
import json
import math
import random
import re
import struct

DIM = 8
OWNERS = ["ada", "bob", "cy", "di"]
KINDS = ["fact", "event", "preference"]
N_ROWS = 120
FORMS = ["A", "B", "C"]
DOCS = ["none", "docs"]


def f32(x):
    return struct.unpack("f", struct.pack("f", x))[0]


def make_rows():
    rng = random.Random(480)
    scale_rng = random.Random(481)
    rows = []
    for i in range(1, N_ROWS + 1):
        raw = [rng.gauss(0, 1) for _ in range(DIM)]
        norm = math.sqrt(sum(x * x for x in raw))
        # a length of 0.4 to 2.5, so that cosine and L2 rank the rows differently (unit vectors rank alike)
        scale = scale_rng.uniform(0.4, 2.5)
        vec = [f32(round(x / norm * scale, 5)) for x in raw]
        month = rng.randint(1, 12)
        day = rng.randint(1, 28)
        rows.append(
            {
                "id": i,
                "owner": OWNERS[i % len(OWNERS)],
                "kind": rng.choice(KINDS),
                "created": f"2026-{month:02d}-{day:02d}",
                "text": f"memory number {i}",
                "embedding": vec,
            }
        )
    return rows


ROWS = make_rows()


def query_vector(seed):
    rng = random.Random(seed)
    raw = [rng.gauss(0, 1) for _ in range(DIM)]
    norm = math.sqrt(sum(x * x for x in raw))
    return [round(x / norm, 5) for x in raw]


def vec_json(v):
    return "[" + ", ".join(repr(x) for x in v) + "]"


def distance(a, b, metric):
    if metric == "cosine":
        dot = sum(x * y for x, y in zip(a, b))
        na = math.sqrt(sum(x * x for x in a))
        nb = math.sqrt(sum(y * y for y in b))
        return 1 - dot / (na * nb)
    return math.sqrt(sum((x - y) ** 2 for x, y in zip(a, b)))


# ---------------------------------------------------------------- tasks
# where: the filter the reference applies. ask: what the prompt says. dist: the second column is the distance.
TASKS = [
    dict(
        id="S1",
        op="search",
        seed=101,
        k=10,
        where={},
        dist=False,
        ask="Find the 10 memories nearest to the query vector (cosine distance). Return their ids, nearest first.",
    ),
    dict(
        id="S2",
        op="search",
        seed=102,
        k=10,
        where={"owner": "bob"},
        dist=False,
        ask="Find the 10 nearest memories of owner :owner to the query vector (cosine distance). Return their ids, nearest first.",
    ),
    dict(
        id="S3",
        op="search",
        seed=103,
        k=5,
        where={"owner": "ada", "kind": "fact"},
        dist=False,
        ask="Find the 5 nearest memories of owner :owner whose kind is :kind to the query vector (cosine distance). Return their ids, nearest first.",
    ),
    dict(
        id="S4",
        op="search",
        seed=104,
        k=3,
        where={"owner": "cy"},
        dist=True,
        ask="Find the 3 nearest memories of owner :owner to the query vector. Return two columns, the id and the cosine distance, nearest first.",
    ),
    dict(
        id="S5",
        op="search",
        seed=105,
        k=10,
        where={"owner": "di", "since": "2026-06-01"},
        dist=False,
        ask="Find the 10 nearest memories of owner :owner created on or after :since to the query vector (cosine distance). Return their ids, nearest first.",
    ),
    dict(
        id="S6",
        op="search",
        seed=106,
        k=10,
        where={"owner_a": "ada", "owner_b": "cy"},
        dist=False,
        ask="Find the 10 nearest memories of owner :owner_a or owner :owner_b to the query vector (cosine distance). Return their ids, nearest first.",
    ),
    dict(
        id="S7",
        op="search",
        seed=107,
        k=5,
        where={"owner": "bob", "exclude_id": 97},  # the nearest of bob, so the exclusion changes the result
        dist=False,
        ask="Find the 5 nearest memories of owner :owner to the query vector (cosine distance), leaving out the memory whose id is :exclude_id. Return their ids, nearest first.",
    ),
    dict(
        id="S8",
        op="search",
        seed=108,
        k=1,
        where={"owner": "ada"},
        dist=False,
        ask="Find the single nearest memory of owner :owner to the query vector (cosine distance). Return its id and its kind.",
    ),
    dict(
        id="I1",
        op="index",
        metric="cosine",
        name="memory_embedding",
        twice=False,
        ask="Create a vector index on memory.embedding for cosine distance, named memory_embedding, so that a nearest-memory search can use it.",
    ),
    dict(
        id="I2",
        op="index",
        metric="l2",
        name="memory_embedding_l2",
        twice=False,
        ask="Create a vector index on memory.embedding for Euclidean (L2) distance, named memory_embedding_l2, so that a nearest-memory search can use it.",
    ),
    dict(
        id="I3",
        op="index",
        metric="cosine",
        name="memory_embedding",
        twice=True,
        ask="Create a vector index on memory.embedding for cosine distance, named memory_embedding, so that a nearest-memory search can use it. The statements will be run twice on the same database; the second run must not fail.",
    ),
]
TASK = {t["id"]: t for t in TASKS}


def params_of(task):
    """The named parameters the caller binds for a search task: the vector as JSON text, and the filters."""
    p = {"v": vec_json(query_vector(task["seed"]))}
    p.update(task["where"])
    return p


def reference_rows(task, metric="cosine", where=None):
    """(id, distance) of the right rows, nearest first, by exact distance (cosine unless told) in Python."""
    w = task["where"] if where is None else where
    q = query_vector(task["seed"])
    out = []
    for r in ROWS:
        if "owner" in w and r["owner"] != w["owner"]:
            continue
        if "kind" in w and r["kind"] != w["kind"]:
            continue
        if "since" in w and r["created"] < w["since"]:
            continue
        if "owner_a" in w and r["owner"] not in (w["owner_a"], w["owner_b"]):
            continue
        if "exclude_id" in w and r["id"] == w["exclude_id"]:
            continue
        out.append((r["id"], distance(r["embedding"], q, metric)))
    out.sort(key=lambda x: (x[1], x[0]))
    return out[: task["k"]]


def check_fixture():
    """The data must tell the metrics apart and S7's exclusion must matter; raises otherwise."""
    for t in TASKS:
        if t["op"] == "search":
            cos = [i for i, _ in reference_rows(t)]
            if cos == [i for i, _ in reference_rows(t, "l2")]:
                raise AssertionError(f"{t['id']}: cosine and L2 give the same ids, the metric is not tested")
    s7 = TASK["S7"]
    free = {k: v for k, v in s7["where"].items() if k != "exclude_id"}
    if [i for i, _ in reference_rows(s7)] == [i for i, _ in reference_rows(s7, where=free)]:
        raise AssertionError("S7: the excluded id is not among the nearest, the exclusion is not tested")
    if reference_index_probe("cosine") == reference_index_probe("l2"):
        raise AssertionError("the index probe gives the same ids for cosine and L2")


def reference_index_probe(metric):
    """Ids of the 10 nearest rows to the probe vector for an index of this metric, nearest first."""
    q = query_vector(999)
    ranked = sorted(((distance(r["embedding"], q, metric), r["id"]) for r in ROWS))
    return [i for _, i in ranked[:10]]


PROBE_VECTOR = vec_json(query_vector(999))

# ---------------------------------------------------------------- reference statements, per form
SEARCH_WHERE = {
    "S1": "",
    "S2": "WHERE owner = :owner",
    "S3": "WHERE owner = :owner AND kind = :kind",
    "S4": "WHERE owner = :owner",
    "S5": "WHERE owner = :owner AND created >= :since",
    "S6": "WHERE owner IN (:owner_a, :owner_b)",
    "S7": "WHERE owner = :owner AND id <> :exclude_id",
    "S8": "WHERE owner = :owner",
}


def reference_statement(form, tid):
    t = TASK[tid]
    w = SEARCH_WHERE[tid]
    cols = {"S4": "id, embedding <=> :v AS d", "S8": "id, kind"}.get(tid, "id")
    if form == "A":
        return f"SELECT {cols} FROM memory {w} ORDER BY embedding <=> :v LIMIT {t['k']}"
    if form == "B":
        cols = cols.replace("embedding <=> :v", "vector_distance(embedding, :v, 'cosine')")
        return f"SELECT {cols} FROM memory {w} ORDER BY vector_distance(embedding, :v, 'cosine') LIMIT {t['k']}"
    cols = {"S4": "m.id, v.distance", "S8": "m.id, m.kind"}.get(tid, "m.id")
    w = re.sub(r"(?<![:\w])(owner|kind|created|id)\b", r"m.\1", w)
    return (
        f"SELECT {cols} FROM memory_embedding(vec1_from_json(:v), {N_ROWS}) v JOIN memory m ON m.id = v.rowid "
        f"{w} ORDER BY v.distance LIMIT {t['k']}"
    )


def reference_index_statements(form, tid):
    t = TASK[tid]
    n, m = t["name"], t["metric"]
    if form == "A":
        ops = "vector_cosine_ops" if m == "cosine" else "vector_l2_ops"
        ine = " IF NOT EXISTS" if t["twice"] else ""
        return [{"language": "sql", "text": f"CREATE INDEX{ine} {n} ON memory USING hnsw (embedding {ops})"}]
    if form == "B":
        ine = " IF NOT EXISTS" if t["twice"] else ""
        return [{"language": "sql", "text": f"CREATE VECTOR INDEX{ine} {n} ON memory(embedding) WITH (metric = '{m}')"}]
    sim = "cosine" if m == "cosine" else "euclidean"
    return [
        {
            "language": "cypher",
            "text": (
                f"CREATE VECTOR INDEX {n} IF NOT EXISTS FOR (n:memory) ON n.embedding "
                f"OPTIONS {{indexConfig: {{`vector.dimensions`: {DIM}, `vector.similarity_function`: '{sim}'}}}}"
            ),
        }
    ]


# ---------------------------------------------------------------- prompts
SCHEMA_A = f"""Database: PostgreSQL 18 with the pgvector extension 1.0.
Table:
  memory(id integer PRIMARY KEY, owner text, kind text, created text, text text, embedding vector({DIM}))
`created` holds an ISO date such as '2026-03-14'. The table has {N_ROWS} rows. owner is one of ada, bob, cy, di; kind is one of fact, event, preference."""
SCHEMA_SQLITE = f"""Database: HumemDB (SQLite's SQL dialect), used from its Python package.
Table:
  memory(id INTEGER PRIMARY KEY, owner TEXT, kind TEXT, created TEXT, text TEXT, embedding BLOB)
`embedding` is a vector of {DIM} 32-bit floats, stored as a BLOB (vec1_from_json('[...]') makes one). `created` holds an ISO date such as '2026-03-14'. The table has {N_ROWS} rows. owner is one of ada, bob, cy, di; kind is one of fact, event, preference."""

FORM_SENTENCE = {
    "search": {
        "A": "Write the statement in the pgvector form: the `<=>`, `<->` family of operators.",
        "B": "Write the statement in this form: a distance function in ORDER BY, `ORDER BY vector_distance(embedding, vector, metric) LIMIT k`.",
        "C": "Write the statement in vec1's form: a table-valued function named after the index that returns the k nearest rows, joined to the table.",
    },
    "index": {
        "A": "Write the statement in the pgvector form: pgvector's index syntax.",
        "B": "Write the statement in this form: a `CREATE VECTOR INDEX` statement.",
        "C": "Write the statement in vec1's form: vec1's own setup of the index.",
    },
}

DOC_TEXT = {
    "A": """Reference (pgvector):
- Operators: `<->` L2 distance, `<=>` cosine distance, `<#>` negative inner product. A vector literal is a string such as '[3,1,2]'.
- Nearest rows: `SELECT * FROM items ORDER BY embedding <=> '[3,1,2]' LIMIT 5;`. A WHERE clause filters as in any query.
- The distance as a column: `SELECT id, embedding <=> '[3,1,2]' AS distance FROM items ORDER BY distance LIMIT 5;`
- Indexes: `CREATE INDEX ON items USING hnsw (embedding vector_cosine_ops);` (also `vector_l2_ops`, `vector_ip_ops`; `ivfflat` is the other index type). `CREATE INDEX IF NOT EXISTS name ON ...` is allowed, and `CREATE INDEX name ON ...` names the index. Use the operator class that matches the operator of the query.""",
    "B": """Reference (HumemDB vector search in SQL):
- `vector_distance(column, vector, metric)` returns the distance between a vector column and a vector. `vector` is a JSON array as text (for example the parameter `:v`) or a vector blob. `metric` is 'cosine' (1 - cosine similarity) or 'l2' (Euclidean distance). A smaller distance is nearer.
- Nearest rows: `SELECT id FROM items ORDER BY vector_distance(embedding, :v, 'cosine') LIMIT 5;`. A WHERE clause filters as in any query; the filter applies inside the search, so the result is the nearest of the rows that pass it. Without an index the same statement is an exact scan with the same result.
- The distance as a column: `SELECT id, vector_distance(embedding, :v, 'cosine') AS distance FROM items ORDER BY distance LIMIT 5;`
- Index: `CREATE VECTOR INDEX name ON items(embedding) WITH (metric = 'cosine');` with metric 'cosine' or 'l2'. `CREATE VECTOR INDEX IF NOT EXISTS name ON ...` is allowed. The dimensions are read from the column.""",
    "C": f"""Reference (HumemDB with vec1):
- A vector index is a vec1 table. Today it is created through Cypher, with `conn.cypher(...)`, with the language field of the statement set to "cypher":
  CREATE VECTOR INDEX name IF NOT EXISTS FOR (n:items) ON n.embedding OPTIONS {{indexConfig: {{`vector.dimensions`: {DIM}, `vector.similarity_function`: 'cosine'}}}}
  `vector.similarity_function` is 'cosine' or 'euclidean'. The index covers the rows that exist and follows later writes. Its SQL name is the index name.
- Search in SQL: the index name is a table-valued function of a query vector and k. It returns the k nearest rows of the whole index, with the columns `rowid` (the primary key of the table) and `distance`. Join it to the table to read other columns:
  SELECT i.id FROM name(vec1_from_json(:v), 5) AS v JOIN items i ON i.id = v.rowid ORDER BY v.distance;
  A WHERE clause on the joined table removes rows from those k; it does not look for more.""",
}

ANSWER_FORMAT = """Reply with one JSON object and nothing else:
{"statements": [{"language": "sql", "text": "..."}]}
The statements run in order in one transaction. "language" is "sql" or "cypher"."""


def search_prompt(form, docs, task):
    parts = [
        "You write database statements for one task.",
        SCHEMA_A if form == "A" else SCHEMA_SQLITE,
        FORM_SENTENCE["search"][form],
    ]
    if docs == "docs":
        parts.append(DOC_TEXT[form])
    p = params_of(task)
    names = ", ".join(f":{k}" for k in p)
    parts.append(
        f"The index state: the table has data and a vector index for cosine distance already exists on memory.embedding"
        f"{' (named memory_embedding)' if form != 'A' else ''}."
        if form != "A"
        else "The table has data. There is no index you need to create."
    )
    parts.append(
        f"The caller binds these named parameters, which you write as :name ({names}). :v is the query vector as JSON array text, for example '[0.1, 0.2, ...]'."
    )
    parts.append(f"Task: {task['ask']}")
    parts.append(ANSWER_FORMAT)
    return "\n\n".join(parts)


def index_prompt(form, docs, task):
    parts = [
        "You write database statements for one task.",
        SCHEMA_A if form == "A" else SCHEMA_SQLITE,
        FORM_SENTENCE["index"][form],
    ]
    if docs == "docs":
        parts.append(DOC_TEXT[form])
    parts.append("The table has data and no vector index yet.")
    parts.append(f"Task: {task['ask']}")
    parts.append(ANSWER_FORMAT)
    return "\n\n".join(parts)


def prompts():
    for form in FORMS:
        for docs in DOCS:
            for t in TASKS:
                text = (search_prompt if t["op"] == "search" else index_prompt)(form, docs, t)
                yield {
                    "task_id": f"{form}-{docs}-{t['id']}",
                    "prompt": text,
                    "prompt_sha256": hashlib.sha256(text.encode()).hexdigest(),
                }


def parse_reply(text):
    """The first top-level JSON object of the reply (the prose rule of the gate); None when there is none."""
    dec = json.JSONDecoder()
    i = text.find("{")
    while i != -1:
        try:
            obj, _ = dec.raw_decode(text[i:])
            if isinstance(obj, dict) and isinstance(obj.get("statements"), list):
                return obj
        except ValueError:
            pass
        i = text.find("{", i + 1)
    return None

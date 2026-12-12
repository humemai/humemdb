"""Record the search cases of humemdb#85 once from a throwaway Neo4j.

usage: record_search.py BOLT_URL PASSWORD [--check]   (tools/record_search.sh starts and removes the container)

With --check it records into a temporary folder and exits 1 when an answer or a fixture file differs from
the committed one; the score columns are compared by the order they sort, as the runner does (#244).

This file holds the fixture: it writes fixtures/search/memory/{schema.sql,data.sql,mapping.json},
loads the same graph into Neo4j with a full-text index (standard analyzer), a CJK full-text index
(`cjk` analyzer), and a cosine vector index, runs every case in a transaction that is rolled back,
and writes fixtures/search/cases.jsonl. Scores are recorded as Neo4j gave them; the runner compares
only the order they sort (column names in `scores`). Embedding components are exact in float32,
so Neo4j and vec1 hold the same vectors, and texts and vectors are chosen so that no two hits of a
case tie.
"""

import json
import tempfile
import math
import sys
from pathlib import Path

from neo4j import GraphDatabase
from neo4j.exceptions import Neo4jError
from neo4j.graph import Node, Relationship

OUT = Path(__file__).resolve().parent.parent / "fixtures" / "search"
TOPICS = [(1, "databases"), (2, "travel"), (3, "cooking")]
MEMORIES = [
    (1, "SQLite stores the whole database in one file", "fact", 1, [1.0, 0.5, 0.0, 0.25]),
    (2, "The database keeps every memory of the agent in SQLite", "fact", 1, [0.75, 0.5, 0.25, 0.125]),
    (3, "A vector index ranks the nearest memories", "fact", 1, [0.5, 1.0, 0.25, 0.5]),
    (4, "Full text search ranks the documents by BM25", "note", 1, [0.25, 0.75, 1.0, 0.0625]),
    (5, "The train to the coast leaves at nine", "event", 2, [-0.5, 0.25, 0.5, 1.0]),
    (6, "Pack the database notes before the long train trip", "task", 2, [0.0625, -0.25, 0.75, 1.0]),
    (7, "Bake the bread for forty minutes", "task", 3, [-1.0, 0.5, 0.25, 0.75]),
    (8, "我在北京大学学习数据库", "note", 1, [0.5, 0.25, -0.5, 0.75]),
    (9, "北京是中国的首都", "fact", 2, [-0.25, 0.75, -0.5, 0.5]),
    (10, "数据库很重要", "fact", 1, [0.75, -0.25, 0.5, 0.25]),
    (11, "東京でデータベースを勉強する", "note", 1, [0.25, 0.5, 0.75, -0.5]),
    (12, "서울에서 데이터베이스를 공부한다", "note", 1, [1.0, -0.5, 0.25, 0.5]),
    (13, "서울은 한국의 수도", "fact", 2, [-0.75, -0.25, 1.0, 0.5]),
]
E1 = [1.0, 0.5, 0.25, 0.25]
E2 = [0.25, 0.5, 1.0, 0.5]
FT = "db.index.fulltext.queryNodes"
VQ = "db.index.vector.queryNodes"
CASES = [
    # id, group, statement, params, ordered, score columns
    (
        "ft.alone",
        "fulltext",
        f"CALL {FT}('memory_text', $q) YIELD node, score RETURN node.id AS id, score ORDER BY score DESC",
        {"q": "database"},
        True,
        ["score"],
    ),
    (
        "ft.limit_node",
        "fulltext",
        f"CALL {FT}('memory_text', $q, {{limit: 2}}) YIELD node AS m, score RETURN m, score ORDER BY score DESC",
        {"q": "sqlite"},
        True,
        ["score"],
    ),
    (
        "ft.filter",
        "fulltext",
        f"CALL {FT}('memory_text', $q) YIELD node, score WHERE node.kind = $kind RETURN node.text AS text ORDER BY score DESC",
        {"q": "database", "kind": "fact"},
        True,
        [],
    ),
    (
        "ft.standalone",
        "fulltext",
        f"CALL {FT}('memory_text', $q, {{limit: $limit}}) YIELD node, score",
        {"q": "train", "limit": 5},
        False,
        ["score"],
    ),
    (
        "ft.match_after",
        "fulltext",
        f"CALL {FT}('memory_text', $q) YIELD node, score MATCH (node)-[:ABOUT]->(t:Topic) RETURN node.id AS id, t.name AS topic ORDER BY score DESC",
        {"q": "ranks"},
        True,
        [],
    ),
    (
        "ft.with_count",
        "fulltext",
        f"CALL {FT}('memory_text', $q) YIELD node WITH node.kind AS kind, count(*) AS n RETURN kind, n",
        {"q": "database"},
        False,
        [],
    ),
    ("ft.no_index", "fulltext", f"CALL {FT}('nope', $q) YIELD node RETURN node.id AS id", {"q": "database"}, False, []),
    ("ft.cjk_zh2", "cjk", f"CALL {FT}('memory_cjk', $q) YIELD node RETURN node.id AS id", {"q": "北京"}, False, []),
    ("ft.cjk_zh3", "cjk", f"CALL {FT}('memory_cjk', $q) YIELD node RETURN node.id AS id", {"q": "数据库"}, False, []),
    ("ft.cjk_ja", "cjk", f"CALL {FT}('memory_cjk', $q) YIELD node RETURN node.id AS id", {"q": "データ"}, False, []),
    ("ft.cjk_ko2", "cjk", f"CALL {FT}('memory_cjk', $q) YIELD node RETURN node.id AS id", {"q": "서울"}, False, []),
    # vector.similarity.cosine and vector.similarity.euclidean (#295)
    (
        "fn.cos_round",
        "vecfn",
        "MATCH (m:Memory) RETURN m.id AS id, round(vector.similarity.cosine(m.embedding, $e) * 10000) AS s ORDER BY id",
        {"e": E1},
        True,
        [],
    ),
    (
        "fn.cos_order",
        "vecfn",
        "MATCH (m:Memory {kind: 'fact'}) RETURN m.id AS id ORDER BY vector.similarity.cosine(m.embedding, $e) DESC LIMIT 3",
        {"e": E2},
        True,
        [],
    ),
    (
        "fn.cos_literal_order",
        "vecfn",
        "MATCH (m:Memory) RETURN m.id AS id ORDER BY vector.similarity.cosine(m.embedding, [0.0, 1.0, 0.0, 0.0]) DESC LIMIT 2",
        {},
        True,
        [],
    ),
    (
        "fn.cos_where",
        "vecfn",
        "MATCH (m:Memory) WHERE vector.similarity.cosine(m.embedding, $e) > 0.8 RETURN m.id AS id ORDER BY id",
        {"e": E1},
        True,
        [],
    ),
    (
        "fn.cos_with",
        "vecfn",
        "MATCH (m:Memory {kind: 'task'}) WITH m, vector.similarity.cosine(m.embedding, $e) AS s RETURN m.id AS id, s > 0.5 AS near ORDER BY id",
        {"e": E2},
        True,
        [],
    ),
    (
        "fn.cos_literals",
        "vecfn",
        "RETURN round(vector.similarity.cosine([1.0, 0.0], [0.0, 1.0]) * 1000000) AS orthogonal, round(vector.similarity.cosine([1, 2, 3], [2, 4, 6]) * 1000000) AS parallel, round(vector.similarity.cosine([1.0, 0.0], [-1.0, 0.0]) * 1000000) AS opposite",
        {},
        False,
        [],
    ),
    (
        "fn.cos_params",
        "vecfn",
        "RETURN round(vector.similarity.cosine($a, $b) * 100000) AS s",
        {"a": [1, 2, 3], "b": [3, 2, 1]},
        False,
        [],
    ),
    ("fn.cos_null_left", "vecfn", "RETURN vector.similarity.cosine(null, [1.0, 0.0]) AS s", {}, False, []),
    (
        "fn.cos_null_right",
        "vecfn",
        "MATCH (m:Memory {id: 1}) RETURN vector.similarity.cosine(m.embedding, null) AS s",
        {},
        False,
        [],
    ),
    (
        "fn.cos_null_property",
        "vecfn",
        "MATCH (m:Memory {id: 1}) RETURN vector.similarity.cosine(m.nothing, [1.0, 0.0]) AS s",
        {},
        False,
        [],
    ),
    ("fn.cos_dim", "vecfn", "RETURN vector.similarity.cosine([1.0, 0.0, 0.0], [1.0, 0.0]) AS s", {}, False, []),
    (
        "fn.cos_dim_property",
        "vecfn",
        "MATCH (m:Memory {id: 1}) RETURN vector.similarity.cosine(m.embedding, $e) AS s",
        {"e": [1.0, 2.0]},
        False,
        [],
    ),
    ("fn.cos_zero", "vecfn", "RETURN vector.similarity.cosine([0.0, 0.0], [1.0, 0.0]) AS s", {}, False, []),
    ("fn.cos_empty", "vecfn", "RETURN vector.similarity.cosine([], []) AS s", {}, False, []),
    ("fn.cos_zero_dim", "vecfn", "RETURN vector.similarity.cosine([0.0, 0.0], [1.0]) AS s", {}, False, []),
    ("fn.cos_empty_dim", "vecfn", "RETURN vector.similarity.cosine([], [1.0]) AS s", {}, False, []),
    ("fn.euc_zero", "vecfn", "RETURN vector.similarity.euclidean([0.0, 0.0], [0.0, 0.0]) AS s", {}, False, []),
    ("fn.euc_empty", "vecfn", "RETURN vector.similarity.euclidean([], []) AS s", {}, False, []),
    ("fn.cos_text", "vecfn", "RETURN vector.similarity.cosine('ab', [1.0]) AS s", {}, False, []),
    ("fn.cos_text_element", "vecfn", "RETURN vector.similarity.cosine([1.0, 'a'], [1.0, 2.0]) AS s", {}, False, []),
    ("fn.cos_one_arg", "vecfn", "RETURN vector.similarity.cosine([1.0]) AS s", {}, False, []),
    (
        "fn.euc_round",
        "vecfn",
        "MATCH (m:Memory) RETURN m.id AS id, round(vector.similarity.euclidean(m.embedding, $e) * 10000) AS s ORDER BY id",
        {"e": E1},
        True,
        [],
    ),
    (
        "fn.euc_order",
        "vecfn",
        "MATCH (m:Memory) RETURN m.id AS id ORDER BY vector.similarity.euclidean(m.embedding, $e) DESC LIMIT 3",
        {"e": E2},
        True,
        [],
    ),
    (
        "fn.euc_literals",
        "vecfn",
        "RETURN vector.similarity.euclidean([1.0, 0.0], [1.0, 0.0]) AS same, round(vector.similarity.euclidean([0, 0], [3, 4]) * 1000000) AS apart",
        {},
        False,
        [],
    ),
    ("fn.euc_null", "vecfn", "RETURN vector.similarity.euclidean([1.0], null) AS s", {}, False, []),
    ("fn.euc_dim", "vecfn", "RETURN vector.similarity.euclidean([1.0, 0.0, 0.0], [1.0, 0.0]) AS s", {}, False, []),
    ("fn.dot_literals", "vecfn", "RETURN vector.similarity.dot([1.0, 0.0], [1.0, 0.0]) AS s", {}, False, []),
    (
        "q.any_literal",
        "quantifier",
        "RETURN any(x IN [1, 2, 3] WHERE x > 2) AS a, any(x IN [1, 2] WHERE x > 2) AS b, any(x IN [] WHERE x > 2) AS c",
        {},
        False,
        [],
    ),
    (
        "q.all_literal",
        "quantifier",
        "RETURN all(x IN [3, 4] WHERE x > 2) AS a, all(x IN [1, 4] WHERE x > 2) AS b, all(x IN [] WHERE x > 2) AS c",
        {},
        False,
        [],
    ),
    (
        "q.none_literal",
        "quantifier",
        "RETURN none(x IN [1, 2] WHERE x > 2) AS a, none(x IN [1, 3] WHERE x > 2) AS b, none(x IN [] WHERE x > 2) AS c",
        {},
        False,
        [],
    ),
    (
        "q.single_literal",
        "quantifier",
        "RETURN single(x IN [1, 3] WHERE x > 2) AS a, single(x IN [3, 4] WHERE x > 2) AS b, single(x IN [1, 2] WHERE x > 2) AS c, single(x IN [] WHERE x > 2) AS d",
        {},
        False,
        [],
    ),
    (
        "q.any_nulls",
        "quantifier",
        "RETURN any(x IN [1, null] WHERE x > 2) AS a, any(x IN [3, null] WHERE x > 2) AS b, any(x IN [null] WHERE x > 2) AS c",
        {},
        False,
        [],
    ),
    (
        "q.all_nulls",
        "quantifier",
        "RETURN all(x IN [1, null] WHERE x > 2) AS a, all(x IN [3, null] WHERE x > 2) AS b, all(x IN [null] WHERE x > 2) AS c",
        {},
        False,
        [],
    ),
    (
        "q.none_nulls",
        "quantifier",
        "RETURN none(x IN [1, null] WHERE x > 2) AS a, none(x IN [3, null] WHERE x > 2) AS b, none(x IN [null] WHERE x > 2) AS c",
        {},
        False,
        [],
    ),
    (
        "q.single_nulls",
        "quantifier",
        "RETURN single(x IN [3, null] WHERE x > 2) AS a, single(x IN [1, null] WHERE x > 2) AS b, single(x IN [3, 4, null] WHERE x > 2) AS c, single(x IN [null] WHERE x > 2) AS d",
        {},
        False,
        [],
    ),
    (
        "q.null_list",
        "quantifier",
        "RETURN any(x IN null WHERE x > 2) AS a, all(x IN null WHERE x > 2) AS b, none(x IN null WHERE x > 2) AS c, single(x IN null WHERE x > 2) AS d",
        {},
        False,
        [],
    ),
    (
        "q.param",
        "quantifier",
        "RETURN any(x IN $l WHERE x = 2) AS a, all(x IN $l WHERE x = 2) AS b",
        {"l": [2, 2, 3]},
        False,
        [],
    ),
    (
        "q.strings",
        "quantifier",
        "RETURN any(s IN ['ab', 'cd'] WHERE s CONTAINS 'd') AS a, all(s IN $l WHERE s STARTS WITH 'a') AS b",
        {"l": ["ab", "ac"]},
        False,
        [],
    ),
    (
        "q.outer_variable",
        "quantifier",
        "MATCH (m:Memory {id: 3}) RETURN any(x IN [1, 2, 3] WHERE x = m.id) AS a, all(x IN [3, 3] WHERE x = m.id) AS b",
        {},
        False,
        [],
    ),
    (
        "q.property_list",
        "quantifier",
        "MATCH (m:Memory) WHERE any(x IN m.embedding WHERE x > 0.9) RETURN m.id AS id ORDER BY id",
        {},
        False,
        [],
    ),
    (
        "q.collect_where",
        "quantifier",
        "MATCH (m:Memory) OPTIONAL MATCH (m)-[:ABOUT]->(t:Topic) WITH m, collect(t.name) AS ts WHERE m.kind = 'task' OR any(x IN ts WHERE x CONTAINS 'cook') RETURN m.id AS id ORDER BY id",
        {},
        False,
        [],
    ),
    (
        "q.collect_all",
        "quantifier",
        "MATCH (t:Topic) OPTIONAL MATCH (m:Memory)-[:ABOUT]->(t) WITH t, collect(m.kind) AS ks WHERE all(k IN ks WHERE k = 'fact') RETURN t.name AS name ORDER BY name",
        {},
        False,
        [],
    ),
    (
        "q.nested",
        "quantifier",
        "RETURN any(x IN [1, 2] WHERE any(y IN [2, 3] WHERE x = y)) AS a, all(x IN [1, 2] WHERE any(y IN [2, 3] WHERE x = y)) AS b",
        {},
        False,
        [],
    ),
    (
        "q.in_return_rows",
        "quantifier",
        "MATCH (m:Memory) WHERE m.id <= 3 RETURN m.id AS id, none(x IN m.embedding WHERE x > 0.9) AS none_high ORDER BY id",
        {},
        False,
        [],
    ),
    ("q.shadow", "quantifier", "WITH 5 AS x RETURN any(x IN [1, 2] WHERE x = 1) AS a, x", {}, False, []),
    ("q.not_a_list", "quantifier", "RETURN any(x IN 5 WHERE x > 2) AS a", {}, False, []),
    ("q.predicate_not_bool", "quantifier", "RETURN any(x IN [1, 2] WHERE x + 1) AS a", {}, False, []),
    ("q.no_where", "quantifier", "RETURN any(x IN [true, false]) AS a", {}, False, []),
    (
        "d.dates",
        "duration",
        "RETURN duration.inDays(date('2026-01-01'), date('2026-03-01')).days AS d, duration.inDays(date('2026-03-01'), date('2026-01-01')).days AS back, duration.inDays(date('2026-03-01'), date('2026-03-01')).days AS same",
        {},
        False,
        [],
    ),
    (
        "d.leap",
        "duration",
        "RETURN duration.inDays(date('2024-02-28'), date('2024-03-01')).days AS leap, duration.inDays(date('2023-02-28'), date('2023-03-01')).days AS common",
        {},
        False,
        [],
    ),
    (
        "d.datetimes",
        "duration",
        "RETURN duration.inDays(date(datetime('2026-01-31T23:00:00Z')), date(datetime('2026-02-02T01:00:00Z'))).days AS d",
        {},
        False,
        [],
    ),
    (
        "d.local",
        "duration",
        "RETURN duration.inDays(date(localdatetime('2026-01-31T23:00:00')), date(localdatetime('2026-02-02T01:00:00'))).days AS d",
        {},
        False,
        [],
    ),
    (
        "d.offset",
        "duration",
        "RETURN duration.inDays(date(datetime('2026-01-31T23:00:00-05:00')), date(datetime('2026-02-02T01:00:00+09:00'))).days AS d",
        {},
        False,
        [],
    ),
    (
        "d.null",
        "duration",
        "RETURN duration.inDays(date(null), date('2026-01-01')).days AS a, duration.inDays(date('2026-01-01'), null).days AS b",
        {},
        False,
        [],
    ),
    (
        "d.where_order",
        "duration",
        "MATCH (m:Memory) WHERE duration.inDays(date('2026-01-01'), date('2026-01-10')).days > m.id RETURN m.id AS id ORDER BY duration.inDays(date('2026-01-01'), date('2026-01-10')).days - m.id, id LIMIT 3",
        {},
        False,
        [],
    ),
    ("d.not_dates", "duration", "RETURN duration.inDays(1, 2).days AS d", {}, False, []),
    (
        "d.months",
        "duration",
        "RETURN duration.inDays(date('2026-01-31'), date('2026-03-01')).months AS m",
        {},
        False,
        [],
    ),
    (
        "vec.alone",
        "vector",
        f"CALL {VQ}('memory_embedding', $k, $e) YIELD node, score RETURN node.id AS id, score ORDER BY score DESC",
        {"k": 3, "e": E1},
        True,
        ["score"],
    ),
    (
        "vec.threshold_filter",
        "vector",
        f"CALL {VQ}('memory_embedding', $limit, $embedding) YIELD node, score WHERE score >= $threshold AND node.kind = $kind RETURN node AS m, score ORDER BY score DESC",
        {"limit": 6, "embedding": E1, "threshold": 0.8, "kind": "fact"},
        True,
        ["score"],
    ),
    (
        "vec.match_after",
        "vector",
        f"CALL {VQ}('memory_embedding', 4, $e) YIELD node AS m, score MATCH (m)-[:ABOUT]->(t:Topic) RETURN m.id AS id, t.name AS topic, score ORDER BY score DESC",
        {"e": E2},
        True,
        ["score"],
    ),
    (
        "vec.round",
        "vector",
        f"CALL {VQ}('memory_embedding', 2, $embedding) YIELD node, score RETURN node.id AS id, round(score, 3) AS score",
        {"embedding": E2},
        False,
        ["score"],
    ),
    ("vec.standalone", "vector", f"CALL {VQ}('memory_embedding', 2, $e)", {"e": E1}, False, ["score"]),
    (
        "vec.no_index",
        "vector",
        f"CALL {VQ}('memory_text', 2, $e) YIELD node RETURN node.id AS id",
        {"e": E1},
        False,
        [],
    ),
    # the SEARCH subclause of Cypher 25 (#160): the filter inside it selects the rows that are ranked
    (
        "search.unfiltered",
        "search",
        "MATCH (m:Memory) SEARCH m IN (VECTOR INDEX memory_embedding FOR $e LIMIT 3) SCORE AS score RETURN m.id AS id, score ORDER BY score DESC",
        {"e": E1},
        True,
        ["score"],
    ),
    (
        "search.filter_literal",
        "search",
        "MATCH (m:Memory) SEARCH m IN (VECTOR INDEX memory_embedding FOR $e WHERE m.kind = 'fact' LIMIT 3) SCORE AS score RETURN m.id AS id, score ORDER BY score DESC",
        {"e": E1},
        True,
        ["score"],
    ),
    (
        "search.filter_parameter",
        "search",
        "MATCH (m:Memory) SEARCH m IN (VECTOR INDEX memory_embedding FOR $e WHERE m.kind = $kind LIMIT $k) SCORE AS score RETURN m.id AS id, score ORDER BY score DESC",
        {"e": E2, "kind": "note", "k": 2},
        True,
        ["score"],
    ),
    (
        "search.filter_fewer_than_k",
        "search",
        "MATCH (m:Memory) SEARCH m IN (VECTOR INDEX memory_embedding FOR $e WHERE m.kind = 'event' LIMIT 5) SCORE AS score RETURN m.id AS id, score ORDER BY score DESC",
        {"e": E1},
        True,
        ["score"],
    ),
    (
        "search.filter_none",
        "search",
        "MATCH (m:Memory) SEARCH m IN (VECTOR INDEX memory_embedding FOR $e WHERE m.kind = 'nothing' LIMIT 5) SCORE AS score RETURN m.id AS id, score",
        {"e": E1},
        False,
        ["score"],
    ),
    (
        "search.filter_in",
        "search",
        "MATCH (m:Memory) SEARCH m IN (VECTOR INDEX memory_embedding FOR $e WHERE m.kind IN ['task', 'event'] LIMIT 3) SCORE AS score RETURN m.id AS id, score ORDER BY score DESC",
        {"e": E2},
        True,
        ["score"],
    ),
    (
        "search.filter_and",
        "search",
        "MATCH (m:Memory) SEARCH m IN (VECTOR INDEX memory_embedding FOR $e WHERE m.kind = 'fact' AND m.id > 2 LIMIT 3) SCORE AS score RETURN m.id AS id, score ORDER BY score DESC",
        {"e": E1},
        True,
        ["score"],
    ),
    (
        "search.where_after",
        "search",
        "MATCH (m:Memory) SEARCH m IN (VECTOR INDEX memory_embedding FOR $e WHERE m.kind = 'fact' LIMIT 4) SCORE AS score WHERE m.id > 2 RETURN m.id AS id, score ORDER BY score DESC",
        {"e": E1},
        True,
        ["score"],
    ),
    (
        "search.where_before",
        "search",
        "MATCH (m:Memory) WHERE m.id > 2 SEARCH m IN (VECTOR INDEX memory_embedding FOR $e LIMIT 4) SCORE AS score RETURN m.id AS id, score ORDER BY score DESC",
        {"e": E1},
        True,
        ["score"],
    ),
    (
        "search.no_score",
        "search",
        "MATCH (m:Memory) SEARCH m IN (VECTOR INDEX memory_embedding FOR $e WHERE m.kind = 'fact' LIMIT 2) RETURN m.id AS id ORDER BY id",
        {"e": E1},
        True,
        [],
    ),
    (
        "search.return_node",
        "search",
        "MATCH (m:Memory) SEARCH m IN (VECTOR INDEX memory_embedding FOR $e WHERE m.kind = 'task' LIMIT 2) SCORE AS score RETURN m, score ORDER BY score DESC",
        {"e": E2},
        True,
        ["score"],
    ),
    (
        "search.then_match",
        "search",
        "MATCH (m:Memory) SEARCH m IN (VECTOR INDEX memory_embedding FOR $e WHERE m.kind = 'fact' LIMIT 3) SCORE AS score MATCH (m)-[:ABOUT]->(t:Topic) RETURN m.id AS id, t.name AS topic, score ORDER BY score DESC",
        {"e": E1},
        True,
        ["score"],
    ),
    (
        "search.limit_zero",
        "search",
        "MATCH (m:Memory) SEARCH m IN (VECTOR INDEX memory_embedding FOR $e WHERE m.kind = 'fact' LIMIT 0) SCORE AS score RETURN m.id AS id",
        {"e": E1},
        False,
        [],
    ),
    (
        "search.no_index",
        "search",
        "MATCH (m:Memory) SEARCH m IN (VECTOR INDEX nope FOR $e LIMIT 2) SCORE AS score RETURN m.id AS id",
        {"e": E1},
        False,
        [],
    ),
    (
        "search.wrong_label",
        "search",
        "MATCH (t:Topic) SEARCH t IN (VECTOR INDEX memory_embedding FOR $e LIMIT 2) SCORE AS score RETURN t.id AS id",
        {"e": E1},
        False,
        [],
    ),
]
# Searches of indexes that the case's setup creates with CREATE FULLTEXT INDEX or CREATE VECTOR
# INDEX (#119), with the fixture's own indexes dropped first, since Neo4j keeps one full-text index
# per schema: id, group, setup, statement, params, ordered, score columns
CREATED_TEXT = "CREATE FULLTEXT INDEX created_text IF NOT EXISTS FOR (m:Memory) ON EACH [m.text]"
CREATED_CJK = (
    "CREATE FULLTEXT INDEX created_cjk IF NOT EXISTS FOR (m:Memory) ON EACH [m.text, m.kind] "
    "OPTIONS {indexConfig: {`fulltext.analyzer`: 'cjk'}}"
)
CREATED_COS = (
    "CREATE VECTOR INDEX created_embedding IF NOT EXISTS FOR (m:Memory) ON m.embedding "
    "OPTIONS {indexConfig: {`vector.dimensions`: 4, `vector.similarity_function`: 'cosine'}}"
)
CREATED_L2 = (
    "CREATE VECTOR INDEX created_l2 IF NOT EXISTS FOR (m:Memory) ON (m.embedding) "
    "OPTIONS {indexConfig: {`vector.dimensions`: 4, `vector.similarity_function`: 'euclidean'}}"
)
CREATED = [
    (
        "created.ft",
        "created",
        [CREATED_TEXT],
        f"CALL {FT}('created_text', $q) YIELD node, score RETURN node.id AS id, score ORDER BY score DESC",
        {"q": "database"},
        True,
        ["score"],
    ),
    (
        "created.ft_filter",
        "created",
        [CREATED_TEXT],
        f"CALL {FT}('created_text', $q) YIELD node, score WHERE node.kind = $kind RETURN node.text AS text ORDER BY score DESC",
        {"q": "database", "kind": "fact"},
        True,
        [],
    ),
    (
        "created.cjk_zh3",
        "created",
        [CREATED_CJK],
        f"CALL {FT}('created_cjk', $q) YIELD node RETURN node.id AS id",
        {"q": "数据库"},
        False,
        [],
    ),
    (
        "created.cjk_ko2",
        "created",
        [CREATED_CJK],
        f"CALL {FT}('created_cjk', $q) YIELD node RETURN node.id AS id",
        {"q": "서울"},
        False,
        [],
    ),
    (
        "created.vec",
        "created",
        [CREATED_COS],
        f"CALL {VQ}('created_embedding', $k, $e) YIELD node, score RETURN node.id AS id, score ORDER BY score DESC",
        {"k": 3, "e": E1},
        True,
        ["score"],
    ),
    (
        "created.vec_match_after",
        "created",
        [CREATED_COS],
        f"CALL {VQ}('created_embedding', 4, $e) YIELD node AS m, score MATCH (m)-[:ABOUT]->(t:Topic) RETURN m.id AS id, t.name AS topic, score ORDER BY score DESC",
        {"e": E2},
        True,
        ["score"],
    ),
    (
        "created.vec_euclidean",
        "created",
        [CREATED_L2],
        f"CALL {VQ}('created_l2', 3, $e) YIELD node, score RETURN node.id AS id, score ORDER BY score DESC",
        {"e": E2},
        True,
        ["score"],
    ),
    (
        "created.dropped",
        "created",
        [CREATED_TEXT, "DROP INDEX created_text"],
        f"CALL {FT}('created_text', $q) YIELD node RETURN node.id AS id",
        {"q": "database"},
        False,
        [],
    ),
    ("created.drop", "created", [CREATED_COS], "DROP INDEX created_embedding", {}, False, []),
]


def drop_indexes(s):
    for rec in s.run("SHOW INDEXES YIELD name, type WHERE type IN ['FULLTEXT', 'VECTOR'] RETURN name").data():
        s.run(f"DROP INDEX `{rec['name']}`").consume()


def enc(v):
    if isinstance(v, Node):
        return {"$node": {"labels": sorted(v.labels), "properties": {k: enc(x) for k, x in sorted(v.items())}}}
    if isinstance(v, Relationship):
        return {"$relationship": {"type": v.type, "properties": {k: enc(x) for k, x in sorted(v.items())}}}
    if isinstance(v, (list, tuple)):
        return [enc(x) for x in v]
    if isinstance(v, dict):
        return {k: enc(x) for k, x in v.items()}
    return v


def lit(v):
    return "'" + v.replace("'", "''") + "'" if isinstance(v, str) else json.dumps(v)


def write_fixture():
    d = OUT / "memory"
    d.mkdir(parents=True, exist_ok=True)
    (d / "schema.sql").write_text(
        "CREATE TABLE topic(id INTEGER PRIMARY KEY, name TEXT NOT NULL);\n"
        "CREATE TABLE memory(id INTEGER PRIMARY KEY, text TEXT NOT NULL, kind TEXT NOT NULL,\n"
        "  topic_id INTEGER NOT NULL REFERENCES topic(id), embedding BLOB NOT NULL);\n"
        "-- the indexes that the search procedures read, by the names of the mapping\n"
        "CREATE VIRTUAL TABLE memory_text USING fts5(text, content='memory', content_rowid='id');\n"
        "CREATE VIRTUAL TABLE memory_cjk USING fts5(text, kind, content='memory', content_rowid='id', tokenize='trigram');\n"
        "CREATE VIRTUAL TABLE memory_vec USING vec1(vector);\n"
    )
    rows = [f"INSERT INTO topic VALUES({i}, {lit(n)});" for i, n in TOPICS]
    rows += [
        f"INSERT INTO memory VALUES({i}, {lit(t)}, {lit(k)}, {tp}, vec1_from_json({lit(json.dumps(e))}));"
        for i, t, k, tp, e in MEMORIES
    ]
    rows += [
        "INSERT INTO memory_text(memory_text) VALUES('rebuild');",
        "INSERT INTO memory_cjk(memory_cjk) VALUES('rebuild');",
        "INSERT INTO memory_vec(rowid, vector) SELECT id, embedding FROM memory;",
        "INSERT INTO memory_vec(cmd, arg) VALUES('rebuild', '{index:\"flat\", distance:\"cos\"}');",
    ]
    (d / "data.sql").write_text("\n".join(rows) + "\n")

    def prop(n, t):
        return {"name": n, "column": n, "type": t}

    mapping = {
        "nodes": [
            {
                "table": "topic",
                "labels": ["Topic"],
                "key": ["id"],
                "properties": [prop("id", "integer"), prop("name", "string")],
            },
            {
                "table": "memory",
                "labels": ["Memory"],
                "key": ["id"],
                "properties": [
                    prop("id", "integer"),
                    prop("text", "string"),
                    prop("kind", "string"),
                    prop("embedding", "vector"),
                ],
            },
        ],
        "relationships": [
            {
                "type": "ABOUT",
                "kind": "foreign_key",
                "table": "memory",
                "key": ["id"],
                "from": {"table": "memory", "columns": ["id"]},
                "to": {"table": "topic", "columns": ["topic_id"]},
                "properties": [],
            }
        ],
        "search": [
            {
                "name": "memory_text",
                "kind": "fulltext",
                "table": "memory",
                "search_table": "memory_text",
                "columns": ["text"],
            },
            {
                "name": "memory_cjk",
                "kind": "fulltext",
                "table": "memory",
                "search_table": "memory_cjk",
                "columns": ["text", "kind"],
            },
            {
                "name": "memory_embedding",
                "kind": "vector",
                "similarity": "cosine",
                "table": "memory",
                "search_table": "memory_vec",
                "columns": ["vector"],
                "node_column": "embedding",
            },
        ],
        "needs": ["vec1"],
    }
    (d / "mapping.json").write_text(json.dumps(mapping, indent=1, ensure_ascii=False) + "\n")


def check_no_ties():
    def cos(a, b):
        return sum(x * y for x, y in zip(a, b)) / math.sqrt(sum(x * x for x in a) * sum(y * y for y in b))

    for e in (E1, E2):
        s = sorted(((1 + cos(m[4], e)) / 2 for m in MEMORIES), reverse=True)
        gaps = [a - b for a, b in zip(s, s[1:7])]
        assert min(gaps) > 1e-4, (e, s[:7])


def sorted_by_score(case):
    """The expected rows of a case with each score column replaced by the order it gives."""
    expected = case["expected"]
    if not expected.get("ok") or not case.get("scores"):
        return expected
    rows = expected["rows"]
    for i, column in enumerate(expected["columns"]):
        if column in case["scores"]:
            order = sorted(range(len(rows)), key=lambda r: rows[r][i])
            ranks = {r: n for n, r in enumerate(order)}
            rows = [row[:i] + [ranks[r]] + row[i + 1 :] for r, row in enumerate(rows)]
    return {**expected, "rows": rows}


def compare(committed, recorded):
    """Print each difference between two recordings; the number of differences."""
    differ = 0
    old = {c["id"]: c for c in map(json.loads, (committed / "cases.jsonl").read_text(encoding="utf-8").splitlines())}
    new = {c["id"]: c for c in map(json.loads, (recorded / "cases.jsonl").read_text(encoding="utf-8").splitlines())}
    for cid in sorted(old.keys() | new.keys()):
        if cid not in old or cid not in new:
            print(f"differs: {cid} is only in the {'recording' if cid in new else 'committed file'}")
            differ += 1
        elif sorted_by_score(old[cid]) != sorted_by_score(new[cid]):
            print(f"differs: {cid}\n recorded: {json.dumps(new[cid]['expected'], ensure_ascii=False)[:300]}")
            differ += 1
    for name in ("schema.sql", "data.sql", "mapping.json"):
        if (committed / "memory" / name).read_text(encoding="utf-8") != (recorded / "memory" / name).read_text(
            encoding="utf-8"
        ):
            print(f"differs: fixtures/search/memory/{name}")
            differ += 1
    return differ


def main():
    global OUT
    url, password = sys.argv[1], sys.argv[2]
    check = "--check" in sys.argv
    committed = OUT
    if check:
        OUT = Path(tempfile.mkdtemp(prefix="hdbsearch-"))
    check_no_ties()
    write_fixture()
    drv = GraphDatabase.driver(url, auth=("neo4j", password))
    with drv.session() as s:
        s.run("MATCH (n) DETACH DELETE n").consume()
        for i, n in TOPICS:
            s.run("CREATE (:Topic {id: $i, name: $n})", i=i, n=n).consume()
        for i, t, k, tp, e in MEMORIES:
            s.run(
                "MATCH (t:Topic {id: $tp}) CREATE (:Memory {id: $i, text: $t, kind: $k, embedding: $e})-[:ABOUT]->(t)",
                i=i,
                t=t,
                k=k,
                tp=tp,
                e=e,
            ).consume()
        s.run("CREATE FULLTEXT INDEX memory_text IF NOT EXISTS FOR (m:Memory) ON EACH [m.text]").consume()
        # Neo4j keeps one full-text index per schema, so the CJK one covers kind too
        s.run(
            "CREATE FULLTEXT INDEX memory_cjk IF NOT EXISTS FOR (m:Memory) ON EACH [m.text, m.kind] "
            "OPTIONS {indexConfig: {`fulltext.analyzer`: 'cjk'}}"
        ).consume()
        # `WITH [m.kind, m.id]` declares the properties that a filter inside SEARCH may read (#160)
        s.run(
            "CREATE VECTOR INDEX memory_embedding IF NOT EXISTS FOR (m:Memory) ON m.embedding WITH [m.kind, m.id] "
            "OPTIONS {indexConfig: {`vector.dimensions`: 4, `vector.similarity_function`: 'cosine'}}"
        ).consume()
        s.run("CALL db.awaitIndexes(120)").consume()
        out = []
        for cid, group, stmt, params, ordered, scores in CASES:
            tx = s.begin_transaction()
            try:
                res = tx.run(stmt, params)
                cols = list(res.keys())
                rows = [[enc(r[c]) for c in cols] for r in res]
                expected = {"ok": True, "columns": cols, "rows": rows}
            except Neo4jError as e:
                expected = {"ok": False, "code": e.code, "class": e.code.rsplit(".", 1)[-1], "message": e.message}
            finally:
                tx.rollback()
            case = {
                "id": cid,
                "suite": "search",
                "group": group,
                "fixture": "memory",
                "statement": stmt,
                "params": params,
                "ordered": ordered,
            }
            if scores:
                case["scores"] = scores
            case["expected"] = expected
            out.append(json.dumps(case, ensure_ascii=False))
            print(cid, json.dumps(expected, ensure_ascii=False)[:300])
        for cid, group, setup, stmt, params, ordered, scores in CREATED:
            drop_indexes(s)
            for st in setup:
                s.run(st).consume()
            s.run("CALL db.awaitIndexes(120)").consume()
            try:
                res = s.run(stmt, params)
                cols = list(res.keys())
                rows = [[enc(r[c]) for c in cols] for r in res]
                expected = {"ok": True, "columns": cols, "rows": rows}
            except Neo4jError as e:
                expected = {"ok": False, "code": e.code, "class": e.code.rsplit(".", 1)[-1], "message": e.message}
            case = {
                "id": cid,
                "suite": "search",
                "group": group,
                "fixture": "memory",
                "statement": stmt,
                "setup": setup,
                "params": params,
                "ordered": ordered,
            }
            if scores:
                case["scores"] = scores
            case["expected"] = expected
            out.append(json.dumps(case, ensure_ascii=False))
            print(cid, json.dumps(expected, ensure_ascii=False)[:300])
        drop_indexes(s)
    drv.close()
    (OUT / "cases.jsonl").write_text("\n".join(out) + "\n")
    if check:
        differ = compare(committed, OUT)
        print(f"checked {len(out)} cases in {OUT}; {differ} differ")
        sys.exit(1 if differ else 0)


if __name__ == "__main__":
    main()

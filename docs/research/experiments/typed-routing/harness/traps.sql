-- One statement per line. They read the tables of `traps-schema.sql`.
-- quoted names, and "x" read as a string when no column has that name
SELECT "a", `b`, [c], t."d" FROM "t"
SELECT "nope" FROM t
SELECT a = "abc", "a b" || 'x' FROM t
SELECT 'it''s', "it""s" FROM t
SELECT x'0aFF', X'', 'a' || x'41' FROM t
SELECT a FROM t WHERE b = 'x' AND c = "true"
SELECT true, false, TRUE IS true, a IS TRUE, a IS NOT FALSE FROM t
SELECT "true", `false`, [true] FROM t
-- NOT precedence
SELECT NOT a = b FROM t
SELECT NOT a IS NULL FROM t
SELECT NOT a IN (1, 2) FROM t
SELECT NOT a BETWEEN b AND c FROM t
SELECT NOT a LIKE b AND c FROM t
SELECT NOT EXISTS (SELECT 1) AND a FROM t
SELECT NOT NOT a FROM t
SELECT a AND NOT b OR c FROM t
SELECT a = NOT b FROM t
SELECT a + NOT b FROM t
-- comparisons
SELECT a < b < c FROM t
SELECT a = b = c FROM t
SELECT a < b = c > d FROM t
SELECT a == b != c <> d FROM t
SELECT a = b < c, a < b = c FROM t
SELECT a << b < c >> d & a | b FROM t
SELECT a < b | c, a | b < c, a & b = c FROM t
-- IS
SELECT a IS b, a IS NOT b FROM t
SELECT a IS NOT DISTINCT FROM b, a IS DISTINCT FROM b FROM t
SELECT a IS NOT NOT b FROM t
SELECT a IS b IS c, a IS NOT b = c FROM t
SELECT a ISNULL, a NOTNULL, a NOT NULL, a IS NULL, a IS NOT NULL FROM t
SELECT a + b ISNULL, a = b NOTNULL, NOT a NOTNULL FROM t
SELECT a IS NULL = 0, a = 0 IS NULL FROM t
SELECT a IS NOT b BETWEEN c AND d FROM t
-- BETWEEN
SELECT a BETWEEN b AND c AND d FROM t
SELECT a BETWEEN b = c AND d FROM t
SELECT a BETWEEN b AND c = d FROM t
SELECT a BETWEEN b < c AND d < e FROM t
SELECT a NOT BETWEEN b AND c OR d FROM t
SELECT a BETWEEN b BETWEEN c AND d AND e FROM t
SELECT a = b BETWEEN c AND d FROM t
SELECT a BETWEEN b IS c AND d FROM t
SELECT a BETWEEN b IN (c) AND d FROM t
SELECT a BETWEEN b LIKE c AND d FROM t
SELECT a BETWEEN b + c AND d * e FROM t
-- unary operators, ||, and literals at the limits
SELECT - a || b, -(a || b), ~a || b, +a || b FROM t
SELECT a || b * c, a * b || c, a || b + c FROM t
SELECT ~a, ~ -a, - ~a, - - a, + - + a, -a*b FROM t
SELECT - - 1, - -1, -(-1), +-+1 FROM t
SELECT -9223372036854775808, 9223372036854775807, 9223372036854775808 FROM t
SELECT - 9223372036854775808, -(9223372036854775808), - - 9223372036854775808 FROM t
SELECT 0x7fffffffffffffff, 0xffffffffffffffff, -0x1 FROM t
SELECT 1e999, -1e999, .5, 5., 5e+3, 1_000, 0.0, -0.0 FROM t
SELECT - a COLLATE nocase, NOT a COLLATE nocase FROM t
-- -> and ->>
SELECT j -> '$.a' ->> 'b', j ->> '$.a' = 1 FROM t
SELECT j -> 'a' || b, b || j -> 'a', - j -> 'a', j -> 'a' * 2 FROM t
-- COLLATE and ESCAPE
SELECT a = b COLLATE nocase, a COLLATE nocase = b, a || b COLLATE rtrim FROM t
SELECT a BETWEEN b COLLATE nocase AND c, a IN (b) COLLATE nocase FROM t
SELECT a LIKE b ESCAPE '!', a LIKE b ESCAPE '!' = c, a = b LIKE c ESCAPE '!' FROM t
SELECT a NOT LIKE b ESCAPE c || d FROM t
SELECT a LIKE b ESCAPE '!' AND c, a GLOB b, a NOT GLOB b FROM t
SELECT a LIKE b LIKE c, a LIKE b = c, a = b LIKE c FROM t
SELECT a LIKE b COLLATE nocase ESCAPE '!' FROM t
-- CASE, CAST, functions
SELECT CASE a WHEN b THEN c ELSE d END, CASE WHEN a THEN b END FROM t
SELECT CASE CASE a WHEN 1 THEN 2 END WHEN 2 THEN 'x' END FROM t
SELECT CAST(a AS integer), CAST(a AS VARCHAR(10)), CAST(a AS unsigned big int), CAST(a AS decimal(10, -2)) FROM t
SELECT CAST(a AS), CAST(-a AS text) FROM t
SELECT count(*), count(DISTINCT a), group_concat(a, ',' ORDER BY b DESC) FROM t
SELECT sum(a) FILTER (WHERE b > 0), max(a, b), "max"(a) FROM t
SELECT coalesce(a, b), iif(a, b, c), like(a, b), glob(a, b) FROM t
SELECT current_date IS NOT NULL, current_time IS NULL, current_timestamp > '' FROM t
-- row values and IN
SELECT (a, b) = (c, d), (a, b) < (c, d), (a, b) IN ((c, d), (1, 2)) FROM t
SELECT (a, b) IN (SELECT c, d FROM t), a IN (), a NOT IN () FROM t
SELECT a IN u, a IN (SELECT x FROM u) FROM t
SELECT a IN (1) = 0, a = b IN (0, 1), a IN (1) IN (0) FROM t
SELECT a FROM t WHERE (a, b) BETWEEN (1, 2) AND (3, 4)
-- comments and spacing
SELECT a -- x
+ b /* y * / */ * c FROM t
SELECT a/**/||/**/b FROM t /* open
SELECT 'a' 'b' FROM t
SELECT 'a'
SELECT a FROM t;
SELECT a - -b, a --b
-- windows
SELECT row_number() OVER (), sum(a) OVER (PARTITION BY b ORDER BY c) FROM t
SELECT sum(a) OVER w FROM t WINDOW w AS (ORDER BY b ROWS BETWEEN 1 PRECEDING AND CURRENT ROW EXCLUDE TIES)
SELECT sum(a) OVER (w ROWS UNBOUNDED PRECEDING) FROM t WINDOW w AS (PARTITION BY b ORDER BY c)
SELECT max(a) FILTER (WHERE b) OVER (ORDER BY c GROUPS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) FROM t
SELECT count(*) OVER (ORDER BY a RANGE BETWEEN 1 + 1 PRECEDING AND 2 FOLLOWING EXCLUDE NO OTHERS) FROM t
-- keywords used as names
SELECT key, match, "offset", row, action, plan, query FROM kw
SELECT window, over, filter, first, last, current, do, end, no, of, temp, view FROM kw
SELECT rows, range, partition, following, nulls, replace, rename, vacuum, rowid FROM kw
SELECT like, glob, regexp, left, right, outer, inner, cross, natural, full FROM kw
SELECT a AS key, b AS match, c over, d filter, e window FROM t
SELECT a window FROM t window
SELECT a left FROM t
SELECT a FROM t AS window
SELECT a FROM t indexed
SELECT sum(a) over FROM t
SELECT count(*) filter FROM t
SELECT a 'alias', b "alias two", c [three] FROM t
SELECT x FROM u WHERE x = 'ABC' ORDER BY x COLLATE binary DESC NULLS LAST
SELECT without, rowid, strict, generated, always, stored FROM kw
SELECT raise, cast FROM kw
SELECT cast FROM kw
SELECT within, ordered, if, exists FROM kw
-- joins, compounds, ordering
SELECT * FROM t, u WHERE t.a = u.id
SELECT * FROM t NATURAL LEFT OUTER JOIN t AS t2
SELECT * FROM t LEFT JOIN u ON t.a = u.id JOIN kw USING (a)
SELECT * FROM t RIGHT JOIN u ON 1 FULL JOIN t AS v ON 0
SELECT * FROM (t JOIN u ON 1) JOIN (kw JOIN t AS w ON 1) ON 0
SELECT * FROM t CROSS JOIN u ON t.a = u.id
SELECT a FROM t INDEXED BY ta WHERE a = 1
SELECT a FROM t NOT INDEXED WHERE a = 1
SELECT a FROM main.t
SELECT value FROM json_each('[1,2,3]') WHERE value > 1
SELECT a FROM t UNION SELECT b FROM t UNION ALL SELECT c FROM t EXCEPT SELECT d FROM t INTERSECT SELECT e FROM t ORDER BY 1
SELECT a FROM t ORDER BY 1 + 0, -1, +1, (1), b NULLS FIRST LIMIT 3, 2
SELECT a FROM t LIMIT -1 OFFSET 1 + 1
VALUES (1, 'a'), (NULL, 2.5)
SELECT * FROM (VALUES (1), (2)) WHERE column1 > 1
WITH RECURSIVE c(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM c WHERE n < 5) SELECT sum(n) FROM c
WITH x AS MATERIALIZED (SELECT a FROM t), y AS NOT MATERIALIZED (SELECT b FROM t) SELECT * FROM x, y
SELECT (WITH z AS (SELECT 1) SELECT * FROM z) FROM t
SELECT a, count(*) FROM t GROUP BY a HAVING count(*) > 1
SELECT DISTINCT a FROM t GROUP BY 1
SELECT ALL a FROM t
-- parameters
SELECT ?, ?1, :x, @y, $z FROM t

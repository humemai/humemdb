# Every text where today's rules and the typed version differ

## Today allows, typed refuses

- routing.rs: `SELECT avg(w) FROM v` (avg of anything but one INTEGER or REAL column)

## Typed allows, today refuses

### `min` or `max` in `HAVING` beside an integer `sum` (needs a DuckDB run)

- differential.rs: `SELECT sum(j) FROM e HAVING max(r) > 1000000`
  - today: a comparison compares a number with something that may be text, which SQLite and DuckDB do differently
- differential.rs: `SELECT sum(j) FROM big HAVING max(r) > 1000000`
  - today: a comparison compares a number with something that may be text, which SQLite and DuckDB do differently
- differential.rs: `SELECT g, sum(j) FROM big GROUP BY g HAVING max(r) > 1000000`
  - today: a comparison compares a number with something that may be text, which SQLite and DuckDB do differently
- differential.rs: `SELECT sum(j) FROM e HAVING min(r) > 1000000`
  - today: a comparison compares a number with something that may be text, which SQLite and DuckDB do differently
- differential.rs: `SELECT sum(j) FROM big HAVING min(r) > 1000000`
  - today: a comparison compares a number with something that may be text, which SQLite and DuckDB do differently
- differential.rs: `SELECT g, sum(j) FROM big GROUP BY g HAVING min(r) > 1000000`
  - today: a comparison compares a number with something that may be text, which SQLite and DuckDB do differently

### `sum` or `avg` over a derived column named like a column elsewhere (**wrong without a typed rewrite**)

- routing.rs: `SELECT avg(w) FROM (SELECT hits AS w FROM m) s`
  - today: `w` is defined by the statement and is also a numeric column, so where this use points is not the same in both engines
- routing.rs: `SELECT avg(w) FROM (SELECT hits w FROM m) s`
  - today: `w` is defined by the statement and is also a numeric column, so where this use points is not the same in both engines
- routing.rs: `SELECT avg(w) FROM (SELECT hits AS "w" FROM m) s`
  - today: `w` is defined by the statement and is also a numeric column, so where this use points is not the same in both engines
- routing.rs: `SELECT avg(w) FROM (SELECT w FROM (SELECT hits AS w FROM m) a) b`
  - today: `w` is defined by the statement and is also a numeric column, so where this use points is not the same in both engines
- routing.rs: `SELECT avg(w) FROM (SELECT hits AS w FROM m) a JOIN (SELECT 1 AS k) b`
  - today: `w` is defined by the statement and is also a numeric column, so where this use points is not the same in both engines
- routing.rs: `SELECT sum(w) FROM (SELECT hits AS w FROM big) s`
  - today: `w` is defined by the statement and is also a numeric column, so where this use points is not the same in both engines
- routing.rs: `SELECT avg(score) FROM (SELECT avg(score) AS score FROM t) s`
  - today: `score` is defined by the statement and is also a numeric column, so where this use points is not the same in both engines
- differential.rs: `SELECT sum(r) FROM (SELECT i AS r FROM e WHERE id < 7) q`
  - today: `r` is defined by the statement and is also a numeric column, so where this use points is not the same in both engines
- differential.rs: `SELECT sum(i) FROM (SELECT r AS i FROM e WHERE id < 7) q`
  - today: `i` is defined by the statement and is also a numeric column, so where this use points is not the same in both engines
- differential.rs: `SELECT avg(r) FROM (SELECT i AS r FROM e WHERE id < 7) q`
  - today: `r` is defined by the statement and is also a numeric column, so where this use points is not the same in both engines

### a name that is both a result name and a column, told apart by scope

- sql-extras: `SELECT m.id AS id, COUNT(r.id) AS n FROM memories m JOIN recalls r ON r.memory_id = m.id GROUP BY m.id ORDER BY n DESC, id ASC LIMIT 3`
  - today: `id` is defined by the statement and is also a numeric column, so where this use points is not the same in both engines
- sql-extras: `SELECT m.id AS id, COUNT(r.id) AS n FROM memories m JOIN recalls r ON r.memory_id = m.id GROUP BY m.id ORDER BY n DESC, m.id ASC LIMIT 3`
  - today: `id` is defined by the statement and is also a numeric column, so where this use points is not the same in both engines
- sql-extras: `SELECT t.id AS id, (SELECT q.price FROM quotes q WHERE q.sym = t.sym AND q.ts <= t.ts ORDER BY q.ts DESC LIMIT 1) AS price FROM trades t WHERE EXISTS (SELECT 1 FROM quotes q WHERE q.sym = t.sym AND q.ts <= t.ts) ORDER BY t.id`
  - today: `id` is defined by the statement and is also a numeric column, so where this use points is not the same in both engines
- sql-extras: `SELECT m.sensor_id, MIN(r.ts) AS ts, m.mv AS value FROM (SELECT sensor_id, MAX(value) AS mv FROM readings GROUP BY sensor_id) m JOIN readings r ON r.sensor_id = m.sensor_id AND r.value = m.mv GROUP BY m.sensor_id, m.mv ORDER BY m.sensor_id`
  - today: `value` is defined by the statement and is also a numeric column, so where this use points is not the same in both engines
- sql-extras: `SELECT m.sensor_id, MIN(m.ts) AS ts, m.value AS value FROM readings m JOIN (SELECT sensor_id, MAX(value) AS mv FROM readings GROUP BY sensor_id) x ON m.sensor_id = x.sensor_id AND m.value = x.mv GROUP BY m.sensor_id, m.value ORDER BY m.sensor_id`
  - today: `value` is defined by the statement and is also a numeric column, so where this use points is not the same in both engines
- sql-extras: `SELECT r.sensor_id AS sensor_id, COUNT(*) AS n FROM readings r JOIN ( SELECT sensor_id, AVG(value) AS avg_value FROM readings GROUP BY sensor_id ) a ON a.sensor_id = r.sensor_id WHERE r.value > a.avg_value GROUP BY r.sensor_id ORDER BY r.sensor_id`
  - today: `sensor_id` is defined by the statement and is also a numeric column, so where this use points is not the same in both engines
- sql-extras: `SELECT s.id AS sensor_id, COUNT(r.ts) AS n FROM sensors s LEFT JOIN (SELECT sensor_id, AVG(value) AS avg_value FROM readings GROUP BY sensor_id) a ON a.sensor_id = s.id LEFT JOIN readings r ON r.sensor_id = s.id AND r.value > a.avg_value GROUP BY s.id ORDER BY s.id`
  - today: `sensor_id` is defined by the statement and is also a numeric column, so where this use points is not the same in both engines
- sql-extras: `SELECT s.id AS sensor_id, COUNT(r.value) AS n FROM sensors s LEFT JOIN (SELECT sensor_id, AVG(value) AS avg_value FROM readings GROUP BY sensor_id) a ON a.sensor_id = s.id LEFT JOIN readings r ON r.sensor_id = s.id AND r.value > a.avg_value GROUP BY s.id ORDER BY s.id`
  - today: `sensor_id` is defined by the statement and is also a numeric column, so where this use points is not the same in both engines
- sql-extras: `SELECT r.sensor_id AS sensor_id, COUNT(*) AS n FROM readings r JOIN ( SELECT sensor_id, AVG(value) AS avg_value FROM readings GROUP BY sensor_id ) a ON a.sensor_id = r.sensor_id WHERE r.value > a.avg_value GROUP BY r.sensor_id ORDER BY r.sensor_id`
  - today: `sensor_id` is defined by the statement and is also a numeric column, so where this use points is not the same in both engines
- sql-extras: `SELECT DISTINCT k.src AS id FROM knows k JOIN works_at w ON w.person_id = k.dst JOIN company c ON c.id = w.company_id WHERE c.name = 'Acme' ORDER BY id`
  - today: `id` is defined by the statement and is also a numeric column, so where this use points is not the same in both engines
- sql-extras: `SELECT DISTINCT k.src AS id FROM knows k JOIN works_at w ON w.person_id = k.dst JOIN company c ON c.id = w.company_id WHERE c.name = 'Acme' ORDER BY k.src`
  - today: `id` is defined by the statement and is also a numeric column, so where this use points is not the same in both engines
- routing.rs: `SELECT (SELECT avg(score) AS score FROM t) AS q, score FROM t`
  - today: `score` is defined by the statement and is also a numeric column, so where this use points is not the same in both engines
- differential.rs: `SELECT id FROM (SELECT max(i) AS c0, k AS id FROM e GROUP BY k) q WHERE c0 > 3 ORDER BY 1`
  - today: `id` is defined by the statement and is also a numeric column, so where this use points is not the same in both engines

### `NOT IN (SELECT ...)`

- sql-extras: `SELECT DISTINCT k2.dst AS id FROM knows k1 JOIN knows k2 ON k2.src = k1.dst WHERE k1.src = 1 AND k2.dst <> 1 AND k2.dst NOT IN (SELECT dst FROM knows WHERE src = 1) ORDER BY id`
  - today: IN of a subquery compares a number with something that may be text, which SQLite and DuckDB do differently
- sql-extras: `SELECT DISTINCT k2.dst AS id FROM knows k1 JOIN knows k2 ON k2.src = k1.dst WHERE k1.src = 1 AND k2.dst <> 1 AND k2.dst NOT IN (SELECT dst FROM knows WHERE src = 1) ORDER BY k2.dst`
  - today: IN of a subquery compares a number with something that may be text, which SQLite and DuckDB do differently

### `min` or `max` in a comparison (subquery or derived column)

- sql-extras: `SELECT m.agent, m.id FROM memories m WHERE m.created_at = ( SELECT MAX(m2.created_at) FROM memories m2 WHERE m2.agent = m.agent ) ORDER BY m.agent`
  - today: a comparison compares a number with something that may be text, which SQLite and DuckDB do differently
- sql-extras: `SELECT t.id, q.price FROM trades t JOIN quotes q ON q.sym = t.sym AND q.ts = ( SELECT MAX(q2.ts) FROM quotes q2 WHERE q2.sym = t.sym AND q2.ts <= t.ts ) ORDER BY t.id`
  - today: a comparison compares a number with something that may be text, which SQLite and DuckDB do differently
- sql-extras: `SELECT t.id, q.price FROM trades t JOIN quotes q ON q.sym = t.sym AND q.ts = ( SELECT MAX(q2.ts) FROM quotes q2 WHERE q2.sym = t.sym AND q2.ts <= t.ts ) ORDER BY t.id`
  - today: a comparison compares a number with something that may be text, which SQLite and DuckDB do differently
- sql-extras: `SELECT t.id, q.price FROM trades t JOIN quotes q ON q.sym = t.sym AND q.ts = (SELECT MAX(q2.ts) FROM quotes q2 WHERE q2.sym = t.sym AND q2.ts <= t.ts) ORDER BY t.id`
  - today: a comparison compares a number with something that may be text, which SQLite and DuckDB do differently
- sql-extras: `SELECT t.id, q.price FROM trades t JOIN quotes q ON q.sym = t.sym AND q.ts = ( SELECT MAX(q2.ts) FROM quotes q2 WHERE q2.sym = t.sym AND q2.ts <= t.ts ) ORDER BY t.id`
  - today: a comparison compares a number with something that may be text, which SQLite and DuckDB do differently
- sql-extras: `SELECT r.sensor_id, r.ts, r.value FROM readings r WHERE r.value = (SELECT MAX(r3.value) FROM readings r3 WHERE r3.sensor_id = r.sensor_id) AND r.ts = (SELECT MIN(r2.ts) FROM readings r2 WHERE r2.sensor_id = r.sensor_id AND r2.value = (SELECT MAX(r4.value) FROM readings r4 WHERE r4.sensor_id = r.sensor_id)) ORDER BY r.sensor_id`
  - today: a comparison compares a number with something that may be text, which SQLite and DuckDB do differently
- sql-extras: `SELECT r.sensor_id, r.ts, r.value FROM readings r WHERE r.ts = ( SELECT MAX(r2.ts) FROM readings r2 WHERE r2.sensor_id = r.sensor_id ) ORDER BY r.sensor_id`
  - today: a comparison compares a number with something that may be text, which SQLite and DuckDB do differently
- sql-extras: `SELECT r.sensor_id, r.ts, r.value FROM readings r JOIN ( SELECT sensor_id, MAX(ts) AS max_ts FROM readings GROUP BY sensor_id ) m ON r.sensor_id = m.sensor_id AND r.ts = m.max_ts ORDER BY r.sensor_id`
  - today: a comparison compares a number with something that may be text, which SQLite and DuckDB do differently
- sql-extras: `SELECT r.sensor_id, r.ts, r.value FROM readings r WHERE r.ts = (SELECT MAX(r2.ts) FROM readings r2 WHERE r2.sensor_id = r.sensor_id) ORDER BY r.sensor_id`
  - today: a comparison compares a number with something that may be text, which SQLite and DuckDB do differently
- sql-extras: `SELECT r.sensor_id, r.ts, r.value FROM readings r WHERE r.ts = ( SELECT MAX(r2.ts) FROM readings r2 WHERE r2.sensor_id = r.sensor_id ) ORDER BY r.sensor_id`
  - today: a comparison compares a number with something that may be text, which SQLite and DuckDB do differently
- sql-extras: `SELECT t.id, q.price FROM trades t LEFT JOIN quotes q ON q.sym = t.sym AND q.ts = (SELECT MAX(q2.ts) FROM quotes q2 WHERE q2.sym = t.sym AND q2.ts <= t.ts) ORDER BY t.id`
  - today: a comparison compares a number with something that may be text, which SQLite and DuckDB do differently

### `ORDER BY ... LIMIT 1` scalar subquery in a comparison

- sql-extras: `SELECT r.sensor_id, r.ts, r.value FROM readings r WHERE r.ts = ( SELECT r2.ts FROM readings r2 WHERE r2.sensor_id = r.sensor_id ORDER BY r2.value DESC, r2.ts ASC LIMIT 1 ) ORDER BY r.sensor_id`
  - today: a comparison compares a number with something that may be text, which SQLite and DuckDB do differently

### a computed column of a derived table in a comparison

- differential.rs: `SELECT id FROM (SELECT i + 1 AS c0, id FROM e) q WHERE c0 > 3 ORDER BY 1`
  - today: a comparison compares a number with something that may be text, which SQLite and DuckDB do differently
- differential.rs: `SELECT id FROM (SELECT i AS c0, id FROM e) q, (SELECT j AS c0 FROM e) p WHERE q.c0 > 3 ORDER BY 1`
  - today: a comparison compares a number with something that may be text, which SQLite and DuckDB do differently

### `avg` column of a derived table in a comparison

- sql-extras: `SELECT r.sensor_id, COUNT(*) AS n FROM readings r JOIN ( SELECT sensor_id, AVG(value) AS avg_value FROM readings GROUP BY sensor_id ) a ON a.sensor_id = r.sensor_id WHERE r.value > a.avg_value GROUP BY r.sensor_id ORDER BY r.sensor_id`
  - today: a comparison compares a number with something that may be text, which SQLite and DuckDB do differently
- sql-extras: `SELECT r.sensor_id, COUNT(*) AS n FROM readings r JOIN ( SELECT sensor_id, AVG(value) AS avg_value FROM readings GROUP BY sensor_id ) a ON a.sensor_id = r.sensor_id WHERE r.value > a.avg_value GROUP BY r.sensor_id ORDER BY r.sensor_id`
  - today: a comparison compares a number with something that may be text, which SQLite and DuckDB do differently

### a type known per table or expression, not by name

- differential.rs: `SELECT w \|\| 'x' FROM t2`
  - today: a REAL written as text has another form in DuckDB
- differential.rs: `SELECT id FROM e WHERE i + 0.5 = r ORDER BY 1`
  - today: a REAL column or value beside an INTEGER is compared exactly in SQLite and as DOUBLE in DuckDB

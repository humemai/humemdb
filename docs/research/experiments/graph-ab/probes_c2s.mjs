// Agent-use and transaction probes of cypher-to-sql. Writes /out/probes-c2s.json.
import { DatabaseSync } from 'node:sqlite';
import { readFileSync, writeFileSync } from 'node:fs';
import * as lib from '/app/node_modules/cypher-to-sql/dist/index.js';

const inputs = JSON.parse(readFileSync('/out/inputs.json', 'utf8'));
const VIEWS = JSON.parse(readFileSync('/out/views.json', 'utf8'));
const dialect = lib.sqlite({ functions: true });
const msg = (e) => `${e.name}: ${e.message}${e.hint ? ' [hint: ' + e.hint + ']' : ''}`.slice(0, 500);
const show = (v) => JSON.stringify(v, (k, x) => (typeof x === 'bigint' ? `${x}n` : x instanceof lib.CypherNode ? { node: x.labels } : x), 0)?.slice(0, 300);
async function attempt(fn) {
  const t0 = performance.now();
  try { return { ok: true, result: show(await fn()), ms: Math.round(performance.now() - t0) }; }
  catch (e) { return { ok: false, error: msg(e), ms: Math.round(performance.now() - t0) }; }
}

// the executor of the package's examples
function exampleExecutor(db) {
  return { async transaction(mode, fn) {
    db.exec(mode === 'read' ? 'BEGIN DEFERRED' : 'BEGIN IMMEDIATE');
    if (mode === 'read') db.exec('PRAGMA query_only = ON');
    try {
      const out = await fn({ query(sql, values) { const s = db.prepare(sql); s.setReadBigInts(true); return Promise.resolve(s.all(...values)); } });
      db.exec('COMMIT'); return out;
    } catch (e) { db.exec('ROLLBACK'); throw e; } finally { if (mode === 'read') db.exec('PRAGMA query_only = OFF'); }
  } };
}
// my adaptation: SAVEPOINT instead of BEGIN, so that the application's transaction stays in charge
function savepointExecutor(db) {
  let n = 0;
  return { async transaction(mode, fn) {
    const name = `c2s_${n++}`;
    db.exec(`SAVEPOINT ${name}`);
    try {
      const out = await fn({ query(sql, values) { const s = db.prepare(sql); s.setReadBigInts(true); return Promise.resolve(s.all(...values)); } });
      db.exec(`RELEASE ${name}`); return out;
    } catch (e) { db.exec(`ROLLBACK TO ${name}`); db.exec(`RELEASE ${name}`); throw e; }
  } };
}

function literal(v) {
  if (v === null) return 'null';
  if (typeof v === 'boolean') return String(v);
  if (typeof v === 'number') return Number.isInteger(v) ? String(v) : String(v);
  if (typeof v === 'string') return "'" + v.replaceAll('\\', '\\\\').replaceAll("'", "\\'") + "'";
  return '[' + v.map(literal).join(', ') + ']';
}
function createStatement(graph) {
  const names = new Map(graph.nodes.map((n, i) => [n.id, `v${i}`]));
  const props = (p) => { const e = Object.entries(p); return e.length ? ' {' + e.map(([k, v]) => `${k}: ${literal(v)}`).join(', ') + '}' : ''; };
  return 'CREATE ' + [...graph.nodes.map((n) => `(${names.get(n.id)}:${n.labels.join(':')}${props(n.props)})`),
    ...graph.rels.map((r) => `(${names.get(r.src)})-[:${r.type}${props(r.props)}]->(${names.get(r.dst)})`)].join(', ');
}

const MISTAKES = [
  ['syntax', 'MATCH (p:Person) RETRUN p.name'],
  ['unknown label', 'MATCH (x:Persn) RETURN x.name'],
  ['unknown relationship type', 'MATCH (:Person {id: 1})-[:KNOW]->(q) RETURN q.id'],
  ['unknown property', 'MATCH (p:Person) WHERE p.agee > 1 RETURN p.id'],
  ['unknown function', 'MATCH (p:Person) RETURN lenght(p.name)'],
  ['wrong argument type', 'RETURN size(5)'],
  ['missing parameter', 'MATCH (p:Person {id: $id}) RETURN p.name'],
  ['later Cypher construct', 'MATCH (p:Person) RETURN COUNT { (p)-[:KNOWS]->() }'],
];
const out = { arm: 'c2s' };
const toy = inputs.graphs.toy;
const db = new DatabaseSync(':memory:');
lib.registerSqliteFunctions(db);
const ex = exampleExecutor(db);
await lib.migrate({ dialect, executor: ex });
const write = lib.createGraph({ dialect, executor: ex, readOnly: false });
const read = lib.createGraph({ dialect, executor: ex });
await write.query(createStatement(toy));
out.mistakes = {};
for (const [name, q] of MISTAKES) out.mistakes[name] = await attempt(() => write.query(q));
out.compile_without_database = await attempt(() => write.compile('MATCH (p:Person) RETRUN p.name'));
out.schema = {
  'CALL db.labels()': await attempt(() => write.query('CALL db.labels()')),
  'MATCH (n) RETURN DISTINCT labels(n)': await attempt(() => write.query('MATCH (n) RETURN DISTINCT labels(n)')),
  'sqlite_schema': await attempt(() => db.prepare('SELECT name FROM sqlite_schema').all().map((r) => r.name)),
};
out.parameter_types = {};
for (const [n, v] of [['int', 1n], ['float', 1.5], ['bool', true], ['string', 's'], ['null', null], ['list', [1n, 2n]], ['map', { a: 1n }]]) {
  out.parameter_types[n] = await attempt(() => write.query('RETURN $x AS x', { x: v }));
}
out.read_only = {
  default_graph_write: await attempt(() => read.query('CREATE (:X)')),
  default_graph_read: await attempt(() => read.query('MATCH (p:Person) RETURN count(p) AS c')),
};

// limits, on 200 nodes
const big = new DatabaseSync(':memory:');
lib.registerSqliteFunctions(big);
const bex = exampleExecutor(big);
await lib.migrate({ dialect, executor: bex });
const bw = lib.createGraph({ dialect, executor: bex, readOnly: false, limits: { maxCreatedEntities: 100000 } });
await bw.query('UNWIND range(1, 200) AS i CREATE (:P {i: i})');
const rows = lib.createGraph({ dialect, executor: bex });
out.limits = {
  rows_40000_default: await attempt(async () => (await rows.query('MATCH (a:P), (b:P) RETURN a.i, b.i')).length),
  cross3_timeout_1ms: await attempt(async () => (await lib.createGraph({ dialect, executor: bex, limits: { timeoutMs: 1 } }).query('MATCH (a:P), (b:P), (c:P) RETURN count(*) AS c'))),
  unbounded_var_length: await attempt(() => bw.query('MATCH (:P {i: 1})-[:R*]->(x) RETURN count(*) AS c')),
};
out.limits.defaults = lib.defaultLimits;

// the application's transaction
const app = new DatabaseSync(':memory:');
lib.registerSqliteFunctions(app);
app.exec('CREATE TABLE notes(id INTEGER PRIMARY KEY, txt TEXT)');
const exApp = exampleExecutor(app);
await lib.migrate({ dialect, executor: exApp });
const g1 = lib.createGraph({ dialect, executor: exApp, readOnly: false });
const t = {};
app.exec('BEGIN');
app.exec("INSERT INTO notes VALUES (1, 'app row')");
t.example_executor_inside_app_transaction = await attempt(() => g1.query("CREATE (:X {n: 1})"));
t.app_transaction_alive_after_error = app.isTransaction;
app.exec('ROLLBACK');
t.notes_after_rollback = app.prepare('SELECT count(*) AS c FROM notes').get().c;

const g2 = lib.createGraph({ dialect, executor: savepointExecutor(app), readOnly: false });
app.exec('BEGIN');
app.exec("INSERT INTO notes VALUES (2, 'app row')");
t.savepoint_create = await attempt(() => g2.query("CREATE (:X {n: 2})"));
t.savepoint_sees_in_transaction = await attempt(() => g2.query('MATCH (x:X) RETURN count(x) AS c'));
t.savepoint_failing_statement = await attempt(() => g2.query('UNWIND [1, 0] AS d CREATE (:Y {v: 10 / d})'));
t.app_transaction_alive_after_error_savepoint = app.isTransaction;
t.y_after_failed_statement = await attempt(() => g2.query('MATCH (y:Y) RETURN count(y) AS c'));
app.exec('ROLLBACK');
t.notes_after_rollback_savepoint = app.prepare('SELECT count(*) AS c FROM notes').get().c;
t.graph_after_rollback_savepoint = await attempt(() => g2.query('MATCH (x:X) RETURN count(x) AS c'));

// views over the application's own tables, in the application's transaction
const own = new DatabaseSync(':memory:');
lib.registerSqliteFunctions(own);
for (const sql of ['CREATE TABLE step(i INTEGER PRIMARY KEY)', 'CREATE TABLE "next"(a INTEGER, b INTEGER)']) own.exec(sql);
for (const sql of VIEWS.chain) own.exec(sql);
const g3 = lib.createGraph({ dialect, executor: savepointExecutor(own) });
own.exec('BEGIN');
own.exec('INSERT INTO step VALUES (1), (2)');
own.exec('INSERT INTO "next" VALUES (1, 2)');
t.views_see_uncommitted_rows = await attempt(() => g3.query('MATCH (a:Step)-[:NEXT]->(b:Step) RETURN a.i, b.i'));
own.exec('ROLLBACK');
t.views_after_rollback = await attempt(() => g3.query('MATCH (a:Step) RETURN count(a) AS c'));
out.transactions = t;
writeFileSync('/out/probes-c2s.json', JSON.stringify(out, (k, v) => (typeof v === 'bigint' ? Number(v) : v), 1));
console.log('c2s probes written');

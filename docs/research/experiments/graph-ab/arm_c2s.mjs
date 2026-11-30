// cypher-to-sql 1.2.0 on node:sqlite, in its generic tables (arm c2s) and over views of the
// application's own tables (arm c2s-views, reads only). Executor: the one of its examples
// (BEGIN IMMEDIATE for writes, BEGIN DEFERRED and query_only for reads), without the statement cache.
import { DatabaseSync } from 'node:sqlite';
import { copyFileSync, readFileSync, writeFileSync } from 'node:fs';
import * as lib from '/app/node_modules/cypher-to-sql/dist/index.js';

const inputs = JSON.parse(readFileSync('/out/inputs.json', 'utf8'));
const VIEWS = JSON.parse(readFileSync('/out/views.json', 'utf8'));
const dialect = lib.sqlite({ functions: true });

// JSON with the integer and float of Cypher kept apart: bigint as 7, a float as 7.0.
function encode(v) {
  if (v === null || v === undefined) return 'null';
  if (typeof v === 'bigint') return v.toString();
  if (typeof v === 'number') return Number.isInteger(v) ? v.toFixed(1) : JSON.stringify(v);
  if (typeof v === 'boolean') return String(v);
  if (typeof v === 'string') return JSON.stringify(v);
  if (Array.isArray(v)) return '[' + v.map(encode).join(',') + ']';
  if (v instanceof lib.CypherNode) return encode({ _node: v.id.toString(), labels: v.labels, properties: v.properties });
  if (v instanceof lib.CypherRelationship) return encode({ _rel: v.id.toString(), type: v.type, properties: v.properties });
  return '{' + Object.entries(v).map(([k, x]) => JSON.stringify(k) + ':' + encode(x)).join(',') + '}';
}

function executor(db) {
  return {
    async transaction(mode, fn) {
      db.exec(mode === 'read' ? 'BEGIN DEFERRED' : 'BEGIN IMMEDIATE');
      if (mode === 'read') db.exec('PRAGMA query_only = ON');
      try {
        const out = await fn({
          query(sql, values) {
            const stmt = db.prepare(sql);
            stmt.setReadBigInts(true);
            return Promise.resolve(stmt.all(...values));
          },
        });
        db.exec('COMMIT');
        return out;
      } catch (e) {
        db.exec('ROLLBACK');
        throw e;
      } finally {
        if (mode === 'read') db.exec('PRAGMA query_only = OFF');
      }
    },
  };
}

function params(p) {
  return Object.fromEntries(Object.entries(p).map(([k, v]) =>
    [k, Array.isArray(v) ? v.map((x) => (Number.isInteger(x) ? BigInt(x) : x)) : Number.isInteger(v) ? BigInt(v) : v]));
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


const message = (e) => `${e.name}: ${e.message}${e.hint ? ' [hint: ' + e.hint + ']' : ''}`.slice(0, 600);

class Generic {
  constructor() {
    this.db = new DatabaseSync(':memory:');
    lib.registerSqliteFunctions(this.db);
    this.ex = executor(this.db);
  }
  async open(write) {
    await lib.migrate({ dialect, executor: this.ex });
    this.write = lib.createGraph({ dialect, executor: this.ex, readOnly: false });
    this.read = lib.createGraph({ dialect, executor: this.ex });
  }
  async load(graph, loadStatement) {
    await this.open();
    if (loadStatement) await this.write.query(loadStatement);
  }
  async dump() {
    const nodes = (await this.write.query('MATCH (n) RETURN id(n) AS i, labels(n) AS l, properties(n) AS p'))
      .map((r) => ({ id: r.i.toString(), labels: r.l, props: r.p }));
    const rels = (await this.write.query('MATCH (a)-[r]->(b) RETURN type(r) AS t, id(a) AS a, id(b) AS b, properties(r) AS p'))
      .map((r) => ({ type: r.t, src: r.a.toString(), dst: r.b.toString(), props: r.p }));
    return { nodes, rels };
  }
  async run(statement, p) {
    const records = await this.write.query(statement, params(p));
    return records.map((r) => Object.values(r));
  }
}

class Views extends Generic {
  // The application's tables are in a file made by the SQL baseline; the graph is two views over them.
  async load(graph, loadStatement, c) {
    // A copy: views created in the baseline's file stay there and break the next run.
    const file = `${c.id.replace(/[^a-z0-9]/gi, '_')}.db`;
    copyFileSync(`/out/db/${file}`, `/tmp/c2s-views-${file}`);
    this.db = new DatabaseSync(`/tmp/c2s-views-${file}`);
    lib.registerSqliteFunctions(this.db);
    this.ex = executor(this.db);
    for (const sql of VIEWS[c.start]) this.db.exec(sql);
    this.write = lib.createGraph({ dialect, executor: this.ex, readOnly: false });
  }
  async dump() { return { nodes: [], rels: [] }; }
}

async function runCase(Arm, c, graph) {
  const out = { id: c.id };
  const arm = new Arm();
  try {
    try {
      await arm.load(graph, graph.nodes.length ? createStatement(graph) : null, c);
      out.before = await arm.dump();
    } catch (e) {
      out.load_error = message(e);
      return out;
    }
    out.steps = [];
    for (const statement of c.statements) {
      const held = await arm.dump();
      const t0 = performance.now();
      try {
        const rows = await arm.run(statement, c.params);
        out.steps.push({ rows, ms: Math.round((performance.now() - t0) * 1000) / 1000 });
      } catch (e) {
        out.steps.push({ error: message(e), ms: Math.round((performance.now() - t0) * 1000) / 1000 });
        out.before_error = held;
        break;
      }
    }
    out.after = await arm.dump();
  } finally {
    arm.db.close();
  }
  return out;
}

const reads = (c) => !/\b(CREATE|MERGE|SET|DELETE|REMOVE)\b/.test(c.statements.join(' '));
for (const [name, Arm, keep] of [['c2s', Generic, () => true], ['c2s-views', Views, (c) => c.group !== 'memory' && reads(c)]]) {
  const result = { arm: name, meta: { compare_graph: name === 'c2s', 'cypher-to-sql': '1.2.0', node: process.version, sqlite: new DatabaseSync(':memory:').prepare('select sqlite_version() v').get().v }, cases: {}, adapted: {} };
  for (const c of inputs.cases.filter(keep)) {
    result.cases[c.id] = await runCase(Arm, c, c.start_graph);
  }
  writeFileSync(`/out/${name}.json`, '{"encoded":' + JSON.stringify(Object.keys(result.cases)) + ',' + encode(result).slice(1));
  console.log(name, Object.keys(result.cases).length);
}

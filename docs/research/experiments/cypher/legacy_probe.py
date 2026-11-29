"""Compile a few queries with the earlier Python CypherGlot (legacy/main of the archived repository).

Run: uv run --with <checkout of legacy/main> python legacy_probe.py out.json
"""

import json
import sys

import cypherglot
from cypherglot.schema import CompilerSchemaContext, EdgeTypeSpec, GraphSchema, NodeTypeSpec, PropertyField

schema = CompilerSchemaContext.type_aware(
    GraphSchema(
        node_types=(NodeTypeSpec(name="Person", properties=(PropertyField("name", "string"),)),),
        edge_types=(EdgeTypeSpec(name="KNOWS", source_type="Person", target_type="Person", properties=()),),
    )
)
QUERIES = {
    "two_hop_chain": "MATCH (a:Person)-[r1:KNOWS]->(b:Person)<-[r2:KNOWS]-(c:Person) RETURN a.name, c.name",
    "bounded_var_length": "MATCH (a:Person)-[:KNOWS*2..2]->(b:Person) RETURN b.name",
    "undirected": "MATCH (a:Person)-[:KNOWS]-(b:Person) RETURN b.name",
    "starts_with": "MATCH (a:Person) WHERE a.name STARTS WITH 'a' RETURN a.name",
    "order_by": "MATCH (a:Person) RETURN a.name AS name ORDER BY name",
}
out = {}
for key, q in QUERIES.items():
    try:
        sql = cypherglot.to_sql(q, schema_context=schema, dialect="sqlite")
        out[key] = {"cypher": q, "sql": sql if isinstance(sql, str) else str(sql)}
    except Exception as e:  # noqa: BLE001
        out[key] = {"cypher": q, "error": f"{type(e).__name__}: {str(e).splitlines()[0][:200]}"}
    print(key, json.dumps(out[key])[:700])
json.dump(out, open(sys.argv[1], "w"), indent=1)

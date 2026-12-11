"""Check of inspect's column_type scope: a typed Document.label must not type Tag.label."""
import humemdb
from agent_check import inspect

c = humemdb.connect(":memory:")
for s in [
    "CREATE CONSTRAINT FOR (n:Document) REQUIRE n.label IS UNIQUE",
    "CREATE CONSTRAINT FOR (n:Document) REQUIRE n.label IS :: STRING",
    "CREATE CONSTRAINT FOR (n:Tag) REQUIRE n.label IS NODE KEY",
]:
    c.cypher(s)
import tasks
tasks.TASKS["_scope"] = {"text": "", "nodes": {"Tag": {"props": {"label": "str"}, "key": ["label"]}}, "rels": {}}
assert inspect(c, "_scope")["typed"] == 0
tasks.TASKS["_scope"]["nodes"] = {"Document": {"props": {"label": "str"}, "key": ["label"]}}
assert inspect(c, "_scope")["typed"] == 1
print("scope ok")

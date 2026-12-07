import time
from kvhandle import kv
def solve(connect):
    h = kv(connect(), "agent1")
    h.put("tok:1", "abc", ttl=2); h.put("tok:2", "keep")
    a = h.get("tok:1"); time.sleep(3); b = h.get("tok:1")
    h.sweep()
    return [a, b, h.scan("")]

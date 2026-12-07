from kvhandle import kv
def solve(connect):
    h = kv(connect(), "agent1")
    h.put("user:7", "Ada"); h.put("user:7", "Ada L.")
    return [h.get("user:7"), h.get("user:9")]

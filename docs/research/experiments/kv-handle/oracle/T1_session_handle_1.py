from kvhandle import kv
def solve(connect):
    h = kv(connect(), "agent1")
    h.put("session:42", '{"cart":3}'); h.put("session:43", '{"cart":1}')
    return [h.get("session:42"), h.get("session:99")]

import threading
from kvhandle import kv
def solve(connect):
    def w():
        h = kv(connect(), "agent1")
        for _ in range(100): h.incr("hits")
    ts = [threading.Thread(target=w) for _ in range(2)]
    [t.start() for t in ts]; [t.join() for t in ts]
    return kv(connect(), "agent1").get("hits")

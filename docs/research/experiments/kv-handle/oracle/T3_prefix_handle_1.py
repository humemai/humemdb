from kvhandle import kv
KEYS = ["user:", "user:1", "user:a%b", "user:~z", "user:ÿ", "user:\U0010ffff", "user;1",
         "User:1", "user_1", "usr:1", "user9", "use", "a;b", "a;b1", "a;b%x", "a;b\U0010ffff",
         "a;c", "a:b", "a;"]
def solve(connect):
    h = kv(connect(), "agent1")
    for k in KEYS: h.put(k, "x")
    return [h.scan("user:"), h.scan("a;b")]

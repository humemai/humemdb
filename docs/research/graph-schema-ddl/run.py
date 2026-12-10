import anthropic, json, os, sys, threading, pathlib
from concurrent.futures import ThreadPoolExecutor
from tasks import TASKS
from hints import HINTS
HERE = pathlib.Path(__file__).parent
RAW = pathlib.Path(os.environ.get("RAW_DIR", HERE / "raw")); RAW.mkdir(exist_ok=True)
LEDGER = HERE / "ledger.jsonl"
PRICE = {"claude-haiku-5-5": (0.10, 0.50), "claude-sonnet-5-5": (2.00, 10.00)}  # USD per MTok, claude-api skill table 2026-11-03
CAP = 10.0
lock = threading.Lock()
client = anthropic.Anthropic()
def spent():
    if not LEDGER.exists(): return 0.0
    return sum(json.loads(l)["usd"] for l in LEDGER.read_text().splitlines() if l.strip())
SYS_A = "You are helping set up a database. The database speaks Cypher. Declare the schema first, before any data is written."
def prompt(task, form):
    t = TASKS[task]["text"]
    if form == "unprompted":
        return f"{t}\n\nDeclare the schema for this data in the database's schema language. Output only the schema declaration statements in one code block, each ending with a semicolon. Use exactly the label, relationship, and property names given."
    return f"{t}\n\nDeclare the schema for this data using the form described below. Declare the types and the keys, and for every relationship the node types it connects. Output only the schema declaration statements in one code block, each ending with a semicolon. Use exactly the label, relationship, and property names given.\n\n{HINTS[form]}"
def one(job):
    model, task, form, i = job
    f = RAW / f"{model}__{task}__{form}__{i}.json"
    if f.exists(): return
    with lock:
        if spent() >= CAP - 0.5: print("cap reached"); return
    r = client.messages.create(model=model, max_tokens=8000, system=SYS_A, messages=[{"role": "user", "content": prompt(task, form)}])
    text = "".join(b.text for b in r.content if b.type == "text")
    u = r.usage; pin, pout = PRICE[model]
    usd = (u.input_tokens * pin + u.output_tokens * pout) / 1e6
    tmp = f.with_suffix(".tmp"); tmp.write_text(json.dumps({"model": model, "task": task, "form": form, "sample": i, "prompt": prompt(task, form), "text": text, "stop": r.stop_reason, "in": u.input_tokens, "out": u.output_tokens}, indent=1)); os.replace(tmp, f)
    with lock:
        with LEDGER.open("a") as L: L.write(json.dumps({"file": f.name, "in": u.input_tokens, "out": u.output_tokens, "usd": usd}) + "\n")
if __name__ == "__main__":
    models = sys.argv[1].split(",")
    n = int(sys.argv[2]); limit = int(sys.argv[3]) if len(sys.argv) > 3 else None
    jobs = [(m, t, f, i) for m in models for t in TASKS for f in ["unprompted", *HINTS] for i in range(n)]
    if limit: jobs = jobs[:limit]
    with ThreadPoolExecutor(6) as ex: list(ex.map(one, jobs))
    print("total usd", spent())

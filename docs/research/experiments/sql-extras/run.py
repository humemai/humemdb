"""Ask the models for the 60 tasks and record every raw response (issue #697).

  ANTHROPIC_API_KEY=... uv run --no-project --with anthropic python -I run.py OUT.jsonl [--smoke N]

Resumable: a (task, model, prompt, sample) already in OUT is not asked again. The dollar total
is summed from the token counts of the responses at SAFETY times the list price, and the run stops
before a call when the total plus a worst-case call would pass BUDGET_USD.
"""

import concurrent.futures as cf
import json
import os
import sys
import threading

import anthropic

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import prompts
import tasks

out_path = sys.argv[1]
smoke = int(sys.argv[sys.argv.index("--smoke") + 1]) if "--smoke" in sys.argv else 0
lock = threading.Lock()
spent = 0.0
reserved = 0.0
done = set()
if os.path.exists(out_path):
    for line in open(out_path):
        r = json.loads(line)
        done.add((r["task"], r["model"], r["prompt"], r["sample"]))
        spent += r["usd"]
client = anthropic.Anthropic(max_retries=3)


def cost(model, tin, tout):
    pi, po = prompts.PRICE[model]
    return (tin * pi + tout * po) / 1e6 * prompts.SAFETY


def one(job):
    global reserved
    task, model, prompt, sample = job
    worst = cost(model, 2500, prompts.MAX_TOKENS)
    with lock:
        if spent + reserved + worst > prompts.BUDGET_USD:
            return "budget"
        reserved += worst  # held until the call is paid or fails
    try:
        return call(task, model, prompt, sample, worst)
    except BaseException:
        with lock:
            reserved -= worst
        raise


def call(task, model, prompt, sample, worst):
    global spent, reserved
    msg = client.messages.create(
        model=prompts.MODELS[model],
        max_tokens=prompts.MAX_TOKENS,
        system=prompts.SYSTEM[prompt],
        messages=[{"role": "user", "content": prompts.user_prompt(tasks.SCHEMAS[task["schema"]], task["text"])}],
        extra_body={"output_config": {"effort": "low"}},
    )
    text = "".join(b.text for b in msg.content if b.type == "text")
    usd = cost(model, msg.usage.input_tokens, msg.usage.output_tokens)
    rec = dict(task=task["id"], model=model, prompt=prompt, sample=sample, text=text, stop=msg.stop_reason,
               tin=msg.usage.input_tokens, tout=msg.usage.output_tokens, usd=usd)
    with lock:
        spent += usd
        reserved -= worst
        with open(out_path, "a") as f:
            f.write(json.dumps(rec) + "\n")
    return "ok"


T = tasks.T[:: max(1, 60 // smoke)][:smoke] if smoke else tasks.T
jobs = [(t, m, p, s) for t in T for m in prompts.MODELS for p in prompts.SYSTEM for s in range(1 if smoke else prompts.SAMPLES)]
jobs = [j for j in jobs if (j[0]["id"], j[1], j[2], j[3]) not in done]
print(f"{len(jobs)} calls to make, {spent:.4f} USD already spent", flush=True)
res = {}
with cf.ThreadPoolExecutor(6) as ex:
    for r in ex.map(one, jobs):
        res[r] = res.get(r, 0) + 1
print(res, f"total {spent:.4f} USD (at {prompts.SAFETY}x list price)")
if smoke:
    n = len(jobs)
    per = spent / max(1, n)
    print(f"projected full run: {per * 1200:.2f} USD")

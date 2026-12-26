"""Asks a model for the statements of the agent memory tasks, one first try per task.

It sends each prompt of prompt.py unchanged as one user message, in a fresh context, and writes
what the model replied, verbatim, in the form that run_humemdb.py and score.py read. It sets no
system prompt, tool, temperature, or example, and it does not retry a reply that came back.

    ANTHROPIC_API_KEY=... uv run --no-project --with anthropic python ask_model.py \
        --prompts prompts.jsonl --model claude-haiku-5-5 --run 1 \
        --out statements.jsonl --usage usage.jsonl --max-cost 0.50

The key is read from the environment variable only, and nothing here prints or stores it. The
cost is counted from the token counts that the service returns, with the prices below; the run
stops asking once the cost passes --max-cost, and the tasks it did not ask are missing from the
output (score.py counts them as `missing`).
"""

import argparse
import concurrent.futures
import json
import sys
import threading
from pathlib import Path

# USD per million tokens: input, output, writing the prompt
# cache (1.25 times the input price), reading it. Anthropic's price list as the claude-api skill
# cached it on 2026-11-03 (the response's usage block gives tokens, not prices)
PRICES = {
    "claude-haiku-5-5": (0.10, 0.50, 0.125, 0.01),
    "claude-sonnet-5-5": (2.00, 10.00, 2.50, 0.10),
}
# Claude Haiku 5.5 is priced by prompt length: a request over 100,000 input tokens, cache writes and reads
# included, pays these instead (the price list on platform.claude.com, read 2026-12-26)
LONG_PROMPT_TOKENS = 100_000
LONG_PRICES = {"claude-haiku-5-5": (0.50, 2.50, 0.625, 0.05)}
MAX_TOKENS = 16000
# the line that ends the documentation in a prompt (prompt.py)
DOCS_END = "===== end of the documentation =====\n"


def prices(model, prompt_tokens):
    """The prices of one request, from the number of input tokens it sends."""
    return LONG_PRICES.get(model, PRICES[model]) if prompt_tokens > LONG_PROMPT_TOKENS else PRICES[model]


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--prompts", required=True)
    p.add_argument("--model", required=True, choices=sorted(PRICES))
    p.add_argument("--run", type=int, default=1)
    p.add_argument("--effort", default=None, help="output_config.effort; left out when not given (the model's default)")
    p.add_argument("--out", required=True)
    p.add_argument("--usage", required=True)
    p.add_argument("--max-cost", type=float, required=True, help="stop asking above this many USD")
    p.add_argument("--workers", type=int, default=4)
    p.add_argument(
        "--cache",
        action="store_true",
        help="send the prompt as two blocks of the same text and cache the first, the 29,000 tokens of documentation that every prompt shares: the model reads the same text, and the input costs less",
    )
    p.add_argument("--tasks", help="comma-separated task ids (default: all of the prompts file)")
    args = p.parse_args()

    import anthropic  # the key comes from ANTHROPIC_API_KEY, which the client reads itself

    client = anthropic.Anthropic()
    rows = [json.loads(line) for line in Path(args.prompts).read_text(encoding="utf-8").splitlines() if line.strip()]
    if args.tasks:
        keep = set(args.tasks.split(","))
        rows = [r for r in rows if r["task_id"] in keep]
    lock = threading.Lock()
    spent = [0.0]
    out_file = open(args.out, "a", encoding="utf-8")
    usage_file = open(args.usage, "a", encoding="utf-8")

    def ask(row):
        with lock:
            if spent[0] >= args.max_cost:
                return row["task_id"], "not asked: the cost limit was reached"
        params = {
            "model": args.model,
            "max_tokens": MAX_TOKENS,
            "messages": [{"role": "user", "content": row["prompt"]}],
        }
        if args.effort:
            params["output_config"] = {"effort": args.effort}
        if args.cache:
            # the same text in two blocks, cut after the documentation that every prompt shares,
            # with the cache breakpoint on the first block
            end = row["prompt"].index(DOCS_END) + len(DOCS_END)
            params["messages"] = [
                {
                    "role": "user",
                    "content": [
                        {"type": "text", "text": row["prompt"][:end], "cache_control": {"type": "ephemeral"}},
                        {"type": "text", "text": row["prompt"][end:]},
                    ],
                }
            ]
        try:
            message = client.messages.create(**params)
        except anthropic.APIError as error:
            return row["task_id"], f"no reply: {type(error).__name__} {getattr(error, 'status_code', '')}"
        text = "".join(block.text for block in message.content if block.type == "text")
        u = message.usage
        written = getattr(u, "cache_creation_input_tokens", 0) or 0
        read = getattr(u, "cache_read_input_tokens", 0) or 0
        price_in, price_out, price_write, price_read = prices(args.model, u.input_tokens + written + read)
        cost = (
            u.input_tokens * price_in + u.output_tokens * price_out + written * price_write + read * price_read
        ) / 1e6
        with lock:
            spent[0] += cost
            out_file.write(
                json.dumps(
                    {
                        "task_id": row["task_id"],
                        "run": args.run,
                        "model": args.model,
                        "prompt_sha256": row["prompt_sha256"],
                        "response": text,
                    },
                    ensure_ascii=False,
                )
                + "\n"
            )
            usage_file.write(
                json.dumps(
                    {
                        "task_id": row["task_id"],
                        "run": args.run,
                        "model": args.model,
                        "input_tokens": u.input_tokens,
                        "output_tokens": u.output_tokens,
                        "cache_write_tokens": written,
                        "cache_read_tokens": read,
                        "stop_reason": message.stop_reason,
                        "cost_usd": round(cost, 6),
                    }
                )
                + "\n"
            )
            out_file.flush()
            usage_file.flush()
        return row["task_id"], None

    problems = []
    with concurrent.futures.ThreadPoolExecutor(args.workers) as pool:
        # with the cache on, the first task goes alone so that the others find the prefix written
        first = [ask(rows[0])] if args.cache and rows else []
        for task_id, problem in first + list(pool.map(ask, rows[len(first) :])):
            if problem:
                problems.append((task_id, problem))
    print(f"asked {len(rows) - len(problems)} of {len(rows)} tasks; cost {spent[0]:.4f} USD", file=sys.stderr)
    for task_id, problem in problems:
        print(f"{task_id}: {problem}", file=sys.stderr)


if __name__ == "__main__":
    main()

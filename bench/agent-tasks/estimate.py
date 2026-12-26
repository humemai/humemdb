"""The cost estimate of one run of a model over a prompts file, from the token counts of an earlier
run of the same model (its usage.jsonl), so that no figure is typed.

    uv run --no-project python estimate.py --prompts prompts.jsonl \
        --usage heldout/results/2026-12-03/claude-sonnet-5-5/usage.jsonl --prompts-of-usage old-prompts.jsonl

The characters of a prompt become tokens at the ratio of that earlier run (its prompts' characters
over the input tokens it was charged for, cached or not); the output of a reply is that run's mean.
The prompt is asked with the shared documentation cached (ask_model.py --cache): one write, then
reads. Prices are those of ask_model.py. Prints one JSON object: the estimate in USD and the
limit, 25 percent over it, that ask_model.py is given as --max-cost.
"""

import argparse
import json
from pathlib import Path

from ask_model import DOCS_END, prices


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--prompts", required=True)
    p.add_argument("--usage", required=True, help="usage.jsonl of an earlier run of the same model")
    p.add_argument("--usage-chars", type=int, required=True, help="characters of the prompts of that earlier run")
    p.add_argument("--model", default="claude-sonnet-5-5")
    args = p.parse_args()
    usage = [json.loads(line) for line in Path(args.usage).read_text().splitlines() if line.strip()]
    tokens_in = sum(u["input_tokens"] + u["cache_write_tokens"] + u["cache_read_tokens"] for u in usage)
    chars_per_token = args.usage_chars / tokens_in
    out_per_reply = sum(u["output_tokens"] for u in usage) / len(usage)
    rows = [json.loads(line) for line in Path(args.prompts).read_text().splitlines() if line.strip()]
    docs = len(rows[0]["prompt"][: rows[0]["prompt"].index(DOCS_END) + len(DOCS_END)]) / chars_per_token
    rest = sum(len(r["prompt"]) for r in rows) / chars_per_token - docs * len(rows)
    n = len(rows)
    # each request is priced by its own length; the first writes the documentation to the cache, the rest read it
    cost = 0.0
    for i, r in enumerate(rows):
        tokens = len(r["prompt"]) / chars_per_token
        price_in, price_out, price_write, price_read = prices(args.model, tokens)
        cost += docs * (price_write if i == 0 else price_read) + (tokens - docs) * price_in + out_per_reply * price_out
    cost /= 1e6
    print(
        json.dumps(
            {
                "prompts": n,
                "chars_per_token": round(chars_per_token, 3),
                "docs_tokens": round(docs),
                "other_input_tokens": round(rest),
                "output_tokens_per_reply": round(out_per_reply),
                "estimate_usd": round(cost, 3),
                "limit_usd": round(cost * 1.25, 3),
            }
        )
    )


if __name__ == "__main__":
    main()

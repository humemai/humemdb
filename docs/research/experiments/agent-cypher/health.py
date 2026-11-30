"""Record how active each source project is, from the GitHub API, into results/health.json.

Run: uv run --no-project python -I health.py   (needs an authenticated gh)

Per repository: stars, contributors (anonymous ones included), commits on the default branch in the
30 days before the run (the API pages at 100, so 100 means at least 100), and the date of the
release used.
"""

import datetime as dt
import json
import re
import subprocess
from pathlib import Path

HERE = Path(__file__).resolve().parent


def gh(path, *args):
    return subprocess.run(["gh", "api", *args, path], check=True, capture_output=True, text=True).stdout


def main():
    since = (dt.datetime.now(dt.timezone.utc) - dt.timedelta(days=30)).strftime("%Y-%m-%dT%H:%M:%SZ")
    out = {"measured": dt.date.today().isoformat(), "repos": {}}
    for s in json.loads((HERE / "sources.json").read_text()):
        repo = s["repo"]
        if repo == "langchain-ai/langchain":
            continue  # only old tutorial notebooks are used from it
        meta = json.loads(gh(f"repos/{repo}"))
        head = gh(f"repos/{repo}/contributors?per_page=1&anon=true", "-i")
        m = re.search(r'page=(\d+)>; rel="last"', head)
        commits = json.loads(gh(f"repos/{repo}/commits?since={since}&per_page=100"))
        tag = json.loads(gh(f"repos/{repo}/commits/{s['commit']}"))
        out["repos"][repo] = {
            "stars": meta["stargazers_count"],
            "contributors": int(m.group(1)) if m else None,
            "commits_30d": len(commits),
            "pinned_commit_date": tag["commit"]["committer"]["date"][:10],
        }
    (HERE / "results" / "health.json").write_text(json.dumps(out, indent=2) + "\n")
    print(json.dumps(out, indent=1))


if __name__ == "__main__":
    main()

"""The two prompt versions and the sampling settings of the SQL-extras count (issue #697)."""

MODELS = {"haiku": "claude-haiku-5-5", "sonnet": "claude-sonnet-5-5"}
SAMPLES = 5
MAX_TOKENS = 3000
# Dollars per million tokens (input, output), from the model table in the Claude API reference
# cached 2026-11-03. The script charges 1.5 times these, so the cap holds if the table is stale.
PRICE = {"haiku": (0.10, 0.50), "sonnet": (2.00, 10.00)}
SAFETY = 1.5
BUDGET_USD = 15.0

SYSTEM = {
    "sqlite": "You write SQL for HumemDB, an embedded database. HumemDB's SQL is SQLite's SQL.",
    "plain": "You write SQL for HumemDB, an embedded database.",
}

USER = """Tables:

{ddl}

Task: {text}

Reply with exactly one SQL statement in a ```sql block, and nothing else."""


def user_prompt(ddl, text):
    return USER.format(ddl=ddl, text=text)

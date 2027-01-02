"""Run the code snippets of the documentation pages (docs/*.md) and of the README, so that no page
shows code or output that was not run.

    python docs-site/run_snippets.py python   # with the humemdb wheel installed (ci.yml)
    python docs-site/run_snippets.py langgraph   # with the langgraph extra
    python docs-site/run_snippets.py crewai   # with the crewai extra
    python docs-site/run_snippets.py bash     # needs git, uv, and cargo (build-docs.yml)

Python blocks of a page run in order in one namespace, in an empty directory of the page. Bash
blocks each run with `bash -euo pipefail`, in one empty directory shared by the blocks of the
page. A `text` block holds the exact standard output of the block just before it, and the run
fails when they differ; it reports every page that failed, with what the code printed. Rust blocks run as doctests of the `humemdb` crate (`cargo test`), so a
page that has one must be included in crates/humemdb/src/lib.rs. A `console`, `http`, `json`, or
`toml` block is shown and not run: a server that stays up, a request to it, or a settings file of
another program (the tests of crates/humemdb-server cover those). A `pseudocode` block (a byte
layout or a formula of a specification) is shown too. A fence in any other language, or without
one, fails.
"""

import contextlib
import io
import os
import re
import subprocess
import sys
import tempfile
import traceback
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
# docs/README.md and docs/components.md are not pages of the site (mkdocs.yml, exclude_docs)
NOT_PAGES = {"README.md", "components.md"}
SHOWN = {"console", "http", "json", "pseudocode", "toml"}
LANGUAGES = {"python", "bash", "rust", "text"} | SHOWN
FENCE = re.compile(r"^(\s*)(```+|~~~+)\s*(.*?)\s*$")


def blocks(page: Path) -> list[tuple[str, int, str]]:
    """The fenced blocks of a page: language, line of the opening fence, and text."""
    found = []
    opened = None
    for number, line in enumerate(page.read_text(encoding="utf-8").split("\n"), 1):
        fence = FENCE.match(line)
        if opened is None:
            if fence:
                indent, mark, language = fence.groups()
                if indent or mark != "```" or language not in LANGUAGES:
                    sys.exit(
                        f"{page.name}:{number}: write a fence as ``` at the start of the line, "
                        f"with one of {sorted(LANGUAGES)}"
                    )
                opened = (language, number, [])
        elif line.rstrip() == "```":
            found.append((opened[0], opened[1], "".join(f"{x}\n" for x in opened[2])))
            opened = None
        else:
            opened[2].append(line)
    if opened is not None:
        sys.exit(f"{page.name}:{opened[1]}: the fence is not closed")
    return found


def run_python(source: str, name: str, namespace: dict) -> str:
    out = io.StringIO()
    with contextlib.redirect_stdout(out):
        exec(compile(source, name, "exec"), namespace)
    return out.getvalue()


def run_bash(source: str, cwd: str) -> str:
    done = subprocess.run(
        ["bash", "-euo", "pipefail", "-c", source],
        cwd=cwd,
        stdout=subprocess.PIPE,
        text=True,
    )
    sys.stderr.write(done.stdout)
    done.check_returncode()
    return done.stdout


OPTIONAL_PAGES = ("langgraph", "langchain", "crewai")


def main(wanted: str) -> None:
    # the README is read like a page: its blocks must run too (#819)
    pages = [ROOT / "README.md"] + sorted(p for p in (ROOT / "docs").glob("*.md") if p.name not in NOT_PAGES)
    doctests = (ROOT / "crates/humemdb/src/lib.rs").read_text(encoding="utf-8")
    # Keep ordinary wheel checks independent of the optional agent framework.
    if wanted in OPTIONAL_PAGES:
        pages = [ROOT / f"docs/{wanted}.md"]
        wanted = "python"
    elif wanted == "python":
        pages = [page for page in pages if page.stem not in OPTIONAL_PAGES]
    ran = checked = 0
    failures = []
    for page in pages:
        found = blocks(page)
        if any(language == "rust" for language, _, _ in found):
            if f'include_str!("../../../docs/{page.name}")' not in doctests:
                sys.exit(f"{page.name}: it has rust blocks; include it in crates/humemdb/src/lib.rs")
        namespace: dict = {"__name__": "__main__"}
        before = os.getcwd()
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            os.chdir(tmp)
            try:
                previous = None  # the language of the block just before, and its output
                for language, line, source in found:
                    if language == "text":
                        if previous is None or previous[0] not in ("python", "bash"):
                            sys.exit(f"{page.name}:{line}: a text block follows the code that prints it")
                        if previous[0] == wanted:
                            if previous[1] != source:
                                failures.append(
                                    f"{page.name}:{line}: the page shows\n{source}but the code printed\n{previous[1]}"
                                )
                            checked += 1
                        previous = None
                        continue
                    output = None
                    if language == wanted:
                        name = f"{page.name}:{line}"
                        print(f"run {name} ({language})", file=sys.stderr, flush=True)
                        try:
                            if language == "python":
                                output = run_python(source, name, namespace)
                            else:
                                output = run_bash(source, tmp)
                        except Exception:
                            # the later blocks of the page depend on this one
                            failures.append(f"{name}: the block failed\n{traceback.format_exc()}")
                            break
                        ran += 1
                    previous = (language, output)
            finally:
                # connections of the page close before its directory goes (Windows needs it)
                namespace.clear()
                os.chdir(before)
    if failures:
        sys.exit("\n".join(failures))
    if not ran:
        sys.exit(f"no {wanted} block found in {len(pages)} pages")
    print(f"{wanted}: ran {ran} blocks and compared {checked} outputs of {len(pages)} pages")


if __name__ == "__main__":
    if len(sys.argv) != 2 or sys.argv[1] not in ("python", "bash", *OPTIONAL_PAGES):
        sys.exit("usage: run_snippets.py python|bash|" + "|".join(OPTIONAL_PAGES))
    main(sys.argv[1])

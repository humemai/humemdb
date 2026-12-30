"""Exercise both supported Python endpoints on the same freshly built wheel."""

import argparse
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path


def check(py, wheel, variant):
    def run(packages, *args, binaries=False):
        cmd = ["uv", "run", "--no-project", "--python", py, "--with", str(wheel)]
        if binaries:
            cmd.append("--no-build")
        for package in packages:
            cmd.extend(["--with", package])
        subprocess.run([*cmd, *args], check=True)

    tests = "crates/humemdb-python/tests"
    pytest = ["pytest", "-p", "no:cacheprovider"]
    extras = ["numpy"] if variant == "polars" else []
    run(["pytest==9.2.0", *extras], *pytest, tests)
    run([], "python", "crates/humemdb-python/examples/quickstart.py")
    if variant == "polars":
        run([], "python", "docs-site/run_snippets.py", "python")
    if variant != "false":
        packages = ["pytest==9.2.0", "pyarrow==26.0.1", "numpy"]
        if variant == "polars":
            packages.append("polars==2.2.0")
        run(
            packages,
            *pytest,
            f"{tests}/test_arrow.py",
            f"{tests}/test_import_arrow.py",
            f"{tests}/test_bulk.py",
            binaries=True,
        )
        run(packages, "python", "crates/humemdb-python/examples/bulk.py", binaries=True)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("arrow", choices=["true", "false", "polars"])
    args = parser.parse_args()
    (wheel,) = Path("dist").glob("humemdb-*.whl")
    # Shell background jobs can inherit ignored SIGINT and hang test_interrupt.py.
    # Keep Windows serial. Its MCP stdio test saw a transport error while
    # both suites were running (#1169). Both versions still have to pass.
    workers = 1 if sys.platform == "win32" else 2
    with ThreadPoolExecutor(max_workers=workers) as pool:
        jobs = [pool.submit(check, py, wheel, args.arrow) for py in ("3.11", "3.15")]
    for job in jobs:
        job.result()


if __name__ == "__main__":
    main()

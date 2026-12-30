"""Warm LangChain document lookup and the equivalent embedded SQL read. See README.md."""

import argparse
import json
import os
import sys
from importlib.metadata import version
from pathlib import Path
from statistics import median
from time import perf_counter_ns

from humemdb.langchain import HumemDBVectorStore
from langchain_core.embeddings import Embeddings

KEY = "note-1"
TEXT = "green tea"
METADATA = {"topic": "drinks", "rank": 1}
SQL = "SELECT d.document_id, d.content, d.metadata FROM langchain_documents d WHERE d.document_id = ?"
ORDER = ("embedded", "langchain", "langchain", "embedded")


class FixedVectors(Embeddings):
    def embed_documents(self, texts):
        return [[1.0, 0.0] for _ in texts]

    def embed_query(self, text):
        raise AssertionError("A document lookup should never embed a query")


def check(name, result):
    if name == "embedded":
        key, content, metadata = result
        actual = key, content, json.loads(metadata)
    else:
        (doc,) = result
        actual = doc.id, doc.page_content, doc.metadata
    if actual != (KEY, TEXT, METADATA):
        raise ValueError(f"{name} returned {actual!r}")


def run(store, smoke):
    # Share the adapter's in-memory database and match its transaction boundary.
    db = store._db

    def embedded():
        with db.transaction():
            return db.execute(SQL, (KEY,)).fetchone()

    def langchain():
        return store.get_by_ids([KEY])

    calls = {"embedded": embedded, "langchain": langchain}
    for _ in range(1 if smoke else 100):
        for name, call in calls.items():
            check(name, call())

    windows = []
    for name in ORDER:
        call = calls[name]
        samples = []
        for _ in range(1 if smoke else 1000):
            if smoke:
                result = call()
            else:
                start = perf_counter_ns()
                result = call()
                samples.append(perf_counter_ns() - start)
            check(name, result)
            del result
        if samples:
            windows.append(
                {
                    "path": name,
                    "median_ns": median(samples),
                    "p95_ns": sorted(samples)[949],
                    "samples_ns": samples,
                }
            )
    return windows


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--smoke", action="store_true", help="check answers without timing")
    mode.add_argument("--measure", action="store_true", help="measure on a timed Linux Tower claim")
    args = parser.parse_args()
    if args.measure and (sys.platform != "linux" or not Path(os.environ.get("HUMEMOPS_RUN_SAMPLES", "")).is_file()):
        parser.error("--measure requires a timed Linux Tower claim with HUMEMOPS_RUN_SAMPLES")

    with HumemDBVectorStore.from_texts([TEXT], FixedVectors(), [METADATA], ids=[KEY]) as store:
        windows = run(store, args.smoke)
    if args.smoke:
        print("LangChain and embedded lookups passed")
        return
    import resource

    usage = resource.getrusage(resource.RUSAGE_SELF)
    print(
        json.dumps(
            {
                "python": sys.version,
                "humemdb": version("humemdb"),
                "langchain_core": version("langchain-core"),
                "windows": windows,
                "peak_rss_kib": usage.ru_maxrss,
                "cpu_s": usage.ru_utime + usage.ru_stime,
            }
        )
    )


if __name__ == "__main__":
    main()
